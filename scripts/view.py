# Used by view.sh
import sys, json, random, urllib.request
gw, posts, user, action, cat = sys.argv[1:6]
n = int(sys.argv[6]) if len(sys.argv) > 6 else 1
if action not in ("watch", "skip"): sys.exit("action must be watch or skip")

def gql(query, variables=None):
    req = urllib.request.Request(gw + "/graphql", method="POST",
        data=json.dumps({"query": query, "variables": variables or {}}).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + user})
    res = json.load(urllib.request.urlopen(req))
    if "errors" in res: sys.exit(res["errors"][0]["message"])
    return res["data"]

feed = gql("{ feed(first: 100) { items { post { id category } } } }")["feed"]["items"]
a = [i["post"]["id"] for i in feed if i["post"]["category"] == cat]
catalog = json.load(urllib.request.urlopen("%s/posts?category=%s&limit=500" % (posts, cat)))
b = [p["id"] for p in catalog if p["id"] not in a]
random.shuffle(a); random.shuffle(b)
ids = (a + b)[:n]
for pid in ids:
    gql("mutation($id: UUID!, $a: String!) { view(postId: $id, action: $a) }", {"id": pid, "a": action})
print("%s %s %d '%s' post(s)" % (user, "watched" if action == "watch" else "skipped", len(ids), cat))
