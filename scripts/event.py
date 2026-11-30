# Used by event.sh
import sys, json, urllib.request
gw, user, kind, pid = sys.argv[1:5]
times = int(sys.argv[5]) if len(sys.argv) > 5 else 3

def gql(query, variables):
    req = urllib.request.Request(gw + "/graphql", method="POST",
        data=json.dumps({"query": query, "variables": variables}).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + user})
    res = json.load(urllib.request.urlopen(req))
    if "errors" in res: sys.exit(res["errors"][0]["message"])

for _ in range(times):
    if kind == "like": gql("mutation($id: UUID!) { like(postId: $id) }", {"id": pid})
    else: gql("mutation($id: UUID!, $a: String!) { view(postId: $id, action: $a) }", {"id": pid, "a": kind})
print("%s sent %d x %s for post %s" % (user, times, kind, pid))
