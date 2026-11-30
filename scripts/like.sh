#!/usr/bin/env bash
# Like exactly N posts of a category as <user>, through the GraphQL gateway.
# Prefers posts from the user's feed, tops up from the posts catalog.
# Usage: like.sh <user> <category> [count=1]     e.g.  like.sh alice sport 5
# Raw equivalent:
#   curl -X POST localhost:8080/graphql -H 'Content-Type: application/json' -H 'Authorization: Bearer alice' \
#        -d '{"query":"mutation { like(postId: \"<post-id>\") }"}'
set -euo pipefail
GATEWAY=${GATEWAY:-http://localhost:8080}
POSTS=${POSTS:-http://localhost:8093}
python3 - "${1:?usage: like.sh <user> <category> [count]}" "${2:?category: sport|fashion|lifestyle|tech|travel|food|music|gaming}" "${3:-1}" "$GATEWAY" "$POSTS" <<'PY'
import sys, json, random, urllib.request
user, cat, n, gw, posts = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5]

def gql(query, variables=None):
    req = urllib.request.Request(gw + "/graphql", method="POST",
        data=json.dumps({"query": query, "variables": variables or {}}).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + user})
    res = json.load(urllib.request.urlopen(req))
    if "errors" in res: sys.exit(res["errors"][0]["message"])
    return res["data"]

feed = gql("{ feed(first: 100) { items { likedByMe post { id category } } } }")["feed"]["items"]
a = [i["post"]["id"] for i in feed if i["post"]["category"] == cat and not i["likedByMe"]]
catalog = json.load(urllib.request.urlopen("%s/posts?category=%s&limit=500" % (posts, cat)))
b = [p["id"] for p in catalog if p["id"] not in a]
random.shuffle(a); random.shuffle(b)
for pid in (a + b)[:n]:
    gql("mutation($id: UUID!) { like(postId: $id) }", {"id": pid})
print("%s liked %d '%s' post(s)" % (user, min(n, len(a) + len(b)), cat))
PY
