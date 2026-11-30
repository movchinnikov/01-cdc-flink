# Used by feed.sh
import sys, json, collections, urllib.request
gw, args = sys.argv[1], sys.argv[2:]
interactive = "-i" in args
args = [a for a in args if a != "-i"]
if not args: sys.exit("usage: feed.sh <user> [pageSize=10] [page=1] [-i]")
user = args[0]
size = int(args[1]) if len(args) > 1 else 10
page = int(args[2]) if len(args) > 2 else 1

QUERY = """query($cursor: String, $first: Int) { feed(cursor: $cursor, first: $first) {
  source version nextCursor reset likes likesCounted duplicates
  interests { category percent } signals { category watched skipped }
  items { likeCount likedByMe post { id title category author } } } }"""

def gql(cursor, first):
    req = urllib.request.Request(gw + "/graphql", method="POST",
        data=json.dumps({"query": QUERY, "variables": {"cursor": cursor, "first": first}}).encode(),
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + user})
    res = json.load(urllib.request.urlopen(req))
    if "errors" in res: sys.exit(res["errors"][0]["message"])
    return res["data"]["feed"]

def show(page):
    # a cursor is "<version>:<offset>": the version comes from the feed itself, the offset from the page number
    if page == 1:
        f = gql(None, size)
    else:
        version = gql(None, 1)["version"]
        f = gql("%d:%d" % (version, (page - 1) * size), size)
    start = (page - 1) * size
    print("\n%s  source=%s  feed version=%d  page %d (posts %d-%d)  nextCursor=%s" %
          (user, f["source"], f["version"], page, start + 1, start + len(f["items"]), f["nextCursor"]))
    print("likes: %d received, %d counted (every 2nd)   duplicates dropped by Flink: %d" % (f["likes"], f["likesCounted"], f["duplicates"]))
    print("chances: " + ("  ".join("%s %d%%" % (i["category"], i["percent"]) for i in f["interests"]) or "- (random, no signals yet)"))
    print("last 5 min: " + ("  ".join("%s +%d/-%d" % (x["category"], x["watched"], x["skipped"]) for x in f["signals"]) or "- (no watches or skips)"))
    print("\n%4s  %-9s %5s  %-36s  %s" % ("#", "category", "likes", "post id", "title"))
    for n, it in enumerate(f["items"], start + 1):
        p = it["post"]
        print("%4d  %-9s %5s  %-36s  %s%s" % (n, p["category"], it["likeCount"], p["id"], p["title"], "  ♥" if it["likedByMe"] else ""))
    c = collections.Counter(it["post"]["category"] for it in f["items"])
    print("\nthis page: %s" % "  ".join("%s %d" % kv for kv in c.most_common()))

show(page)
while interactive:
    try:
        cmd = input("\n[n]ext  [p]rev  <page number>  [q]uit > ").strip().lower()
    except EOFError:
        break
    if cmd in ("q", ""): break
    elif cmd == "n": page += 1
    elif cmd == "p": page = max(1, page - 1)
    elif cmd.isdigit() and int(cmd) >= 1: page = int(cmd)
    else: continue
    show(page)
if not interactive:
    print("next page: feed.sh %s %d %d" % (user, size, page + 1))
