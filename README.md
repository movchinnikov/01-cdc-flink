# Lesson 01 - CDC + Flink: an endless feed that adapts to your likes

```
likes ─► Postgres (public.likes) ─► Debezium (Kafka Connect) ─► Kafka ─► Flink ─► Postgres (read.user_feed)
posts ─► Postgres (public.posts) ─┘                                                      │
                                                           feed (post IDs only) ◄────────┘
client ◄── GraphQL gateway ◄── feed (IDs) + posts (data) + likes (counts)
```

## Services (.NET 10 + Dapper)
| Service | Port | Owns | API |
|---|---|---|---|
| `gateway` | 8080 | - | `POST /graphql` (+ demo UI at `/`) |
| `feed` | 8091 | `read.user_feed` (read) | `GET /feed?cursor=&limit=` → **post IDs only**, endless |
| `likes` | 8092 | `public.likes` | `POST /likes`, `POST /likes/stats` |
| `posts` | 8093 | `public.posts` | `POST /posts`, `GET /posts/{id}`, `POST /posts/batch`, `GET /posts?category=` |
| `views` | 8094 | `public.views` | `POST /views` (`action`: `watch` = watched to the end, `skip` = scrolled past) |

- **Who is the user?** Every request carries `Authorization: Bearer <token>`: a JWT's `sub` claim, or a plain id (`alice`). Demo only: no signature check. The gateway forwards the header.
- **Signals (Flink):**
  - **like**: only **every 2nd** unique like counts (+1 to the category, older likes × 0.85)
  - **watch / skip**: sliding window of the **last 5 minutes**, +0.5 / −0.5 per event; kept in state and expired by timers, so the feed changes even without new events
  - **duplicates** of likes and watches/skips are **filtered** (keyed state with TTL: like once per post; watch/skip once per action+post per 5 min). Counted in `duplicates`.
  - **join**: events carry only `post_id`; they are joined with the post catalog (broadcast state) to get the category
- **Chances:** every category keeps a **5% floor** + 60% × interest share, so every category stays possible.
- **Cold start:** no events → the feed service returns a stable random shuffle of the catalog (seed = user).
- **Endless:** cursor = `version:offset`; the offset wraps around the buffer of 300 IDs. If the feed was rebuilt (version changed), it restarts with `reset=true`.
- **Scaling:** `likes` and `views` topics have 4 partitions, Flink parallelism 4 (4 slots on 1 TaskManager). `keyBy(user)` shards the state by user. To scale out: more partitions, `docker compose up -d --scale flink-taskmanager=N`, higher parallelism.
- Seed: 2000 posts, 8 categories (sport, fashion, lifestyle, tech, travel, food, music, gaming).

## Run
```bash
bash infra/up.sh                       # build + start everything (Docker required); wait ~30 s for the Flink job
docker compose -f infra/docker-compose.yml down -v   # reset
```
UI (infinite scroll, GraphQL): http://localhost:8080 · type a user at the top right to switch users · Flink UI: http://localhost:8081

## Reproduce from the terminal (any number of users)
All scripts go through the **GraphQL gateway**. A new user name = a new user.
```bash
bash scripts/feed.sh erin             # 1. source=random; counters, chances, last 5 min, a table of posts
bash scripts/feed.sh erin 5 3         #    pagination: page 3, 5 posts per page   (-i = interactive n/p/q)
bash scripts/like.sh erin sport 2     # 2. 2 likes: only the 2nd one counts (default count: 1)
bash scripts/view.sh erin watch music 4   # watched to the end: +0.5 each, for 5 minutes
bash scripts/view.sh erin skip sport 3    # scrolled past: -0.5 each, for 5 minutes
bash scripts/feed.sh erin             # 3. wait ~3 s: chances changed; after 5 min the watches/skips expire
bash scripts/event.sh erin like <post-id> 3   # 4. same event 3 times: "duplicates dropped" grows
```
`likes` in the table is the total number of likes of the post from all users. Posts you already liked leave your feed.

Raw API:
```bash
curl -H "Authorization: Bearer alice" "localhost:8091/feed?limit=20"                 # IDs + nextCursor
curl -H "Authorization: Bearer alice" "localhost:8091/feed?limit=20&cursor=11:20"    # next page
curl -X POST -H "Authorization: Bearer alice" -H 'Content-Type: application/json' \
     -d '{"postId":"<id>"}' localhost:8092/likes
curl -X POST localhost:8080/graphql -H 'Content-Type: application/json' -H 'Authorization: Bearer alice' \
     -d '{"query":"{ feed(first: 5) { nextCursor items { likeCount likedByMe post { title category } } } }"}'
curl -H "Authorization: Bearer $(bash scripts/token.sh alice)" localhost:8091/feed   # JWT variant
```
Credentials in compose are demo-only.

Known limitation: if the Flink job restarts without a checkpoint it replays Kafka from the start;
likes may be dropped if they are processed before the post catalog is loaded.
