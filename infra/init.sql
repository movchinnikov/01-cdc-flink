-- ============ WRITE SIDE (captured by Debezium) ============
-- owned by the `posts` service
CREATE TABLE public.posts (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    author     text        NOT NULL,
    category   text        NOT NULL,
    title      text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON public.posts (category);

-- owned by the `likes` service (no FK: services own their data, posts may live elsewhere)
CREATE TABLE public.likes (
    id         bigserial PRIMARY KEY,
    user_id    text        NOT NULL,
    post_id    uuid        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
-- NOT unique on purpose: a client may retry. Flink filters the duplicates.
CREATE INDEX ON public.likes (post_id);
CREATE INDEX ON public.likes (user_id, post_id);

-- owned by the `views` service: watch = watched to the end, skip = scrolled past
CREATE TABLE public.views (
    id         bigserial PRIMARY KEY,
    user_id    text        NOT NULL,
    post_id    uuid        NOT NULL,
    action     text        NOT NULL CHECK (action IN ('watch', 'skip')),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON public.views (user_id, post_id);

-- ============ SEED: 8 categories x 250 posts = 2000 posts ============
INSERT INTO public.posts (author, category, title)
SELECT 'user_' || (1 + (g * 7 + length(c.category) * 13) % 500),
       c.category,
       c.titles[1 + (g % array_length(c.titles, 1))] || ' #' || g
FROM (VALUES
  ('sport',     ARRAY['Last-minute goal wins the derby','10 minute home workout for runners','Marathon training: week 6 recap','Why the underdog won the final','Best stretching routine after the gym','Tennis serve tips from a coach']),
  ('fashion',   ARRAY['Street style trends this season','How to build a capsule wardrobe','Vintage jackets are back','Sneakers that go with everything','Minimalist outfit ideas for work','Runway highlights from Milan']),
  ('lifestyle', ARRAY['My 5am morning routine','Slow living: small habits that stick','Cozy apartment decor on a budget','Journaling for a calmer mind','Weekend reset checklist','Plants that survive any apartment']),
  ('tech',      ARRAY['A new open-source database is trending','Why your CI pipeline is slow','Rust vs Go for backend services','Small LLMs that run on a laptop','Event-driven architecture in practice','Keyboard shortcuts that save hours']),
  ('travel',    ARRAY['Hidden beaches in Portugal','48 hours in Tokyo on a budget','Train trip across the Alps','Packing light for two weeks','Best street markets in Asia','Road trip playlist and route']),
  ('food',      ARRAY['15 minute pasta that tastes expensive','Sourdough for beginners','Street food tour in Bangkok','Meal prep for a busy week','The perfect ramen broth','Vegan desserts everyone loves']),
  ('music',     ARRAY['Indie album of the month','How to learn guitar chords fast','Vinyl collecting for beginners','Festival lineup breakdown','Lo-fi beats for deep focus','Behind the scenes in the studio']),
  ('gaming',    ARRAY['Hidden gems on the indie scene','Speedrun world record broken','Best handheld setups right now','Co-op games to play with friends','Retro console restoration guide','Patch notes: what actually changed'])
) AS c(category, titles),
generate_series(1, 250) AS g;

-- ============ READ SIDE (maintained ONLY by Flink) ============
CREATE SCHEMA read;

-- owned by the `feed` service (reads) and Flink (writes)
CREATE TABLE read.user_feed (
    user_id        text PRIMARY KEY,
    feed           jsonb       NOT NULL,   -- ordered buffer of post IDs only (uuid strings)
    interests      jsonb       NOT NULL,   -- {category: chance in percent}, every category >= 5
    signals        jsonb       NOT NULL,   -- last 5 minutes: {category: {watch: n, skip: m}}
    version        int         NOT NULL,   -- changes every time the feed buffer is rebuilt
    likes_total    int         NOT NULL,   -- unique likes received
    likes_counted  int         NOT NULL,   -- likes that counted (every 2nd one)
    duplicates     int         NOT NULL,   -- duplicate events filtered out by Flink
    updated_at     timestamptz NOT NULL
);
