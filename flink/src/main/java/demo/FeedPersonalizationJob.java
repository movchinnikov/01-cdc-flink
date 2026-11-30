package demo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.util.*;

/**
 * Personalized feed builder.
 *
 * feed.public.posts --broadcast--> every task keeps the full post catalog
 * (JOIN: event x catalog)
 * feed.public.likes --\
 * union --keyBy(user)--> per-user state --> feed buffer --> read.user_feed
 * feed.public.views --/ (4 partitions -> 4 parallel subtasks: this is where it
 * scales)
 *
 * Signals per user:
 * - LIKE : only every 2nd unique like counts (+1 to the category, older likes
 * decay)
 * - WATCH / SKIP : sliding window of the last 5 minutes (+0.5 / -0.5 per
 * event), kept in state, expired by timers
 * - duplicates are filtered with keyed state + TTL (like: once per post;
 * watch/skip: once per post in 5 minutes)
 * Every category keeps at least MIN_SHARE (5%) chance.
 */
public class FeedPersonalizationJob {

    static final int BUFFER = 300; // post IDs written per rebuild
    static final double DECAY = 0.85; // older counted likes fade
    static final double MIN_SHARE = 0.05; // floor: every category always has >= 5% chance
    static final int COUNT_EVERY = 2; // every 2nd like counts
    static final long WINDOW_MS = 5 * 60_000L;// watch / skip window
    static final double WATCH_W = 0.5, SKIP_W = -0.5;


    public static class Event {
        public String type, userId, postId;
        public long ts;

        public Event() {
        }
    }

    public static class Post {
        public String id, category;

        public Post() {
        }
    }

    public static class FeedUpdate {
        public String userId, feedJson, interestsJson, signalsJson;
        public int version, likesTotal, likesCounted, duplicates;

        public FeedUpdate() {
        }
    }

    static final MapStateDescriptor<String, Post> POSTS = new MapStateDescriptor<>("posts", Types.STRING,
            TypeInformation.of(Post.class));

    public static void main(String[] args) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP", "localhost:29092");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);

        DataStream<Post> posts = env
                .fromSource(source(bootstrap, "feed.public.posts", "feed-posts"), WatermarkStrategy.noWatermarks(), "posts-cdc")
                .flatMap(new ParsePost()).name("parse-post").uid("parse-post");

        DataStream<Event> likes = env
                .fromSource(source(bootstrap, "feed.public.likes", "feed-likes"), WatermarkStrategy.noWatermarks(), "likes-cdc")
                .flatMap(new ParseEvent(false)).name("parse-like").uid("parse-like");

        DataStream<Event> views = env
                .fromSource(source(bootstrap, "feed.public.views", "feed-views"), WatermarkStrategy.noWatermarks(), "views-cdc")
                .flatMap(new ParseEvent(true)).name("parse-view").uid("parse-view");

        BroadcastStream<Post> catalog = posts.broadcast(POSTS);

        likes.union(views)
                .keyBy(e -> e.userId)                      // all events of one user -> one subtask (state is sharded by key)
                .connect(catalog)                          // join with the post catalog
                .process(new Personalizer()).name("personalize-feed").uid("personalize-feed")
                .addSink(JdbcSink.sink(
                        "INSERT INTO read.user_feed (user_id, feed, interests, signals, version, likes_total, likes_counted, duplicates, updated_at) "
                                + "VALUES (?, ?::jsonb, ?::jsonb, ?::jsonb, ?, ?, ?, ?, now()) "
                                + "ON CONFLICT (user_id) DO UPDATE SET feed = EXCLUDED.feed, interests = EXCLUDED.interests, "
                                + "signals = EXCLUDED.signals, version = EXCLUDED.version, likes_total = EXCLUDED.likes_total, "
                                + "likes_counted = EXCLUDED.likes_counted, duplicates = EXCLUDED.duplicates, updated_at = now()",
                        (ps, f) -> {
                            ps.setString(1, f.userId);
                            ps.setString(2, f.feedJson);
                            ps.setString(3, f.interestsJson);
                            ps.setString(4, f.signalsJson);
                            ps.setInt(5, f.version);
                            ps.setInt(6, f.likesTotal);
                            ps.setInt(7, f.likesCounted);
                            ps.setInt(8, f.duplicates);
                        },
                        JdbcExecutionOptions.builder().withBatchSize(1).withBatchIntervalMs(200).withMaxRetries(3).build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl(env("PG_URL", "jdbc:postgresql://localhost:5432/feed"))
                                .withDriverName("org.postgresql.Driver")
                                .withUsername(env("PG_USER", "postgres"))
                                .withPassword(env("PG_PASSWORD", "postgres"))
                                .build()))
                .name("sink-user-feed").uid("sink-user-feed");

        env.execute("feed-personalization");
    }

    /** Keyed (per user) state + broadcast (post catalog). */

        static class Personalizer extends KeyedBroadcastProcessFunction<String, Event, Post, FeedUpdate> {
            private transient MapState<String, Double> scores; // category -> decayed score from counted likes
            private transient MapState<String, Boolean> seenLikes; // dedup + "already liked", TTL 7 days
            private transient MapState<String, Boolean> seenViews; // dedup of watch/skip, TTL 5 minutes
            private transient ListState<String> recent; // window: "ts|category|WATCH|SKIP"
            private transient ValueState<Integer> likesTotal, likesCounted, duplicates, version;
            private transient ValueState<String> lastChance, lastFeed;
            private transient ObjectMapper mapper;
            private transient Random rnd;

            @Override
            public void open(Configuration parameters) {
                scores = getRuntimeContext()
                        .getMapState(new MapStateDescriptor<>("scores", Types.STRING, Types.DOUBLE));
                MapStateDescriptor<String, Boolean> likesD = new MapStateDescriptor<>("seenLikes", Types.STRING,
                        Types.BOOLEAN);
                likesD.enableTimeToLive(StateTtlConfig.newBuilder(Time.days(7)).build());
                seenLikes = getRuntimeContext().getMapState(likesD);
                MapStateDescriptor<String, Boolean> viewsD = new MapStateDescriptor<>("seenViews", Types.STRING,
                        Types.BOOLEAN);
                viewsD.enableTimeToLive(StateTtlConfig.newBuilder(Time.milliseconds(WINDOW_MS)).build());
                seenViews = getRuntimeContext().getMapState(viewsD);
                recent = getRuntimeContext().getListState(new ListStateDescriptor<>("recent", Types.STRING));
                likesTotal = getRuntimeContext().getState(new ValueStateDescriptor<>("likesTotal", Types.INT));
                likesCounted = getRuntimeContext().getState(new ValueStateDescriptor<>("likesCounted", Types.INT));
                duplicates = getRuntimeContext().getState(new ValueStateDescriptor<>("duplicates", Types.INT));
                version = getRuntimeContext().getState(new ValueStateDescriptor<>("version", Types.INT));
                lastChance = getRuntimeContext().getState(new ValueStateDescriptor<>("lastChance", Types.STRING));
                lastFeed = getRuntimeContext().getState(new ValueStateDescriptor<>("lastFeed", Types.STRING));
                mapper = new ObjectMapper();
                rnd = new Random();
            }

            @Override
            public void processBroadcastElement(Post p, Context ctx, Collector<FeedUpdate> out) throws Exception {
                ctx.getBroadcastState(POSTS).put(p.id, p);
            }

        @Override

            public void processElement(Event e, ReadOnlyContext ctx, Collector<FeedUpdate> out) throws Exception {
                ReadOnlyBroadcastState<String, Post> catalog = ctx.getBroadcastState(POSTS);
                Post post = catalog.get(e.postId); // JOIN: event x catalog -> category
                if (post == null)
                    return; // unknown post: drop
                long now = ctx.timerService().currentProcessingTime();

                // DEDUP: like = once per post; watch/skip = once per (action, post) within 5
                // minutes
                boolean like = e.type.equals("LIKE");
                MapState<String, Boolean> seen = like ? seenLikes : seenViews;
                String key = like ? e.postId : e.type + "|" + e.postId;
                if (seen.contains(key)) {
                    duplicates.update(get(duplicates) + 1);
                    emit(ctx.getCurrentKey(), catalog, now, out); // counters only, feed buffer is unchanged
                    return;
                }
                seen.put(key, true);

                if (like) {
                    int total = get(likesTotal) + 1;
                    likesTotal.update(total);
                    if (total % COUNT_EVERY == 0) { // only every 2nd like counts
                        likesCounted.update(get(likesCounted) + 1);
                        Map<String, Double> s = new HashMap<>();
                        for (Map.Entry<String, Double> en : scores.entries())
                            s.put(en.getKey(), en.getValue() * DECAY);
                        s.merge(post.category, 1.0, Double::sum);
                        scores.putAll(s);
                    }
                } else {
                    if (now - e.ts > WINDOW_MS)
                        return; // old event (replay): outside the window
                    recent.add(e.ts + "|" + post.category + "|" + e.type);
                    ctx.timerService().registerProcessingTimeTimer(e.ts + WINDOW_MS + 1_000); // window slides:
                                                                                              // re-evaluate later
                }
                emit(ctx.getCurrentKey(), catalog, now, out);
            }

            /**
             * The 5-minute window moved: old watches / skips expire, the feed may change
             * without any new event.
             */
            @Override
            public void onTimer(long ts, OnTimerContext ctx, Collector<FeedUpdate> out) throws Exception {
                emit(ctx.getCurrentKey(), ctx.getBroadcastState(POSTS), ctx.timerService().currentProcessingTime(),
                        out);
            }

        private void emit(String user, ReadOnlyBroadcastState<String, Post> catalog, long now, Collector<FeedUpdate> out) throws Exception {
            // 1. sliding window: drop expired events, count watch / skip per category
            List<String> kept = new ArrayList<>();
            Map<String, int[]> sig = new TreeMap<>();
            for (String r : recent.get()) {
                String[] x = r.split("\\|");
                if (now - Long.parseLong(x[0]) > WINDOW_MS) continue;
                kept.add(r);
                sig.computeIfAbsent(x[1], k -> new int[2])[x[2].equals("WATCH") ? 0 : 1]++;
            }
            recent.update(kept);

            // 2. group the catalog by category (skip posts the user already liked)
            Map<String, List<Post>> pools = new TreeMap<>();
            for (Map.Entry<String, Post> en : catalog.immutableEntries())
                if (!seenLikes.contains(en.getKey()))
                    pools.computeIfAbsent(en.getValue().category, k -> new ArrayList<>()).add(en.getValue());
            List<String> cats = new ArrayList<>(pools.keySet());
            int k = cats.size();
            if (k == 0) return;

            // 3. interest = counted likes + (watch - skip) of the last 5 minutes, never below 0
            Map<String, Double> interest = new HashMap<>();
            double total = 0;
            for (String c : cats) {
                double v = Optional.ofNullable(scores.get(c)).orElse(0.0);
                int[] a = sig.get(c);
                if (a != null) v += WATCH_W * a[0] + SKIP_W * a[1];
                v = Math.max(0, v);
                interest.put(c, v);
                total += v;
            }

            // 4. chance per category = 5% floor + the rest split by interest. Always sums to 1.
            double floor = Math.min(MIN_SHARE, 1.0 / k);
            Map<String, Double> chance = new LinkedHashMap<>();
            for (String c : cats) chance.put(c, floor + (1.0 - floor * k) * (total > 0 ? interest.get(c) / total : 1.0 / k));
            ObjectNode chanceJson = mapper.createObjectNode();
            for (Map.Entry<String, Double> en : chance.entrySet()) chanceJson.put(en.getKey(), Math.round(en.getValue() * 100));

            // 5. same chances -> keep the buffer (cursors stay valid); changed -> sample a new buffer, version + 1
            String feedJson = lastFeed.value();
            if (feedJson == null || !chanceJson.toString().equals(lastChance.value())) {
                ArrayNode ids = mapper.createArrayNode();
                for (int i = 0; i < BUFFER * 4 && ids.size() < BUFFER; i++) {
                    List<Post> pool = pools.get(pick(chance));
                    if (pool.isEmpty()) continue;
                    ids.add(pool.remove(rnd.nextInt(pool.size())).id);
                }
                feedJson = ids.toString();
                lastFeed.update(feedJson);
                lastChance.update(chanceJson.toString());
                version.update(get(version) + 1);
            }

            ObjectNode signals = mapper.createObjectNode();
            for (Map.Entry<String, int[]> en : sig.entrySet()) {
                ObjectNode o = signals.putObject(en.getKey());
                o.put("watch", en.getValue()[0]); o.put("skip", en.getValue()[1]);
            }

            FeedUpdate u = new FeedUpdate();
            u.userId = user;
            u.feedJson = feedJson;
            u.interestsJson = chanceJson.toString();
            u.signalsJson = signals.toString();
            u.version = get(version);
            u.likesTotal = get(likesTotal);
            u.likesCounted = get(likesCounted);
            u.duplicates = get(duplicates);
            out.collect(u);
        }

            private static int get(ValueState<Integer> s) throws Exception {
                return s.value() == null ? 0 : s.value();
            }

            private String pick(Map<String, Double> chance) {
                double r = rnd.nextDouble(), acc = 0;
                String last = null;
                for (Map.Entry<String, Double> e : chance.entrySet()) {
                    acc += e.getValue();
                    last = e.getKey();
                    if (r <= acc)
                        return last;
                }
                return last;
            }
        }

        static class ParsePost implements FlatMapFunction<String, Post> {
            private transient ObjectMapper mapper;

            @Override
            public void flatMap(String json, Collector<Post> out) {
                try {
                    if (mapper == null)
                        mapper = new ObjectMapper();
                    JsonNode a = mapper.readTree(json).path("after");
                    if (a.isMissingNode() || a.isNull())
                        return;
                    Post p = new Post();
                    p.id = a.path("id").asText();
                    p.category = a.path("category").asText();
                    out.collect(p);
                } catch (Exception e) {
                    /* malformed: drop (real job: dead-letter topic) */ }
            }
        }

            /**
             * likes -> LIKE; views -> WATCH | SKIP (from the "action" column). ts = commit
             * time of the row.
             */
            static class ParseEvent implements FlatMapFunction<String, Event> {
                private final boolean view;
                private transient ObjectMapper mapper;

                ParseEvent(boolean view) {
                    this.view = view;
                }

        @Override

                public void flatMap(String json, Collector<Event> out) {
                    try {
                        if (mapper == null)
                            mapper = new ObjectMapper();
                        JsonNode root = mapper.readTree(json);
                        JsonNode a = root.path("after");
                        if (a.isMissingNode() || a.isNull())
                            return;
                    Event e = new Event();
                    e.userId = a.path("user_id").asText();
                    e.postId = a.path("post_id").asText();
                    e.type = view ? a.path("action").asText().toUpperCase() : "LIKE";
                    e.ts = root.path("source").path("ts_ms")
                            .asLong(root.path("ts_ms").asLong(System.currentTimeMillis()));
                    out.collect(e);
                }catch(

                Exception ex)
                {
                    /* drop */ }
            }
        }

        static KafkaSource<String> source(String bootstrap, String topic, String group) {
            return KafkaSource.<String>builder()
                    .setBootstrapServers(bootstrap).setTopics(topic).setGroupId(group)
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setValueOnlyDeserializer(new SimpleStringSchema())
                    .build();
        }

        static String env(String k, String d) {
            String v = System.getenv(k);
            return v == null ? d : v;
        }
}
