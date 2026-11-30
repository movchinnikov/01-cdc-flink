using System.Text.Json.Nodes;
using Dapper;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton(NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Db")!));
builder.Services.AddHttpClient("posts", c => c.BaseAddress = new Uri(builder.Configuration["PostsUrl"]!));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));
var app = builder.Build();
app.UseCors();

// FEED service: returns post IDs ONLY, page by page, endlessly.
//   GET /feed?cursor=<opaque>&limit=20     ->  { items: [postId...], nextCursor, version, source, interests }
// The ordered buffer was prepared by Flink (read.user_feed). A cursor is "<version>:<offset>".
// - offset keeps growing and wraps around the buffer, so the feed never ends
// - if the user liked something meanwhile (version changed), the feed restarts from the top with reset=true
app.MapGet("/feed", async (string? cursor, int? limit, HttpRequest http, NpgsqlDataSource db, IHttpClientFactory hf) =>
{
    var userId = UserToken.From(http);
    if (userId is null) return Results.Unauthorized();
    var lim = Math.Clamp(limit ?? 20, 1, 100);

    await using var conn = await db.OpenConnectionAsync();
    var row = await conn.QuerySingleOrDefaultAsync(
        "SELECT feed::text AS feed, interests::text AS interests, signals::text AS signals, version, " +
        "likes_total AS likes, likes_counted AS counted, duplicates " +
        "FROM read.user_feed WHERE user_id = @userId", new { userId });
    var version = row is null ? 0 : (int)row.version;

    var (cv, offset) = Parse(cursor);
    var reset = cursor is not null && cv != version;
    if (cv != version) offset = 0;

    Guid[] items;
    string source;
    JsonNode? interests, signals;
    int likes = 0, counted = 0, duplicates = 0;
    if (row is not null)
    {
        source = "flink";
        var ids = JsonNode.Parse((string)row.feed)!.AsArray();
        interests = JsonNode.Parse((string)row.interests);
        signals = JsonNode.Parse((string)row.signals);
        (likes, counted, duplicates) = ((int)row.likes, (int)row.counted, (int)row.duplicates);
        items = Enumerable.Range(offset, lim).Select(i => Guid.Parse((string)ids[i % ids.Count]!)).ToArray();
    }
    else
    {
        // COLD START: no likes yet -> stable random order of the whole catalog, fetched from the posts service
        source = "random";
        interests = new JsonObject();
        signals = new JsonObject();
        items = (await hf.CreateClient("posts").GetFromJsonAsync<Guid[]>($"/posts/ids?seed={Uri.EscapeDataString(userId)}&offset={offset}&limit={lim}"))!;
    }

    return Results.Json(new { userId, source, version, reset, likes, likesCounted = counted, duplicates, interests, signals, items, nextCursor = $"{version}:{offset + lim}" });
});

app.Run();

static (int version, int offset) Parse(string? cursor)
{
    var p = cursor?.Split(':');
    return p is { Length: 2 } && int.TryParse(p[0], out var v) && int.TryParse(p[1], out var o) && o >= 0 ? (v, o) : (0, 0);
}

