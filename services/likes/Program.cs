using Dapper;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton(NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Db")!));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));
var app = builder.Build();
app.UseCors();

// LIKES service: owns public.likes. Duplicates are NOT rejected here: Flink filters them. The user id comes from the Authorization token, never from the body.

app.MapPost("/likes", async (LikeRequest req, HttpRequest http, NpgsqlDataSource db) =>
{
    var userId = UserToken.From(http);
    if (userId is null) return Results.Unauthorized();
    await using var conn = await db.OpenConnectionAsync();
    await conn.ExecuteAsync(
        "INSERT INTO public.likes (user_id, post_id) VALUES (@userId, @PostId)",
        new { userId, req.PostId });
    return Results.Accepted();
});

// like counters + "did I like it" for a batch of posts (used by the GraphQL gateway)
app.MapPost("/likes/stats", async (StatsRequest req, HttpRequest http, NpgsqlDataSource db) =>
{
    var userId = UserToken.From(http);
    if (userId is null) return Results.Unauthorized();
    await using var conn = await db.OpenConnectionAsync();
    var rows = await conn.QueryAsync<StatDto>(
        "SELECT post_id AS PostId, count(DISTINCT user_id)::int AS LikeCount, bool_or(user_id = @userId) AS LikedByMe " +
        "FROM public.likes WHERE post_id = ANY(@ids) GROUP BY post_id", new { userId, ids = req.Ids });
    return Results.Json(rows);
});

app.Run();

class StatDto { public Guid PostId { get; set; } public int LikeCount { get; set; } public bool LikedByMe { get; set; } }
record LikeRequest(Guid PostId);
record StatsRequest(Guid[] Ids);

