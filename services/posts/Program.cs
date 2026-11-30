using Dapper;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton(NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Db")!));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));
var app = builder.Build();
app.UseCors();

// POSTS service: owns public.posts (write + read of post data).

app.MapPost("/posts", async (NewPost req, NpgsqlDataSource db) =>
{
    await using var conn = await db.OpenConnectionAsync();
    var id = await conn.ExecuteScalarAsync<Guid>(
        "INSERT INTO public.posts (author, category, title) VALUES (@Author, @Category, @Title) RETURNING id", req);
    return Results.Created($"/posts/{id}", new { id });
});

app.MapGet("/posts/{id:guid}", async (Guid id, NpgsqlDataSource db) =>
{
    await using var conn = await db.OpenConnectionAsync();
    var p = await conn.QuerySingleOrDefaultAsync<PostDto>(
        "SELECT id, author, category, title FROM public.posts WHERE id = @id", new { id });
    return p is null ? Results.NotFound() : Results.Json(p);
});

// batch lookup by IDs (used by the GraphQL gateway); keeps the order of the request
app.MapPost("/posts/batch", async (BatchRequest req, NpgsqlDataSource db) =>
{
    await using var conn = await db.OpenConnectionAsync();
    var rows = (await conn.QueryAsync<PostDto>(
        "SELECT id, author, category, title FROM public.posts WHERE id = ANY(@ids)", new { ids = req.Ids })).ToDictionary(p => p.Id);
    return req.Ids.Where(rows.ContainsKey).Select(i => rows[i]);
});

// helper for scripts: posts of a category
app.MapGet("/posts", async (string? category, int? limit, NpgsqlDataSource db) =>
{
    await using var conn = await db.OpenConnectionAsync();
    return await conn.QueryAsync<PostDto>(
        "SELECT id, author, category, title FROM public.posts WHERE (@category IS NULL OR category = @category) ORDER BY id LIMIT @lim",
        new { category, lim = Math.Clamp(limit ?? 20, 1, 500) });
});

// stable per-seed shuffle of the whole catalog, endless: wraps around. Used by the feed service for the cold start.
app.MapGet("/posts/ids", async (string seed, int? offset, int? limit, NpgsqlDataSource db) =>
{
    await using var conn = await db.OpenConnectionAsync();
    var total = await conn.ExecuteScalarAsync<int>("SELECT count(*) FROM public.posts");
    var lim = Math.Clamp(limit ?? 20, 1, 100);
    if (total == 0) return Array.Empty<Guid>();
    const string sql = "SELECT id FROM public.posts ORDER BY md5(id::text || @seed), id OFFSET @off LIMIT @lim";
    var ids = (await conn.QueryAsync<Guid>(sql, new { seed, off = (offset ?? 0) % total, lim })).ToList();
    if (ids.Count < lim) ids.AddRange(await conn.QueryAsync<Guid>(sql, new { seed, off = 0, lim = lim - ids.Count }));
    return ids.ToArray();
});

app.Run();

class PostDto { public Guid Id { get; set; } public string Author { get; set; } = ""; public string Category { get; set; } = ""; public string Title { get; set; } = ""; }
record NewPost(string Author, string Category, string Title);
record BatchRequest(Guid[] Ids);

