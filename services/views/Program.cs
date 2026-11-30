using Dapper;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton(NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Db")!));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));
var app = builder.Build();
app.UseCors();

// VIEWS service: owns public.views. A "watch" = watched to the end, a "skip" = scrolled past.
// Every call is stored as is, duplicates included: Flink filters them. User id comes from the token.
app.MapPost("/views", async (ViewRequest req, HttpRequest http, NpgsqlDataSource db) =>
{
    var userId = UserToken.From(http);
    if (userId is null) return Results.Unauthorized();
    var action = req.Action?.ToLowerInvariant();
    if (action is not ("watch" or "skip")) return Results.BadRequest(new { error = "action must be 'watch' or 'skip'" });
    await using var conn = await db.OpenConnectionAsync();
    await conn.ExecuteAsync("INSERT INTO public.views (user_id, post_id, action) VALUES (@userId, @PostId, @action)",
        new { userId, req.PostId, action });
    return Results.Accepted();
});

app.Run();

record ViewRequest(Guid PostId, string? Action);

