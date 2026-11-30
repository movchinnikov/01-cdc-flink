using System.Net.Http.Headers;
using HotChocolate;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHttpContextAccessor();
builder.Services.AddHttpClient("feed", c => c.BaseAddress = new Uri(builder.Configuration["FeedUrl"]!));
builder.Services.AddHttpClient("posts", c => c.BaseAddress = new Uri(builder.Configuration["PostsUrl"]!));
builder.Services.AddHttpClient("views", c => c.BaseAddress = new Uri(builder.Configuration["ViewsUrl"]!));
builder.Services.AddHttpClient("likes", c => c.BaseAddress = new Uri(builder.Configuration["LikesUrl"]!));
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));
builder.Services.AddGraphQLServer().AddQueryType<Query>().AddMutationType<Mutation>();

var app = builder.Build();
app.UseCors();
app.UseDefaultFiles();
app.UseStaticFiles();   // wwwroot/index.html = demo UI
app.MapGraphQL();       // POST /graphql
app.Run();

// ---------------------------------------------------------------------------------------------
// GraphQL gateway: stitches the feed (post IDs only) with data from the posts and likes services.
public class Query
{
    public async Task<FeedPage> Feed(string? cursor, int? first,
        [Service] IHttpClientFactory f, [Service] IHttpContextAccessor acc, CancellationToken ct)
    {
        var auth = Auth(acc);

        // 1. feed service -> IDs only
        var url = $"/feed?limit={first ?? 20}" + (cursor is null ? "" : $"&cursor={Uri.EscapeDataString(cursor)}");
        var feed = await Send<FeedDto>(f, "feed", HttpMethod.Get, url, null, auth, ct);

        // 2. posts and likes services, in parallel, one batch call each
        var body = new { ids = feed.Items };
        var postsTask = Send<List<PostInfo>>(f, "posts", HttpMethod.Post, "/posts/batch", body, auth, ct);
        var statsTask = Send<List<StatDto>>(f, "likes", HttpMethod.Post, "/likes/stats", body, auth, ct);
        await Task.WhenAll(postsTask, statsTask);
        var posts = postsTask.Result.ToDictionary(p => p.Id);
        var stats = statsTask.Result.ToDictionary(s => s.PostId);

        // 3. glue it together
        var items = feed.Items.Where(posts.ContainsKey).Select(id =>
            new FeedItem(posts[id], stats.TryGetValue(id, out var s) ? s.LikeCount : 0, s?.LikedByMe ?? false)).ToList();
        var interests = feed.Interests.Select(kv => new Interest(kv.Key, kv.Value)).OrderByDescending(i => i.Percent).ToList();
        var signals = feed.Signals.Select(kv => new Signal(kv.Key, kv.Value.Watch, kv.Value.Skip)).OrderByDescending(x => x.Watched - x.Skipped).ToList();
        return new FeedPage(feed.NextCursor, feed.Source, feed.Version, feed.Reset, feed.Likes, feed.LikesCounted, feed.Duplicates, interests, signals, items);
    }

    internal static AuthenticationHeaderValue Auth(IHttpContextAccessor acc)
    {
        var h = acc.HttpContext?.Request.Headers.Authorization.ToString();
        if (string.IsNullOrWhiteSpace(h)) throw new GraphQLException("Unauthorized: send 'Authorization: Bearer <user>'");
        return AuthenticationHeaderValue.Parse(h);
    }

    internal static async Task<T> Send<T>(IHttpClientFactory f, string client, HttpMethod method, string url,
        object? body, AuthenticationHeaderValue auth, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(method, url) { Headers = { Authorization = auth } };
        if (body is not null) req.Content = JsonContent.Create(body);
        using var res = await f.CreateClient(client).SendAsync(req, ct);
        res.EnsureSuccessStatusCode();
        if (res.StatusCode == System.Net.HttpStatusCode.Accepted) return default!;
        return (await res.Content.ReadFromJsonAsync<T>(ct))!;
    }
}

public class Mutation
{
    /// <summary>action: "watch" (watched to the end) or "skip" (scrolled past)</summary>
    public async Task<bool> View(Guid postId, string action, [Service] IHttpClientFactory f, [Service] IHttpContextAccessor acc, CancellationToken ct)
    {
        await Query.Send<object?>(f, "views", HttpMethod.Post, "/views", new { postId, action }, Query.Auth(acc), ct);
        return true;
    }

    public async Task<bool> Like(Guid postId, [Service] IHttpClientFactory f, [Service] IHttpContextAccessor acc, CancellationToken ct)
    {
        await Query.Send<object?>(f, "likes", HttpMethod.Post, "/likes", new { postId }, Query.Auth(acc), ct);
        return true;
    }
}

public record FeedPage(string NextCursor, string Source, int Version, bool Reset, int Likes, int LikesCounted, int Duplicates,
    List<Interest> Interests, List<Signal> Signals, List<FeedItem> Items);
public record Signal(string Category, int Watched, int Skipped);
public record Interest(string Category, int Percent);
public record FeedItem(PostInfo Post, int LikeCount, bool LikedByMe);
public record PostInfo(Guid Id, string Author, string Category, string Title);

record SignalDto(int Watch, int Skip);
record FeedDto(List<Guid> Items, string NextCursor, string Source, int Version, bool Reset, int Likes, int LikesCounted, int Duplicates,
    Dictionary<string, int> Interests, Dictionary<string, SignalDto> Signals);
record StatDto(Guid PostId, int LikeCount, bool LikedByMe);
