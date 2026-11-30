// Shared by all services. "Authorization: Bearer <token>".
// The token is either a JWT (user id = "sub" claim) or a plain user id such as "alice".
// DEMO ONLY: the JWT signature is not validated. In production use the JwtBearer middleware.
using System.Text;
using System.Text.Json;

public static class UserToken
{
    public static string? From(HttpRequest r)
    {
        var h = r.Headers.Authorization.ToString();
        if (!h.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase)) return null;
        var token = h[7..].Trim();
        var parts = token.Split('.');
        if (parts.Length == 3)
        {
            try
            {
                var b64 = parts[1].Replace('-', '+').Replace('_', '/');
                b64 = b64.PadRight(b64.Length + (4 - b64.Length % 4) % 4, '=');
                using var doc = JsonDocument.Parse(Encoding.UTF8.GetString(Convert.FromBase64String(b64)));
                return doc.RootElement.GetProperty("sub").GetString();
            }
            catch { return null; }
        }
        return token.Length is > 0 and <= 64 ? token : null;
    }
}

