namespace Orleans.Lattice.Api.Mcp;

/// <summary>
/// Normalisation helpers for optional MCP tool arguments. MCP clients commonly
/// send an empty string for an omitted optional parameter, whereas the API
/// facades treat only <see langword="null"/> as "not supplied".
/// </summary>
internal static class McpToolArguments
{
    /// <summary>
    /// Returns <see langword="null"/> when <paramref name="value"/> is
    /// <see langword="null"/> or empty; otherwise returns it unchanged.
    /// </summary>
    public static string? NullIfEmpty(string? value) => string.IsNullOrEmpty(value) ? null : value;
}
