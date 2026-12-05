namespace Orleans.Lattice.Api.Mcp;

/// <summary>
/// Content-based equality and hashing for the <see cref="byte"/>-array members of
/// the MCP tool results. Compiler-generated record equality compares arrays and
/// lists by reference, so every result that carries value bytes overrides
/// <c>Equals</c> / <c>GetHashCode</c> through these helpers instead.
/// </summary>
internal static class ByteArrayContent
{
    /// <summary>Compares two byte arrays by content; two <see langword="null"/> arrays are equal.</summary>
    public static bool Equal(byte[]? left, byte[]? right) =>
        ReferenceEquals(left, right)
        || (left is not null && right is not null && left.AsSpan().SequenceEqual(right));

    /// <summary>Compares two byte-array lists element-by-element, each element by content.</summary>
    public static bool ListsEqual(IReadOnlyList<byte[]>? left, IReadOnlyList<byte[]>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        for (var i = 0; i < left.Count; i++)
        {
            if (!Equal(left[i], right[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Adds a byte-array list to <paramref name="hash"/>: its count, then each
    /// element's bytes (or <c>0</c> for a <see langword="null"/> element). A
    /// <see langword="null"/> list adds nothing.
    /// </summary>
    public static void AddList(ref HashCode hash, IReadOnlyList<byte[]>? values)
    {
        if (values is null)
        {
            return;
        }

        hash.Add(values.Count);
        for (var i = 0; i < values.Count; i++)
        {
            if (values[i] is { } bytes)
            {
                hash.AddBytes(bytes);
            }
            else
            {
                hash.Add(0);
            }
        }
    }
}
