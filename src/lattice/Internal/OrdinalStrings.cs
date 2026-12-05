using System.Runtime.CompilerServices;

namespace Orleans.Lattice;

/// <summary>
/// Ordinal string helpers shared by the key-range and membership code paths.
/// Every comparison here is <see cref="StringComparison.Ordinal"/>, the ordering
/// the tree's keyspace is defined in.
/// </summary>
internal static class OrdinalStrings
{
    /// <summary>
    /// Ordinal maximum of two optional range bounds, treating
    /// <see langword="null"/> as "unbounded on this side": a
    /// <see langword="null"/> operand yields the other operand. Used to fold a
    /// scan's inclusive-start and exclusive-after bounds into the single lower
    /// bound a bounded read seeks to. Using an exclusive bound as an inclusive one
    /// is deliberately conservative: it can only widen the range by the boundary
    /// row, which the caller's own filter then skips.
    /// </summary>
    /// <param name="left">The first bound; may be <see langword="null"/>.</param>
    /// <param name="right">The second bound; may be <see langword="null"/>.</param>
    internal static string? MaxBound(string? left, string? right)
        => left is null ? right
            : right is null ? left
            : string.CompareOrdinal(left, right) >= 0 ? left : right;

    /// <summary>
    /// Ordinal minimum of two optional range bounds, treating
    /// <see langword="null"/> as "unbounded on this side": a
    /// <see langword="null"/> operand yields the other operand. Used to fold a
    /// scan's exclusive-end, exclusive-before and split-key bounds into the single
    /// upper bound a bounded read stops at.
    /// </summary>
    /// <param name="left">The first bound; may be <see langword="null"/>.</param>
    /// <param name="right">The second bound; may be <see langword="null"/>.</param>
    internal static string? MinBound(string? left, string? right)
        => left is null ? right
            : right is null ? left
            : string.CompareOrdinal(left, right) <= 0 ? left : right;

    /// <summary>
    /// Clips a half-open window to a half-open range, returning whether the
    /// intersection is non-empty. Null lower bounds denote negative infinity;
    /// null upper bounds denote positive infinity. The returned bounds may only
    /// be enumerated when this method returns <see langword="true"/>.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryIntersectBounds(
        string? windowStart, string? windowEnd,
        string? rangeStart, string? rangeEnd,
        out string? start, out string? end)
    {
        start = MaxBound(windowStart, rangeStart);
        end = MinBound(windowEnd, rangeEnd);
        return !(start is not null && end is not null && string.CompareOrdinal(start, end) >= 0);
    }

    /// <summary>
    /// Returns at most <paramref name="maxLength"/> UTF-16 code units of
    /// <paramref name="text"/>, never splitting a surrogate pair: when the cut would
    /// keep a pair's high surrogate without its low one, the high surrogate is dropped
    /// too, so the result is always as well-formed as the input.
    /// </summary>
    /// <param name="text">The text to bound.</param>
    /// <param name="maxLength">The most code units to keep; must not be negative.</param>
    internal static string TruncateUtf16(string text, int maxLength)
    {
        ArgumentNullException.ThrowIfNull(text);
        ArgumentOutOfRangeException.ThrowIfNegative(maxLength);
        if (text.Length <= maxLength)
        {
            return text;
        }

        var length = maxLength > 0 && char.IsHighSurrogate(text[maxLength - 1]) ? maxLength - 1 : maxLength;
        return text[..length];
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="values"/> holds an
    /// element ordinally equal to <paramref name="value"/>. An indexed walk, so a
    /// short list is probed without allocating an enumerator.
    /// </summary>
    /// <param name="values">The list to search.</param>
    /// <param name="value">The value to look for.</param>
    internal static bool Contains(IReadOnlyList<string> values, string value)
    {
        for (var i = 0; i < values.Count; i++)
        {
            if (string.Equals(values[i], value, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
