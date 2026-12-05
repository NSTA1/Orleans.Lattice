namespace Orleans.Lattice.Explorer.Core;

/// <summary>
/// Content-equality helpers for the <see cref="byte"/>-array payloads carried by
/// Explorer Core records, whose compiler-generated equality would otherwise
/// compare the arrays by reference.
/// </summary>
internal static class ByteArrayContent
{
    /// <summary>
    /// Returns <see langword="true"/> when both arrays are the same instance, or
    /// both are non-null with identical contents.
    /// </summary>
    public static bool Equal(byte[]? left, byte[]? right) =>
        ReferenceEquals(left, right)
        || (left is not null && right is not null && left.AsSpan().SequenceEqual(right));
}
