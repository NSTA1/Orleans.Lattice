namespace Orleans.Lattice;

/// <summary>
/// Overflow-safe tick arithmetic for deadlines and expiries built from
/// operator-configurable intervals, so an extreme configured interval saturates
/// to the far end of the range instead of wrapping to a past instant.
/// </summary>
internal static class TickArithmetic
{
    /// <summary>
    /// <c>a + b</c>, clamped to <see cref="long.MaxValue"/> /
    /// <see cref="long.MinValue"/> instead of wrapping.
    /// </summary>
    /// <param name="a">The first addend, in ticks.</param>
    /// <param name="b">The second addend, in ticks.</param>
    internal static long SaturatingAdd(long a, long b)
    {
        var sum = unchecked(a + b);
        // Overflow iff the operands share a sign that the result does not.
        if (((a ^ sum) & (b ^ sum)) < 0)
        {
            return b < 0 ? long.MinValue : long.MaxValue;
        }
        return sum;
    }

    /// <summary>
    /// <c>instant + delta</c>, clamped to <see cref="DateTime.MaxValue"/> /
    /// <see cref="DateTime.MinValue"/> instead of throwing, preserving the
    /// instant's <see cref="DateTime.Kind"/>.
    /// </summary>
    /// <param name="instant">The starting instant.</param>
    /// <param name="delta">The interval to add; may be negative.</param>
    internal static DateTime SaturatingAdd(DateTime instant, TimeSpan delta)
    {
        if (delta >= TimeSpan.Zero)
        {
            return delta > DateTime.MaxValue - instant
                ? DateTime.SpecifyKind(DateTime.MaxValue, instant.Kind)
                : instant + delta;
        }

        return delta < DateTime.MinValue - instant
            ? DateTime.SpecifyKind(DateTime.MinValue, instant.Kind)
            : instant + delta;
    }
}
