namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The pause before a write is routed again whose prepare a migration target refused
/// (<see cref="StaleShardRoutingException.IsForwardRefusal"/>, #6981). The refusal lasts until the
/// migration ends or is given up, and every attempt logs a prepare on the source, so the pause
/// grows to a second: about 70 attempts fit into the router's budget of a minute.
/// </summary>
internal static class ForwardRefusalRetry
{
    /// <summary>The pause before the first retry.</summary>
    internal static readonly TimeSpan InitialPause = TimeSpan.FromMilliseconds(10);

    /// <summary>The longest pause between two retries.</summary>
    internal static readonly TimeSpan MaxPause = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The pause before retry number <paramref name="retry"/>, counted from zero: doubling from
    /// <see cref="InitialPause"/> to <see cref="MaxPause"/>, and never past the end of the budget.
    /// </summary>
    /// <param name="retry">The number of retries this write has made for the refusal already.</param>
    /// <param name="budgetLeft">What is left of the router's retry budget.</param>
    public static TimeSpan Pause(int retry, TimeSpan budgetLeft)
    {
        var pause = TimeSpan.FromTicks(Math.Min(MaxPause.Ticks, InitialPause.Ticks << Math.Min(retry, 16)));
        return pause < budgetLeft ? pause : budgetLeft > TimeSpan.Zero ? budgetLeft : TimeSpan.Zero;
    }
}
