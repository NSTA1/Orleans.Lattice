namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The pauses of one write that shards keep refusing with <see cref="StaleShardRoutingException"/>.
/// <para>
/// A shard near the end of a merge or a split refuses the slots it gives away before the shard map
/// names their new owner. Reading the map again does not help until then, and every attempt sends
/// the batch's other keys to their healthy shards again, which log them each time (issue #7018).
/// So a write refused twice on the same map waits, from <see cref="InitialPause"/> doubling to
/// <see cref="MaxPause"/>: about 70 attempts fit into the router's budget of a minute, and the wait
/// never outlasts the refusal by more than about the time already waited. A write refused on a map
/// it has not been refused on before is retried at once, so a map that has changed costs no pause.
/// </para>
/// </summary>
internal struct RefusedWriteRetry
{
    /// <summary>The first pause.</summary>
    internal static readonly TimeSpan InitialPause = TimeSpan.FromMilliseconds(10);

    /// <summary>The longest pause between two attempts.</summary>
    internal static readonly TimeSpan MaxPause = TimeSpan.FromSeconds(1);

    private bool _refusedBefore;
    private long? _refusedMapVersion;
    private int _pauses;

    /// <summary>The pause before the next attempt, never past the end of the budget.</summary>
    /// <param name="mapVersion">The version of the shard map the refused attempt was routed by.</param>
    /// <param name="isForwardRefusal">
    /// <see cref="StaleShardRoutingException.IsForwardRefusal"/>: a migration's target refused, which
    /// a new map does not end, so the first retry waits as well (issue #6981).
    /// </param>
    /// <param name="budgetLeft">What is left of the router's retry budget.</param>
    public TimeSpan NextPause(long? mapVersion, bool isForwardRefusal, TimeSpan budgetLeft)
    {
        var sameMap = _refusedBefore && _refusedMapVersion == mapVersion;
        _refusedBefore = true;
        _refusedMapVersion = mapVersion;
        if (!sameMap && !isForwardRefusal) return TimeSpan.Zero;

        var pause = TimeSpan.FromTicks(Math.Min(MaxPause.Ticks, InitialPause.Ticks << Math.Min(_pauses, 16)));
        if (_pauses < 16) _pauses++;
        return pause < budgetLeft ? pause : budgetLeft > TimeSpan.Zero ? budgetLeft : TimeSpan.Zero;
    }
}
