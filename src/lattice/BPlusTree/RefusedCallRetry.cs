namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The pauses of one call that shards keep refusing with <see cref="StaleShardRoutingException"/>
/// or <see cref="StaleTreeRoutingException"/>.
/// <para>
/// A shard near the end of a merge or a split refuses the slots it gives away before the shard map
/// names their new owner. Reading the map again does not help until then, and every attempt sends
/// the batch's other keys to their healthy shards again, which log them each time (issue #7018).
/// So a write refused twice on the same map waits, from <see cref="InitialPause"/> doubling to
/// <see cref="MaxPause"/>: about 70 attempts fit into the router's budget of a minute, and the wait
/// never outlasts the refusal by more than about the time already waited. A write refused on a map
/// it has not been refused on before is retried at once, so a map that has changed costs no pause.
/// </para>
/// <para>
/// A resize does the same with a whole copy of the tree: it closes the old copy before the alias
/// names the new one, and if its silo stops in between, the copy stays closed until the resize is
/// resumed. A write refused again by the copy it was refused by before therefore waits as well. Both
/// refusals share one count, so a write that meets one after the other goes on with the longer pause.
/// </para>
/// <para>
/// The start of a scan and the reading of the old values for an atomic batch use it too. They log
/// nothing, but thousands of calls a second keep a shard busy that the migration has yet to close.
/// Point reads have shorter pauses of their own (<see cref="StaleRoutingReadRetry"/>).
/// </para>
/// </summary>
internal struct RefusedCallRetry
{
    /// <summary>The first pause.</summary>
    internal static readonly TimeSpan InitialPause = TimeSpan.FromMilliseconds(10);

    /// <summary>The longest pause between two attempts.</summary>
    internal static readonly TimeSpan MaxPause = TimeSpan.FromSeconds(1);

    private bool _refusedBefore;
    private long? _refusedMapVersion;
    private string? _refusedTreeId;
    private int _pauses;

    /// <summary>
    /// The pause after a shard refused with <see cref="StaleShardRoutingException"/>, never past the
    /// end of the budget.
    /// </summary>
    /// <param name="physicalTreeId">The copy of the tree the refused attempt was sent to.</param>
    /// <param name="mapVersion">The version of the shard map the refused attempt was routed by.</param>
    /// <param name="isForwardRefusal">
    /// <see cref="StaleShardRoutingException.IsForwardRefusal"/>: a migration's target refused, which
    /// a new map does not end, so the first retry waits as well (issue #6981).
    /// </param>
    /// <param name="budgetLeft">What is left of the router's retry budget.</param>
    public TimeSpan NextPause(string? physicalTreeId, long? mapVersion, bool isForwardRefusal, TimeSpan budgetLeft)
    {
        var sameMap = IsSameTree(physicalTreeId) && _refusedMapVersion == mapVersion;
        _refusedMapVersion = mapVersion;
        return sameMap || isForwardRefusal ? Pause(budgetLeft) : TimeSpan.Zero;
    }

    /// <summary>
    /// The pause after a shard refused with <see cref="StaleTreeRoutingException"/>, never past the end
    /// of the budget. The shard refuses for its whole copy, so the map does not matter.
    /// </summary>
    /// <param name="physicalTreeId">The copy of the tree the refused attempt was sent to.</param>
    /// <param name="budgetLeft">What is left of the router's retry budget.</param>
    public TimeSpan NextPause(string? physicalTreeId, TimeSpan budgetLeft) =>
        IsSameTree(physicalTreeId) ? Pause(budgetLeft) : TimeSpan.Zero;

    private bool IsSameTree(string? physicalTreeId)
    {
        var same = _refusedBefore && string.Equals(_refusedTreeId, physicalTreeId, StringComparison.Ordinal);
        _refusedBefore = true;
        _refusedTreeId = physicalTreeId;
        return same;
    }

    private TimeSpan Pause(TimeSpan budgetLeft)
    {
        var pause = TimeSpan.FromTicks(Math.Min(MaxPause.Ticks, InitialPause.Ticks << Math.Min(_pauses, 16)));
        if (_pauses < 16) _pauses++;
        return pause < budgetLeft ? pause : budgetLeft > TimeSpan.Zero ? budgetLeft : TimeSpan.Zero;
    }
}
