namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Gathers the original prepare stamps an atomic-write saga's prepared batch reports
/// on its way back through the routing tier and the shard roots (issue #6900), and
/// gives up - for good - on anything that would make them disagree with what the
/// saga's read-back would find.
/// </summary>
/// <remarks>
/// <para>
/// The read-back reads every bucket of the saga and keeps, per key, the higher of
/// two stamps and a marked answer over an unmarked one
/// (<see cref="ShardRootGrain.MergeOriginalStamp"/>). A report agrees with it only
/// when each key was prepared once, by one dispatch, on the leaf that answers for
/// it. So a second dispatch of the batch, a retried shard or leaf call (which may
/// follow an attempt that applied some keys), a leaf that bucketed only part of its
/// slice, and a hop on a silo that predates the report each make the collection
/// incomplete, and the saga reads the stamps back as before.
/// </para>
/// <para>
/// Not thread-safe, and need not be: it lives for one grain call and is touched only
/// from that activation's turns, whose continuations the grain scheduler runs one at
/// a time.
/// </para>
/// </remarks>
internal sealed class PreparedStampCollector
{
    private Dictionary<string, HybridLogicalClock?>? _stamps;
    private bool _stampsShared;
    private int _dispatches;

    /// <summary>Whether every answer so far reported every key it was sent.</summary>
    public bool IsComplete { get; private set; } = true;

    /// <summary>The physical tree the batch was dispatched to.</summary>
    public string? PhysicalTreeId { get; private set; }

    /// <summary>
    /// Records a dispatch of the batch to <paramref name="physicalTreeId"/>. A second
    /// one - a stale-routing re-route of the whole batch - makes the collection
    /// incomplete.
    /// </summary>
    public void BeginDispatch(string physicalTreeId)
    {
        if (++_dispatches > 1 || (PhysicalTreeId is not null && !string.Equals(PhysicalTreeId, physicalTreeId, StringComparison.Ordinal)))
        {
            MarkIncomplete();
        }

        PhysicalTreeId = physicalTreeId;
    }

    /// <summary>Gives the collection up; the saga reads the stamps back.</summary>
    public void MarkIncomplete()
    {
        IsComplete = false;
        _stamps = null;
    }

    /// <summary>
    /// Adds one shard's or leaf's answer: <see langword="null"/> when it could not
    /// report every key it was sent, which makes the collection incomplete.
    /// </summary>
    public void Add(Dictionary<string, HybridLogicalClock?>? stamps)
    {
        if (!IsComplete)
            return;

        if (stamps is null)
        {
            MarkIncomplete();
            return;
        }

        if (_stamps is null)
        {
            // The common shape - one leaf, or one shard - keeps the answer as it is.
            _stamps = stamps;
            _stampsShared = true;
            return;
        }

        if (_stampsShared)
        {
            _stamps = new Dictionary<string, HybridLogicalClock?>(_stamps, StringComparer.Ordinal);
            _stampsShared = false;
        }

        foreach (var (key, stamp) in stamps)
        {
            _stamps[key] = _stamps.TryGetValue(key, out var existing)
                ? ShardRootGrain.MergeOriginalStamp(existing, stamp)
                : stamp;
        }
    }

    /// <summary>
    /// The stamps of every key the answers covered, or <see langword="null"/> when
    /// the collection is incomplete.
    /// </summary>
    public Dictionary<string, HybridLogicalClock?>? Stamps =>
        IsComplete ? _stamps ?? new Dictionary<string, HybridLogicalClock?>(StringComparer.Ordinal) : null;

    /// <summary>
    /// The routing tier's report, or <see langword="null"/> when the collection is
    /// incomplete or the batch was never dispatched.
    /// </summary>
    public PreparedDispatchReport? ToReport() =>
        Stamps is { } stamps && PhysicalTreeId is { } physicalTreeId
            ? new PreparedDispatchReport { PhysicalTreeId = physicalTreeId, Stamps = stamps }
            : null;
}
