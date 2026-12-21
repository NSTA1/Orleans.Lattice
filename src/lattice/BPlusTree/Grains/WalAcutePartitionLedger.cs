namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The WAL partitions whose <b>own</b> acute saturation input crossed its
/// Saturated threshold since the last drain (epic #6907, item #6911): the
/// per-partition evidence estate load shedding attributes to the storage
/// account a partition is placed on. One instance per silo; the
/// <see cref="WalSaturationSampler"/> notes and the
/// <see cref="EstateLoadInputEvaluator"/> drains.
/// <para>
/// <b>Why not the published per-partition verdict.</b> The sampler's
/// per-partition verdict (#3348) deliberately lands every tree-wide acute
/// cause - dispatch timeouts, provider failures, flush latency - on every
/// partition of the tree, because that is what the writer's admission gate
/// needs. A tree whose partitions are spread across storage accounts would
/// then shed every account when one of them saturates. The ledger records
/// instead the partition whose own counter crossed the threshold, which names
/// one account.
/// </para>
/// <para>
/// <b>Acute causes only.</b> The sampler notes
/// <see cref="WalSaturationCause.DispatchTimeouts"/>,
/// <see cref="WalSaturationCause.ProviderFailures"/> and
/// <see cref="WalSaturationCause.FlushLatency"/>. Drain lag and pin latency are
/// retention problems that the WAL GC helps fix, and admission depth is
/// ordinary pipelining, so none of them is ever noted.
/// </para>
/// <para>
/// <b>Bounded and inert until enabled.</b> Nothing is noted until
/// <see cref="Enable"/> is called, so a silo with estate load shedding disabled
/// keeps nothing. While enabled, a partition is held once between drains with
/// the first cause noted, so the pending set is bounded by the partitions this
/// silo writes. Draining an empty ledger is one volatile read and allocates
/// nothing.
/// </para>
/// </summary>
internal sealed class WalAcutePartitionLedger
{
    private readonly object _lock = new();
    private readonly Dictionary<(string TreeId, int Partition), WalSaturationCause> _pending = new();
    private volatile bool _enabled;
    private volatile int _pendingCount;

    /// <summary>Whether partitions are being noted.</summary>
    internal bool IsEnabled => _enabled;

    /// <summary>Starts noting partitions. Called once a consumer will drain them.</summary>
    internal void Enable() => _enabled = true;

    /// <summary>
    /// Notes that partition <paramref name="partition"/> of
    /// <paramref name="treeId"/> crossed the Saturated threshold of
    /// <paramref name="cause"/> on its own. A no-op until <see cref="Enable"/>;
    /// a partition already pending keeps its first cause.
    /// </summary>
    /// <param name="treeId">The physical tree id.</param>
    /// <param name="partition">The WAL partition index.</param>
    /// <param name="cause">The acute input that crossed.</param>
    internal void Note(string treeId, int partition, WalSaturationCause cause)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (!_enabled)
        {
            return;
        }

        lock (_lock)
        {
            if (_pending.TryAdd((treeId, partition), cause))
            {
                _pendingCount = _pending.Count;
            }
        }
    }

    /// <summary>
    /// Moves every pending partition into <paramref name="into"/> and clears
    /// the ledger.
    /// </summary>
    /// <param name="into">The caller's reusable list; appended to, never cleared.</param>
    /// <returns>How many partitions were appended.</returns>
    internal int Drain(List<(string TreeId, int Partition, WalSaturationCause Cause)> into)
    {
        ArgumentNullException.ThrowIfNull(into);
        if (_pendingCount == 0)
        {
            return 0;
        }

        lock (_lock)
        {
            var drained = _pending.Count;
            foreach (var (key, cause) in _pending)
            {
                into.Add((key.TreeId, key.Partition, cause));
            }

            _pending.Clear();
            _pendingCount = 0;
            return drained;
        }
    }
}
