using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-activation deferral of a storage-usage aggregator's WAL partition scans
/// under estate load shedding (epic #6907, item #6915). Held by
/// <see cref="LatticeWalUsageGrain"/> and, for the background deep poll,
/// <see cref="LatticeStorageUsageGrain"/>.
/// <para>
/// The gate is asked once per distinct storage target behind the tree's WAL
/// partitions: the scan of each target is one item of work, so a shedding
/// account defers only its own partitions and a clean account is scanned as
/// usual. A deferred partition is not scanned at all; the aggregator carries its
/// last measured figure instead (see <see cref="WalPartitionUsageCarry"/>), and
/// the report says how old that figure is.
/// </para>
/// <para>
/// One deferral stamp is kept per target, in activation memory only. A stamp is
/// cleared when its target's scan is admitted, and dropped as soon as the tree
/// no longer scans that target (a WAL move, say), so a stale stamp never jumps a
/// later episode's trickle queue.
/// </para>
/// </summary>
internal sealed class WalUsageScanDeferral
{
    private readonly Dictionary<StorageTargetKey, DateTimeOffset> _stamps = new();

    // Reused across polls; an aggregator asks from one turn at a time.
    private readonly Dictionary<StorageTargetKey, bool> _decided = new();
    private readonly List<StorageTargetKey> _stale = [];

    /// <summary>The number of targets whose scan is currently deferred. Test seam.</summary>
    internal int DeferredTargetCount => _stamps.Count;

    /// <summary>
    /// Asks the gate whether each storage target behind the tree's WAL
    /// partitions may be scanned now.
    /// </summary>
    /// <param name="shedding">The activation's access to the gate.</param>
    /// <param name="physicalTreeId">The physical tree whose WAL is measured.</param>
    /// <param name="pin">The tree's WAL placement pin, or <see langword="null"/> when it could not be read.</param>
    /// <param name="partitions">The tree's WAL partition count.</param>
    /// <param name="admitted">Receives every admission; the caller disposes them once the scans complete.</param>
    /// <returns>
    /// Per partition, whether its scan is deferred; <see langword="null"/> when
    /// no partition is.
    /// </returns>
    internal bool[]? Admit(
        EstateMaintenanceShedding shedding,
        string physicalTreeId,
        WalPlacementPin? pin,
        int partitions,
        List<EstateAdmission> admitted)
    {
        if (partitions <= 0 || !shedding.TryGetActive(out _, out var resolver))
        {
            _stamps.Clear();
            return null;
        }

        bool[]? deferred = null;
        var decided = _decided;
        decided.Clear();
        for (var partition = 0; partition < partitions; partition++)
        {
            var target = ResolveTarget(resolver, physicalTreeId, pin, partition);
            if (target.IsEmpty)
                continue;

            if (!decided.TryGetValue(target, out var isDeferred))
            {
                DateTimeOffset? since = _stamps.TryGetValue(target, out var stamp) ? stamp : null;
                var admission = shedding.Admit(EstateWorkKind.StorageUsagePoll, target, since);
                isDeferred = !admission.MayRun;
                if (isDeferred)
                {
                    _stamps[target] = admission.DeferredSince.GetValueOrDefault();
                }
                else
                {
                    _stamps.Remove(target);
                    admitted.Add(admission);
                }

                decided[target] = isDeferred;
            }

            if (isDeferred)
                (deferred ??= new bool[partitions])[partition] = true;
        }

        if (_stamps.Count > 0)
        {
            foreach (var key in _stamps.Keys)
            {
                if (!decided.ContainsKey(key))
                    _stale.Add(key);
            }

            foreach (var key in _stale)
                _stamps.Remove(key);

            _stale.Clear();
        }

        decided.Clear();
        return deferred;
    }

    /// <summary>
    /// Disposes every admission in <paramref name="admitted"/>, returning any
    /// trickle token an overdue one holds, and clears the list.
    /// </summary>
    /// <param name="admitted">The admissions from <see cref="Admit"/>.</param>
    internal static void Release(List<EstateAdmission> admitted)
    {
        foreach (var admission in admitted)
            admission.Dispose();

        admitted.Clear();
    }

    private static StorageTargetKey ResolveTarget(
        StorageTargetResolver resolver, string physicalTreeId, WalPlacementPin? pin, int partition)
    {
        try
        {
            if (pin is not null)
                return resolver.ResolveWalPartition(physicalTreeId, pin, partition);

            return resolver.TryResolveObservedWalPartition(physicalTreeId, partition, out var observed)
                ? observed
                : default;
        }
        catch (Exception)
        {
            // An unresolvable target is scanned as before rather than deferred.
            return default;
        }
    }
}
