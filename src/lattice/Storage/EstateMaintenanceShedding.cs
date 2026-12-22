using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice;

/// <summary>
/// One grain activation's access to estate load shedding for the periodic
/// maintenance it hosts (epic #6907, item #6915): storage-usage polls, tombstone
/// compaction ticks and empty-leaf reclaim, shard-healing folds and hot-shard
/// splits. It resolves <see cref="IEstateLoadGate"/> and
/// <see cref="StorageTargetResolver"/> from the activation's services on first
/// use and asks the gate on the consumer's behalf.
/// </summary>
/// <remarks>
/// <para>
/// <b>The consumer keeps the stamp.</b> This type holds no deferral stamp: each
/// consumer keeps one <see cref="DateTimeOffset"/>? per pending item of work,
/// passes it in, stores <see cref="EstateAdmission.DeferredSince"/> when the
/// admission defers, and clears it when the work runs or is no longer owed. A
/// stamp lives in activation memory only and is never persisted, so a
/// deactivation merely restarts the overdue clock.
/// </para>
/// <para>
/// <b>Fails open.</b> With no gate, a disabled gate, no resolver, or a fault
/// while asking, every admission is <see cref="EstateAdmissionDecision.Admit"/>
/// and the maintenance runs exactly as it did before shedding existed. The gate
/// records the deferred-work metrics, so a consumer records none.
/// </para>
/// </remarks>
/// <param name="context">The activation whose services hold the gate and the resolver.</param>
internal sealed class EstateMaintenanceShedding(IGrainContext context)
{
    private IEstateLoadGate? _gate;
    private StorageTargetResolver? _targets;
    private bool _resolved;

    // Reused across admissions of tree work; filled and read within one turn.
    private StorageTargetKey[] _treeTargets = [];

    /// <summary>
    /// Returns the gate and the target resolver when shedding can defer work on
    /// this silo: both are registered and the gate is enabled.
    /// </summary>
    /// <param name="gate">The gate, when the method returns <see langword="true"/>.</param>
    /// <param name="targets">The target resolver, when the method returns <see langword="true"/>.</param>
    internal bool TryGetActive(out IEstateLoadGate gate, out StorageTargetResolver targets)
    {
        if (!_resolved)
        {
            var services = context.ActivationServices;
            _gate = services?.GetService<IEstateLoadGate>();
            _targets = services?.GetService<StorageTargetResolver>();
            _resolved = true;
        }

        if (_gate is { IsEnabled: true } enabled && _targets is { } resolver)
        {
            gate = enabled;
            targets = resolver;
            return true;
        }

        gate = null!;
        targets = null!;
        return false;
    }

    /// <summary>
    /// Decides whether one item of <paramref name="kind"/> work touching
    /// <paramref name="target"/> may run now.
    /// </summary>
    /// <param name="kind">The kind of work.</param>
    /// <param name="target">The storage target the work touches; an empty key never defers.</param>
    /// <param name="deferredSince">The item's deferral stamp, or <see langword="null"/> when it has not been deferred.</param>
    /// <returns>The admission; dispose it once admitted work completes.</returns>
    internal EstateAdmission Admit(EstateWorkKind kind, StorageTargetKey target, DateTimeOffset? deferredSince)
        => TryGetActive(out var gate, out _)
            ? Ask(gate, kind, new ReadOnlySpan<StorageTargetKey>(in target), deferredSince)
            : EstateAdmission.Admit(deferredSince);

    /// <summary>
    /// Decides whether one item of <paramref name="kind"/> work that touches only
    /// the Lattice grain-state target (<see cref="StorageTargetResolver.GrainStateTarget"/>)
    /// may run now.
    /// </summary>
    /// <param name="kind">The kind of work.</param>
    /// <param name="deferredSince">The item's deferral stamp, or <see langword="null"/> when it has not been deferred.</param>
    /// <returns>The admission; dispose it once admitted work completes.</returns>
    internal EstateAdmission AdmitGrainStateWork(EstateWorkKind kind, DateTimeOffset? deferredSince)
    {
        if (!TryGetActive(out var gate, out var resolver))
            return EstateAdmission.Admit(deferredSince);

        StorageTargetKey target;
        try
        {
            target = resolver.GrainStateTarget;
        }
        catch (Exception)
        {
            return EstateAdmission.Admit(deferredSince);
        }

        return Ask(gate, kind, new ReadOnlySpan<StorageTargetKey>(in target), deferredSince);
    }

    /// <summary>
    /// Decides whether one item of <paramref name="kind"/> maintenance on
    /// <paramref name="physicalTreeId"/> may run now. Tree maintenance rewrites
    /// grain state and emits WAL records, so it touches the Lattice grain-state
    /// target and the target of every WAL partition of the tree whose placement
    /// this silo has observed; it runs only if all of them admit it.
    /// </summary>
    /// <param name="kind">The kind of work.</param>
    /// <param name="physicalTreeId">The physical tree the maintenance works on.</param>
    /// <param name="options">Resolves the tree's WAL partition count.</param>
    /// <param name="deferredSince">The item's deferral stamp, or <see langword="null"/> when it has not been deferred.</param>
    /// <returns>The admission; dispose it once admitted work completes.</returns>
    internal async ValueTask<EstateAdmission> AdmitTreeWorkAsync(
        EstateWorkKind kind, string physicalTreeId, LatticeOptionsResolver options, DateTimeOffset? deferredSince)
    {
        if (!TryGetActive(out var gate, out var resolver))
            return EstateAdmission.Admit(deferredSince);

        int partitions;
        try
        {
            partitions = await options.GetWalPartitionsAsync(physicalTreeId);
        }
        catch (Exception)
        {
            // Without a partition count only the grain-state target is known;
            // the maintenance pass will meet the same registry fault itself.
            partitions = 0;
        }

        // From here to the ask there is no await, so the shared buffer is
        // filled and read within one turn.
        var count = CollectTreeTargets(resolver, physicalTreeId, partitions);
        return Ask(gate, kind, _treeTargets.AsSpan(0, count), deferredSince);
    }

    private int CollectTreeTargets(StorageTargetResolver resolver, string physicalTreeId, int partitions)
    {
        var needed = Math.Max(partitions, 0) + 1;
        if (_treeTargets.Length < needed)
            _treeTargets = new StorageTargetKey[needed];

        var count = 0;
        try
        {
            _treeTargets[count++] = resolver.GrainStateTarget;
            for (var partition = 0; partition < partitions; partition++)
            {
                if (resolver.TryResolveObservedWalPartition(physicalTreeId, partition, out var target) && !target.IsEmpty)
                    _treeTargets[count++] = target;
            }
        }
        catch (Exception)
        {
            // Identity resolution never fails a caller; keep what was resolved.
        }

        return count;
    }

    private static EstateAdmission Ask(
        IEstateLoadGate gate, EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince)
    {
        try
        {
            return gate.TryAdmit(kind, targets, deferredSince);
        }
        catch (Exception)
        {
            // Shedding exists to protect foreground work, never to stop
            // maintenance outright; a faulting gate admits.
            return EstateAdmission.Admit(deferredSince);
        }
    }
}
