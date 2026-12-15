using System.Buffers.Binary;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO.Hashing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Operations;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-index background reconciliation coordinator for a tag index, keyed by
/// <c>{indexName}</c>. Reuses <see cref="CoordinatorGrain{TSelf}"/> for the
/// keepalive-reminder + phase-timer work-pump, and adds a recurring schedule
/// reminder that starts a digest-gated sweep on a configurable cadence.
/// <para>
/// Each sweep has two phases. <b>Probe</b> folds every covered tree's per-shard
/// <see cref="LeafProjectionDigest"/> into a compact fingerprint and compares it
/// against the baseline captured at the last successful reconcile; an equal
/// fingerprint means the tree is clean (orphan membership rows arise only from
/// subject-tree key deletions, which change the subject digest), so it is
/// skipped with no scans or writes. <b>Repair</b> deep-scans and repairs only
/// the divergent trees through the on-demand reconcile path, then advances each
/// repaired tree's baseline. A clean index therefore incurs only digest-probe
/// cost per cycle.
/// </para>
/// </summary>
internal sealed class TagIndexReconcileGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeTagIndexReconciliationOptions> optionsMonitor,
    ILatticeReplicationContext replicationContext,
    ILogger<TagIndexReconcileGrain> logger,
    [PersistentState("tag-index-reconcile", LatticeOptions.StorageProviderName)]
    IPersistentState<TagIndexReconcileState> state)
    : CoordinatorGrain<TagIndexReconcileGrain>(context, reminderRegistry, logger), ITagIndexReconcileGrain
{
    private const string ScheduleReminderName = "tag-index-reconcile-schedule";
    private const string TagIndexDimension = "index";
    private const string IndexTreeIdPrefix = "tag-";

    private static readonly Counter<long> SweepsCounter =
        LatticeMetrics.Meter.CreateCounter<long>("orleans.lattice.tag_index.reconcile.sweeps", unit: "{sweep}",
            description: "Background tag-index reconciliation sweeps, tagged by outcome (clean, repaired, probe_only).");

    private static readonly Counter<long> TreesProbedCounter =
        LatticeMetrics.Meter.CreateCounter<long>("orleans.lattice.tag_index.reconcile.trees.probed", unit: "{tree}",
            description: "Covered trees whose digest fingerprint a reconciliation sweep probed.");

    private static readonly Counter<long> TreesMismatchedCounter =
        LatticeMetrics.Meter.CreateCounter<long>("orleans.lattice.tag_index.reconcile.trees.mismatched", unit: "{tree}",
            description: "Covered trees a reconciliation sweep found divergent from their digest baseline.");

    private static readonly Counter<long> OrphanRowsRemovedCounter =
        LatticeMetrics.Meter.CreateCounter<long>("orleans.lattice.tag_index.reconcile.orphan_rows.removed", unit: "{row}",
            description: "Orphan membership rows removed by background tag-index reconciliation.");

    private static readonly Histogram<double> SweepDurationHistogram =
        LatticeMetrics.Meter.CreateHistogram<double>("orleans.lattice.tag_index.reconcile.duration", unit: "ms",
            description: "Wall-clock duration of a background tag-index reconciliation sweep.");

    private long _sweepStartTimestamp;

    private string IndexName => Context.GrainId.Key.ToString()!;
    private LatticeTagIndexReconciliationOptions Options => optionsMonitor.Get(IndexName);

    // Resolves the membership convergence mode for the sibling index tree
    // (`tag-{indexName}`) and the dot-authoring replica id from the
    // replication-configuration seam, so the coordinator's orphan cleanup
    // authors flag disables - never plain deletes - whenever the operator
    // declared the index tree under a flag merge mode. Both the mode and the
    // replica id come from the same seam the write path consults (the index
    // name is a stable non-empty fallback if no replica id is configured). In
    // LwwRegister mode the cleanup stays on the original plain-delete path.
    private LatticeTagIndexContext CreateCoordinatorContext()
    {
        var indexTreeId = string.Concat(IndexTreeIdPrefix, IndexName);
        var mode = replicationContext.ResolveMergeMode(indexTreeId);
        if (mode is LatticeMergeMode.OrFlag or LatticeMergeMode.RwFlag)
        {
            var replicaId = replicationContext.LocalReplicaId;
            if (string.IsNullOrEmpty(replicaId))
            {
                replicaId = IndexName;
            }
            return LatticeTagIndexContext.CreateForCoordinator(grainFactory, IndexName, mode.Value, replicaId);
        }
        return LatticeTagIndexContext.CreateForCoordinator(grainFactory, IndexName);
    }

    protected override string KeepaliveReminderName => "tag-index-reconcile-keepalive";
    protected override bool InProgress => state.State.InProgress;
    protected override string LogContext => $"tag index {IndexName}";

    /// <inheritdoc />
    /// <remarks>
    /// <para>
    /// This grain's key is the logical index name, not a tree id, so the base
    /// default would tag the phase-tick failure counter with a value that is
    /// not a tree name at all. Reports the sibling index tree
    /// (<c>tag-{indexName}</c>) that the reconciliation sweep's repairs
    /// actually land in - the same choice
    /// <c>RepoContextAnnIndexBuildGrain</c> makes in reporting its backing
    /// vector-index tree.
    /// </para>
    /// <para>
    /// The index tree is the right subject rather than any covered subject
    /// tree, because a sweep spans every tree the index covers and so has no
    /// single subject tree to name. The index name remains legible in the tag
    /// because the tree id contains it verbatim.
    /// </para>
    /// </remarks>
    protected override string MetricsTreeId => string.Concat(IndexTreeIdPrefix, IndexName);

    public async Task EnsureScheduleAsync()
    {
        var opts = Options;
        if (!opts.Enabled)
        {
            await UnregisterScheduleAsync();
            return;
        }
        var period = ClampInterval(opts.Interval);
        await ReminderRegistry.RegisterOrUpdateReminder(
            callingGrainId: Context.GrainId,
            reminderName: ScheduleReminderName,
            dueTime: period,
            period: period);
    }

    public Task<bool> IsIdleAsync() => Task.FromResult(!state.State.InProgress);

    public async Task<TagReconcileReport> RunSweepAsync()
    {
        await DrainActiveSweepAsync();
        await InitSweepStateAsync();
        while (state.State.InProgress)
        {
            await ProcessNextPhaseAsync();
        }
        return CurrentReport();
    }

    public async Task<TagReconcileReport> RunTrackedSweepAsync(
        LatticeOperationTicket ticket,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        using var relay = LatticeOperationRelay.Open(grainFactory, ticket, cancellationToken);
        var ownsSweep = false;
        try
        {
            await DrainActiveSweepAsync(relay.Token);
            relay.Token.ThrowIfCancellationRequested();
            ownsSweep = true;
            await InitSweepStateAsync();
            while (state.State.InProgress)
            {
                await ReportSweepProgressAsync(relay);
                relay.Token.ThrowIfCancellationRequested();
                await ProcessNextPhaseAsync();
            }

            await ReportFinishedSweepAsync(relay);
            await relay.FlushAsync();
            return CurrentReport();
        }
        catch (OperationCanceledException) when (relay.Token.IsCancellationRequested)
        {
            await BankRelayedProgressAsync(relay);
            if (ownsSweep)
                await AbandonSweepAsync();
            throw;
        }
        catch
        {
            await BankRelayedProgressAsync(relay);
            throw;
        }
    }

    private async Task DrainActiveSweepAsync(CancellationToken cancellationToken = default)
    {
        // An on-demand request needs a fresh probe, but must not reset the
        // durable cursor of a scheduled sweep it arrived behind.
        while (state.State.InProgress)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await ProcessNextPhaseAsync();
        }
    }

    /// <summary>
    /// Banks a tracked sweep's coalesced progress on its fault and cancellation
    /// path, so the trees probed or repaired before the fault stay recorded (#2545).
    /// </summary>
    private static Task BankRelayedProgressAsync(LatticeOperationRelay relay) => relay.BankProgressAsync();

    private ValueTask ReportSweepProgressAsync(LatticeOperationRelay relay)
    {
        if (relay.Progress is not { } progress)
        {
            return ValueTask.CompletedTask;
        }

        return state.State.Phase == TagIndexReconcilePhase.Repair
            ? progress.ReportAsync(
                LatticeMaintenanceProgress.Repairing,
                state.State.NextRepairIndex,
                state.State.DirtyTrees.Count,
                LatticeMaintenanceProgress.Trees)
            : progress.ReportAsync(
                LatticeMaintenanceProgress.Probing,
                state.State.NextProbeIndex,
                state.State.CoveredTrees.Count,
                LatticeMaintenanceProgress.Trees);
    }

    /// <summary>
    /// Reports the last unit of a finished sweep. The finish clears the sweep's
    /// cursors, so the totals are rebuilt from the counters it keeps: a sweep that
    /// found no divergent tree (or only probed) ends in its probe phase, any other
    /// in its repair phase, with every divergent tree repaired.
    /// </summary>
    private ValueTask ReportFinishedSweepAsync(LatticeOperationRelay relay)
    {
        if (relay.Progress is not { } progress)
        {
            return ValueTask.CompletedTask;
        }

        return state.State.ProbeOnlySweep || state.State.TreesMismatched == 0
            ? progress.ReportAsync(
                LatticeMaintenanceProgress.Probing,
                state.State.TreesProbed,
                state.State.TreesProbed,
                LatticeMaintenanceProgress.Trees)
            : progress.ReportAsync(
                LatticeMaintenanceProgress.Repairing,
                state.State.TreesMismatched,
                state.State.TreesMismatched,
                LatticeMaintenanceProgress.Trees);
    }

    /// <summary>
    /// Abandons a cancelled tracked sweep: the coordinator goes idle so the
    /// schedule can start the next sweep. Baselines already advanced for repaired
    /// trees are kept; a tree the sweep did not reach is simply probed next time.
    /// </summary>
    private async Task AbandonSweepAsync()
    {
        state.State.InProgress = false;
        state.State.Phase = TagIndexReconcilePhase.Idle;
        state.State.CoveredTrees = [];
        state.State.DirtyTrees = [];
        state.State.PendingBaselines.Clear();
        state.State.NextProbeIndex = 0;
        state.State.NextRepairIndex = 0;
        await state.WriteStateAsync();
    }

    public async Task<bool> ReconcileTreeAsync(string subjectTreeId)
    {
        ArgumentNullException.ThrowIfNull(subjectTreeId);

        // Coverage gate: only reconcile when this index actually covers the tree
        // whose identity was swapped. The covered set is read fresh from the
        // authoritative marker rows, so an index that never tagged the tree short-
        // circuits with no sweep.
        var ctx = CreateCoordinatorContext();
        IReadOnlyList<string> covered;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            covered = await ctx.GetCoveredTreesAsync(CancellationToken.None);
        }
        if (!covered.Contains(subjectTreeId, StringComparer.Ordinal))
        {
            return false;
        }

        // Run a synchronous digest-gated sweep so the swapped tree converges before
        // this call returns. Clean covered trees cost only a digest probe; the
        // swapped tree diverges from its baseline and is deep-scanned and repaired.
        await RunSweepAsync();
        return true;
    }

    /// <summary>
    /// Handles the recurring schedule reminder (start a sweep, drift-correct the
    /// period, or unregister when disabled) and delegates the keepalive reminder
    /// to the base coordinator.
    /// </summary>
    public override async Task ReceiveReminder(string reminderName, TickStatus status)
    {
        if (reminderName == ScheduleReminderName)
        {
            var opts = Options;
            if (!opts.Enabled)
            {
                await UnregisterScheduleAsync();
                return;
            }
            var desired = ClampInterval(opts.Interval);
            if (status.Period != desired)
            {
                await ReminderRegistry.RegisterOrUpdateReminder(
                    callingGrainId: Context.GrainId,
                    reminderName: ScheduleReminderName,
                    dueTime: desired,
                    period: desired);
            }
            if (!state.State.InProgress)
            {
                await BeginSweepAsync();
            }
            else
            {
                // Initialization may have persisted before keepalive
                // registration failed. Recover the anchor and the pump.
                await StartCoordinatorAsync();
            }
            return;
        }
        await base.ReceiveReminder(reminderName, status);
    }

    protected internal override async Task ProcessNextPhaseAsync()
    {
        if (!state.State.InProgress)
        {
            return;
        }

        // A sweep is index maintenance, not a caller's data-plane operation: its
        // probe reads every covered tree and its repairs remove only orphan rows
        // and restore missing mirrors the scan itself found, never a row a caller
        // names. It therefore runs under system origin whoever drove the turn -
        // the schedule reminder, an identity-swap trigger, or a tracked operation
        // the tree-admin facade authorized (Admin over the index tree) before
        // starting it - as a view reconcile's maintenance writes do (#5613). The
        // public ILatticeTagIndex.ReconcileAsync does not come through here and
        // stays bound by its caller's grants.
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();

        // A sweep walks every covered tree (#6596): its replays yield the permit
        // gate to foreground ones rather than queue ahead of them.
        using var admission = LatticeReplayAdmissionContext.BeginBulkScope();
        switch (state.State.Phase)
        {
            case TagIndexReconcilePhase.Probe:
                await ProcessProbeChunkAsync();
                break;
            case TagIndexReconcilePhase.Repair:
                await ProcessRepairChunkAsync();
                break;
            default:
                await FinishSweepAsync();
                break;
        }
    }

    private async Task BeginSweepAsync()
    {
        await InitSweepStateAsync();
        await StartCoordinatorAsync();
    }

    private async Task InitSweepStateAsync()
    {
        _sweepStartTimestamp = Stopwatch.GetTimestamp();
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var ctx = CreateCoordinatorContext();
        var covered = await ctx.GetCoveredTreesAsync(CancellationToken.None);

        PruneStaleBaselines(covered);

        state.State.InProgress = true;
        state.State.Phase = TagIndexReconcilePhase.Probe;
        state.State.CoveredTrees = covered.ToList();
        state.State.NextProbeIndex = 0;
        state.State.DirtyTrees = [];
        state.State.NextRepairIndex = 0;
        state.State.PendingBaselines.Clear();
        state.State.ProbeOnlySweep = Options.ProbeOnly;
        state.State.TreesProbed = 0;
        state.State.TreesMismatched = 0;
        state.State.KeysScanned = 0;
        state.State.MembershipRowsScanned = 0;
        state.State.OrphanRowsRemoved = 0;
        await state.WriteStateAsync();
    }

    private void PruneStaleBaselines(IReadOnlyList<string> covered)
    {
        if (state.State.Baselines.Count == 0)
        {
            return;
        }
        var keep = new HashSet<string>(covered, StringComparer.Ordinal);
        // Collect stale tree-ids in a single direct pass over the baseline
        // dictionary. The prior form issued two separate LINQ passes over
        // `.Keys` - a `.All(keep.Contains)` method-group delegate, then a
        // `.Where(t => !keep.Contains(t)).ToList()` capturing closure plus Where
        // iterator plus List - allocating that machinery on every reconcile
        // begin even when nothing has drifted. Deferring the list until the
        // first stale key means the common no-drift case allocates nothing
        // beyond the membership set, and the drift case builds only the list.
        List<string>? stale = null;
        foreach (var (treeId, _) in state.State.Baselines)
        {
            if (!keep.Contains(treeId))
            {
                (stale ??= []).Add(treeId);
            }
        }
        if (stale is null)
        {
            return;
        }
        foreach (var treeId in stale)
        {
            state.State.Baselines.Remove(treeId);
        }
    }

    private async Task ProcessProbeChunkAsync()
    {
        var chunk = Math.Max(1, Options.ChunkSize);
        var processed = 0;
        while (processed < chunk && state.State.NextProbeIndex < state.State.CoveredTrees.Count)
        {
            var treeId = state.State.CoveredTrees[state.State.NextProbeIndex];
            state.State.NextProbeIndex++;
            state.State.TreesProbed++;
            processed++;

            var fingerprint = await ComputeFingerprintAsync(treeId, CancellationToken.None);
            var clean = fingerprint is not null
                && state.State.Baselines.TryGetValue(treeId, out var baseline)
                && baseline.AsSpan().SequenceEqual(fingerprint);
            if (clean)
            {
                continue;
            }

            state.State.TreesMismatched++;
            state.State.DirtyTrees.Add(treeId);
            if (fingerprint is not null)
            {
                state.State.PendingBaselines[treeId] = fingerprint;
            }
            else
            {
                // Digest unavailable: cannot establish a baseline, so drop any
                // stale one and keep reconciling this tree every sweep.
                state.State.PendingBaselines.Remove(treeId);
            }
        }

        if (state.State.NextProbeIndex >= state.State.CoveredTrees.Count)
        {
            if (state.State.ProbeOnlySweep || state.State.DirtyTrees.Count == 0)
            {
                await FinishSweepAsync();
                return;
            }
            state.State.Phase = TagIndexReconcilePhase.Repair;
            state.State.NextRepairIndex = 0;
        }
        await state.WriteStateAsync();
    }

    private async Task ProcessRepairChunkAsync()
    {
        if (state.State.NextRepairIndex >= state.State.DirtyTrees.Count)
        {
            await FinishSweepAsync();
            return;
        }

        var treeId = state.State.DirtyTrees[state.State.NextRepairIndex];
        var ctx = CreateCoordinatorContext();
        var report = await ctx.ReconcileSubjectAsync(treeId, null, null, CancellationToken.None);
        var repairIndex = state.State.NextRepairIndex;
        var keysScanned = state.State.KeysScanned;
        var membershipRowsScanned = state.State.MembershipRowsScanned;
        var orphanRowsRemoved = state.State.OrphanRowsRemoved;
        var hadBaseline = state.State.Baselines.TryGetValue(treeId, out var baseline);

        state.State.NextRepairIndex++;
        state.State.KeysScanned += report.KeysScanned;
        state.State.MembershipRowsScanned += report.MembershipRowsScanned;
        state.State.OrphanRowsRemoved += report.OrphanRowsRemoved;

        if (state.State.PendingBaselines.TryGetValue(treeId, out var fingerprint))
        {
            state.State.Baselines[treeId] = fingerprint;
        }

        try
        {
            if (state.State.NextRepairIndex >= state.State.DirtyTrees.Count)
            {
                await FinishSweepAsync();
                return;
            }
            await state.WriteStateAsync();
        }
        catch when (state.State.InProgress)
        {
            // A failed checkpoint must leave the live activation at the same
            // retry boundary as recovery from the last durable cursor.
            state.State.NextRepairIndex = repairIndex;
            state.State.KeysScanned = keysScanned;
            state.State.MembershipRowsScanned = membershipRowsScanned;
            state.State.OrphanRowsRemoved = orphanRowsRemoved;
            if (hadBaseline)
                state.State.Baselines[treeId] = baseline!;
            else
                state.State.Baselines.Remove(treeId);
            throw;
        }
    }

    private async Task FinishSweepAsync()
    {
        var report = CurrentReport();
        var inProgress = state.State.InProgress;
        var phase = state.State.Phase;
        var coveredTrees = state.State.CoveredTrees;
        var dirtyTrees = state.State.DirtyTrees;
        var pendingBaselines = state.State.PendingBaselines;
        var probeIndex = state.State.NextProbeIndex;
        var repairIndex = state.State.NextRepairIndex;

        state.State.InProgress = false;
        state.State.Phase = TagIndexReconcilePhase.Idle;
        state.State.CoveredTrees = [];
        state.State.DirtyTrees = [];
        if (pendingBaselines.Count > 0)
            state.State.PendingBaselines = new(StringComparer.Ordinal);
        state.State.NextProbeIndex = 0;
        state.State.NextRepairIndex = 0;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.InProgress = inProgress;
            state.State.Phase = phase;
            state.State.CoveredTrees = coveredTrees;
            state.State.DirtyTrees = dirtyTrees;
            state.State.PendingBaselines = pendingBaselines;
            state.State.NextProbeIndex = probeIndex;
            state.State.NextRepairIndex = repairIndex;
            throw;
        }

        EmitMetrics(report);
        await CompleteCoordinatorAsync();
    }

    private TagReconcileReport CurrentReport() => new(
        state.State.TreesProbed,
        state.State.KeysScanned,
        state.State.MembershipRowsScanned,
        state.State.OrphanRowsRemoved);

    private void EmitMetrics(TagReconcileReport report)
    {
        var outcome = state.State.ProbeOnlySweep
            ? "probe_only"
            : state.State.TreesMismatched == 0 ? "clean" : "repaired";

        // A tag index spans every tree it covers, so a sweep is a multi-tree
        // aggregate that is not attributable to a single tenant: it carries the
        // reserved platform sentinel as its derived tenant dimension.
        var indexTags = new KeyValuePair<string, object?>[] { new(TagIndexDimension, IndexName), LatticeTenantLabel.Platform };
        var outcomeTags = new KeyValuePair<string, object?>[]
        {
            new(TagIndexDimension, IndexName),
            LatticeTenantLabel.Platform,
            new(LatticeMetrics.TagOutcome, outcome),
        };

        SweepsCounter.Add(1, outcomeTags);
        TreesProbedCounter.Add(state.State.TreesProbed, indexTags);
        TreesMismatchedCounter.Add(state.State.TreesMismatched, indexTags);
        OrphanRowsRemovedCounter.Add(report.OrphanRowsRemoved, indexTags);
        var elapsedMs = (Stopwatch.GetTimestamp() - _sweepStartTimestamp) * 1000.0 / Stopwatch.Frequency;
        SweepDurationHistogram.Record(elapsedMs, indexTags);

        Logger.LogInformation(
            "Tag-index reconcile sweep for {Index} completed: outcome={Outcome} probed={Probed} mismatched={Mismatched} keysScanned={Keys} rowsScanned={Rows} orphansRemoved={Orphans}",
            IndexName, outcome, state.State.TreesProbed, state.State.TreesMismatched,
            report.KeysScanned, report.MembershipRowsScanned, report.OrphanRowsRemoved);
    }

    /// <summary>
    /// Folds every physical shard's <see cref="LeafProjectionDigest"/> of the
    /// subject tree into a 16-byte fingerprint. Returns <see langword="null"/>
    /// when the tree is unresolvable or its projection digest is disabled, in
    /// which case the caller treats the tree as divergent (it cannot be gated).
    /// Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task<byte[]?> ComputeFingerprintAsync(string treeId, CancellationToken cancellationToken)
    {
        // A system tree is never addressable through the public surface, which
        // refused it with a fault the catches below turned into null; keep that
        // outcome without paying for the calls.
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return null;
        }

        var tree = grainFactory.GetGrain<ILattice>(treeId);
        RoutingInfo routing;
        IReadOnlyList<int> shards;
        try
        {
            // Forced: the fingerprint enumerates shards and routes no key, so the
            // tree's cached map would fold a pre-reshard shard set and gate a sweep
            // off a tree whose changes landed on a shard it no longer lists (#4180).
            routing = await tree.GetRoutingAsync(forceRefresh: true, cancellationToken);
            shards = routing.Map.GetPhysicalShardIndices();
        }
        catch
        {
            return null;
        }

        // Read each shard root's digest directly against the routing just resolved
        // rather than through ILattice.GetLeafProjectionDigestAsync, which would
        // re-pay a router hop and another forced registry read per shard only to
        // re-resolve this same pair. The sweep runs under system origin, so the
        // forwarder's access check is bypassed anyway, and a tree with digest
        // maintenance disabled still faults here: the leaf and internal grains
        // repeat that check. The reads are independent, so they run as one bounded
        // fan-out whose results come back in shard order for the fold.
        LeafProjectionDigest[] digests;
        try
        {
            var physicalTreeId = routing.PhysicalTreeId;
            digests = await BoundedFanOut.RunAsync(
                shards.Count,
                BoundedFanOut.DefaultWidth,
                slot =>
                {
                    var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shards[slot]}");
                    return ShardActivationRetry.RunAsync(
                        () => shard.GetShardProjectionDigestAsync(cancellationToken),
                        cancellationToken);
                },
                cancellationToken);
        }
        catch
        {
            return null;
        }

        var hash = new XxHash128();
        var scratch = new byte[4];
        for (var i = 0; i < shards.Count; i++)
        {
            var shardIndex = shards[i];
            var digest = digests[i];

            // The per-shard digest Hash already folds in EntryCount and
            // CheckpointOffset (it is XxHash128(running_xor || entryCount ||
            // checkpointOffset)), so folding the canonical Hash - qualified by
            // the shard index and the contribution-function Version - is
            // sufficient to detect any subject-tree change without re-hashing
            // the count and offset a second time.
            BinaryPrimitives.WriteInt32LittleEndian(scratch, shardIndex);
            hash.Append(scratch);
            hash.Append(digest.Hash ?? []);
            BinaryPrimitives.WriteInt32LittleEndian(scratch, digest.Version);
            hash.Append(scratch);
        }
        return hash.GetHashAndReset();
    }

    private async Task UnregisterScheduleAsync()
    {
        try
        {
            var reminder = await ReminderRegistry.GetReminder(Context.GrainId, ScheduleReminderName);
            if (reminder is not null)
            {
                await ReminderRegistry.UnregisterReminder(Context.GrainId, reminder);
            }
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Failed to unregister tag-index reconcile schedule for {Context}", LogContext);
        }
    }

    private static TimeSpan ClampInterval(TimeSpan interval) =>
        interval < LatticeTagIndexReconciliationOptions.MinimumInterval
            ? LatticeTagIndexReconciliationOptions.MinimumInterval
            : interval;
}
