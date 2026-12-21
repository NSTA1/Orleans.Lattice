using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-tree byte-accurate storage-usage aggregator. Normal single-activation
/// grain keyed by <c>treeId</c>. On cache-miss fans out to every physical
/// shard root (leaf-state + snapshot bytes) and every WAL partition (retained
/// WAL bytes), caching the assembled <see cref="TreeStorageUsageReport"/> for
/// <see cref="LatticeOptions.StorageUsageCacheTtl"/>.
/// </summary>
internal sealed class LatticeStorageUsageGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    LatticeOptionsResolver optionsResolver,
    LatticeStorageUsageMetrics metrics,
    LatticeAdmissionMetrics admissionMetrics,
    ILogger<LatticeStorageUsageGrain> logger,
    TimeProvider? timeProvider = null) : ILatticeStorageUsage
{
    private string TreeId => context.GrainId.Key.ToString()!;

    private TimeProvider Time => timeProvider ?? TimeProvider.System;

    private TreeStorageUsageReport? _cached;

    /// <summary>
    /// Each WAL partition's last measured figures, carried over a refused or
    /// failed scan for up to <see cref="WalPartitionUsageCarry.MaxCarryAge"/>
    /// (issue #6017). Activation state only.
    /// </summary>
    private readonly WalPartitionUsageCarry _carry = new();

    /// <summary>
    /// Whether the WAL surface of <see cref="_cached"/> was fully accounted.
    /// Tracked separately from <see cref="TreeStorageUsageReport.Partial"/>
    /// because <c>Partial</c> now also covers a failed shard fan-out, whereas
    /// the byte-pressure over-threshold gauge is a statement about retained
    /// <i>WAL</i> bytes alone and must not be silenced by an unrelated shard
    /// failure.
    /// </summary>
    private bool _cachedWalComplete;

    /// <summary>
    /// This activation's access to estate load shedding, used only by the
    /// background deep poll (<see cref="GetPolledReportAsync"/>; epic #6907,
    /// item #6915).
    /// </summary>
    private readonly EstateMaintenanceShedding _deepPollShedding = new(context);

    /// <summary>The per-target deferral stamps of the deep poll's WAL scans.</summary>
    private readonly WalUsageScanDeferral _scanDeferral = new();

    /// <summary>
    /// The admissions of the deep poll's scans in flight, reused across polls:
    /// the grain serves one request at a time.
    /// </summary>
    private readonly List<EstateAdmission> _scanAdmissions = [];

    /// <summary>
    /// When the deep poll's shard fan-out - which activates shard roots and so
    /// reads grain state - was first deferred, or <see langword="null"/>.
    /// </summary>
    private DateTimeOffset? _shardFanOutDeferredSince;

    /// <summary>
    /// The shard roots' figures from the last fan-out that sampled every shard,
    /// which a deferred deep poll serves in place of a fresh fan-out. Activation
    /// memory only.
    /// </summary>
    private ShardFigures? _lastShardFigures;

    /// <inheritdoc />
    public Task<TreeStorageUsageReport> GetReportAsync(bool forceRefresh, CancellationToken cancellationToken)
        => GetReportCoreAsync(forceRefresh, backgroundPoll: false, cancellationToken);

    /// <inheritdoc />
    public Task<TreeStorageUsageReport> GetPolledReportAsync(CancellationToken cancellationToken)
        => GetReportCoreAsync(forceRefresh: false, backgroundPoll: true, cancellationToken);

    private async Task<TreeStorageUsageReport> GetReportCoreAsync(
        bool forceRefresh, bool backgroundPoll, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TreeRegistryEntry? entry = null;
        ResolvedLatticeOptions options;
        if (ReportRouting.CanReadEntry(TreeId))
            (entry, options) = await RegistryEntryOptions.ReadAsync(
                grainFactory.GetLatticeRegistry(), optionsResolver, TreeId);
        else
            options = await optionsResolver.ResolveAsync(TreeId);
        var ttl = options.StorageUsageCacheTtl;
        var now = Time.GetUtcNow();

        if (!forceRefresh && _cached is { } c && ttl > TimeSpan.Zero && (now - c.SampledAt) < ttl)
        {
            PublishToMetrics(c, options, _cachedWalComplete);
            return c;
        }

        var routing = await ReportRouting.ResolveAsync(grainFactory, TreeId, entry, cancellationToken);
        var build = await BuildReportAsync(forceRefresh, backgroundPoll, options, routing, entry, cancellationToken);
        var report = build.Report;
        if (build.DeferredUnanswered)
        {
            // Shedding deferred a surface this activation has no figure for, so
            // the report under-counts. Publishing it would blank the gauges the
            // last poll left standing; caching it would serve the gap to callers
            // that are never deferred.
            return report;
        }

        if (!build.Deferred)
        {
            // A report carrying deferred figures is not cached: every caller
            // other than the deep poll measures afresh rather than inheriting
            // the poll's deferral.
            _cached = report;
            _cachedWalComplete = build.WalComplete;
        }

        PublishToMetrics(report, options, build.WalComplete);
        return report;
    }

    /// <summary>
    /// Pushes the freshly served report to the observable-gauge sink so a
    /// subsequent meter scrape reflects it without re-fanning out. When the
    /// byte-pressure policy is enabled for the tree
    /// (<see cref="LatticeOptions.WalMaxRetainedBytes"/> set and positive) and
    /// every WAL partition reported its retained bytes
    /// (<paramref name="walComplete"/>), the over-threshold gauge is also
    /// updated from the freshly sampled retained bytes. A tree whose WAL
    /// surface is unsupported or whose WAL fan-out failed leaves the
    /// over-threshold gauge untouched so it does not publish a misleading
    /// zero. A <i>shard</i> fan-out failure also flags the report
    /// <see cref="TreeStorageUsageReport.Partial"/> but says nothing about
    /// retained WAL bytes, so it deliberately does not suppress this gauge.
    /// </summary>
    private void PublishToMetrics(TreeStorageUsageReport report, LatticeOptions options, bool walComplete)
    {
        // Key every series by the logical tree this activation backs, never by
        // its own addressed id. The cluster roll-up walks every registered tree
        // id, and a resize registers its {treeId}/resized/{operationId} copy as
        // a tree in its own right, so this grain is activated for the copy as
        // well as for the logical tree - both measuring the same shards and WAL
        // partitions. Keying by the addressed id therefore published the same
        // bytes under two different tree labels (issue #4152); see
        // LatticeWalUsageGrain.PublishToMetrics for the full reasoning. The
        // resolve is a dictionary hit: GetReportAsync has already awaited
        // ResolveAsync for this tree, which caches the metric id.
        var metricTreeId = optionsResolver.GetMetricTreeId(report.TreeId);
        metrics.Publish(report with { TreeId = metricTreeId });
        if (options.WalMaxRetainedBytes is { } ceiling && ceiling > 0 && walComplete)
        {
            // Compared against physical occupancy, not the logical retained
            // total: a ceiling expressed in bytes exists to bound disk, and
            // the retained total omits dead bytes, so comparing it lets a WAL
            // occupy approaching twice the ceiling without ever tripping the
            // flag (issue #3107).
            metrics.PublishOverThreshold(metricTreeId, report.WalPhysicalBytes > ceiling);
        }

        // Publish the per-tree admission aggregate so the observable admission
        // gauges reflect it on the next scrape and so the LatticeGrain write
        // guard can read the current live-key / estimated-byte figure in O(1)
        // without fanning out. Estimated bytes aliases the report's total-byte
        // figure (physical WAL bytes plus snapshot and leaf state); a byte surface that reported "unsupported" (Partial) is passed
        // through unchanged (best-effort). The resolved caps ride along so the
        // sink can compute the over-advisory and utilisation gauges at scrape
        // time from a single published record.
        admissionMetrics.Publish(new AdmissionUsageSample
        {
            TreeId = metricTreeId,
            LiveKeys = report.LiveKeys,
            EstimatedBytes = report.TotalBytes,
            MaxLiveKeys = options.MaxLiveKeys,
            MaxEstimatedBytes = options.MaxEstimatedBytes,
            AdvisoryLiveKeys = options.AdmissionAdvisoryLiveKeys,
            AdvisoryBytes = options.AdmissionAdvisoryBytes,
        });
    }

    /// <summary>
    /// Fans out to every physical shard root and WAL partition and assembles the
    /// report. Returns the report alongside whether the WAL surface was fully
    /// accounted (see <see cref="_cachedWalComplete"/>), whether estate load
    /// shedding deferred any surface, and whether a deferred surface had no
    /// figure to stand in for it.
    /// <para>
    /// Both surface kinds share one <see cref="BoundedFanOut"/> gate sized by
    /// <see cref="LatticeOptions.MaxConcurrentStorageUsageSurfaces"/>, so a wide
    /// tree never dispatches all of its shard roots at once, and the cluster
    /// roll-up's own per-tree bound multiplies against a bounded - rather than
    /// unbounded - inner level. Running both kinds under a single fan-out also
    /// means every dispatched call is settled by one
    /// <see cref="Task.WhenAll(Task[])"/>: the previous shape awaited the shard
    /// batch and the WAL batch in sequence, so a throw from the first abandoned
    /// the second batch's tasks unobserved.
    /// </para>
    /// <para>
    /// <b>Estate load shedding</b> (<paramref name="backgroundPoll"/> only; epic
    /// #6907, item #6915). The partitions of a WAL target that is shedding are
    /// not scanned and carry their last measured figures. The shard fan-out
    /// activates shard roots, which reads grain state, so it is deferred while
    /// the grain-state target sheds and the shards' last complete figures are
    /// served instead. Either way the report is
    /// <see cref="TreeStorageUsageReport.Stale"/>, and
    /// <see cref="TreeStorageUsageReport.OldestMeasuredAtUtc"/> is the oldest
    /// figure it serves.
    /// </para>
    /// </summary>
    private async Task<UsageBuild> BuildReportAsync(
        bool forceRefresh,
        bool backgroundPoll,
        LatticeOptions options,
        RoutingInfo routing,
        TreeRegistryEntry? entry,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var physicalShardIndices = routing.Map.GetPhysicalShardIndices();
        var shardCount = physicalShardIndices.Count;

        // The WAL grain key is {physicalTreeId}/{partition}; a single partition
        // is the default.
        var walPartitions = await optionsResolver.GetWalPartitionsAsync(routing.PhysicalTreeId);
        var pin = await WalPartitionUsageCarry.ReadPinAsync(optionsResolver, TreeId, routing.PhysicalTreeId, entry);
        cancellationToken.ThrowIfCancellationRequested();

        // A null slot means "this shard did not answer" - distinct from a shard
        // that genuinely holds nothing, which answers with zeroes.
        var shardUsages = new ShardStorageUsage?[shardCount];

        // Seeded with the -1 "did not answer" sentinel rather than left at the
        // default 0, which would read as a genuine "zero bytes retained". The
        // fan-out only returns normally once every slot has settled, so today a
        // partly-filled array is never read; seeding makes that safety a
        // property of the array itself rather than of the caller's control
        // flow, matching how the nullable shard slots above fail safe.
        // One array of pairs rather than two parallel arrays: the report needs
        // both figures per partition, and a (long, long) element keeps them in
        // one allocation and one cache line.
        var walBytes = new (long Retained, long Physical)[walPartitions];
        Array.Fill(walBytes, (-1L, -1L));

        // Only the background deep poll defers; its admissions are held until
        // the fan-out settles so an overdue scan keeps its trickle token.
        bool[]? walDeferred = null;
        var shardsDeferred = false;
        EstateAdmission shardAdmission = default;
        var admitted = backgroundPoll ? _scanAdmissions : null;
        try
        {
            if (admitted is not null)
            {
                walDeferred = _scanDeferral.Admit(_deepPollShedding, routing.PhysicalTreeId, pin, walPartitions, admitted);
                (shardsDeferred, shardAdmission) = AdmitShardFanOut(shardCount);
            }

            // Slots [0, shardCount) are shard roots; the remainder are WAL
            // partitions. One gate covers both so the per-tree ceiling is a ceiling
            // on outstanding usage reads of any kind.
            await BoundedFanOut.RunAsync(
                shardCount + walPartitions,
                options.MaxConcurrentStorageUsageSurfaces,
                async slot =>
                {
                    if (slot < shardCount)
                    {
                        if (shardsDeferred) return;
                        var shardIndex = physicalShardIndices[slot];
                        var shard = grainFactory.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shardIndex}");
                        shardUsages[slot] = await GetShardUsageAsync(shard, shardIndex, forceRefresh, cancellationToken);
                    }
                    else
                    {
                        var partition = slot - shardCount;
                        if (walDeferred?[partition] == true) return;
                        var wal = grainFactory.GetGrain<IWalShardGrain>($"{routing.PhysicalTreeId}/{partition}");
                        walBytes[partition] = await GetWalByteSizesAsync(wal, partition, cancellationToken);
                    }
                },
                cancellationToken);
        }
        finally
        {
            shardAdmission.Dispose();
            if (admitted is not null) WalUsageScanDeferral.Release(admitted);
        }

        cancellationToken.ThrowIfCancellationRequested();

        var sampledAt = Time.GetUtcNow();
        var treeIdentity = WalPartitionUsageCarry.TreeIdentity(routing.PhysicalTreeId, entry);
        DateTimeOffset? oldestCarried = null;
        var deferredUnanswered = false;

        long leafStateBytes = 0;
        long snapshotBytes = 0;
        long liveKeys = 0;
        var shardsComplete = true;
        if (shardsDeferred)
        {
            if (_lastShardFigures is { } last && string.Equals(last.TreeIdentity, treeIdentity, StringComparison.Ordinal))
            {
                leafStateBytes = last.LeafStateBytes;
                snapshotBytes = last.SnapshotBytes;
                liveKeys = last.LiveKeys;
                oldestCarried = last.MeasuredAt;
            }
            else
            {
                shardsComplete = false;
                deferredUnanswered = true;
            }
        }
        else
        {
            foreach (var usage in shardUsages)
            {
                if (usage is not { } u)
                {
                    // The shard did not answer. Contributing its zeroes would
                    // understate the tree's real footprint while still presenting
                    // the report as complete - a silently wrong answer, which is
                    // worse than a flagged one. Contribute nothing and flag the
                    // report Partial instead, exactly as the WAL surface does.
                    shardsComplete = false;
                    continue;
                }

                leafStateBytes += u.LeafStateBytes;
                snapshotBytes += u.SnapshotBytes;
                liveKeys += u.LiveKeys;
            }

            if (shardsComplete)
                _lastShardFigures = new ShardFigures(treeIdentity, leafStateBytes, snapshotBytes, liveKeys, sampledAt);
        }

        long walRetainedBytes = 0;
        long walPhysicalBytes = 0;
        var walComplete = true;
        _carry.Begin(treeIdentity, walPartitions);
        for (var partition = 0; partition < walBytes.Length; partition++)
        {
            // A partition whose scan was refused or failed takes its last
            // measured figures, when recent and measured on the same WAL; the
            // report is then stale rather than partial (issue #6017). One whose
            // scan shedding deferred takes them whatever their age.
            var scanDeferred = walDeferred?[partition] == true;
            var (retained, physical, carriedFrom) = _carry.Resolve(
                partition,
                WalPartitionUsageCarry.PartitionIdentity(pin, partition),
                walBytes[partition].Retained,
                walBytes[partition].Physical,
                sampledAt,
                scanDeferred);
            if (carriedFrom is { } measuredAt && (oldestCarried is null || measuredAt < oldestCarried))
            {
                oldestCarried = measuredAt;
            }

            if (retained < 0)
            {
                // -1 sentinel: the provider does not support byte
                // accounting, or the fan-out to it failed and no recent
                // figure stands in. The surface contributes 0 and the report
                // is flagged Partial so a consumer renders it as "no data".
                walComplete = false;
                deferredUnanswered |= scanDeferred;
            }
            else
            {
                walRetainedBytes += retained;
            }

            // The physical figure falls back to the retained one inside the
            // fan-out helper, so a negative here means the partition answered
            // neither - already reflected in walComplete above.
            if (physical >= 0)
            {
                walPhysicalBytes += physical;
            }
        }

        var total = walPhysicalBytes + snapshotBytes + leafStateBytes;

        var report = new TreeStorageUsageReport
        {
            TreeId = TreeId,
            WalRetainedBytes = walRetainedBytes,
            WalPhysicalBytes = walPhysicalBytes,
            SnapshotBytes = snapshotBytes,
            LeafStateBytes = leafStateBytes,
            TotalBytes = total,
            Partial = !walComplete || !shardsComplete,
            SampledAt = sampledAt,
            Stale = oldestCarried is not null,
            OldestMeasuredAtUtc = oldestCarried,
            LiveKeys = liveKeys,
            // The resolved per-tree ceiling, echoed so a multi-tree consumer can
            // weigh this tree's bytes against its own budget rather than against
            // a globally-read ceiling (issue #3336). `options` is already the
            // resolver's output, so the runtime override is folded in.
            WalMaxRetainedBytes = options.WalMaxRetainedBytes,
        };

        return new UsageBuild(report, walComplete, shardsDeferred || walDeferred is not null, deferredUnanswered);
    }

    /// <summary>
    /// Asks whether the deep poll's shard fan-out may run now. It activates
    /// shard roots, which reads grain state, so it is one item of work on the
    /// grain-state target. The stamp is cleared when the fan-out is admitted and
    /// when the tree has no shard to fan out to.
    /// </summary>
    private (bool Deferred, EstateAdmission Admission) AdmitShardFanOut(int shardCount)
    {
        if (shardCount == 0)
        {
            _shardFanOutDeferredSince = null;
            return (false, default);
        }

        var admission = _deepPollShedding.AdmitGrainStateWork(EstateWorkKind.StorageUsagePoll, _shardFanOutDeferredSince);
        if (!admission.MayRun)
        {
            _shardFanOutDeferredSince = admission.DeferredSince;
            return (true, default);
        }

        _shardFanOutDeferredSince = null;
        return (false, admission);
    }

    /// <summary>One assembled report and how it was assembled.</summary>
    /// <param name="Report">The report.</param>
    /// <param name="WalComplete">Whether every WAL partition reported its retained bytes.</param>
    /// <param name="Deferred">Whether estate load shedding deferred any surface.</param>
    /// <param name="DeferredUnanswered">Whether a deferred surface had no figure to stand in for it.</param>
    private readonly record struct UsageBuild(
        TreeStorageUsageReport Report, bool WalComplete, bool Deferred, bool DeferredUnanswered);

    /// <summary>The shard roots' last complete figures, and the tree and time they were measured on.</summary>
    /// <param name="TreeIdentity">The physical tree identity (<see cref="WalPartitionUsageCarry.TreeIdentity"/>).</param>
    /// <param name="LeafStateBytes">The summed leaf-state bytes.</param>
    /// <param name="SnapshotBytes">The summed snapshot bytes.</param>
    /// <param name="LiveKeys">The summed live keys.</param>
    /// <param name="MeasuredAt">When the fan-out sampled them.</param>
    private sealed record ShardFigures(
        string TreeIdentity, long LeafStateBytes, long SnapshotBytes, long LiveKeys, DateTimeOffset MeasuredAt);

    /// <summary>
    /// Reads one shard root's byte roll-up. Returns <see langword="null"/> when
    /// the shard did not answer, which the caller turns into
    /// <see cref="TreeStorageUsageReport.Partial"/> rather than a silent zero
    /// contribution. One bad shard still never aborts the whole tree.
    /// </summary>
    private async Task<ShardStorageUsage?> GetShardUsageAsync(IShardRootGrain shard, int shardIndex, bool forceRefresh, CancellationToken cancellationToken)
    {
        try
        {
            return forceRefresh
                ? await RefreshShardUsageAsync(shard, cancellationToken)
                : await shard.GetStorageUsageAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The caller asked to stop. Propagate so the fan-out aborts promptly
            // and no report is assembled at all, rather than returning a total
            // that silently omits every shard cancellation raced past.
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Storage-usage fan-out failed for shard {ShardIndex} in tree {TreeId}", shardIndex, TreeId);
            return null;
        }
    }

    /// <summary>
    /// Drives one shard's work-bounded re-anchor batches to completion.
    /// <para>
    /// Each batch sums a bounded number of leaves and then releases the shard,
    /// so an operator-forced refresh no longer holds it for the length of the
    /// whole leaf chain (issue 1972). The running total is threaded back into
    /// each call so the shard can re-anchor its activation-scoped totals from
    /// the whole-chain figure on the final batch - never from a partial sum,
    /// which would leave it under-reporting its own footprint mid-walk.
    /// </para>
    /// </summary>
    private static async Task<ShardStorageUsage> RefreshShardUsageAsync(
        IShardRootGrain shard, CancellationToken cancellationToken)
    {
        var total = default(ShardStorageUsage);
        string? cursor = null;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var page = await shard.RefreshLeafByteFootprintsBoundedAsync(cursor, total, cancellationToken);
            total = new ShardStorageUsage
            {
                LeafStateBytes = total.LeafStateBytes + page.Usage.LeafStateBytes,
                SnapshotBytes = total.SnapshotBytes + page.Usage.SnapshotBytes,
                LiveKeys = total.LiveKeys + page.Usage.LiveKeys,
            };

            if (page.ResumeFromInclusive is not { } next) return total;
            cursor = next;
        }
    }

    /// <summary>
    /// Reads a WAL partition's logical retained total and its physical
    /// occupancy, returning <c>-1</c> for either that is unavailable.
    /// <para>
    /// Physical is asked for first and falls back to the retained figure when
    /// the provider returns the unsupported sentinel. That fallback is exact,
    /// not approximate, for a backend whose trim deletes rows outright: with
    /// no dead bytes its retained total already is its occupancy. It also
    /// costs such a backend nothing, because the unsupported default returns
    /// without doing any I/O.
    /// </para>
    /// </summary>
    private async Task<(long Retained, long Physical)> GetWalByteSizesAsync(
        IWalShardGrain wal, int partition, CancellationToken cancellationToken)
    {
        try
        {
            var (retained, physical) = await wal.GetByteSizesAsync(cancellationToken);
            return (retained, physical < 0 ? retained : physical);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "WAL byte-size fan-out failed for partition {Partition} in tree {TreeId}", partition, TreeId);
            // Treat a transient WAL fan-out failure as "no data" rather than
            // a wrong zero so the report is flagged Partial by the caller.
            return (-1, -1);
        }
    }
}
