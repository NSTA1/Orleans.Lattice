using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tenancy;

/// <summary>
/// The silo-hosted background service that drives per-tenant usage metering: on a
/// <see cref="TimeProvider"/>-driven cadence it walks each registered tenant's own
/// trees, samples their storage footprint, and rolls the result up into the
/// tenant's per-cluster usage slot through <see cref="TenantUsagePublisher"/>.
/// </summary>
/// <remarks>
/// <para>
/// This is the driver whose absence made every per-tenant quota inert.
/// <see cref="TenantUsagePublisher"/> is documented as "the low-frequency,
/// cadence-driven side of the accounting layer (the caller supplies both the
/// cadence and a monotonic stamp)" - but nothing supplied that cadence, so
/// <see cref="TenantUsagePublisher.RollUpAndPublishAsync"/> was never called
/// outside its own unit tests. With no sample ever landing,
/// <see cref="LatticeTenantAdmissionController"/> permanently took its documented
/// "fail open until the first sample lands" branch, so an authored quota could
/// never be breached however small it was set.
/// </para>
/// <para>
/// A tenant's trees are enumerated with the registry's prefix-scoped overload, so
/// the walk is a bounded range scan over the tenant's own <c>t/{tenant}/</c> key
/// range rather than a read of the whole cluster catalog.
/// </para>
/// <para>
/// Each cycle is wrapped so a transient failure (the storage-usage machinery not
/// yet reachable at start-up, a tree deactivating mid-walk) is logged and retried
/// on the next tick rather than tearing down the silo, mirroring the observability
/// publisher and the rate-limiter lease loop. A cluster with tenancy disabled never
/// registers this service and therefore meters nothing.
/// </para>
/// </remarks>
internal sealed class TenantUsageMeteringService : IHostedService
{
    private readonly ITenantRegistry _registry;
    private readonly TenantUsagePublisher _publisher;
    private readonly TenantOverageMeter _overageMeter;
    private readonly IGrainFactory _grainFactory;
    private readonly TimeProvider _timeProvider;
    private readonly IOptionsMonitor<TenantUsageAccountingOptions> _options;
    private readonly ILogger<TenantUsageMeteringService> _logger;

    private readonly CancellationTokenSource _stopping = new();
    private Task? _loop;

    /// <summary>
    /// Last-known good per-tree usage sample, keyed by tenant and then tree id.
    /// <para>
    /// A tree that fails to sample must not silently vanish from the roll-up.
    /// <see cref="TenantUsagePublisher.RollUpAndPublishAsync"/> sums exactly the
    /// samples it is handed and <i>replaces</i> the tenant's published slot with
    /// that sum, so an omitted tree does not read as "unknown" - it reads as
    /// "zero", and the tenant's measured footprint drops by that tree's entire
    /// contribution. The quota ceiling then effectively rises by the same amount,
    /// and if every tree fails at once (the shape a storage-subsystem overload
    /// takes) the tenant's usage rolls up to nothing and its quota stops binding
    /// altogether - fail-open, precisely when the tenant is pushing enough volume
    /// to break metering in the first place. Retaining the last-known figure keeps
    /// the roll-up conservative instead.
    /// </para>
    /// <para>
    /// Deliberately <b>not</b> aged out. Retention is the fail-closed direction
    /// (it keeps a tenant's accounted usage up, so quotas keep binding), and a TTL
    /// would reintroduce the very fail-open this closes. A tree that is genuinely
    /// gone stops being enumerated and is dropped from the cache by the rebuild
    /// below, so retention cannot outlive the tree it describes.
    /// </para>
    /// <para>
    /// Access is single-threaded: the metering loop awaits one cycle at a time and
    /// each cycle walks tenants sequentially, so a plain dictionary is sufficient
    /// and avoids the concurrent-collection overhead.
    /// </para>
    /// </summary>
    private readonly Dictionary<string, Dictionary<string, CachedTreeSample>> _lastKnownByTenant =
        new(StringComparer.Ordinal);

    /// <summary>
    /// One tree's cached footprint and whether it came from a complete (non-partial)
    /// storage-usage report. Only a complete footprint is ever held across a partial
    /// report (issue #6017); see <c>SampleTenantTreesAsync</c>.
    /// </summary>
    private readonly record struct CachedTreeSample(TreeUsageSample Sample, bool Complete);

    /// <summary>Initializes the metering service over its registry, publisher, and schedule inputs.</summary>
    /// <param name="registry">The tenant registry supplying the tenants to meter. Must not be <c>null</c>.</param>
    /// <param name="publisher">The usage publisher each roll-up is handed to. Must not be <c>null</c>.</param>
    /// <param name="overageMeter">The overage meter each cycle's roll-up is accrued into. Must not be <c>null</c>.</param>
    /// <param name="grainFactory">The grain factory used to sample each tree's footprint. Must not be <c>null</c>.</param>
    /// <param name="timeProvider">The timestamp source backing the metering timer. Must not be <c>null</c>.</param>
    /// <param name="options">The usage-accounting options carrying the cadence. Must not be <c>null</c>.</param>
    /// <param name="logger">The logger for metering-cycle failures. Must not be <c>null</c>.</param>
    /// <exception cref="ArgumentNullException">Any argument is <c>null</c>.</exception>
    public TenantUsageMeteringService(
        ITenantRegistry registry,
        TenantUsagePublisher publisher,
        TenantOverageMeter overageMeter,
        IGrainFactory grainFactory,
        TimeProvider timeProvider,
        IOptionsMonitor<TenantUsageAccountingOptions> options,
        ILogger<TenantUsageMeteringService> logger)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(overageMeter);
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _registry = registry;
        _publisher = publisher;
        _overageMeter = overageMeter;
        _grainFactory = grainFactory;
        _timeProvider = timeProvider;
        _options = options;
        _logger = logger;
    }

    /// <summary>The background metering loop, exposed so a test can await it after <see cref="StopAsync"/>.</summary>
    internal Task? Loop => _loop;

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (_options.CurrentValue.MeterInterval <= TimeSpan.Zero)
        {
            return Task.CompletedTask;
        }

        // Fire-and-forget: the first cycle needs the cluster to be ready, so
        // awaiting it here would stall silo start-up.
        _loop = RunLoopAsync(_stopping.Token);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _stopping.CancelAsync().ConfigureAwait(false);

        if (_loop is { } loop)
        {
            try
            {
                await loop.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Shutdown raced the loop; nothing to drain.
            }
        }
    }

    /// <summary>
    /// The longest wait <see cref="Task.Delay(TimeSpan, TimeProvider, CancellationToken)"/>
    /// accepts: <c>0xFFFFFFFE</c> milliseconds, about 49.7 days. A longer
    /// <see cref="TenantUsageAccountingOptions.MeterInterval"/> is clamped to it
    /// rather than handed to the delay, which would throw
    /// <see cref="ArgumentOutOfRangeException"/> out of the loop and end metering
    /// for the life of the silo.
    /// </summary>
    internal static readonly TimeSpan MaxMeterDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    /// <summary>
    /// Resolves the wait before the next metering cycle from the live
    /// <see cref="TenantUsageAccountingOptions.MeterInterval"/>, re-read every cycle
    /// so an options reload takes effect. Returns <c>null</c> when the interval is
    /// zero or negative, which disables metering exactly as it does at
    /// <see cref="StartAsync"/>; otherwise the interval clamped to
    /// <see cref="MaxMeterDelay"/>.
    /// </summary>
    /// <returns>The wait before the next cycle, or <c>null</c> when metering is disabled.</returns>
    internal TimeSpan? ResolveMeterDelay()
    {
        var interval = _options.CurrentValue.MeterInterval;
        if (interval <= TimeSpan.Zero)
        {
            return null;
        }

        return interval > MaxMeterDelay ? MaxMeterDelay : interval;
    }

    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            // A reload to a non-positive interval stops the loop rather than
            // delaying by it: TimeSpan.Zero would re-meter every tenant back to
            // back with no pause, and any other negative value throws out of the
            // delay.
            if (ResolveMeterDelay() is not { } delay)
            {
                return;
            }

            try
            {
                await Task.Delay(delay, _timeProvider, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            try
            {
                await MeterOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                // Metering is a best-effort accounting cycle: a transient failure
                // must not fault the silo, and the next tick retries from scratch.
                _logger.LogWarning(ex, "Tenant usage metering cycle failed; retrying on the next tick.");
            }
        }
    }

    /// <summary>
    /// Runs one metering cycle over every registered tenant. Exposed internally so a
    /// test can drive a single deterministic pass without the timer.
    /// </summary>
    internal async Task MeterOnceAsync(CancellationToken cancellationToken)
    {
        // Metering is infrastructure: it reads the registry and each tree's usage on
        // the tenant's behalf, so it runs system-origin and is not itself gated or
        // pruned to whichever tenant happens to be ambient.
        using var origin = LatticeSystemOrigin.Enter();
        using var noTenant = LatticeActiveTenantContext.With(null);

        var seenTenants = new HashSet<string>(StringComparer.Ordinal);

        await foreach (var record in _registry.ListAsync(cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();

            var tenant = record.Id;
            if (tenant.Value is null || tenant.IsDefault)
            {
                // The reserved default tenant is unbounded and cannot be given
                // quotas, so metering it would publish a slot nothing consults.
                continue;
            }

            seenTenants.Add(tenant.Value);

            // Per-tenant containment. Every await below reaches storage - a
            // prefix scan of the tenant's trees, a usage publish, and an overage
            // accrual that can raise an optimistic-concurrency conflict on the
            // overage record - and an escaping exception would abandon the rest
            // of the pass, skipping every tenant after this one and the prune
            // below with it. That is a cross-tenant failure: admission is driven
            // by the samples this pass publishes, so one tenant able to fault its
            // own accrual (by contending on its own overage record) could stop
            // its neighbours' ceilings being enforced at all. Isolate the failure
            // to the tenant that caused it and carry on; the next tick retries.
            //
            // Cancellation is not contained - it must abort the whole pass.
            try
            {
                var samples = await SampleTenantTreesAsync(tenant, cancellationToken).ConfigureAwait(false);
                await _publisher
                    .RollUpAndPublishAsync(tenant, samples, HybridLogicalClock.Tick(HybridLogicalClock.Zero), cancellationToken)
                    .ConfigureAwait(false);

                // Accrue this tick's overage against the tenant's declared caps.
                //
                // TenantOverageMeter carries the same "cadence-driven side ... the
                // caller supplies the cadence" contract the publisher above does, but
                // nothing ever supplied that cadence: it was registered in DI and
                // unit-tested with no production caller, so ITenantOverageBilling
                // reported nothing however far past quota a tenant ran. This is that
                // missing driver.
                //
                // Deliberately NOT conditioned on the publish above returning true.
                // The meter is a Riemann sum, so it must integrate every tick, whereas
                // a publish is suppressed by UsagePublishHysteresis whenever the
                // footprint has barely moved - which is exactly the shape of a tenant
                // sitting steadily over its cap. Gating accrual on the publish would
                // stop billing the sustained overage the meter exists to capture.
                await _overageMeter
                    .AccrueAsync(tenant, LocalUsageSample.RollUp(samples), record.Quotas, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Tenant usage metering failed for tenant {TenantId}; the remaining tenants in this pass are unaffected and the next tick retries.",
                    tenant.Value);
            }
        }

        // Only after a complete pass: a cycle that faulted part-way has not proved
        // a tenant absent, and pruning on that evidence would discard retained
        // footprints the next cycle still needs.
        PruneRetainedTenants(seenTenants);
    }

    private async Task<IReadOnlyCollection<TreeUsageSample>> SampleTenantTreesAsync(
        TenantId tenant,
        CancellationToken cancellationToken)
    {
        var registry = _grainFactory.GetLatticeRegistry();

        // Prefix-scoped: a bounded range scan over the tenant's own contiguous key
        // range rather than a read of the whole cluster catalog.
        var listedTreeIds = await registry
            .GetAllTreeIdsAsync(LatticeTenantTrees.ComposePrefix(tenant))
            .ConfigureAwait(false);

        // A tenant's quota counts logical trees, so the physical copies that back
        // one (a resize's or replication bootstrap's {tree}/resized/{op}, schema
        // remediation's {tree}/remediated/{op}, a restore shadow) are excluded:
        // the logical id's report already resolves through its alias to the copy
        // it serves from, so counting the copy too adds a tree and its bytes twice.
        var treeIds = await ExcludeDerivedCopiesAsync(registry, listedTreeIds).ConfigureAwait(false);

        _lastKnownByTenant.TryGetValue(tenant.Value, out var lastKnown);

        // The rebuilt cache doubles as the pruning mechanism: it is populated only
        // from the trees this cycle actually enumerated and still owns, so a tree
        // that was deleted or reassigned drops out without a separate sweep and
        // the cache stays bounded by the tenant's live tree count.
        var current = new Dictionary<string, CachedTreeSample>(treeIds.Count, StringComparer.Ordinal);
        var samples = new List<TreeUsageSample>(treeIds.Count);
        var retained = 0;
        for (var offset = 0; offset < treeIds.Count; offset += BoundedFanOut.DefaultWidth)
        {
            var start = offset;
            var results = await BoundedFanOut.RunAsync(
                Math.Min(BoundedFanOut.DefaultWidth, treeIds.Count - start),
                BoundedFanOut.DefaultWidth,
                slot => ReadAsync(treeIds[start + slot]),
                cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            for (var slot = 0; slot < results.Length; slot++)
            {
                var (sample, cached, wasRetained) = results[slot];
                if (sample is null || cached is null)
                {
                    continue;
                }

                samples.Add(sample.Value);
                current[treeIds[start + slot]] = cached.Value;
                if (wasRetained)
                {
                    retained++;
                }
            }
        }

        _lastKnownByTenant[tenant.Value] = current;

        if (retained > 0)
        {
            // Summarised once per tenant per cycle rather than once per tree, so a
            // broad storage-subsystem failure does not itself become a log flood.
            _logger.LogWarning(
                "Tenant usage metering retained the last-known footprint for {RetainedCount} of "
                + "{TreeCount} tree(s) for tenant '{Tenant}' because they could not be sampled; "
                + "the published usage may be stale but is not under-counted.",
                retained,
                current.Count,
                tenant);
        }

        return samples;

        async Task<(TreeUsageSample? Sample, CachedTreeSample? Cached, bool Retained)> ReadAsync(string treeId)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Ownership is confirmed structurally: the prefix is a performance hint,
            // and this check is what decides whether a tree counts toward the tenant.
            if (!LatticeTenantTrees.TryGetTenant(treeId, out var owner) || !owner.Equals(tenant))
            {
                return (null, null, false);
            }

            try
            {
                var usage = await _grainFactory
                    .GetGrain<ILatticeStorageUsage>(treeId)
                    .GetReportAsync(forceRefresh: false, cancellationToken)
                    .ConfigureAwait(false);

                // The key and memory figures are activation-scoped: a shard root
                // reports zero for them until every leaf has republished its
                // footprint on a commit boundary, which a tenant that is not
                // actively writing never triggers. The byte figure is unaffected
                // because it adds durable WAL retention, so a tree that genuinely
                // holds data but reports no keys and no leaf bytes is displaying a
                // cold cache, not an empty tree. Admitting on that reading is the
                // fail-open this re-anchor closes: maxKeys and maxMemoryBytes
                // would never bind after a routine reactivation (Orleans collects
                // idle grains, so this needs no restart or fault to happen).
                if (IsColdFootprint(usage))
                {
                    usage = await _grainFactory
                        .GetGrain<ILatticeStorageUsage>(treeId)
                        .GetReportAsync(forceRefresh: true, cancellationToken)
                        .ConfigureAwait(false);
                }

                var sample = new TreeUsageSample(
                    bytes: usage.TotalBytes,
                    keys: usage.LiveKeys,
                    memoryBytes: usage.LeafStateBytes);
                if (!usage.Partial)
                {
                    return (sample, new CachedTreeSample(sample, Complete: true), false);
                }

                // A partial report is a lower bound: a surface that did not
                // answer contributes nothing to it (issue #6017). Publishing it in
                // place of the tree's last complete footprint could shrink the
                // tenant's accounted usage and lift its quota ceiling, so against a
                // held complete footprint each figure is the larger of the two:
                // never lower than the complete reading, and still following growth
                // the lower bound already shows. Only a complete footprint is held
                // across a partial report, so a tree that reports partial every
                // time is metered from its partial figures as before rather than
                // frozen at its first reading.
                if (lastKnown is not null
                    && lastKnown.TryGetValue(treeId, out var held)
                    && held.Complete)
                {
                    var raised = new TreeUsageSample(
                        bytes: Math.Max(held.Sample.Bytes, sample.Bytes),
                        keys: Math.Max(held.Sample.Keys, sample.Keys),
                        memoryBytes: Math.Max(held.Sample.MemoryBytes, sample.MemoryBytes));
                    return (raised, held, false);
                }

                return (sample, new CachedTreeSample(sample, Complete: false), false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // One unreadable tree must not abandon the whole tenant's roll-up.
                // It contributes its last-known figure rather than nothing, so an
                // unreadable tree cannot quietly shrink the tenant's accounted
                // footprint and lift its quota ceiling (see _lastKnownByTenant).
                // A tree that has never been sampled has nothing to retain and is
                // the one case that still contributes nothing - it has no footprint
                // on record to under-count.
                _logger.LogDebug(
                    ex,
                    "Tenant usage metering could not sample tree '{TreeId}' for tenant '{Tenant}'.",
                    treeId,
                    tenant);
                return lastKnown is not null && lastKnown.TryGetValue(treeId, out var previous)
                    ? (previous.Sample, previous, true)
                    : (null, null, false);
            }
        }
    }

    /// <summary>
    /// Removes the physical copies that back a logical tree from a tenant's
    /// enumerated tree ids, leaving only the trees the tenant actually owns as
    /// logical trees. A copy is recognised by its registry provenance
    /// (<c>DerivedFrom</c> or <c>RestoreShadowOfTreeId</c> naming another tree),
    /// and, for rows that predate that provenance or when the batched entry read
    /// fails, by the derived-copy name shape: a <c>resized/</c> or
    /// <c>remediated/</c> segment directly beneath another enumerated id.
    /// </summary>
    internal static async Task<IReadOnlyList<string>> ExcludeDerivedCopiesAsync(
        ILatticeRegistry registry,
        IReadOnlyList<string> treeIds)
    {
        if (treeIds.Count == 0)
        {
            return treeIds;
        }

        Dictionary<string, BPlusTree.State.TreeRegistryEntry>? entries = null;
        try
        {
            entries = await registry.GetEntriesAsync(treeIds).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Provenance is a refinement: the name-shape test below still drops
            // every resize and remediation copy, so a failed read degrades to it.
        }

        var listed = new HashSet<string>(treeIds, StringComparer.Ordinal);
        var kept = new List<string>(treeIds.Count);
        foreach (var treeId in treeIds)
        {
            if (!IsDerivedCopy(treeId, entries, listed))
            {
                kept.Add(treeId);
            }
        }

        return kept;
    }

    private static bool IsDerivedCopy(
        string treeId,
        Dictionary<string, BPlusTree.State.TreeRegistryEntry>? entries,
        HashSet<string> listed)
    {
        if (entries is not null && entries.TryGetValue(treeId, out var entry))
        {
            if (IsOtherTree(entry.DerivedFrom, treeId) || IsOtherTree(entry.RestoreShadowOfTreeId, treeId))
            {
                return true;
            }
        }

        return HasDerivedCopySegment(treeId, "/resized/", listed)
            || HasDerivedCopySegment(treeId, "/remediated/", listed);

        static bool IsOtherTree(string? logicalTreeId, string treeId) =>
            !string.IsNullOrEmpty(logicalTreeId) && !string.Equals(logicalTreeId, treeId, StringComparison.Ordinal);
    }

    private static bool HasDerivedCopySegment(string treeId, string marker, HashSet<string> listed)
    {
        var index = treeId.LastIndexOf(marker, StringComparison.Ordinal);
        return index > 0 && listed.Contains(treeId[..index]);
    }

    /// <summary>
    /// Drops retained samples for tenants that are no longer registered, so a
    /// deleted tenant cannot pin its footprint in memory indefinitely. Mirrors the
    /// per-tree pruning that rebuilding each tenant's map already performs.
    /// </summary>
    private void PruneRetainedTenants(HashSet<string> seenTenants)
    {
        if (_lastKnownByTenant.Count == seenTenants.Count)
        {
            return;
        }

        foreach (var key in _lastKnownByTenant.Keys.Where(k => !seenTenants.Contains(k)).ToList())
        {
            _lastKnownByTenant.Remove(key);
        }
    }

    /// <summary>
    /// Returns <c>true</c> when a usage report shows the signature of a cold
    /// activation-scoped cache: no live keys and no leaf-state bytes, yet a
    /// non-zero total.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="TreeStorageUsageReport.LiveKeys"/> and
    /// <see cref="TreeStorageUsageReport.LeafStateBytes"/> are summed from each
    /// shard root's in-memory totals, which reset on reactivation and are rebuilt
    /// only as leaves republish on commit boundaries.
    /// <see cref="TreeStorageUsageReport.TotalBytes"/> also adds durable WAL
    /// retention, so it survives. A tree holding real data therefore reports the
    /// combination below precisely when the cached figures are stale.
    /// </para>
    /// <para>
    /// The cost of re-anchoring is self-limiting. A large tree re-anchors once and
    /// then reports non-zero, so it never matches again for that activation; the
    /// only repeat cost falls on a tree that is genuinely empty but still retains
    /// WAL, and walking an empty tree is cheap. That is why this is a targeted
    /// re-anchor rather than forcing a deep walk on every cycle.
    /// </para>
    /// </remarks>
    private static bool IsColdFootprint(TreeStorageUsageReport usage)
        => usage.LiveKeys == 0 && usage.LeafStateBytes == 0 && usage.TotalBytes > 0;
}
