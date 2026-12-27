using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Orleans.Configuration;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Resolves the effective <see cref="LatticeOptions"/> for a given tree by
/// merging the non-structural configuration from
/// <c>IOptionsMonitor&lt;LatticeOptions&gt;</c> with the registry-pinned
/// structural fields (<c>MaxLeafKeys</c>, <c>MaxInternalChildren</c>,
/// <c>ShardCount</c>) stored on <see cref="State.TreeRegistryEntry"/>.
/// <para>
/// Every grain that needs structural sizing goes through this resolver; the
/// registry is the single source of truth for the fields it pins. A user tree
/// without a complete pin does not fault the resolve. When the registry has no
/// row for the tree, or its row lacks any of the three structural fields,
/// <see cref="ResolveAsync"/> calls <see cref="ILatticeRegistry.RegisterAndGetEntryAsync"/>
/// inside the registry read it shares with concurrent resolves of the same
/// tree, returning the effective entry in that same grain call. Registration
/// is idempotent: it seeds a <em>new</em> row with the <see cref="LatticeConstants"/> structural defaults
/// and the then-current <see cref="LatticeOptions.WalPartitions"/> as the WAL
/// partition pin, but leaves an existing row untouched, so a field missing
/// from an existing row is never written back. A structural field still
/// missing after registration resolves to its <see cref="LatticeConstants"/>
/// default for that call, and a missing WAL partition pin resolves to the live
/// <see cref="LatticeOptions.WalPartitions"/> value. Only
/// <see cref="ResolveAsync"/> registers; the single-field fast paths and
/// <see cref="ResolveIfRegisteredAsync"/> are pure reads and never seed a row.
/// A missing row is never seeded for an id whose deletion record holds a
/// completed purge: <see cref="ResolveAsync"/> fails closed for such an id
/// instead (issue #4219).
/// </para>
/// <para>
/// System trees (IDs beginning with <see cref="LatticeConstants.SystemTreePrefix"/>)
/// resolve to the canonical defaults in <see cref="LatticeConstants"/>
/// without consulting the registry, to avoid circular bootstrap. System
/// trees additionally resolve
/// <see cref="LatticeOptions.MaintainProjectionDigest"/> to <c>false</c>
/// unconditionally because system trees are silo-internal metadata that
/// is never replicated across clusters and so the cross-silo drift
/// canary the digest exists to support is not applicable.
/// </para>
/// <para>
/// The per-tree
/// <see cref="State.TreeRegistryEntry.MaintainProjectionDigest"/> override,
/// when present, takes priority over the silo-wide configured value;
/// the per-tree
/// <see cref="State.TreeRegistryEntry.ProjectionDigestPermanentlyDisabled"/>
/// latch, when <c>true</c>, supersedes both and forces <c>false</c>
/// regardless of any other configured value. The latch reflects that
/// the tree has already accepted writes while maintenance was disabled,
/// so re-enabling would expose a stale aggregate through the public
/// digest API - the resolver enforces the one-way semantics rather than
/// pushing the check to every leaf grain.
/// </para>
/// <para>
/// The per-tree
/// <see cref="State.TreeRegistryEntry.MaxCacheValueBytes"/> override, when
/// present, likewise takes priority over the silo-wide configured value; it
/// is folded into the resolved
/// <see cref="LatticeOptions.MaxCacheValueBytes"/> and also exposed through
/// the lightweight <see cref="GetMaxCacheValueBytesAsync(string)"/> fast path
/// the read-through cache drives. Absent on the registry entry, the resolved
/// cap equals the static option exactly.
/// </para>
/// <para>
/// The per-tree
/// <see cref="State.TreeRegistryEntry.WalMaxRetainedBytes"/> override behaves
/// the same way for the advisory WAL retained-byte ceiling: folded into the
/// resolved <see cref="LatticeOptions.WalMaxRetainedBytes"/> and exposed
/// through the lightweight <see cref="GetWalMaxRetainedBytesAsync(string)"/>
/// fast path the WAL garbage collector drives on every pass, so a change lands
/// on the next pass without a silo restart (issue #3333). Absent on the
/// registry entry, the resolved ceiling equals the static option exactly.
/// </para>
/// </summary>
internal sealed class LatticeOptionsResolver(
    IGrainFactory grainFactory,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    ILogger<LatticeOptionsResolver>? logger = null,
    IWalStorageProviderCatalog? walProviderCatalog = null,
    IOptions<SiloMessagingOptions>? siloMessagingOptions = null,
    ISiloStatusOracle? siloStatusOracle = null)
{
    private readonly ILogger _logger = (ILogger?)logger ?? NullLogger.Instance;

    /// <summary>
    /// The Orleans response timeout this silo is configured with, captured
    /// once. Orleans reads this at silo start and does not reload it, so
    /// there is nothing to monitor; when it is not registered - which is the
    /// case in unit tests that construct the resolver directly - the Orleans
    /// default is used, which is what such a silo would have run with anyway.
    /// </summary>
    private readonly TimeSpan _responseTimeout =
        siloMessagingOptions?.Value.ResponseTimeout ?? new SiloMessagingOptions().ResponseTimeout;

    /// <summary>
    /// The Orleans response timeout this silo is configured with. Exposed so a
    /// fan-out that must finish inside one grain call can size its own budget
    /// below the deadline its caller is held to.
    /// </summary>
    internal TimeSpan ResponseTimeout => _responseTimeout;

    /// <summary>
    /// Per-tree cache of the registry-pinned <see cref="LatticeOptions.WalPartitions"/>
    /// value. The pin is established at first <see cref="ILatticeRegistry.RegisterAsync"/>
    /// from the silo's then-current <see cref="LatticeOptions.WalPartitions"/> and is
    /// documented as tree-immutable thereafter (see <see cref="State.TreeRegistryEntry.WalPartitions"/>),
    /// so process-local memoisation is safe even though other resolved fields
    /// remain dynamic via <see cref="IOptionsMonitor{TOptions}"/>. The one
    /// exception is a row that carries no pin (see <see cref="ResolveAsync"/>):
    /// the cached value is then the live option value first read, and a later
    /// runtime change to <see cref="LatticeOptions.WalPartitions"/> does not
    /// reach the cache, although a full resolve of that row reads the live
    /// value afresh.
    /// <para>
    /// The cache exists to elide the per-call <see cref="ILatticeRegistry.GetEntryAsync"/>
    /// grain RPC on the foreground WAL commit path. Without it, every
    /// <see cref="Grains.WalCommitLogWriter.AppendAsync(WalRecord, CancellationToken)"/> serialises through
    /// one turn on the cluster-singleton registry activation before the writer
    /// can fan its append across <c>WalPartitions</c> WAL shards, collapsing
    /// the realised throughput by an order of magnitude on multi-partition
    /// configurations (the WAL-hot-path registry-RPC attribution).
    /// </para>
    /// <para>
    /// Cache is per-resolver-instance (not static) so each silo's activation
    /// owns its own memoisation; tests that instantiate the resolver directly
    /// get a clean cache per fixture without needing a reset hook.
    /// </para>
    /// </summary>
    private readonly ConcurrentDictionary<string, int> _walPartitionsCache = new(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<string, string> _metricTreeIds = new(StringComparer.Ordinal);

    /// <summary>
    /// The default placement pin a tree with no recorded placement resolves to,
    /// shared so observing it allocates nothing. Never mutated: every
    /// <see cref="State.WalPlacementPin"/> transition returns a new pin.
    /// </summary>
    private static readonly State.WalPlacementPin DefaultWalPlacement = State.WalPlacementPin.Create();

    /// <summary>
    /// The WAL placement pin this resolver most recently read for each tree, from
    /// any registry entry or placement read it made (epic #6907, item #6909). Not
    /// a cache that any read is served from: <see cref="GetWalPlacementSnapshotAsync"/>
    /// still reads fresh. It only lets a caller that holds no pin - a replaying
    /// leaf - name the storage target of a partition without a registry round
    /// trip, as of this silo's latest read. Bounded by the trees this silo has
    /// resolved; the latest observation wins.
    /// </summary>
    private readonly ConcurrentDictionary<string, State.WalPlacementPin> _observedWalPlacements = new(StringComparer.Ordinal);

    /// <summary>
    /// The WAL placement pin this silo most recently read for
    /// <paramref name="treeId"/>, without I/O. A system tree always reads the
    /// default pin, which is what the registry-free path resolves it to.
    /// </summary>
    /// <param name="treeId">The physical tree.</param>
    /// <param name="pin">The observed pin when the method returns <see langword="true"/>.</param>
    /// <returns><see langword="false"/> when no registry entry or pin has been read for the tree yet.</returns>
    internal bool TryGetObservedWalPlacement(string treeId, out State.WalPlacementPin pin)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            pin = DefaultWalPlacement;
            return true;
        }

        return _observedWalPlacements.TryGetValue(treeId, out pin!);
    }

    private void ObserveWalPlacement(string treeId, State.TreeRegistryEntry? entry)
    {
        if (entry is not null)
            ObserveWalPlacement(treeId, entry.WalPlacement ?? DefaultWalPlacement);
    }

    private void ObserveWalPlacement(string treeId, State.WalPlacementPin? pin)
    {
        if (pin is not null)
            _observedWalPlacements[treeId] = pin;
    }

    /// <summary>
    /// Returns the creation-time logical identity already loaded for a physical
    /// tree. This never performs I/O and does not follow mutable aliases.
    /// </summary>
    internal string GetMetricTreeId(string treeId) =>
        _metricTreeIds.TryGetValue(treeId, out var logicalTreeId) ? logicalTreeId : treeId;

    /// <summary>
    /// Loads metric provenance without registering a missing tree. Call at
    /// activation or birth, before publishing metrics; retain the returned id
    /// for retired-copy maintenance even after the registry row is removed.
    /// System trees bypass the registry to avoid bootstrap recursion.
    /// </summary>
    internal async ValueTask<string> ResolveMetricTreeIdAsync(string treeId)
    {
        if (string.IsNullOrEmpty(treeId) ||
            treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            return treeId;
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        ObserveRegistryEntry(treeId, entry);
        return GetMetricTreeId(treeId);
    }

    /// <summary>
    /// Reads fresh activation provenance and the immutable WAL partition pin
    /// together, without registering a missing or purged tree. A previously
    /// cached partition count still wins, including for a legacy unpinned row.
    /// Placement and move-fence resolution remain separate fresh reads.
    /// </summary>
    internal async ValueTask<(string MetricTreeId, int WalPartitions)> ResolveWalActivationMetadataAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            return (treeId, LatticeConstants.DefaultSystemTreeWalPartitions);

        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        ObserveRegistryEntry(treeId, entry);
        var partitions = _walPartitionsCache.TryGetValue(treeId, out var cached)
            ? cached
            : CacheWalPartitions(treeId, entry);
        return (GetMetricTreeId(treeId), partitions);
    }

    private void ObserveRegistryEntry(string treeId, State.TreeRegistryEntry? entry)
    {
        CacheMetricTreeId(treeId, entry);
        ObserveWalPlacement(treeId, entry);
    }

    private void CacheMetricTreeId(string treeId, State.TreeRegistryEntry? entry)
    {
        // Refresh at activation/birth, so reusing a purged id cannot inherit the
        // prior lifetime's provenance. Absence retains known retired-copy identity.
        if (entry is not null)
            _metricTreeIds[treeId] = entry.DerivedFrom ?? treeId;
    }

    /// <summary>
    /// Registry reads for a tree that are in flight right now, so that
    /// concurrent resolvers share one round trip instead of queueing one each
    /// behind the registry singleton.
    /// <para>
    /// <b>This is not a cache and deliberately not one.</b> An entry lives only
    /// for the duration of the round trip it represents and is removed before
    /// its result is published, so a caller arriving after a flight completes
    /// starts a fresh one. Nothing is retained, so there is no staleness window,
    /// no invalidation, and - the reason this shape was chosen over a cache - no
    /// expiry constant to fit to a particular host. It also leaves
    /// <see cref="State.TreeRegistryEntry.MaxCacheValueBytes"/> honestly
    /// runtime-mutable, which a memoising cache would silently freeze; callers
    /// that share a flight observe one instant's value, which is already
    /// indistinguishable from the single read they would each have made.
    /// </para>
    /// <para>
    /// <b>Why activation needs this.</b> <see cref="ILatticeRegistry"/> is a
    /// non-reentrant cluster singleton, so N concurrent
    /// <see cref="ILatticeRegistry.GetEntryAsync"/> calls take N turns in
    /// series. Every cold leaf activation resolves options exactly once, so a
    /// cold start with N leaves queues N serialised round trips inside each
    /// leaf's activation deadline; past a few thousand leaves the leaves at the
    /// back of that queue are cancelled before they are served. The failure is
    /// self-reinforcing, because a leaf cancelled during activation captures no
    /// snapshot and therefore returns cold - and so re-queues - on the next
    /// start. Coalescing collapses the burst to one round trip, which is what
    /// breaks the loop. The same amplification was already identified and fixed
    /// for the foreground commit path by <see cref="_walPartitionsCache"/>
    /// above; the activation path was still paying it in full.
    /// </para>
    /// <para>
    /// Per-resolver-instance rather than static, matching
    /// <see cref="_walPartitionsCache"/>, so each silo owns its own coalescing
    /// and fixtures that construct the resolver directly start clean.
    /// </para>
    /// </summary>
    private readonly ConcurrentDictionary<string, Task<State.TreeRegistryEntry?>> _inFlightRegistryReads =
        new(StringComparer.Ordinal);

    /// <summary>
    /// The silo's bound on how many registry round trips may be in flight at
    /// once, and the batching that falls out of it.
    /// <para>
    /// <b>Why this is a second mechanism and not a duplicate of
    /// <see cref="_inFlightRegistryReads"/>.</b> That coalescer collapses the
    /// concurrent readers of <em>one</em> tree into one round trip, which removes
    /// the <c>x (per-tree background services)</c> factor from the cold-start
    /// cost. It does nothing to the other factor: K trees resolving at once still
    /// start K flights, so the peak fan-in onto the singleton registry activation
    /// remained proportional to the tree count. The gate bounds that second
    /// factor, and the two compose - per-tree coalescing first, then a
    /// tree-count-independent bound on whatever distinct reads survive it.
    /// </para>
    /// <para>
    /// Per-resolver-instance, matching the caches above, so each silo owns its
    /// own bound.
    /// </para>
    /// </summary>
    private readonly RegistryFanInGate _registryReads = new(grainFactory, siloStatusOracle);

    /// <summary>
    /// The silo's bounded registry read path, for the per-tree background
    /// services that read the registry directly rather than through resolved
    /// options.
    /// <para>
    /// Exposed here because this resolver is already the front door every such
    /// service holds, and because the bound is only a bound if every cold-start
    /// reader passes through the same one. A service that kept its own
    /// <see cref="ILatticeRegistry"/> reference for a point read would reopen
    /// exactly the unbounded fan-in the gate exists to close.
    /// </para>
    /// </summary>
    internal RegistryFanInGate RegistryReads => _registryReads;

    /// <summary>
    /// Reads <paramref name="treeId"/>'s registry entry, joining the read
    /// already in flight for that tree when there is one. Seeding a missing
    /// structural pin happens inside the shared flight, so a cold start seeds
    /// once rather than once per activation.
    /// </summary>
    private Task<State.TreeRegistryEntry?> FetchRegistryEntryCoalescedAsync(string treeId)
    {
        if (_inFlightRegistryReads.TryGetValue(treeId, out var joined))
        {
            return joined;
        }

        var flight = new TaskCompletionSource<State.TreeRegistryEntry?>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var winner = _inFlightRegistryReads.GetOrAdd(treeId, flight.Task);
        if (!ReferenceEquals(winner, flight.Task))
        {
            return winner;
        }

        _ = RunFlightAsync();
        return flight.Task;

        async Task RunFlightAsync()
        {
            try
            {
                var entry = await FetchRegistryEntryAsync(treeId).ConfigureAwait(false);

                // Retire the flight BEFORE publishing its result. A caller that
                // arrives after this point must start a fresh read rather than
                // join a completed one, which is what keeps the shared round
                // trip from behaving as a zero-length cache.
                _inFlightRegistryReads.TryRemove(
                    new KeyValuePair<string, Task<State.TreeRegistryEntry?>>(treeId, flight.Task));
                flight.TrySetResult(entry);
            }
            catch (Exception ex)
            {
                _inFlightRegistryReads.TryRemove(
                    new KeyValuePair<string, Task<State.TreeRegistryEntry?>>(treeId, flight.Task));

                // Every joined caller observes the same fault, exactly as it
                // would have observed its own. Sharing a failure is not new
                // behaviour: the alternative is N identical failures against a
                // registry that is already not answering.
                flight.TrySetException(ex);
            }
        }
    }

    private async Task<State.TreeRegistryEntry?> FetchRegistryEntryAsync(string treeId)
    {
        var registry = grainFactory.GetLatticeRegistry();
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
#if LATTICE_DIAG
        // DIAG-PATH1: record every resolve so we can see when entry transitions to defaults.
        // Note this now emits once per FLIGHT rather than once per caller, because
        // callers that join an in-flight read never reach here.
        try
        {
            Orleans.Lattice.BPlusTree.Grains.DiagSink.Write(
                $"resolve-pre treeId={treeId} entry={(entry is null ? "null" : $"{{mlk={entry.MaxLeafKeys},mic={entry.MaxInternalChildren},sc={entry.ShardCount}}}")}");
        }
        catch { }
#endif
        if (entry is null ||
            entry.MaxLeafKeys is null ||
            entry.MaxInternalChildren is null ||
            entry.ShardCount is null)
        {
            // Lazy first-use seeding: every user tree must have a
            // structural pin, but callers should not have to register
            // explicitly for simple scenarios. RegisterAndGetEntryAsync is
            // idempotent: it fills nulls with LatticeConstants defaults
            // only when it creates the row, and is a no-op for a row
            // that already exists, so an existing row missing a field
            // stays incomplete and ResolveAsync falls back to the
            // LatticeConstants default for that field on every resolve.
            //
            // A missing row is seeded only for an id that was never purged
            // (issue #4219): this is a read, and creating the row of a purged
            // tree here would silently undo the purge for every later caller.
            if (entry is null)
                await PurgedTreeRegistrationGuard.ThrowIfPurgedAsync(grainFactory, treeId).ConfigureAwait(false);
            var registration = await registry.RegisterAndGetEntryAsync(treeId, entry).ConfigureAwait(false);
            entry = registration.Entry ?? entry;
#if LATTICE_DIAG
            try
            {
                Orleans.Lattice.BPlusTree.Grains.DiagSink.Write(
                    $"resolve-post-register treeId={treeId} entry={(entry is null ? "null" : $"{{mlk={entry.MaxLeafKeys},mic={entry.MaxInternalChildren},sc={entry.ShardCount}}}")}");
            }
            catch { }
#endif
        }

        ObserveRegistryEntry(treeId, entry);
        return entry;
    }

    /// <summary>
    /// Trees for which a "configured = true but latched-disabled" warning
    /// has already been logged. Re-resolving the same tree must not spam
    /// the log on every grain activation; the warning is informational
    /// and the latch semantics are unconditional.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> WarnedLatchedTrees = new(StringComparer.Ordinal);

    /// <summary>
    /// Trees for which a "configured CompactionShardTickInterval below floor"
    /// warning has already been logged. Re-resolving the same tree must not
    /// spam the log on every grain activation; the warning is informational
    /// and the clamp is unconditional.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> WarnedClampedTickIntervalTrees = new(StringComparer.Ordinal);

    /// <summary>
    /// Trees for which a "configured CompactionLeafBatchSize below floor"
    /// warning has already been logged. Re-resolving the same tree must not
    /// spam the log on every grain activation; the warning is informational
    /// and the clamp is unconditional.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> WarnedClampedLeafBatchSizeTrees = new(StringComparer.Ordinal);

    /// <summary>
    /// Trees for which a "leaf hydration budget does not bound a splittable
    /// leaf" advisory has already been logged. Re-resolving the same tree must
    /// not spam the log on every grain activation; the advisory is
    /// informational and nothing is clamped.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> WarnedHydrationBudgetTrees = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether <paramref name="options"/> configures a leaf hydration residency
    /// budget that cannot bound the peak footprint of a leaf large enough to be
    /// split on bytes (issue #2836).
    /// <para>
    /// The leaf's read, digest and freeze seams walk bounded key windows rather
    /// than the whole-cache view. Windowing bounds the peak only because
    /// <c>LeafEntryCache.TrimToBudget</c> can evict a window once the walk has
    /// moved past it, and it evicts only while the resident footprint exceeds
    /// the budget. A budget that is unbounded, or that is not materially
    /// smaller than the leaf, therefore evicts nothing: the walk is windowed in
    /// shape and whole-leaf in cost, and since issue #2843 retained the frame
    /// across a completed ranged hydration the frame's bytes sit on top of a
    /// fully resident leaf rather than being released by the detach that used
    /// to follow. The degradation is silent - every converted seam still
    /// returns the right answer, and a fixture whose corpus exceeds the budget
    /// cannot observe the regime at all.
    /// </para>
    /// <para>
    /// Three conjuncts, each load-bearing. Partial hydration off means there is
    /// no frame and no windowing to undermine. A disarmed byte bound
    /// (<c>MaxLeafBytes</c> of 0) means leaves split on key count alone, so
    /// there is no byte threshold to compare a budget against. And the
    /// comparison itself is a tenth of the threshold - "within roughly an order
    /// of magnitude" - written as a division rather than
    /// <c>budget * 10 &gt;= threshold</c> so an extreme configured budget
    /// cannot overflow the multiplication and silently invert the test.
    /// </para>
    /// </summary>
    /// <param name="options">The silo-wide configured options for the tree.</param>
    internal static bool LeafHydrationBudgetUnderminesWindowing(LatticeOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (!options.LeafPartialHydrationEnabled || options.MaxLeafBytes <= 0)
        {
            return false;
        }

        return options.LeafHydrationResidentBytes <= 0
            || options.LeafHydrationResidentBytes >= options.MaxLeafBytes / 10;
    }

    /// <summary>
    /// Fast-path resolver for the WAL <see cref="LatticeOptions.WalPartitions"/>
    /// pin only. Returns the cached value when present; on a miss, performs one
    /// registry read (a pure read that never seeds a row), caches the pin it
    /// finds - or, when there is no row or the row carries no pin, the live
    /// <see cref="LatticeOptions.WalPartitions"/> value, the same fallback
    /// <see cref="ResolveAsync"/> applies - and returns it.
    /// <para>
    /// Intended for hot-path producers (the foreground commit-log writer)
    /// that need the partition count to route an append and nothing else.
    /// Callers that need the full <see cref="ResolvedLatticeOptions"/> record
    /// (admin grains, activation-time materialiser) continue to use
    /// <see cref="ResolveAsync"/>; that method also populates this cache as a
    /// side effect so a tree that has been touched by any caller becomes
    /// fast-path-eligible for subsequent writer calls.
    /// </para>
    /// <para>
    /// System trees (IDs beginning with <see cref="LatticeConstants.SystemTreePrefix"/>)
    /// resolve synchronously to <see cref="LatticeConstants.DefaultSystemTreeWalPartitions"/>
    /// without touching the registry or the cache - matching the
    /// <see cref="ResolveAsync"/> branch and avoiding bootstrap cycles for the
    /// registry tree's own routing.
    /// </para>
    /// </summary>
    public ValueTask<int> GetWalPartitionsAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return new ValueTask<int>(LatticeConstants.DefaultSystemTreeWalPartitions);
        }
        if (_walPartitionsCache.TryGetValue(treeId, out var cached))
        {
            return new ValueTask<int>(cached);
        }
        return new ValueTask<int>(LoadWalPartitionsSlowAsync(treeId));
    }

    private async Task<int> LoadWalPartitionsSlowAsync(string treeId)
    {
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        ObserveRegistryEntry(treeId, entry);
        return CacheWalPartitions(treeId, entry);
    }

    private int CacheWalPartitions(string treeId, State.TreeRegistryEntry? entry)
    {
        var baseOptions = optionsMonitor.Get(treeId);
        var partitions = entry?.WalPartitions ?? baseOptions.WalPartitions;
        // First writer wins the cache slot; if a racing ResolveAsync
        // populates it concurrently (with an identical value whenever both
        // read a pinned row, since the pin is tree-immutable) the TryAdd
        // here is a no-op and we return the racing winner's value. Using
        // TryAdd avoids overwriting a value installed by ResolveAsync that
        // may have run the lazy-register seam.
        _walPartitionsCache.TryAdd(treeId, partitions);
        return _walPartitionsCache.TryGetValue(treeId, out var afterRace) ? afterRace : partitions;
    }

    /// <summary>
    /// Fast-path resolver for the effective
    /// <see cref="LatticeOptions.MaxCacheValueBytes"/> read-through-cache
    /// payload cap only. Returns the per-tree runtime override
    /// (<see cref="State.TreeRegistryEntry.MaxCacheValueBytes"/>) when one is
    /// pinned, otherwise the silo-wide static
    /// <c>IOptionsMonitor&lt;LatticeOptions&gt;</c> value. A <c>null</c> result
    /// means the mirror is unbounded (the default).
    /// <para>
    /// Intended for <see cref="Grains.LeafCacheGrain"/>, which re-resolves the
    /// cap on each cache refresh so a runtime override change is honoured on a
    /// warm activation. Unlike <see cref="ResolveAsync"/> this does <em>not</em>
    /// allocate a full <see cref="ResolvedLatticeOptions"/> record and does
    /// <em>not</em> seed a missing registry row (it is a pure read), so the cap
    /// lookup stays allocation-light and side-effect free. The override is
    /// runtime-mutable, so - unlike the tree-immutable WAL partition pin - the
    /// value is never memoised: each call reads the registry fresh.
    /// </para>
    /// <para>
    /// System trees (IDs beginning with
    /// <see cref="LatticeConstants.SystemTreePrefix"/>) resolve synchronously to
    /// the static option without touching the registry, matching the
    /// <see cref="ResolveAsync"/> branch and avoiding the registry-tree
    /// bootstrap cycle.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose effective cache-value cap to resolve.</param>
    public ValueTask<long?> GetMaxCacheValueBytesAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return new ValueTask<long?>(optionsMonitor.Get(treeId).MaxCacheValueBytes);
        }
        return new ValueTask<long?>(LoadMaxCacheValueBytesSlowAsync(treeId));
    }

    private async Task<long?> LoadMaxCacheValueBytesSlowAsync(string treeId)
    {
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        var baseOptions = optionsMonitor.Get(treeId);
        return entry?.MaxCacheValueBytes ?? baseOptions.MaxCacheValueBytes;
    }

    /// <summary>
    /// Fast-path resolver for the effective
    /// <see cref="LatticeOptions.WalMaxRetainedBytes"/> advisory WAL
    /// retained-byte ceiling only. Returns the per-tree runtime override
    /// (<see cref="State.TreeRegistryEntry.WalMaxRetainedBytes"/>) when one is
    /// pinned, otherwise the silo-wide static
    /// <c>IOptionsMonitor&lt;LatticeOptions&gt;</c> value. A <c>null</c> result
    /// means the advisory byte-pressure policy is disabled (the default).
    /// <para>
    /// Intended for <c>LatticeWalGc.RunOnceAsync</c>, which re-resolves the
    /// ceiling on every garbage-collection pass so a runtime override change is
    /// honoured on the next pass without a restart. Unlike
    /// <see cref="ResolveAsync"/> this does <em>not</em> allocate a full
    /// <see cref="ResolvedLatticeOptions"/> record and does <em>not</em> seed a
    /// missing registry row (it is a pure read), so the per-pass ceiling lookup
    /// stays allocation-light and side-effect free. The override is
    /// runtime-mutable, so - unlike the tree-immutable WAL partition pin - the
    /// value is never memoised: each call reads the registry fresh. That is the
    /// whole point of the override, so memoising it here would silently restore
    /// the restart requirement it exists to remove.
    /// </para>
    /// <para>
    /// System trees (IDs beginning with
    /// <see cref="LatticeConstants.SystemTreePrefix"/>) resolve synchronously to
    /// the static option without touching the registry, matching the
    /// <see cref="ResolveAsync"/> branch and avoiding the registry-tree
    /// bootstrap cycle.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose effective WAL retained-byte ceiling to resolve.</param>
    public ValueTask<long?> GetWalMaxRetainedBytesAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return new ValueTask<long?>(optionsMonitor.Get(treeId).WalMaxRetainedBytes);
        }
        return new ValueTask<long?>(LoadWalMaxRetainedBytesSlowAsync(treeId));
    }

    private async Task<long?> LoadWalMaxRetainedBytesSlowAsync(string treeId)
    {
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        var baseOptions = optionsMonitor.Get(treeId);
        return entry?.WalMaxRetainedBytes ?? baseOptions.WalMaxRetainedBytes;
    }

    /// <summary>
    /// Resolves the leaf-access tracking and leaf-cache pre-warm settings for a
    /// tree, synchronously and without touching the registry.
    /// <para>
    /// These two knobs are deliberately silo-local rather than registry-backed:
    /// they are read on the shard root's read path, which cannot await a
    /// registry round trip, and they are operational tuning rather than
    /// tree-shape configuration, so a per-silo value is the right granularity.
    /// The pre-warm count is clamped to
    /// <see cref="LatticeOptions.MaxLeafCachePreWarmCount"/> defensively so a
    /// caller that bypassed <see cref="LatticeOptionsValidator"/> still cannot
    /// ask for more leaves than the shard root persists.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose effective leaf-access settings to resolve.</param>
    /// <returns>The effective settings, or <see cref="LeafAccessTrackingSettings.Disabled"/> when the feature is off.</returns>
    public LeafAccessTrackingSettings GetLeafAccessTrackingSettings(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var options = optionsMonitor.Get(treeId);
        var count = options.LeafCachePreWarmCount;
        if (count <= 0)
        {
            return LeafAccessTrackingSettings.Disabled;
        }
        if (count > LatticeOptions.MaxLeafCachePreWarmCount)
        {
            count = LatticeOptions.MaxLeafCachePreWarmCount;
        }
        var flushMs = options.LeafAccessModelFlushIntervalMs;
        return new LeafAccessTrackingSettings(count, flushMs < 0 ? 0 : flushMs);
    }

    /// <summary>
    /// Resolves the bounds that govern a single shard range-scan page fill for
    /// a tree, synchronously and without touching the registry.
    /// <para>
    /// The bounds exist to stop a page fill holding its non-reentrant shard
    /// root for an unbounded time, so the clock they start has to begin at the
    /// very first statement of the grain call. An <c>await</c> to resolve them
    /// would put the resolve itself - a registry round trip on a cold cache -
    /// outside the window it is meant to bound, which is the residual gap
    /// issue 2002 reports. All three are non-structural passthroughs of the
    /// silo-wide options (see <see cref="ResolveAsync"/>), so no round trip is
    /// needed to read them; <c>LatticeOptionsResolverTests</c> pins that
    /// equivalence so the two paths cannot drift.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose effective scan-page bounds to resolve.</param>
    /// <returns>The effective bounds for one page fill.</returns>
    public ScanPageBounds GetScanPageBounds(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var options = optionsMonitor.Get(treeId);
        return new ScanPageBounds(
            options.MaxLeavesPerScanPage,
            options.MaxScanPageDuration,
            ResolveStallDuration(options));
    }

    /// <summary>
    /// Resolves the effective bounded fan-out for a snapshot baseline capture's
    /// fold pass: how many per-leaf tail folds one shard's capture may have in
    /// flight at once. Resolved synchronously, like
    /// <see cref="GetScanPageBounds(string)"/>, because the capture arms its
    /// stall ceiling as the first statement of the grain call and must not spend
    /// a registry round trip inside the window that ceiling bounds.
    /// </summary>
    /// <param name="treeId">The tree whose effective fold fan-out to resolve.</param>
    /// <returns>The effective fan-out, clamped to at least 1.</returns>
    public int GetSnapshotBaselineFoldConcurrency(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        return Math.Max(1, optionsMonitor.Get(treeId).MaxConcurrentSnapshotBaselineFolds);
    }

    /// <summary>
    /// The most batch writes one shard of <paramref name="treeId"/> may have open, or
    /// <see langword="null"/> for no limit. Resolved synchronously, like
    /// <see cref="GetScanPageBounds(string)"/>, so the caller can check it and count its
    /// batch in one turn, and read afresh, so a change applies at once.
    /// </summary>
    /// <param name="treeId">The tree whose limit to resolve.</param>
    public int? GetMaxConcurrentBatchWritesPerShard(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        return optionsMonitor.Get(treeId).MaxConcurrentBatchWritesPerShard;
    }

    /// <summary>
    /// Resolves the effective end-to-end stall ceiling for a page fill: the
    /// explicit <see cref="LatticeOptions.MaxScanPageStallDuration"/> when one
    /// is configured, otherwise one derived from this silo's Orleans response
    /// timeout.
    /// <para>
    /// The ceiling only does its job if it fires before the caller's own RPC
    /// deadline - after it, the caller has already given up, so it sees an
    /// anonymous Orleans timeout instead of a typed
    /// <see cref="ScanPageStalledException"/> and, critically, the shard is
    /// still held. Deriving it keeps that ordering true for any configured
    /// response timeout rather than only for the Orleans default, so a
    /// deployment that tightens its timeout does not silently turn the ceiling
    /// into dead configuration (issue 2002).
    /// </para>
    /// </summary>
    private TimeSpan ResolveStallDuration(LatticeOptions options)
    {
        if (options.MaxScanPageStallDuration is { } configured)
        {
            return configured;
        }

        if (_responseTimeout == Timeout.InfiniteTimeSpan)
        {
            // No RPC deadline to stay ahead of, so there is no derivation to
            // make and nothing to clamp against.
            return Timeout.InfiniteTimeSpan;
        }

        var derived = _responseTimeout - LatticeOptions.DefaultMaxScanPageStallHeadroom;

        // Floor at the graceful budget. A silo with a response timeout at or
        // below the headroom would otherwise derive a zero or negative ceiling
        // that fires instantly and fails every page fill; holding the shard for
        // the graceful budget is the least-bad behaviour available there.
        var floor = options.MaxScanPageDuration;
        return floor != Timeout.InfiniteTimeSpan && derived < floor ? floor : derived;
    }

    /// <summary>
    /// Test-only seam to drop a tree's cached
    /// <see cref="LatticeOptions.WalPartitions"/> pin so a subsequent
    /// <see cref="GetWalPartitionsAsync"/> or <see cref="ResolveAsync"/>
    /// call re-hits the registry. Production code does not need this -
    /// the pin is tree-immutable for the lifetime of the tree by design.
    /// </summary>
    internal void InvalidateWalPartitionsCacheForTests(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        _walPartitionsCache.TryRemove(treeId, out _);
    }

    /// <summary>
    /// Reads the durable WAL placement pin for <paramref name="treeId"/> fresh
    /// from the registry (no caching - the pin is read once per WAL shard
    /// activation and once per GC tick, never on the append hot path). System
    /// trees resolve synchronously to the default pin without touching the
    /// registry, avoiding the registry-tree bootstrap cycle.
    /// </summary>
    public ValueTask<State.WalPlacementPin> GetWalPlacementSnapshotAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return new ValueTask<State.WalPlacementPin>(State.WalPlacementPin.Create());
        }
        return new ValueTask<State.WalPlacementPin>(LoadWalPlacementAsync(treeId));
    }

    private async Task<State.WalPlacementPin> LoadWalPlacementAsync(string treeId)
    {
        var registry = grainFactory.GetLatticeRegistry();
        var pin = await registry.GetWalPlacementAsync(treeId).ConfigureAwait(false);
        ObserveWalPlacement(treeId, pin);
        return pin;
    }

    /// <summary>
    /// Reads the effective durable-history retention policy for
    /// <paramref name="treeId"/> fresh from the registry (no caching - the policy
    /// is runtime-mutable and read once per view drain pass, never on a write hot
    /// path). A tree with no override resolves to
    /// <see cref="HistoryRetentionMode.MetadataOnly"/> and no age bound,
    /// matching the documented defaults. The <paramref name="hybridFullValueWindow"/>
    /// is supplied by the caller (the view maintainer reads it from
    /// <see cref="Orleans.Lattice.LatticeViewOptions.HistoryHybridFullValueWindow"/>) and is
    /// only consulted under <see cref="HistoryRetentionMode.Hybrid"/>.
    /// <para>
    /// System trees (IDs beginning with
    /// <see cref="LatticeConstants.SystemTreePrefix"/>) resolve synchronously to
    /// the documented defaults without touching the registry, matching the
    /// <see cref="ResolveAsync"/> branch and avoiding the registry-tree
    /// bootstrap cycle. The bypass is behaviour-preserving as well as
    /// cycle-avoiding: a system tree is never registered (the registry excludes
    /// the reserved prefix from self-registration and
    /// <c>ILatticeRegistry.RegisterAsync</c> rejects it outright), so the
    /// registry read it replaces could only ever have returned <c>null</c> and
    /// fallen through to exactly the same defaults.
    /// </para>
    /// <para>
    /// <b>The read is deliberately not cached.</b> The decision is recorded here
    /// rather than left to the parenthetical above, because that parenthetical
    /// answers only one of the two axes. The first axis is staleness, and it is
    /// decisive on its own: this resolver is registered <c>AddSingleton</c>, so
    /// it is a <em>per-silo</em> instance, while
    /// <c>ILattice.SetHistoryRetentionAsync</c> writes the registry from the
    /// source tree's own <c>LatticeGrain</c> activation and performs no local
    /// invalidation - contrast <c>SetPublishEventsEnabledAsync</c> beside it,
    /// which invalidates its gate. No channel carries that write to the silo
    /// hosting a reading view maintainer, so a memo's staleness window would be
    /// unbounded rather than merely long. Nor is staleness cosmetic here: a
    /// stale <see cref="HistoryRetentionMode.MetadataOnly"/> silently discards
    /// values an operator has just asked to retain, and a stale
    /// <see cref="HistoryRetentionMode.FullValue"/> silently retains values they
    /// have just asked to stop retaining.
    /// <see cref="InvalidateWalPartitionsCacheForTests"/> is not a precedent to
    /// borrow: it is safe as a test-only seam precisely because the pin it
    /// guards is documented tree-immutable, which this policy is not.
    /// </para>
    /// <para>
    /// The second axis is load, which "never on a write hot path" does not
    /// address: the accumulative history views call this once per drain pass
    /// against what was a non-reentrant registry singleton, so concurrent
    /// readers took a turn each. That axis is now answered at the registry
    /// rather than here, because
    /// <see cref="ILatticeRegistry.GetEntryAsync"/> is
    /// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> and so is admitted mid-body
    /// instead of queueing head-of-line behind another read or an enumeration.
    /// A cache at this seam would therefore buy back a cost that has already
    /// been removed at its source, and pay for it with the unbounded staleness
    /// above. Both directions of that decision are pinned by the fixture:
    /// sequential reads must each reach the registry afresh, and the read must
    /// stay pure, never seeding a registry row the way the resolve path's
    /// fetch does.
    /// </para>
    /// </summary>
    /// <param name="treeId">The source tree whose history retention is resolved.</param>
    /// <param name="hybridFullValueWindow">The recent-tail window for hybrid mode.</param>
    public ValueTask<Views.HistoryRetentionPolicy> GetHistoryRetentionAsync(string treeId, TimeSpan hybridFullValueWindow)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return new ValueTask<Views.HistoryRetentionPolicy>(
                new Views.HistoryRetentionPolicy(
                    HistoryRetentionMode.MetadataOnly, TimeSpan.Zero, hybridFullValueWindow));
        }
        return new ValueTask<Views.HistoryRetentionPolicy>(LoadHistoryRetentionAsync(treeId, hybridFullValueWindow));
    }

    private async Task<Views.HistoryRetentionPolicy> LoadHistoryRetentionAsync(string treeId, TimeSpan hybridFullValueWindow)
    {
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        var mode = entry?.HistoryRetentionMode ?? HistoryRetentionMode.MetadataOnly;
        var window = entry?.HistoryRetentionWindowTicks is { } ticks
            ? TimeSpan.FromTicks(ticks)
            : TimeSpan.Zero;
        return new Views.HistoryRetentionPolicy(mode, window, hybridFullValueWindow);
    }

    /// <summary>
    /// Resolves the <see cref="IWalStorageProvider"/> backing
    /// <paramref name="partition"/> of <paramref name="treeId"/> against the
    /// supplied placement <paramref name="pin"/>, <b>failing closed</b> if the
    /// pinned catalog key cannot be resolved on this silo.
    /// <para>
    /// For the default key (<see cref="IWalStorageProviderCatalog.DefaultProviderKey"/>)
    /// the legacy per-tree <see cref="LatticeOptions.WalStorageProvider"/>
    /// resolver still wins when configured, exactly preserving pre-placement
    /// behaviour; otherwise the catalog's baseline provider is used. For any
    /// other key the catalog is the sole source and a missing key throws
    /// <see cref="LatticeWalProviderMissingException"/> rather than silently
    /// re-routing the partition's log to the baseline.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose WAL partition is being placed.</param>
    /// <param name="pin">The placement pin to resolve against.</param>
    /// <param name="partition">The WAL partition index.</param>
    /// <returns>The resolved provider and the catalog key it was resolved under.</returns>
    public (IWalStorageProvider Provider, string ProviderKey) ResolveWalProvider(
        string treeId, State.WalPlacementPin pin, int partition)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(pin);
        if (walProviderCatalog is null)
        {
            throw new InvalidOperationException(
                "WAL placement resolution requires an IWalStorageProviderCatalog; none was supplied to LatticeOptionsResolver.");
        }

        var key = pin.ResolveKey(partition);
        if (string.Equals(key, IWalStorageProviderCatalog.DefaultProviderKey, StringComparison.Ordinal))
        {
            // Backward-compatible default-key path: the per-tree legacy resolver
            // delegate wins when configured, otherwise the catalog baseline.
            var legacy = optionsMonitor.Get(treeId).WalStorageProvider?.Invoke(treeId);
            if (legacy is not null)
            {
                return (legacy, key);
            }
        }

        if (!walProviderCatalog.TryGet(key, out var provider))
        {
            throw new LatticeWalProviderMissingException(treeId, partition, key);
        }
        return (provider, key);
    }

    /// <summary>
    /// Reads the placement pin fresh and resolves the provider backing
    /// <paramref name="partition"/> of <paramref name="treeId"/>, returning the
    /// observed placement version alongside the provider so the caller can fence
    /// against a concurrent placement change. Fails closed per
    /// <see cref="ResolveWalProvider"/>.
    /// </summary>
    public async Task<(IWalStorageProvider Provider, long PlacementVersion, string ProviderKey)> GetWalProviderAsync(
        string treeId, int partition)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var pin = await GetWalPlacementSnapshotAsync(treeId).ConfigureAwait(false);
        var (provider, key) = ResolveWalProvider(treeId, pin, partition);
        return (provider, pin.Version, key);
    }

    /// <summary>
    /// The floor on how long an activation stays fenced when it could not release
    /// a fence its own clock reads as lapsed (the registry's clock disagreed, or
    /// another move renewed it): the activation then deactivates on its next
    /// append after this delay and the following activation tries again.
    /// </summary>
    internal static readonly TimeSpan WalMoveFenceRetryFloor = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Resolves a WAL shard activation's placement and its durable move fence
    /// (issue #4525). Reads the pin fresh, resolves the provider, and evaluates the
    /// partition's fence with <see cref="WalMoveFenceCore.EvaluateActivationFence"/>:
    /// a live fence is reported so the activation comes up fenced; a lapsed one is
    /// released in the registry first, and the provider is then resolved again
    /// from the pin the release returned, because a flip may have landed in
    /// between and only that pin is ordered against it. Fails closed per
    /// <see cref="ResolveWalProvider"/>.
    /// </summary>
    /// <param name="treeId">The tree whose WAL partition is activating.</param>
    /// <param name="partition">The WAL partition index.</param>
    public async Task<WalShardPlacementResolution> ResolveWalShardPlacementAsync(string treeId, int partition)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var pin = await GetWalPlacementSnapshotAsync(treeId).ConfigureAwait(false);
        var (provider, key) = ResolveWalProvider(treeId, pin, partition);
        var fence = pin.ResolveFence(partition);
        var nowTicks = TimeProvider.System.GetUtcNow().UtcTicks;
        switch (WalMoveFenceCore.EvaluateActivationFence(fence, key, nowTicks))
        {
            case WalMoveFenceActivation.Unfenced:
                return new WalShardPlacementResolution(provider, pin.Version, key, null);
            case WalMoveFenceActivation.Fenced:
                return new WalShardPlacementResolution(provider, pin.Version, key, fence!.LeaseExpiresUtcTicks);
        }

        var registry = grainFactory.GetLatticeRegistry();
        pin = await registry.ReleaseWalMoveFenceAsync(treeId, partition, fence!.MoveId, onlyIfExpired: true).ConfigureAwait(false);
        (provider, key) = ResolveWalProvider(treeId, pin, partition);
        fence = pin.ResolveFence(partition);
        if (WalMoveFenceCore.EvaluateActivationFence(fence, key, nowTicks) == WalMoveFenceActivation.Unfenced)
        {
            return new WalShardPlacementResolution(provider, pin.Version, key, null);
        }

        // The registry kept a fence on this provider: it was renewed, taken over,
        // or the registry's clock does not yet read it as lapsed. Stay fenced and
        // let the next activation try again.
        var retryTicks = nowTicks + WalMoveFenceRetryFloor.Ticks;
        return new WalShardPlacementResolution(
            provider, pin.Version, key, Math.Max(fence!.LeaseExpiresUtcTicks, retryTicks));
    }

    /// <summary>
    /// Resolves the effective options for <paramref name="treeId"/> using an
    /// already-read <paramref name="entry"/> without issuing another registry
    /// grain call. System trees never consult the registry entry and always resolve.
    /// </summary>
    internal ResolvedLatticeOptions Resolve(string treeId, State.TreeRegistryEntry? entry)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ObserveRegistryEntry(treeId, entry);
        return BuildResolved(treeId, entry);
    }

    /// <summary>
    /// Resolves the effective options for <paramref name="treeId"/>, seeding a
    /// registry row for a user tree that has none. The seed is refused, with an
    /// <see cref="InvalidOperationException"/> and no registration, for an id
    /// whose deletion record holds a completed purge (issue #4219): a resolve is
    /// a read, and a read must not bring a purged tree back.
    /// </summary>
    public async Task<ResolvedLatticeOptions> ResolveAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var entry = treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal)
            ? null
            : await FetchRegistryEntryCoalescedAsync(treeId).ConfigureAwait(false);
        return BuildResolved(treeId, entry);
    }

    /// <summary>
    /// Resolves the effective options for <paramref name="treeId"/> without ever
    /// seeding a registry row, returning <see langword="null"/> for a user tree
    /// that has none - a tree that was never created, or one that was purged.
    /// For the per-tree background loops and the routing default, which must
    /// observe a tree rather than create it (issue #4219). System trees never
    /// consult the registry and always resolve.
    /// </summary>
    internal async Task<ResolvedLatticeOptions?> ResolveIfRegisteredAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            return BuildResolved(treeId, entry: null);

        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        if (entry is null)
            return null;

        ObserveRegistryEntry(treeId, entry);
        return BuildResolved(treeId, entry);
    }

    /// <summary>
    /// <see cref="ResolveIfRegisteredAsync"/> that also hands back the registry
    /// entry it read, so a per-tree loop that needs the tree's shard map or
    /// physical id derives them from that one read instead of paying a further
    /// <see cref="RegistryFanInGate.GetShardMapAsync"/> or
    /// <see cref="RegistryFanInGate.ResolveAsync"/> round trip - both are pure
    /// projections of the same entry. Returns <see langword="null"/> for a user
    /// tree that has no row. A system tree resolves without consulting the
    /// entry, exactly as <see cref="ResolveIfRegisteredAsync"/> does, but its row
    /// is still read once (through the bounded path) so the returned entry is
    /// what those projections would have observed.
    /// </summary>
    internal async Task<(ResolvedLatticeOptions Options, State.TreeRegistryEntry? Entry)?> ResolveWithEntryIfRegisteredAsync(string treeId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var entry = await _registryReads.GetEntryAsync(treeId).ConfigureAwait(false);
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            return (BuildResolved(treeId, entry: null), entry);

        if (entry is null)
            return null;

        ObserveRegistryEntry(treeId, entry);
        return (BuildResolved(treeId, entry), entry);
    }

    /// <summary>
    /// The configured, non-structural options for <paramref name="treeId"/>,
    /// read without any registry call. For a caller that needs only a
    /// configured value, such as a timeout, before the tree may be registered.
    /// </summary>
    internal LatticeOptions GetConfiguredOptions(string treeId) => optionsMonitor.Get(treeId);

    /// <summary>
    /// The configuration-only compaction schedule, with the same floors and
    /// one-shot warnings as a full resolve, without a registry round trip.
    /// </summary>
    internal (TimeSpan TickInterval, int LeafBatchSize) GetCompactionSchedule(string treeId) =>
        ResolveCompactionSchedule(treeId, optionsMonitor.Get(treeId));

    private ResolvedLatticeOptions BuildResolved(string treeId, State.TreeRegistryEntry? entry)
    {
        var baseOptions = optionsMonitor.Get(treeId);

        int mlk, mic, sc;
        int walPartitions;
        bool maintainDigest;
        long? maxCacheValueBytes;
        long? walMaxRetainedBytes;
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            mlk = LatticeConstants.DefaultMaxLeafKeys;
            mic = LatticeConstants.DefaultMaxInternalChildren;
            sc = LatticeConstants.DefaultShardCount;
            // System trees pin their WAL fan-out at the dedicated
            // constant (1) regardless of the silo-wide default. System
            // trees are silo-internal metadata with low key cardinality
            // and low write churn; fanning their WAL out across
            // multiple partition grains multiplies activation cost for
            // zero throughput win. The registry tree in particular
            // cannot consult the registry to resolve its own pin
            // without a bootstrap cycle - this branch therefore never
            // touches the registry.
            walPartitions = LatticeConstants.DefaultSystemTreeWalPartitions;
            // System trees are silo-internal metadata that is never
            // replicated across clusters. The digest is a cross-silo
            // drift canary; for system trees it has no consumer, so
            // we unconditionally take the trimmed mutation path to
            // avoid paying maintenance cost for a feature that does
            // not apply.
            maintainDigest = false;
            // System trees carry no registry entry (they bypass the
            // registry entirely to avoid the bootstrap cycle), so no
            // per-tree override can exist; the cache-value cap resolves
            // to the silo-wide static option, exactly matching the
            // pre-override behaviour for system-tree caches.
            maxCacheValueBytes = baseOptions.MaxCacheValueBytes;
            // Same reasoning for the advisory WAL retained-byte ceiling: with no
            // registry entry there is no per-tree override to read, so it
            // resolves to the silo-wide static option exactly as it did before
            // the override existed.
            walMaxRetainedBytes = baseOptions.WalMaxRetainedBytes;
        }
        else
        {
            mlk = entry?.MaxLeafKeys ?? LatticeConstants.DefaultMaxLeafKeys;
            mic = entry?.MaxInternalChildren ?? LatticeConstants.DefaultMaxInternalChildren;
            sc = entry?.ShardCount ?? LatticeConstants.DefaultShardCount;
            // WAL partition pin precedence:
            //   1. Registry pin (entry.WalPartitions): tree-immutable,
            //      stamped at first RegisterAsync from the silo's
            //      then-current LatticeOptions.WalPartitions.
            //   2. Live IOptionsMonitor<LatticeOptions> value: fallback
            //      for a row with no pin, such as a legacy row persisted
            //      before the WalPartitions slot was added. RegisterAsync
            //      is a no-op for a row that already exists, so it never
            //      stamps such a row: every full resolve reads the live
            //      value again, while the GetWalPartitionsAsync cache keeps
            //      the first value this resolver recorded.
            // The pin is required because the foreground commit-log
            // writer hashes each mutation key modulo this value to
            // route the write to a WAL partition grain - flipping the
            // value after the tree has accepted writes would silently
            // re-route new writes into grains that the activation-time
            // materialiser is not configured to read from.
            walPartitions = entry?.WalPartitions ?? baseOptions.WalPartitions;
            // Populate the hot-path WalPartitions cache as a side effect
            // of any full ResolveAsync. The pin is tree-immutable, so
            // repeating the assignment under racing resolvers is harmless
            // (TryAdd: first writer wins). This keeps the cache warm for
            // every tree that has been touched by any caller, not just by
            // the writer's GetWalPartitionsAsync fast path.
            _walPartitionsCache.TryAdd(treeId, walPartitions);

            // Effective MaintainProjectionDigest precedence:
            //   1. Latch (ProjectionDigestPermanentlyDisabled == true) forces false.
            //   2. Per-tree override (entry.MaintainProjectionDigest) wins over silo default.
            //   3. Silo-wide LatticeOptions.MaintainProjectionDigest is the fallback.
            var latched = entry?.ProjectionDigestPermanentlyDisabled == true;
            var configured = entry?.MaintainProjectionDigest ?? baseOptions.MaintainProjectionDigest;
            if (latched && configured)
            {
                // One-shot warning per tree per process: configuration
                // says re-enable, but the tree has accepted writes while
                // disabled so the persisted aggregate is stale. The
                // latch wins; the digest API stays unavailable until
                // the operator rebuilds the tree (rewrite every key or
                // take a snapshot-based reseed).
                if (WarnedLatchedTrees.TryAdd(treeId, 0))
                {
                    _logger.LogWarning(
                        "Tree {TreeId} has the projection-digest latch set (ProjectionDigestPermanentlyDisabled=true) " +
                        "but the configured MaintainProjectionDigest is true. The latch overrides the configuration " +
                        "because mutations landed while maintenance was disabled and the persisted aggregate is stale. " +
                        "Re-enable requires a snapshot-based rebuild that rewrites every entry.",
                        treeId);
                }
            }
            maintainDigest = !latched && configured;

            // Effective MaxCacheValueBytes precedence:
            //   1. Per-tree runtime override (entry.MaxCacheValueBytes) wins.
            //   2. Silo-wide LatticeOptions.MaxCacheValueBytes is the fallback.
            // Absent on the registry entry (null) => fall back to the static
            // IOptionsMonitor value, so the no-override path is byte-for-byte
            // identical to the pre-override behaviour.
            maxCacheValueBytes = entry?.MaxCacheValueBytes ?? baseOptions.MaxCacheValueBytes;
            // Effective WalMaxRetainedBytes precedence:
            //   1. Per-tree runtime override (entry.WalMaxRetainedBytes) wins.
            //   2. Silo-wide LatticeOptions.WalMaxRetainedBytes is the fallback.
            walMaxRetainedBytes = entry?.WalMaxRetainedBytes ?? baseOptions.WalMaxRetainedBytes;
        }

        var (effectiveTickInterval, effectiveLeafBatchSize) = ResolveCompactionSchedule(treeId, baseOptions);

        // Leaf hydration residency budget against the byte-split threshold
        // (issue #2836). Advisory only, with a one-shot warning per tree per
        // process; the configuration is legitimate and nothing is clamped.
        if (LeafHydrationBudgetUnderminesWindowing(baseOptions)
            && WarnedHydrationBudgetTrees.TryAdd(treeId, 0))
        {
            _logger.LogWarning(
                "Tree {TreeId} has LeafHydrationResidentBytes={ResidentBytes} configured against " +
                "MaxLeafBytes={MaxLeafBytes}. The leaf read and fold seams walk bounded key windows " +
                "to keep peak residency below the budget, but a window is only sheddable when " +
                "TrimToBudget can actually evict it - which it cannot when the budget is unbounded " +
                "(0) or is not materially smaller than the leaf. In that regime those walks are " +
                "windowed in shape and whole-leaf in cost, and the retained snapshot frame is " +
                "additive on top, so a leaf approaching the split threshold costs more resident " +
                "memory than it did before, not less. This is a performance advisory, not a " +
                "correctness one: lower LeafHydrationResidentBytes well below MaxLeafBytes to " +
                "restore the bound, or accept the cost deliberately on a host with ample memory.",
                treeId, baseOptions.LeafHydrationResidentBytes, baseOptions.MaxLeafBytes);
        }

        var resolved = new ResolvedLatticeOptions
        {
            // Structural pins are sourced from the registry entry, not from
            // LatticeOptions, and are declared on ResolvedLatticeOptions as
            // required init-only members - so they are set here and are never
            // touched by the reflective base-options copy below.
            MaxLeafKeys = mlk,
            MaxInternalChildren = mic,
            ShardCount = sc,
        };

        // Copy the entire configurable LatticeOptions surface through by
        // reflection instead of a hand-maintained per-property assignment list.
        // The old list silently dropped any property missing from it - four
        // admission gauges (MaxLiveKeys, MaxEstimatedBytes,
        // AdmissionAdvisoryLiveKeys, AdmissionAdvisoryBytes) and two WAL replay
        // bounds (WalMaterialiserMaxConcurrentReplays, WalReplayMaxRecordsPerTurn)
        // were inert this way (issues #2182, #2203), and the list would drop the
        // next option added exactly the same way. The reflective copy cannot,
        // because it enumerates the source type. The derived and registry-pinned
        // fields that must NOT carry the raw configured value are overridden
        // immediately below, so those transformed values win.
        resolved.CopyConfigurableBaseOptionsFrom(baseOptions);

        // MaxScanPageStallDuration is folded to its effective value, not passed
        // through raw, so a caller reading the resolved options sees the same
        // ceiling the page-fill path enforces rather than the "derive it" null.
        resolved.MaxScanPageStallDuration = ResolveStallDuration(baseOptions);

        // Compaction floors clamp configured values below the documented floor
        // up to the floor (see the clamp computation above).
        resolved.CompactionShardTickInterval = effectiveTickInterval;
        resolved.CompactionLeafBatchSize = effectiveLeafBatchSize;

        // Effective MaintainProjectionDigest folds in the per-tree override and
        // the one-way "permanently disabled" latch computed above.
        resolved.MaintainProjectionDigest = maintainDigest;

        // WalPartitions is sourced from the per-tree pin (registry entry) for
        // user trees and from LatticeConstants for system trees. Only a
        // user-tree row that carries no pin falls back to the live silo-wide
        // LatticeOptions.WalPartitions (see the precedence above). The pin is
        // established at first RegisterAsync and is thereafter tree-immutable,
        // which is what keeps the foreground commit-log writer and the
        // activation-time materialiser on the same partition fan-out shape for
        // the lifetime of a pinned tree.
        resolved.WalPartitions = walPartitions;

        // MaxCacheValueBytes is sourced from the per-tree runtime override
        // (registry entry) when present, else the silo-wide static option.
        resolved.MaxCacheValueBytes = maxCacheValueBytes;

        // WalMaxRetainedBytes is sourced from the per-tree runtime override
        // (registry entry) when present, else the silo-wide static option. The
        // WAL garbage collector re-resolves this on every pass, so a change
        // lands on the next pass without a restart.
        resolved.WalMaxRetainedBytes = walMaxRetainedBytes;

        return resolved;
    }

    private (TimeSpan TickInterval, int LeafBatchSize) ResolveCompactionSchedule(string treeId, LatticeOptions baseOptions)
    {
        // The interval floor protects scheduler fairness; the leaf floor
        // guarantees forward progress even with a configured zero batch.
        var configuredTickInterval = baseOptions.CompactionShardTickInterval;
        var effectiveTickInterval = configuredTickInterval;
        if (configuredTickInterval < LatticeOptions.MinCompactionShardTickInterval)
        {
            effectiveTickInterval = LatticeOptions.MinCompactionShardTickInterval;
            if (WarnedClampedTickIntervalTrees.TryAdd(treeId, 0))
            {
                _logger.LogWarning(
                    "Tree {TreeId} has CompactionShardTickInterval={Configured} configured below the {Floor} floor; " +
                    "clamping to the floor. The floor protects scheduler fairness; lower it only if you have a measured reason.",
                    treeId, configuredTickInterval, LatticeOptions.MinCompactionShardTickInterval);
            }
        }

        var configuredLeafBatchSize = baseOptions.CompactionLeafBatchSize;
        var effectiveLeafBatchSize = configuredLeafBatchSize;
        if (configuredLeafBatchSize < LatticeOptions.MinCompactionLeafBatchSize)
        {
            effectiveLeafBatchSize = LatticeOptions.MinCompactionLeafBatchSize;
            if (WarnedClampedLeafBatchSizeTrees.TryAdd(treeId, 0))
            {
                _logger.LogWarning(
                    "Tree {TreeId} has CompactionLeafBatchSize={Configured} configured below the {Floor} floor; " +
                    "clamping to the floor. A batch size of zero would stall the leaf walk indefinitely.",
                    treeId, configuredLeafBatchSize, LatticeOptions.MinCompactionLeafBatchSize);
            }
        }

        return (effectiveTickInterval, effectiveLeafBatchSize);
    }

    /// <summary>
    /// Test-only seam to reset the per-process "configured = true but
    /// latched-disabled" warning memo so multiple test cases can each
    /// observe the warning behaviour independently.
    /// </summary>
    internal static void ResetWarnedLatchedTreesForTests() => WarnedLatchedTrees.Clear();

    /// <summary>
    /// Test-only seam to reset the per-process "configured tick interval
    /// below floor" warning memo so multiple test cases can each observe
    /// the warning behaviour independently.
    /// </summary>
    internal static void ResetWarnedClampedTickIntervalTreesForTests() =>
        WarnedClampedTickIntervalTrees.Clear();

    /// <summary>
    /// Test-only seam to reset the per-process "configured leaf batch size
    /// below floor" warning memo so multiple test cases can each observe
    /// the warning behaviour independently.
    /// </summary>
    internal static void ResetWarnedClampedLeafBatchSizeTreesForTests() =>
        WarnedClampedLeafBatchSizeTrees.Clear();

    /// <summary>
    /// Test-only seam to reset the per-process "leaf hydration budget does not
    /// bound a splittable leaf" advisory memo so multiple test cases can each
    /// observe the warning behaviour independently.
    /// </summary>
    internal static void ResetWarnedHydrationBudgetTreesForTests() =>
        WarnedHydrationBudgetTrees.Clear();
}
