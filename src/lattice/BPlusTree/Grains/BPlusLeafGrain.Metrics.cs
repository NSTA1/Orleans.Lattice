using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// <see cref="System.Diagnostics.Metrics"/> instrumentation for
/// <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>, plus the lazy DI resolvers shared by
/// every partial of the class. Houses (a) <see cref="PersistAsync"/>,
/// which wraps the leaf's <c>IPersistentState.WriteStateAsync</c> in a
/// latency-capturing helper so the <see cref="LatticeMetrics.LeafWriteDuration"/>
/// histogram observes every state-row flush, (b) the lazy
/// <see cref="ICommitLogWriter"/> and <see cref="ILogger{T}"/>
/// resolvers consulted by the foreground commit and projection paths,
/// and (c) the per-step <see cref="RecordCommitStep"/> recorder for the
/// commit-pipeline latency histogram.
/// <para>
/// Post-WAL-first scope: the per-shard WAL is the durability boundary
/// for every foreground commit - saga / set / tombstone / backstop /
/// merge / compaction - so the surviving role of
/// <see cref="PersistAsync"/> is narrowed to two slices:
/// (i) persisting non-WAL-replayable topology and lifecycle metadata
/// (sibling pointers, split lifecycle fields, tree id, shard index,
/// key range, last-compaction version), and (ii) flushing the
/// projection-checkpoint snapshot consulted by the activation-time WAL
/// replay path. Every entry mutation in <c>MergeEntriesAsync</c>,
/// <c>MergeManyAsync</c>, and <c>CompactTombstonesAsync</c> now appends
/// a synthetic <see cref="LatticeMutation"/> through
/// <see cref="ICommitLogWriter"/> before mutating in-memory state, on
/// the same WAL-first contract as <c>SetCoreAsync</c> and the
/// cross-migration LWW backstop.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    private string? _metricTreeId;
    private string MetricTreeId => _metricTreeId ?? state.State.TreeId ?? string.Empty;

    /// <summary>
    /// Cached <see cref="ICommitLogWriter"/> resolved from
    /// <see cref="IGrainContext.ActivationServices"/> on first use.
    /// <see langword="null"/> when the host has not registered the
    /// commit-log adapter (i.e. no replication package is in the
    /// composition root), in which case the foreground commit paths
    /// that consult the resolver short-circuit to the legacy state-row
    /// persist. With the adapter registered, the WAL append is the
    /// durability boundary and the legacy state-row persist is reserved
    /// for the topology / lifecycle metadata and projection-checkpoint
    /// slices described on the class-level summary.
    /// </summary>
    private ICommitLogWriter? _commitLogWriter;

    /// <summary>
    /// <see langword="true"/> once the lazy resolution of
    /// <see cref="_commitLogWriter"/> has run. Caching the outcome
    /// (including the <see langword="null"/> result) avoids paying the
    /// service-provider lookup on every commit.
    /// </summary>
    private bool _commitLogWriterResolved;

    /// <summary>
    /// Cached typed logger resolved on first use. Used by the foreground
    /// commit paths that route through <see cref="ICommitLogWriter"/>
    /// to log diagnostic context when the optional post-WAL bookkeeping
    /// (e.g. metric tagging, observer dispatch) throws - the caller
    /// still observes success because the WAL append already established
    /// the durable boundary.
    /// </summary>
    private ILogger<BPlusLeafGrain>? _logger;

    /// <summary>
    /// <c>true</c> while <c>InitializeSiblingAsync</c> persists a freshly
    /// minted split sibling. The sibling is a topology seed, like
    /// <c>SetTreeIdAsync</c>, and must persist even when its donor is
    /// unbound (TreeId <c>null</c>, #1744), so the #4419 stub-row guard in
    /// <see cref="PersistAsync"/> stands aside for it.
    /// </summary>
    private bool _seedingSibling;

    /// <summary>
    /// Diagnostic gate for the c2-vi etag-race probe. Set
    /// <c>LATTICE_BENCH_TRACE_PERSIST=1</c> in the silo environment to
    /// emit one stdout line per <see cref="PersistAsync"/> call with
    /// the activation id, <c>RecordExists</c>,
    /// <c>Etag</c>, and a short caller-
    /// supplied tag. Read once at process start; flipping the env var
    /// mid-run has no effect. Default <c>false</c> so production and
    /// the unit-test harness pay zero cost.
    /// </summary>
    private static readonly bool _tracePersist =
        Environment.GetEnvironmentVariable("LATTICE_BENCH_TRACE_PERSIST") is { Length: > 0 } v
        && (v == "1" || string.Equals(v, "true", StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// Persists the leaf's state row and records the elapsed time on
    /// the <see cref="LatticeMetrics.LeafWriteDuration"/> histogram.
    /// Used by (a) the topology / lifecycle paths (sibling pointer
    /// updates, split lifecycle transitions, tree-id / shard-index /
    /// key-range assignment, last-compaction-version stamping) that
    /// persist metadata not carried by the per-shard WAL, and (b) the
    /// projection-checkpoint flush that snapshots <c>Entries</c> plus
    /// <c>ProjectionCheckpointOffset</c> for the activation-time WAL
    /// replayer. Every foreground entry mutation - set, delete, saga
    /// prepare / terminal, cross-migration LWW backstop, merge, and
    /// tombstone-reap compaction - now routes durability through
    /// <see cref="ICommitLogWriter"/> rather than through this helper.
    /// The tree-id tag is sourced from persisted state and may be empty
    /// when the tree has not yet been registered with this leaf
    /// (pre-<c>SetTreeIdAsync</c>).
    /// A persist on an activation with no stored row, no TreeId, and nothing
    /// to lose (no entries, moved-away slots, or unresolved replay work, and
    /// not seeding a split sibling) is refused as a no-op (#4419), so a stray
    /// call reaching a cleared or never-seeded leaf cannot create an
    /// unreclaimable stub row while an unbound leaf holding data still
    /// persists it.
    /// </summary>
    private async Task PersistAsync([System.Runtime.CompilerServices.CallerMemberName] string caller = "")
    {
        if (_leafStateCleared)
        {
            // Issue #4419: writing now would re-create the cleared row as a stub
            // with no tree id that nothing references and nothing clears again.
            throw new InvalidOperationException(
                $"Leaf {context.GrainId} was cleared; refusing the write from {caller}, which would re-create its row.");
        }

        // Every change to the applied-terminal witness reaches its sidecar before
        // this state write (issue #4545), so a projection checkpoint this write
        // carries never passes a terminal whose witness is not durable.
        await FlushTerminalWitnessAsync();

        if (_tracePersist)
        {
            var etag = state.Etag is null
                ? "<null>"
                : (state.Etag.Length > 32 ? state.Etag.Substring(0, 32) + ".." : state.Etag);
            Console.WriteLine($"[diag persist] kind=leaf caller={caller} gid={context.GrainId} treeId='{state.State.TreeId ?? "<null>"}' shard={state.State.ShardIndex} recordExists={state.RecordExists} etag={etag}");
        }

        // #4419: an activation with no stored row and no TreeId is a leaf that
        // was never seeded or has been cleared (ClearGrainStateAsync). A stray
        // call reaching it - a sibling-pointer splice, a checkpoint flush, a
        // digest publication - must not create a TreeId-less stub row, because
        // nothing ever reclaims one.
        //
        // The refusal is deliberately narrowed to a leaf with NOTHING TO LOSE.
        // An unbound (TreeId-less) leaf is a tolerated state (#1744): an
        // unbound donor mints its split sibling with TreeId=null, and a rowless
        // unbound leaf can accept data writes. Refusing those persists would
        // acknowledge data and then drop it, so the guard stands aside when the
        // activation is seeding a split sibling or holds any entries, moved-away
        // slots, or unresolved replay work. It reads counts and flags only and
        // allocates nothing (the entry cache is read through its field, never
        // the lazily-allocating Cache property).
        if (!state.RecordExists
            && state.State.TreeId is null
            && !_seedingSibling
            && (_entryCache is null || _entryCache.Count == 0)
            && (state.State.MovedAwaySlots is null || state.State.MovedAwaySlots.Length == 0)
            && (state.State.UnresolvedReplayWork is null || state.State.UnresolvedReplayWork.Count == 0))
        {
            if (_tracePersist)
            {
                Console.WriteLine($"[diag persist] kind=leaf refused caller={caller} gid={context.GrainId} reason=no-row-no-treeid-empty");
            }

            return;
        }

        // #2312: resolve the histogram's tree tag HERE, before the write, and
        // never let resolving it fail the persist. `state.State` throws
        // `InvalidOperationException: Attempt to access an invalid activation`
        // once this activation has been invalidated, and a read of it from the
        // finally below throws AFTER the durable write has already committed.
        // That has two independent harms, and this capture removes both:
        //
        //   1. A committed write reported as failed. PersistAsync would
        //      complete exceptionally for a write that landed, and every
        //      caller - including FlushPendingCheckpointAsync - would believe
        //      the persist failed. That is the #2220 class reached through the
        //      telemetry arm, which is the last place a reader looks for a
        //      durability escape.
        //   2. A destroyed diagnostic. An exception thrown from a finally
        //      supersedes the one in flight, so when the persist itself fails
        //      on an invalid activation, the genuine persist exception is
        //      discarded and replaced by the failure of the code recording how
        //      long the persist took.
        //
        // Entry is also the correct TIME to read the tag: it describes the work
        // this call is about to perform. The one path that can change TreeId
        // across the await is the benign first-create adopt inside
        // TopologySeedPersist, and by that helper's own contract the adopted row
        // carries an identical topology seed, so entry and exit agree.
        // A first row is written only for a leaf being created, and its row record
        // is durable before any write that could make the row the leaf's only
        // durable trace (issue #4654), so a lost row is never re-created empty.
        await AdmitAndRecordRowAsync();

        var treeIdTag = ResolveTreeIdTagForPersist();
        await _persistWriteGate.WaitAsync().ConfigureAwait(true);
        if (_leafStateCleared)
        {
            _persistWriteGate.Release();
            throw new InvalidOperationException(
                $"Leaf {context.GrainId} was cleared; refusing the write from {caller}, which would re-create its row.");
        }

        var startTicks = Stopwatch.GetTimestamp();
        var stored = false;
        var creates = !state.RecordExists;
        var clock = state.State.Clock;
        var endsDivision = _rowsMayBeAway && !state.State.SplitInFlight;
        BeginStoringReplayWork();
        try
        {
            // #1557 / #1566: converge a benign cold-start first-create write
            // race (both etags empty on the brand-new leaf row) by adopting the
            // concurrently-committed topology seed. The shared helper's
            // empty/empty guard restricts the adopt to a genuine insert-vs-insert
            // race; a stale-state conflict on an existing row still surfaces,
            // preserving the #1560 fail-loud contract.
            await TopologySeedPersist.WriteAdoptingBenignFirstCreateRaceAsync(state, ResolveLogger(), context);
            stored = true;
            if (endsDivision && !state.State.SplitInFlight)
                _rowsMayBeAway = false;

            // Of two activations that create the row at once, one takes over what the other stored.
            if (!creates)
                _clockInRow = clock;
        }
        catch (Orleans.Storage.InconsistentStateException)
        {
            // #5837, X7: another writer won the row, so no narrow this activation wrote is known to be the last.
            WithdrawPersistedNarrow();
            throw;
        }
        finally
        {
            EndStoringReplayWork(stored);
            _persistWriteGate.Release();
            var elapsedMs = (Stopwatch.GetTimestamp() - startTicks) * 1000.0 / Stopwatch.Frequency;
            LatticeMetrics.LeafWriteDuration.Record(elapsedMs,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeIdTag),
                LatticeTenantLabel.ForTree(treeIdTag));
        }

        // A leaf re-created from a purge's clear resets its record's purge mark
        // only now that its first row is durable (issue #4700).
        await CompleteOwedPurgeMarkResetAsync();

        // Best-effort byte-footprint publish to the owning shard root so the
        // shard-level storage-usage rollup stays current without ever
        // walking the leaf chain on the read path. The shard root marks
        // PublishLeafByteFootprintAsync AlwaysInterleave and updates
        // activation-scoped fields only (no WriteStateAsync), so the
        // await here cannot block the leaf's saga progress on a foreground
        // shard-root etag CAS. Awaiting (rather than fire-and-forget)
        // means a subsequent GetStorageUsageAsync against the shard root
        // observes this leaf's contribution deterministically.
        await TryPublishByteFootprintAsync();
    }

    /// <summary>
    /// Resolves the tree-id tag for <see cref="PersistAsync"/>'s latency
    /// histogram, yielding the empty tag when the activation has been
    /// invalidated (#2312).
    /// <para>
    /// Telemetry must never decide whether a durable write is reported as
    /// having succeeded, so a read that only exists to label a measurement is
    /// not allowed to propagate. The empty fallback is the value this
    /// histogram already records for a leaf whose tree has not yet been
    /// registered, so an invalid activation introduces no new tag value and no
    /// new cardinality.
    /// </para>
    /// <para>
    /// The catch is deliberately narrow: <see cref="InvalidOperationException"/>
    /// is what the Orleans runtime raises for "Attempt to access an invalid
    /// activation", and for state that was never loaded. Anything else from the
    /// state accessor is not an expected lifecycle condition and still
    /// surfaces.
    /// </para>
    /// </summary>
    private string ResolveTreeIdTagForPersist()
    {
        try
        {
            return MetricTreeId;
        }
        catch (InvalidOperationException)
        {
            return string.Empty;
        }
    }

    private long _lastPublishedStateBytes = long.MinValue;
    private long _lastPublishedSnapshotBytes = long.MinValue;
    private long _lastPublishedLiveKeys = long.MinValue;

    /// <summary>
    /// Awaitable best-effort byte-footprint publish to the owning shard
    /// root. Skipped when the leaf has no resolved <c>TreeId</c> / shard
    /// index yet (very early in activation, before the parent has wired
    /// the leaf in), when the grain-id key is not a Guid (unit-test
    /// activations only - production leaf keys are always Guids), and
    /// when the values are identical to the most recent successful
    /// publish. Errors are swallowed so a transient shard-root failure
    /// does not fail the user-visible mutation; the next publish (or the
    /// operator-driven <c>RefreshLeafByteFootprintsAsync</c>) re-anchors
    /// the totals.
    /// <para>
    /// No path out of this method throws, which its only two call sites
    /// rely on (issue #2264): both piggyback it on work that has already
    /// committed, so an escaping exception aborts the caller after its
    /// real work succeeded. The activation-validity guard below covers
    /// the <c>state.State</c> and <c>Cache</c> reads; the <c>catch</c>
    /// further down covers the shard-root hop. They are deliberately
    /// separate - see the comment on the guard.
    /// </para>
    /// </summary>
    private async Task TryPublishByteFootprintAsync()
    {
        string? treeId;
        int shardIndex;
        long stateBytes;
        long snapshotBytes;
        long liveKeys;
        try
        {
            treeId = state.State.TreeId;
            if (treeId is null || state.State.ShardIndex is not int resolvedShardIndex)
            {
                return;
            }

            shardIndex = resolvedShardIndex;
            stateBytes = Cache.StateBytes;
            snapshotBytes = _lastCapturedSnapshotBytes;
            liveKeys = Cache.LiveCount;
        }
        catch (InvalidOperationException)
        {
            // Issue #2264: the activation was invalidated while an await
            // in the caller was in flight - reachably, the parent hop
            // inside PublishCurrentDigestAsync, which is the only call
            // site with an await between its own state reads and this
            // one - so state.State now throws "Attempt to access an
            // invalid activation". Deliberately NOT folded into the
            // publish catch below: an invalid activation is a lifecycle
            // condition, not a transient shard-root fault, and
            // conflating the two would swallow genuine publish failures
            // the existing catch is careful to keep re-publishable. The
            // footprint is best-effort and re-anchors on the next
            // activation's first publish.
            return;
        }

        if (stateBytes == _lastPublishedStateBytes
            && snapshotBytes == _lastPublishedSnapshotBytes
            && liveKeys == _lastPublishedLiveKeys)
        {
            return;
        }

        Guid leafKey;
        try
        {
            leafKey = context.GrainId.GetGuidKey();
        }
        catch (ArgumentException)
        {
            return;
        }

        var footprint = new State.LeafByteFootprint
        {
            StateBytes = stateBytes,
            SnapshotBytes = snapshotBytes,
            LiveKeys = liveKeys,
        };
        try
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shardIndex}");
            await shard.PublishLeafByteFootprintAsync(leafKey, footprint);
            // Only advance the "last published" watermark on a successful
            // hop; a transient failure must not silence future republishes
            // that would otherwise carry the same byte totals.
            _lastPublishedStateBytes = stateBytes;
            _lastPublishedSnapshotBytes = snapshotBytes;
            _lastPublishedLiveKeys = liveKeys;
        }
        catch
        {
            // Best-effort: a transient publish failure must not fail the
            // user-visible mutation. The next persist re-publishes; the
            // operator-driven RefreshStorageUsageAsync re-anchors.
        }
    }

    /// <summary>Builds the single-tree tag used by every leaf-level instrument.</summary>
    private KeyValuePair<string, object?> LeafTreeTag() =>
        new(LatticeMetrics.TagTree, MetricTreeId);

    /// <summary>
    /// Builds the derived owning-tenant tag emitted alongside
    /// <see cref="LeafTreeTag"/> on every leaf-level instrument.
    /// </summary>
    /// <remarks>
    /// Deliberately derived per call rather than cached on the activation: a
    /// leaf activation is short-lived and vastly outnumbers the shard-root and
    /// lattice activations, so a per-leaf cache field would cost more resident
    /// bytes across a wide tree than the derivation saves. The derivation
    /// itself allocates nothing - it is an ordinal prefix test that returns a
    /// frozen singleton for every bare (tenancy-off) and platform tree id, and
    /// a span-keyed cache hit for a tenant-scoped one.
    /// </remarks>
    private KeyValuePair<string, object?> LeafTenantTag() =>
        LatticeTenantLabel.ForTree(state.State.TreeId);

    /// <summary>
    /// Resolves the ambient compaction-trigger tag for the current call,
    /// or <see langword="null"/> if no trigger scope is active. Returns
    /// the cached singleton from <see cref="LatticeMetrics"/> for known
    /// labels (<c>reminder</c> / <c>ratio</c> / <c>size</c> /
    /// <c>operator</c>), avoiding a per-call <c>KeyValuePair</c>
    /// construction; falls back to a freshly-built pair only for an
    /// unknown label (defence-in-depth - the producers in this
    /// repository never set anything else).
    /// </summary>
    private static KeyValuePair<string, object?>? CompactionTriggerTag()
    {
        var raw = LatticeCompactionTriggerContext.Current;
        return raw switch
        {
            null => null,
            TombstoneCompactionGrain.TriggerReminder => LatticeMetrics.TriggerReminderTag,
            TombstoneCompactionGrain.TriggerRatio => LatticeMetrics.TriggerRatioTag,
            TombstoneCompactionGrain.TriggerSize => LatticeMetrics.TriggerSizeTag,
            TombstoneCompactionGrain.TriggerOperator => LatticeMetrics.TriggerOperatorTag,
            _ => new KeyValuePair<string, object?>(LatticeMetrics.TagTrigger, raw),
        };
    }

    /// <summary>
    /// Resolves the ambient compaction walk-path tag for the current
    /// call, or <see langword="null"/> if no path scope is active.
    /// Returns the cached singleton from <see cref="LatticeMetrics"/>
    /// for known labels (<c>walk</c> / <c>dirty-set</c>), avoiding a
    /// per-call <c>KeyValuePair</c> construction; falls back to a
    /// freshly-built pair only for an unknown label.
    /// </summary>
    private static KeyValuePair<string, object?>? CompactionPathTag()
    {
        var raw = LatticeCompactionPathContext.Current;
        return raw switch
        {
            null => null,
            LatticeMetrics.PathWalk => LatticeMetrics.PathWalkTag,
            LatticeMetrics.PathDirtySet => LatticeMetrics.PathDirtySetTag,
            _ => new KeyValuePair<string, object?>(LatticeMetrics.TagPath, raw),
        };
    }

    /// <summary>
    /// Lazily resolves the commit-log writer from the activation's
    /// service provider. Returns <see langword="null"/> when no adapter
    /// has been registered (the legacy-only commit path) <em>or</em>
    /// while the leaf's <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.TreeId"/> is still
    /// unset - a leaf created without going through
    /// <see cref="ILattice"/> (e.g. a unit-test harness that grabs a
    /// leaf grain by raw <see cref="Guid"/>) cannot dispatch to a WAL
    /// shard whose grain key requires a non-empty tree id. Once
    /// <see cref="SetTreeIdAsync"/> populates the tree id the
    /// resolver returns the cached writer normally.
    /// </summary>
    private ICommitLogWriter? ResolveCommitLogWriter()
    {
        if (string.IsNullOrEmpty(state.State.TreeId))
            return null;

        if (_commitLogWriterResolved)
            return _commitLogWriter;

        _commitLogWriterResolved = true;
        var inner = context.ActivationServices?.GetService<ICommitLogWriter>();
        // Every leaf append raises the override holds its records need first
        // (issue #4641); see BPlusLeafGrain.OverrideHold.cs. Each is stamped by
        // the activation's append fence (epic #5605); see BPlusLeafGrain.AppendEpoch.cs.
        _commitLogWriter = inner is null ? null : new OverrideHoldCommitLogWriter(this, WithAppendFence(inner));
        return _commitLogWriter;
    }

    /// <summary>
    /// Lazily resolves an <see cref="ILogger{BPlusLeafGrain}"/> from the
    /// activation's service provider, caching the result.
    /// </summary>
    private ILogger<BPlusLeafGrain>? ResolveLogger()
    {
        if (_logger is not null)
            return _logger;

        _logger = context.ActivationServices?
            .GetService<ILoggerFactory>()?
            .CreateLogger<BPlusLeafGrain>();
        return _logger;
    }

    /// <summary>
    /// Records the elapsed time since <paramref name="startTicks"/> on
    /// <see cref="LatticeMetrics.LeafCommitDuration"/> tagged with
    /// <see cref="LatticeMetrics.TagStep"/> = <paramref name="step"/>.
    /// </summary>
    private void RecordCommitStep(string step, long startTicks)
    {
        var elapsedMs = (Stopwatch.GetTimestamp() - startTicks) * 1000.0 / Stopwatch.Frequency;
        LatticeMetrics.LeafCommitDuration.Record(elapsedMs,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagStep, step),
            LatticeTenantLabel.ForTree(state.State.TreeId ?? string.Empty));
    }

    /// <summary>
    /// Per-activation gate that serialises every entry into
    /// <see cref="BPlusLeafGrain.SplitAsync"/> and
    /// <see cref="BPlusLeafGrain.CompleteSplitAsync"/>.
    /// <para>
    /// The leaf's mutation surface
    /// (<see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetAsync(string, byte[])"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyAsync"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.DeleteAsync"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.MergeManyAsync"/>) is marked
    /// <c>[AlwaysInterleave]</c> so multiple producer turns can run on
    /// the same activation concurrently (U9p c2-iii). Orleans serialises
    /// synchronous code between awaits, so the per-key LWW merge,
    /// HLC tick, and projection-hash updates are race-free. The single
    /// remaining hazard is concurrent entry into <c>SplitAsync</c>:
    /// the split predicate (<c>Cache.Count &gt; MaxLeafKeys</c>) is
    /// observed by the caller before <c>SplitAsync</c> sets
    /// <see cref="Primitives.SplitState.SplitInProgress"/> at its first
    /// post-await line, so two interleaved turns can both observe
    /// overflow and both enter <c>SplitAsync</c>, double-flipping the
    /// state row, allocating two siblings, and corrupting the chain.
    /// </para>
    /// <para>
    /// This gate serialises every <c>SplitAsync</c> / <c>CompleteSplitAsync</c>
    /// call site on the grain. The expected critical-section
    /// occupancy is &lt;= 1 ms per turn under steady state (no split)
    /// and ~tens-of-ms during an actual split, both of which are
    /// dominated by the post-WAL await the caller is already paying
    /// for; the gate adds no measurable latency to the steady-state
    /// path.
    /// </para>
    /// </summary>
    private readonly SemaphoreSlim _splitGate = new(1, 1);

    /// <summary>
    /// Issue #6570: the sibling of a split-link acknowledgement that arrived
    /// while <see cref="_splitGate"/> was held, awaiting its re-drive turn.
    /// </summary>
    private GrainId? _pendingSplitAcknowledgement;

    /// <summary>The one-shot interleaving turn re-driving <see cref="_pendingSplitAcknowledgement"/>.</summary>
    private IGrainTimer? _splitAcknowledgementRedrive;

    /// <summary>
    /// Serialises the storage write inside <see cref="PersistAsync"/> so that no
    /// two turns ever have a state write in flight against this leaf's row at
    /// once. Most persists already run under <see cref="_splitGate"/> or inside a
    /// non-interleaving turn, but <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetParentAsync"/>
    /// is <c>[AlwaysInterleave]</c> (issue #4914), so it can land while another
    /// turn is suspended inside its own ungated persist; without this gate the
    /// loser of the storage etag check throws <c>InconsistentStateException</c>.
    /// Held only around the write itself - no grain call is made under it - so it
    /// cannot take part in a wait cycle.
    /// </summary>
    private readonly SemaphoreSlim _persistWriteGate = new(1, 1);

    /// <summary>
    /// Per-activation count of foreground commits (<see cref="CommitSetAsync"/>
    /// or <see cref="CommitSetManyAsync"/>) currently in flight on this
    /// leaf. Snapshotted at the moment a new commit enters the commit
    /// path, recorded on <see cref="LatticeMetrics.LeafCommitInFlight"/>,
    /// then incremented for the duration of the commit. The decrement
    /// runs unconditionally in the disposed scope so an exception
    /// midway through the commit cannot leak depth.
    /// <para>
    /// The leaf write methods
    /// (<see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetAsync(string, byte[])"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.SetManyAsync"/>) are
    /// marked <c>[AlwaysInterleave]</c>, so a new commit can enter while earlier
    /// commits on this activation are parked at an await, typically their WAL
    /// append; the recorded value counts those overlapping commits and is
    /// expected to lift above <c>0</c> under concurrent load. The histogram is
    /// the U9m leaf-side commit-concurrency probe: a steady pin at <c>0</c>
    /// means commits are not overlapping on the leaf, while a sustained lift
    /// shows how many commits each leaf activation carries at once.
    /// </para>
    /// </summary>
    private int _commitInFlight;

    /// <summary>
    /// Opens a <see cref="CommitInFlightScope"/> that snapshots
    /// <see cref="_commitInFlight"/> on the
    /// <see cref="LatticeMetrics.LeafCommitInFlight"/> histogram and
    /// increments the counter for the lifetime of the returned scope.
    /// Callers must <see langword="using"/> the scope so the matching
    /// decrement runs in every commit-path exit (return, exception,
    /// or split).
    /// </summary>
    private CommitInFlightScope EnterCommitScope()
    {
        var depthBefore = Interlocked.Increment(ref _commitInFlight) - 1;
        LatticeMetrics.LeafCommitInFlight.Record(depthBefore, LeafTreeTag(), LeafTenantTag());
        return new CommitInFlightScope(this);
    }

    /// <summary>
    /// Decrements the leaf's in-flight commit counter on
    /// <see cref="IDisposable.Dispose"/>. The scope is paired with
    /// <see cref="EnterCommitScope"/> via a <c>using</c> statement so
    /// the decrement runs in the commit path's <c>finally</c>
    /// regardless of how the commit body exits (normal return,
    /// exception, or split-induced sibling promotion).
    /// </summary>
    private readonly struct CommitInFlightScope : IDisposable
    {
        private readonly BPlusLeafGrain _grain;
        public CommitInFlightScope(BPlusLeafGrain grain) => _grain = grain;
        public void Dispose() => Interlocked.Decrement(ref _grain._commitInFlight);
    }
}
