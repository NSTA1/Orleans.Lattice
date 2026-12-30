using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication;

/// <summary>
///
/// Default <see cref="ISnapshotProvider"/> implementation. Enumerates
/// every live entry in the source tree via the public
/// <see cref="ILattice.EntriesAsync"/> surface and stamps each with its
/// commit-time <see cref="HybridLogicalClock"/> via
/// <see cref="ILattice.GetWithVersionAsync"/>. The snapshot's
/// <see cref="SnapshotStream.CausalStableFrontier"/> is read once
/// up-front from the
/// <see cref="IWalCursorRegistry"/> via
/// <see cref="IWalCursorRegistry.GetCausalStableAsync"/>:
/// the snapshot is cut at the producer's causal-stable frontier
/// (<c>min(consumer VC)</c>), so a receiver pinning that frontier on
/// <see cref="IReplicationHighWaterMarkGrain.MergeBootstrapFrontierAsync"/> can
/// safely accept the first incremental entry under the dependency
/// check without parking it. When no consumer has reported a vector
/// yet (the common case for a single-peer cluster, a fresh deployment
/// before the first ack-with-VC, or a host that has not wired up the
/// causal+ overload), the provider falls back to the producer's
/// per-tree local vector clock from
/// <see cref="IReplicationHighWaterMarkGrain.GetVectorAsync"/>; this
/// is a strict superset of the causal-stable meet and is safe as a
/// snapshot cut-point because there are no entries above the
/// producer's local VC at snapshot time.
/// <para>
/// <b>Atomic visibility across the bootstrap boundary.</b> The export
/// freezes a tree-wide view of <see cref="ITxRegistryGrain"/> saga
/// decisions via <see cref="ITxRegistryGrain.SnapshotAsync"/>, unioned
/// across every registry shard of the tree up to its durable shard
/// high-water, at the start of the export and stamps it on every leaf the export visits
/// via <see cref="LatticeRegistrySnapshotContext"/>. Sagas the
/// snapshot recorded as <see cref="TxStatus.Committed"/> or
/// <see cref="TxStatus.Aborted"/> are folded into the committed
/// projection by the per-leaf scan (Committed surfaces the prepared
/// value as the live one; Aborted drops the prepared mutation
/// entirely). Sagas the snapshot recorded as
/// <see cref="TxStatus.InFlight"/> or
/// <see cref="TxStatus.Indeterminate"/>, and sagas it has no row for
/// at all, have their per-key prepared
/// mutations emitted explicitly with
/// <see cref="SnapshotEntry.IsPrepared"/> set, routed on the receiver
/// through
/// <see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyPreparedSetAsync"/>
/// / <see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyPreparedDeleteAsync"/>
/// into the per-tx pending bucket; the matching terminal record
/// arrives subsequently via the post-snapshot incremental WAL stream
/// and flips visibility atomically per saga via
/// <see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyTxTerminalAsync"/>.
/// This means a saga that lands a prepare-commit pair concurrent with
/// the export is observed by the bootstrapped peer either at every
/// key or at none, never at a strict subset.
/// </para>
/// <para>
/// <b>Sagas that decide while the export reads (issue #4685).</b> The passes
/// read each leaf at its own instant, so a saga that decides between two of
/// those reads can be captured pre-saga on one key and post-saga (drained) on
/// another - including a saga the registry snapshot never saw, which ships no
/// decision row. The export therefore closes with a completion step: it takes
/// a second registry snapshot once the passes are done, and for every saga
/// decided since the first ships a decision row and, when it committed, every
/// prepare of it the source's write-ahead log holds from the export's opening
/// head onwards, as committed rows at their own prepare stamps. See
/// <c>EnumerateCompletionAsync</c> for the argument.
/// </para>
/// <para>
/// <b>Aged-out decisions over a resident prepare.</b> A saga snap0 reports as
/// <see cref="TxStatus.Indeterminate"/> because its decision tombstone outlived
/// the retention window is resolved to the verdict the registry still stores
/// (<see cref="ITxRegistryGrain.GetRecordedStatusAsync"/>, the read the source
/// leaf's self-terminalise sweep finishes such a prepare by) before either pass
/// runs over it, so a saga whose terminal drained some keys and stranded others
/// ships whole rather than split (#4481). An Indeterminate saga with no stored
/// verdict (an unreachable cross-tree delegation) still ships as prepared rows,
/// and a row already purged reads as absent and exports the split the source
/// itself serves (#4508).
/// </para>
/// <para>
/// <b>Deletes.</b> The committed projection enumerates live keys only, so the
/// export ends with a tombstone pass that ships every tombstone a source leaf
/// still holds as a committed tombstone row (<see cref="SnapshotEntry.IsTombstone"/>
/// set, <see cref="SnapshotEntry.IsPrepared"/> clear), and the prepared-row pass
/// ships a pending delete of a saga the frozen registry view recorded as
/// <see cref="TxStatus.Committed"/> the same way. A receiver that bootstraps in
/// place over an existing copy - a peer that fell off the log - applies each as a
/// Delete, so a key deleted while it was behind does not keep its old value
/// (#4504). A tombstone the source has already reaped past
/// <c>TombstoneGracePeriod</c> cannot ship (#4537).
/// </para>
/// <para>
/// <b>Performance note.</b> The default implementation pays one
/// per-key <see cref="ILattice.GetWithVersionAsync"/> round-trip on
/// top of the leaf-chain enumeration. This is correct but not
/// optimal at large key counts; a future revision can swap to a
/// streaming HLC-threshold leaf scan once the core library exposes
/// a version-bearing entries-newer-than primitive in a single pass.
/// Hosts that need a faster export today can register their own <see cref="ISnapshotProvider"/>
/// via DI before calling
/// <see cref="LatticeReplicationServiceCollectionExtensions.AddLatticeReplication"/>.
/// </para>
/// </summary>
internal sealed class LatticeSnapshotProvider(
    IGrainFactory grainFactory,
    IWalCursorRegistry cursors,
    IOptionsMonitor<LatticeReplicationOptions> options,
    ILogger<LatticeSnapshotProvider>? logger = null) : ISnapshotProvider
{
    private readonly ILogger _logger = (ILogger?)logger ?? NullLogger.Instance;
    private readonly IGrainFactory _grainFactory = grainFactory ?? throw new ArgumentNullException(nameof(grainFactory));
    private readonly IWalCursorRegistry _cursors = cursors ?? throw new ArgumentNullException(nameof(cursors));
    private readonly IOptionsMonitor<LatticeReplicationOptions> _options = options ?? throw new ArgumentNullException(nameof(options));

    /// <inheritdoc />
    public async Task<SnapshotStream> ExportAsync(
        string treeName,
        HybridLogicalClock asOfHlc,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(treeName);
        cancellationToken.ThrowIfCancellationRequested();

        // Read the producer's causal-stable frontier once up-front.
        // The cursor registry's GetCausalStableAsync is the canonical
        // snapshot cut-point per the causal+ design (snapshot_frontier
        // = causal_stable). When the registry has not yet observed a
        // VC-shaped report from any consumer (new deployment, single-
        // peer cluster, host using the legacy HLC-only overload), fall
        // back to the producer's per-tree local vector clock - a strict
        // superset of the meet that is safe as a snapshot cut because
        // no entry can have a VC component above the producer's own
        // local VC at the moment of capture.
        _ = _options.Get(treeName);

        // Issue #5683. An export is an infrastructure read of the whole tree: every
        // caller authorizes it before it gets here (the remote snapshot service
        // checks the requesting peer, the tree's enrolment and the tenant gate;
        // the bootstrap coordinator, the fallback planner and the digest probe are
        // library-internal). It therefore reads under a system-origin scope, as
        // the replication applier and the digest readers do. Without one, the
        // committed-projection pass reads through the client-facing scan as the
        // anonymous subject, and a deny-by-default access gate filters every key
        // out: the export silently streamed zero rows, so a receiver held only
        // what the incremental stream re-shipped, and never a bulk-loaded row.
        using var systemOrigin = LatticeAccessGateContext.EnterSystemOrigin();
        var frontier = await _cursors
            .GetCausalStableAsync(treeName, cancellationToken)
            .ConfigureAwait(false);

        if (frontier is null)
        {
            var hwm = _grainFactory.GetGrain<IReplicationHighWaterMarkGrain>(treeName);
            frontier = await hwm.GetVectorAsync(cancellationToken).ConfigureAwait(false);
        }

        // Number the export before its registry snap0, which the enumeration
        // takes when it starts (#4534): an epoch greater than the one a
        // shipper recorded when it took a peer off the log therefore proves
        // this export's snap0 came after that point.
        var epoch = await _grainFactory
            .GetGrain<Orleans.Lattice.Replication.Grains.IReplicationExportEpochGrain>(treeName)
            .AdvanceAsync()
            .ConfigureAwait(false);


        var openGeneration = await CaptureSourceGenerationAsync(treeName).ConfigureAwait(false);

        // The source's applied low watermarks (#4586 part 2b), read after the
        // open generation and before the enumeration's prepared pass and snap0.
        // Only an unbounded export carries them: a bounded one omits every key
        // overwritten after its cut, so it does not reflect what they cover.
        var frontierAtOpen = asOfHlc == HybridLogicalClock.Zero
            ? await CaptureFrontierAtOpenAsync(treeName, openGeneration, cancellationToken).ConfigureAwait(false)
            : null;
        SnapshotStream? stream = null;
        var entries = InSystemOriginAsync(EnumerateWithCloseGenerationAsync());
        stream = new SnapshotStream(treeName, asOfHlc, frontier, entries)
        {
            OpenGeneration = openGeneration,
            OpenFrontier = frontierAtOpen,
            ExportEpoch = epoch,
            // EnumerateAsync names prepared, decision, and completion decision
            // rows through CrossTreeNames, including in-flight/indeterminate
            // rows that can still bind the snapshot.
            CrossTreeParticipantsComplete = true,
        };
        return stream;

        async IAsyncEnumerable<SnapshotEntry> EnumerateWithCloseGenerationAsync(
            [EnumeratorCancellation] CancellationToken iteratorCancellationToken = default)
        {
            var linked = iteratorCancellationToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, iteratorCancellationToken)
                : null;
            var effectiveCancellationToken = linked?.Token ?? cancellationToken;
            try
            {
                await foreach (var entry in EnumerateAsync(treeName, asOfHlc, epoch, effectiveCancellationToken)
                    .ConfigureAwait(false))
                {
                    yield return entry;
                }

                stream!.CloseGeneration = await CaptureSourceGenerationAsync(treeName).ConfigureAwait(false);
                stream.SourceFrontier = frontierAtOpen;
            }
            finally
            {
                linked?.Dispose();
            }
        }
    }

    /// <summary>
    /// Fails the export closed when it is not reading under a system-origin scope
    /// (issue #5683): without one the committed-projection scan is filtered by the
    /// read access gate, and a denied read streams zero rows rather than failing,
    /// so a receiver would import an incomplete copy and its reconciles would treat
    /// the missing rows as absent at the source.
    /// </summary>
    private static void EnsureSystemOrigin(string treeName)
    {
        if (!LatticeAccessGateContext.IsSystemOrigin)
        {
            throw new InvalidOperationException(
                $"The snapshot export of tree '{treeName}' is not reading under a system-origin scope, so the access gate "
                + "could filter its rows; the export is refused rather than streamed incomplete.");
        }
    }

    /// <summary>
    /// Runs every step of <paramref name="source"/> under a system-origin scope
    /// (issue #5683). The scope is request-context state, which an async iterator
    /// does not keep across its yields - each step resumes in its consumer's
    /// context - so every step is started under it, and every grain call the step
    /// makes carries it.
    /// </summary>
    /// <remarks>
    /// Entering the scope writes the request context, which copies it, and
    /// allocates the scope itself. Rather than paying that per row, the execution
    /// context is captured once inside one scope and each step is started under
    /// that capture, which allocates nothing (issue #5713). A host that suppressed
    /// execution-context flow captures nothing, so it enters the scope per step.
    /// </remarks>
    internal static async IAsyncEnumerable<SnapshotEntry> InSystemOriginAsync(
        IAsyncEnumerable<SnapshotEntry> source,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var steps = new SystemOriginSteps(source.GetAsyncEnumerator(cancellationToken));
        try
        {
            while (await steps.MoveNextAsync().ConfigureAwait(false))
            {
                yield return steps.Current;
            }
        }
        finally
        {
            await steps.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Starts each step of an enumerator under one execution context captured
    /// inside a system-origin scope. Allocated once per export.
    /// </summary>
    private sealed class SystemOriginSteps(IAsyncEnumerator<SnapshotEntry> inner)
    {
        private static readonly ContextCallback StartMoveNext =
            static state => ((SystemOriginSteps)state!).StartMoveNextCore();

        private static readonly ContextCallback StartDispose =
            static state => ((SystemOriginSteps)state!).StartDisposeCore();

        private ExecutionContext? _context;
        private bool _captured;
        private ValueTask<bool> _move;
        private ValueTask _dispose;

        public SnapshotEntry Current => inner.Current;

        public ValueTask<bool> MoveNextAsync()
        {
            if (Capture() is { } context)
            {
                ExecutionContext.Run(context, StartMoveNext, this);
                return _move;
            }

            return MoveNextInScopeAsync();
        }

        public ValueTask DisposeAsync()
        {
            if (Capture() is { } context)
            {
                ExecutionContext.Run(context, StartDispose, this);
                return _dispose;
            }

            return DisposeInScopeAsync();
        }

        private ExecutionContext? Capture()
        {
            if (!_captured)
            {
                using (LatticeAccessGateContext.EnterSystemOrigin())
                {
                    _context = ExecutionContext.Capture();
                }

                _captured = true;
            }

            return _context;
        }

        private void StartMoveNextCore() => _move = inner.MoveNextAsync();

        private void StartDisposeCore() => _dispose = inner.DisposeAsync();

        private async ValueTask<bool> MoveNextInScopeAsync()
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                return await inner.MoveNextAsync().ConfigureAwait(false);
            }
        }

        private async ValueTask DisposeInScopeAsync()
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                await inner.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Reads the source's applied frontier for the tree when the export opens
    /// (issue #4586 part 2b): every foreign origin's low watermark and held
    /// writes from this cluster's receiver tree frontier, kept only when the
    /// frontier observed the open generation's lineage. <see langword="null"/>
    /// when the tree registry tracks no lineage for the tree.
    /// <para>
    /// The source's own origin is never covered. A restore, revert or alias
    /// move of the source's tree can lose its own writes without deleting them,
    /// and no floor bounds the lost range soundly, so a positive own-origin
    /// watermark could fabricate deletes or drop deliveries the receiver needs.
    /// Nothing needs one: the source's shipped watermark, tagged with the
    /// receiver's lineage after its re-seed rewind, covers the source's writes
    /// at that receiver.
    /// </para>
    /// </summary>
    private async Task<SnapshotSourceFrontier?> CaptureFrontierAtOpenAsync(
        string treeName,
        SnapshotSourceGeneration openGeneration,
        CancellationToken cancellationToken)
    {
        if (openGeneration.Lineage is not { } lineage)
        {
            return null;
        }

        var ownOrigin = _options.Get(treeName).ClusterId;
        var lows = new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
        var held = new Dictionary<string, HybridLogicalClock[]>(StringComparer.Ordinal);
        var frontier = await _grainFactory.GetGrain<IReplicationTreeFrontierGrain>(treeName)
            .GetAsync(cancellationToken)
            .ConfigureAwait(false);
        if (frontier.Epoch != Guid.Empty && frontier.RegistryLineage == lineage)
        {
            foreach (var (origin, lowWatermark) in frontier.LowWatermarks)
            {
                if (string.Equals(origin, ownOrigin, StringComparison.Ordinal))
                {
                    continue;
                }

                lows[origin] = lowWatermark;
                var identities = await _grainFactory.GetGrain<IReplicationOriginFrontierGrain>(origin)
                    .GetHeldForTreeAsync(treeName, cancellationToken)
                    .ConfigureAwait(false);
                if (identities.Length > 0)
                {
                    held[origin] = identities;
                }
            }
        }

        return new SnapshotSourceFrontier { Lineage = lineage, LowWatermarks = lows, Held = held };
    }

    private async Task<SnapshotSourceGeneration> CaptureSourceGenerationAsync(string treeName)
    {
        var registry = _grainFactory.GetLatticeRegistry();
        var entry = await registry.GetEntryAsync(treeName).ConfigureAwait(false);
        if (entry is null)
        {
            return new SnapshotSourceGeneration();
        }

        // ResolveAsync and GetShardMapAsync are projections of this same entry,
        // so derive them from it rather than paying two more registry calls.
        var physicalTreeId = entry.PhysicalTreeId ?? treeName;
        var shardMap = entry.ShardMap;
        var deletion = await _grainFactory.GetGrain<ITreeDeletionGrain>(treeName)
            .GetDeletionStatusAsync()
            .ConfigureAwait(false);
        return new SnapshotSourceGeneration
        {
            PhysicalTreeId = physicalTreeId,
            ShardMapVersion = shardMap?.Version ?? 0L,
            Lineage = entry.Lineage,
            DeleteEpoch = deletion.DeletionEpoch,
            IsDeleted = deletion.IsDeleted || deletion.PurgeInProgress || deletion.PurgeComplete,
        };
    }

    private async IAsyncEnumerable<SnapshotEntry> EnumerateAsync(
        string treeName,
        HybridLogicalClock asOfHlc,
        long exportEpoch,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // Issue #4685: hold the tree's saga decisions from before snap0 until the
        // completion has read them, so a saga that decides during the export is
        // still recorded at close and ships its decision row.
        var physicalTreeId = await _grainFactory.GetLatticeRegistry().ResolveAsync(treeName).ConfigureAwait(false);
        var purgeHold = _grainFactory.GetGrain<IWalPurgeHoldGrain>(physicalTreeId);
        var holdKey = ExportPurgeHoldPrefix + Guid.NewGuid().ToString("N");
        await ReleaseStaleExportHoldsAsync(purgeHold).ConfigureAwait(false);
        await purgeHold.AddAsync(holdKey, Array.Empty<long>()).ConfigureAwait(false);
        try
        {
            await foreach (var entry in EnumerateHeldAsync(treeName, asOfHlc, physicalTreeId, exportEpoch, cancellationToken)
                .ConfigureAwait(false))
            {
                yield return entry;
            }
        }
        finally
        {
            await purgeHold.RemoveAsync(holdKey).ConfigureAwait(false);
        }
    }

    private async IAsyncEnumerable<SnapshotEntry> EnumerateHeldAsync(
        string treeName,
        HybridLogicalClock asOfHlc,
        string physicalTreeId,
        long exportEpoch,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // Read the rows from the physical copy the export stamps, never through
        // the logical tree's grain: a LatticeGrain caches its physical routing
        // per activation and drops it only on a routing error, so after an alias
        // move that leaves the old copy intact it keeps reading the old copy,
        // while the heads, the generation, the lineage and the close check are
        // all of physicalTreeId. Mixing the two shipped the old copy's rows
        // under the new copy's lineage (issue #4673's re-seed after an alias move).
        var lattice = _grainFactory.GetGrain<ILattice>(physicalTreeId);
        EnsureSystemOrigin(treeName);
        var hasUpperBound = asOfHlc != HybridLogicalClock.Zero;

        // Issue #4685: every WAL partition's readable head, captured BEFORE
        // snap0, so every prepare a saga stages after snap0 is at or above it.
        // See EnumerateCompletionAsync.
        var partitions = Math.Max(1, _options.Get(treeName).ReplogPartitions);
        var openHeads = await ReadHeadsAsync(physicalTreeId, partitions, readable: true, cancellationToken).ConfigureAwait(false);

        // Issue #5794: record where this export opened, under its purge hold
        // and before snap0, so a shipper whose peer's lineage moved can tell
        // this export still covers what the log no longer retains.
        await RecordExportCutAsync(treeName, exportEpoch, physicalTreeId, openHeads).ConfigureAwait(false);

        // Freeze a tree-wide view of saga decisions for the duration of
        // this export. The TxRegistry is the single tree-wide
        // linearization point for atomic-write saga commit/abort
        // decisions; capturing one snapshot up-front and stamping it
        // on every per-shard / per-leaf call via
        // <see cref="LatticeRegistrySnapshotContext"/> means every
        // export sees a single decision view.
        var snap0 = await Orleans.Lattice.BPlusTree.Grains.TxRegistryFanOut
            .StableSnapshotAsync(_grainFactory, treeName)
            .ConfigureAwait(false);
        if (AfterRegistrySnapshotForTesting is { } afterSnapshot)
        {
            await afterSnapshot().ConfigureAwait(false);
        }

        // The prepared-row pass runs BEFORE the committed-projection
        // pass. Order matters because a source-side terminal that
        // drains a pending bucket between the two passes would
        // otherwise erase the saga's prepared rows from the export
        // entirely: the committed pass with the snap0 ambient hides
        // the saga's keys (snap0 says InFlight), the prepared pass
        // finds the bucket already drained, and the prepares - which
        // were stamped at HLC <= asOfHlc - never re-arrive via the
        // post-snapshot incremental WAL stream (it starts at asOfHlc).
        // Capturing prepared rows first guarantees that every saga
        // snap0 had as InFlight is shipped to the receiver's
        // pending-tx bucket, with the matching terminal record
        // delivered subsequently by the incremental stream to flip
        // visibility atomically.
        //
        // Residual race (a saga snap0 had as InFlight that commits on
        // the source after the prepared pass visited its leaves but
        // before the committed pass emitted the post-saga value at
        // HLC > asOfHlc): in that case the prepared pass has already
        // captured the prepared rows, so the receiver routes them
        // into its pending-tx bucket; the terminal WAL record arrives
        // via the post-snapshot incremental stream, drains the
        // bucket, and the saga becomes atomically visible on the
        // receiver. The committed projection row the committed pass
        // may emit for the same keys at HLC > asOfHlc is filtered out
        // by the hasUpperBound check; when asOfHlc is Zero (cold
        // bootstrap) it is emitted and LWW dominates the prepare-time
        // HLC stamped on the pending bucket, so the post-saga value
        // is the steady-state result either way.
        var recordedResolved = new HashSet<Guid>();
        var preparedSagas = new HashSet<Guid>();
        var lateDecided = new HashSet<Guid>();
        // The keys the prepared-row pass shipped. Such a key can read as absent, because the registry
        // masks an old decision, and the export has a row for it all the same (#7103).
        var shippedByBatch = new HashSet<string>(StringComparer.Ordinal);
        // Every row of a cross-tree sub-saga names its operation, so a receiver
        // can tell which cross-tree barriers the import settles (#4683).
        var crossTreeNames = new CrossTreeNames(_grainFactory, treeName);
        await foreach (var prepared in EnumeratePreparedAsync(
                treeName, physicalTreeId, snap0, recordedResolved, preparedSagas, asOfHlc, cancellationToken)
            .ConfigureAwait(false))
        {
            shippedByBatch.Add(prepared.Key);
            yield return await crossTreeNames.NameAsync(prepared).ConfigureAwait(false);
        }

        if (AfterPreparedPassForTesting is { } afterPrepared)
        {
            await afterPrepared().ConfigureAwait(false);
        }

        // Committed-projection pass. Every leaf in the scan reads
        // the ambient snap0 via
        // <see cref="LatticeRegistrySnapshotContext.Current"/> when
        // resolving the visibility of any pending-tx bucket on
        // each requested key, so the committed view is
        // linearizable against snap0. Sagas snap0 had as
        // Committed surface their prepared (post-saga) value on
        // the matching key; sagas snap0 had as Aborted are
        // dropped; sagas snap0 had as InFlight or Indeterminate are
        // hidden (already covered by the prepared-row pass above).
        //
        // Resilience: this is a long-running export - cross-cluster
        // bootstrap drains it over a (potentially proxied, WAN)
        // gRPC stream and interleaves a per-key
        // GetWithVersionAsync round-trip between pulls, which
        // widens the gap between successive MoveNextAsync calls and
        // makes idle-expiry of the source grain enumerator likely.
        // ScanEntriesAsync wraps EntriesAsync with
        // EnumerationAbortedException recovery and deterministic
        // resume from the last yielded key, so a reclaimed
        // enumerator is transparently re-opened instead of aborting
        // the whole snapshot stream (which would fail the receiver's
        // bootstrap drain and trap replication in a re-bootstrap
        // loop with the high-water-mark pinned at HLC(0:0)).
        await foreach (var pair in InDecisionScopeAsync(
                lattice.ScanEntriesAsync(cancellationToken: cancellationToken), snap0, cancellationToken)
            .ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (BeforeCommittedEntryForTesting is { } beforeEntry)
            {
                await beforeEntry(pair.Key).ConfigureAwait(false);
            }

            EnsureSystemOrigin(treeName);
            var versioned = await lattice
                .GetWithVersionAsync(pair.Key, cancellationToken)
                .ConfigureAwait(false);

            for (var reads = 1; versioned.Value is null; reads++)
            {
                // Deleted or expired between EntriesAsync emitting the key and
                // the per-key version read; skip - the snapshot reflects
                // the live state at that read point.
                if (shippedByBatch.Contains(pair.Key)
                    || await IsDeletedOrExpiredAsync(treeName, physicalTreeId, pair.Key).ConfigureAwait(false))
                {
                    break;
                }

                // An empty read is no proof that the row is gone (#7103), and a receiver
                // deletes a row the export leaves out.
                if (reads == MaxUnprovenReads)
                {
                    _logger.LogWarning(
                        "Snapshot export of tree '{TreeName}' ended because a key its scan found reads as absent, and its leaf holds no delete for it. "
                        + "The receiver retries with a fresh export. If this repeats, run a tombstone compaction of the tree on the source.",
                        treeName);
                    throw new LatticeSnapshotExportDeferredException(
                        $"A key of tree '{treeName}' was found by the snapshot export's scan but reads as absent, and its leaf holds no delete for it; "
                        + "retry so that a receiver does not take the row for deleted.");
                }

                if (reads > 1)
                {
                    await Task.Delay(UnprovenReadDelay, cancellationToken).ConfigureAwait(false);
                }

                // By the export's decisions, as the scan: a batch that committed since and whose
                // decision the registry no longer reports hides the row from a plain read. Not for
                // every key, because each such call carries all decisions with it.
                using (LatticeRegistrySnapshotContext.BeginScope(snap0))
                {
                    versioned = await lattice
                        .GetWithVersionAsync(pair.Key, cancellationToken)
                        .ConfigureAwait(false);
                }
            }

            if (versioned.Value is null)
            {
                continue;
            }

            if (hasUpperBound && versioned.Version > asOfHlc)
            {
                continue;
            }

            // Carry the entry's absolute expiry. Last-writer-wins receivers
            // install it verbatim; typed CRDT committed rows currently
            // merge through a path that writes the resulting key durable.
            yield return new SnapshotEntry
            {
                Key = pair.Key,
                Value = versioned.Value,
                Timestamp = versioned.Version,
                ExpiresAtTicks = versioned.ExpiresAtTicks,
            };
        }

        // Tombstone pass (#4504). The committed projection enumerates live
        // keys only, so on its own a snapshot never ships a delete. A
        // receiver that bootstraps in place - a peer that fell off the log
        // re-bootstraps over its existing copy, which the drain does not
        // clear - would keep the old value of every key the source deleted
        // while it was behind, and the delete's WAL record is behind the trim
        // point, so the incremental stream never delivers it either. Every
        // tombstone the source still holds therefore ships as a committed
        // tombstone row, which the drain applies as a Delete. Pass order is
        // immaterial: a tombstone and a live row for the same key resolve by
        // HLC under last-writer-wins on the receiver. A tombstone the source
        // has already reaped (CompactTombstonesAsync, past
        // TombstoneGracePeriod) cannot ship and remains a residual (#4537).
        if (BeforeTombstonePassForTesting is { } beforeTombstones)
        {
            await beforeTombstones().ConfigureAwait(false);
        }

        await foreach (var tombstone in EnumerateTombstonesAsync(treeName, physicalTreeId, asOfHlc, cancellationToken)
            .ConfigureAwait(false))
        {
            yield return tombstone;
        }

        // Decision rows (#4482): every saga the source still STORES a decision
        // for, settled as of this export. The source's write-ahead log can
        // still retain a saga record from before the cut - a prepare in one
        // partition whose terminal's partition was already trimmed - and the
        // incremental stream re-ships it after the bootstrap. The receiver
        // records these outcomes in its registry and settles a re-shipped
        // prepare against them instead of staging it where no terminal will
        // drain it. An aged-out row with no resident bucket is resolved to its
        // recorded verdict here, exactly as the prepared pass resolves one
        // over a bucket (#4481). A row the source has already purged cannot
        // be exported; a re-seed's receiver decides such a saga's stale
        // pending buckets aborted (#4533), so a saga the source still knows
        // but cannot settle (an unresolved Indeterminate row) ships as a
        // value-less row naming it, which keeps the receiver from treating it
        // as purged. A receiver that predates it skips a row with no value.
        await crossTreeNames.PrefetchAsync(snap0?.Keys ?? Enumerable.Empty<Guid>()).ConfigureAwait(false);
        var decisionRows = snap0?.ToList() ?? [];

        // The aged-out Indeterminate rows are resolved to their recorded
        // verdicts in one batched read per owning registry key before the rows
        // are yielded, in the order the rows are then shipped.
        List<Guid>? indeterminate = null;
        foreach (var (txid, decided) in decisionRows)
        {
            if (decided == TxStatus.Indeterminate && recordedResolved.Add(txid))
            {
                (indeterminate ??= new List<Guid>()).Add(txid);
            }
        }

        var recordedRows = indeterminate is null
            ? null
            : await Orleans.Lattice.BPlusTree.Grains.TxRegistryFanOut
                .GetRecordedStatusManyAsync(_grainFactory, treeName, indeterminate)
                .ConfigureAwait(false);

        foreach (var (txid, decided) in decisionRows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var status = decided;
            if (status == TxStatus.Indeterminate
                && recordedRows is not null
                && recordedRows.TryGetValue(txid, out var recorded)
                && recorded is TxStatus.Committed or TxStatus.Aborted)
            {
                snap0![txid] = recorded;
                status = recorded;
            }

            if (status is TxStatus.Committed or TxStatus.Aborted)
            {
                yield return await crossTreeNames.NameAsync(new SnapshotEntry
                {
                    Key = string.Empty,
                    // No value: a receiver that predates the decision slot
                    // skips a committed row that carries none.
                    Value = null!,
                    TransactionId = txid,
                    SettledDecision = status == TxStatus.Committed,
                }).ConfigureAwait(false);
            }
            else
            {
                yield return await crossTreeNames.NameAsync(new SnapshotEntry
                {
                    Key = string.Empty,
                    Value = null!,
                    TransactionId = txid,
                }).ConfigureAwait(false);
            }
        }

        // Late decisions (#4627). A saga snap0 had in flight can decide and
        // drain some of its keys while the passes run: those keys reach the
        // committed pass as plain values, the rest ship as prepared rows. Were
        // its terminal then trimmed (a forced gap), nothing would ever settle
        // the prepared rows on the receiver, which would serve the saga split.
        // So every saga shipped as prepared rows is re-read once the passes are
        // done, and a decision recorded meanwhile ships as a decision row too.
        // The re-reads are one batched read per owning registry key, taken
        // after the passes; a saga deciding after it is caught by the
        // completion step's snap1, which is taken later still.
        List<Guid>? undecided = null;
        foreach (var txid in preparedSagas)
        {
            if (snap0 is not null && snap0.TryGetValue(txid, out var known) && known is TxStatus.Committed or TxStatus.Aborted)
            {
                continue;
            }

            (undecided ??= new List<Guid>()).Add(txid);
        }

        var lateRecorded = undecided is null
            ? null
            : await Orleans.Lattice.BPlusTree.Grains.TxRegistryFanOut
                .GetRecordedStatusManyAsync(_grainFactory, treeName, undecided)
                .ConfigureAwait(false);

        foreach (var txid in undecided ?? [])
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (lateRecorded!.TryGetValue(txid, out var recorded) && recorded is TxStatus.Committed or TxStatus.Aborted)
            {
                lateDecided.Add(txid);
                yield return await crossTreeNames.NameAsync(new SnapshotEntry
                {
                    Key = string.Empty,
                    Value = null!,
                    TransactionId = txid,
                    SettledDecision = recorded == TxStatus.Committed,
                }).ConfigureAwait(false);
            }
        }

        if (SkipCompletionForTesting)
        {
            yield break;
        }

        await foreach (var completion in EnumerateCompletionAsync(
                treeName, physicalTreeId, partitions, snap0, openHeads, lateDecided, crossTreeNames, cancellationToken)
            .ConfigureAwait(false))
        {
            yield return completion;
        }
    }

    /// <summary>
    /// The export's completion step (issue #4685).
    /// <para>
    /// The passes read each leaf at its own instant. A saga S that decides
    /// while they run can therefore be captured with one key pre-saga (read
    /// before S prepared it) and another post-saga (read after S's terminal
    /// drained it); and when S is absent from snap0 and the prepared pass
    /// shipped no bucket of it, no decision row names it either. The receiver
    /// would serve S split until the incremental stream delivered S's last
    /// source-shard terminal.
    /// </para>
    /// <para>
    /// The completion takes snap1 once the passes are done, then every WAL
    /// partition's head C1. L is every saga decided in snap1 that snap0 did not
    /// have decided. For each S in L it ships a decision row, and, when S
    /// committed, every prepare of S the log holds in [C0, C1) as a committed
    /// row at the prepare's own stamp. Why that ships every saga whole:
    /// </para>
    /// <list type="bullet">
    /// <item><description>A saga undecided at snap1 has drained nothing before
    /// the passes ended (a terminal drains only after the decision), so every
    /// key of it shipped pre-saga or as a bucket; the receiver's tally hides it
    /// until the stream settles it.</description></item>
    /// <item><description>A saga decided at snap0 is shipped whole by the
    /// passes, as before.</description></item>
    /// <item><description>A key of an S in L whose prepare is below C0 was
    /// prepared before the passes read it, so they captured it as its bucket
    /// (which S's decision row settles) or as its drained value: never as
    /// neither. C0 is read before snap0, so every prepare S stages after snap0
    /// is at or above it.</description></item>
    /// <item><description>A prepare of S at or above C0 precedes S's decision,
    /// which precedes snap1, which precedes C1, so it is in [C0, C1) and ships
    /// committed. Last-writer-wins at the prepare's own stamp keeps it above
    /// the pre-saga value the passes may have shipped for the key (the leaf
    /// stamped the prepare after that value), and makes it a no-op over the
    /// drained value, which carries the same stamp. A typed CRDT prepare ships
    /// its delta: CRDT deltas are joins, so applying it over a drained state
    /// that already includes it changes nothing.</description></item>
    /// </list>
    /// <para>
    /// The decision rows rely on S still being recorded at snap1: the export
    /// holds the tree's decision purges (<see cref="IWalPurgeHoldGrain"/>) from
    /// before snap0 until this step has read the log. The step fails closed,
    /// with a retryable <see cref="TimeoutException"/> the bootstrap retries
    /// whole, when the log no longer holds [C0, C1) or the tree was moved to
    /// another physical copy while the export ran.
    /// </para>
    /// </summary>
    private async IAsyncEnumerable<SnapshotEntry> EnumerateCompletionAsync(
        string treeName,
        string physicalTreeId,
        int partitions,
        Dictionary<Guid, TxStatus>? snap0,
        long[] openHeads,
        HashSet<Guid> decisionRowsShipped,
        CrossTreeNames crossTreeNames,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var snap1 = await Orleans.Lattice.BPlusTree.Grains.TxRegistryFanOut
            .StableSnapshotAsync(_grainFactory, treeName)
            .ConfigureAwait(false);

        var committedLate = new HashSet<Guid>();
        var snap1Rows = snap1?.ToList() ?? [];
        List<Guid>? snap1Indeterminate = null;
        foreach (var (txid, decided) in snap1Rows)
        {
            if (decided == TxStatus.Indeterminate
                && !(snap0 is not null && snap0.TryGetValue(txid, out var atOpen) && atOpen is TxStatus.Committed or TxStatus.Aborted))
            {
                (snap1Indeterminate ??= new List<Guid>()).Add(txid);
            }
        }

        var snap1Recorded = snap1Indeterminate is null
            ? null
            : await Orleans.Lattice.BPlusTree.Grains.TxRegistryFanOut
                .GetRecordedStatusManyAsync(_grainFactory, treeName, snap1Indeterminate)
                .ConfigureAwait(false);

        foreach (var (txid, decided) in snap1Rows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (snap0 is not null && snap0.TryGetValue(txid, out var atOpen) && atOpen is TxStatus.Committed or TxStatus.Aborted)
            {
                continue;
            }

            var status = decided;
            if (status == TxStatus.Indeterminate)
            {
                status = snap1Recorded!.TryGetValue(txid, out var recorded) ? recorded : TxStatus.InFlight;
            }

            if (status is not (TxStatus.Committed or TxStatus.Aborted))
            {
                continue;
            }

            if (status == TxStatus.Committed)
            {
                committedLate.Add(txid);
            }

            if (decisionRowsShipped.Add(txid))
            {
                yield return await crossTreeNames.NameAsync(new SnapshotEntry
                {
                    Key = string.Empty,
                    Value = null!,
                    TransactionId = txid,
                    SettledDecision = status == TxStatus.Committed,
                }).ConfigureAwait(false);
            }
        }

        var closeHeads = await ReadHeadsAsync(physicalTreeId, partitions, readable: false, cancellationToken).ConfigureAwait(false);
        var physicalAtClose = await _grainFactory.GetLatticeRegistry().ResolveAsync(treeName).ConfigureAwait(false);
        if (!string.Equals(physicalAtClose, physicalTreeId, StringComparison.Ordinal))
        {
            throw new TimeoutException(
                $"Tree '{treeName}' moved from physical copy '{physicalTreeId}' to '{physicalAtClose}' while it was exported; "
                + "the export cannot complete the sagas that decided during it from one log. Retry the export.");
        }

        if (committedLate.Count == 0 || SkipCompletionSegmentForTesting)
        {
            yield break;
        }

        // Stream each partition's segment page by page, keeping only the
        // prepares of the sagas being completed: memory is one page.
        for (var partition = 0; partition < partitions; partition++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var from = openHeads[partition];
            var to = closeHeads[partition];
            if (to <= from)
            {
                continue;
            }

            var wal = _grainFactory.GetGrain<IWalShardGrain>($"{physicalTreeId}/{partition}");
            await AwaitReadableAsync(wal, to, treeName, partition, cancellationToken).ConfigureAwait(false);

            var next = from;
            while (next < to)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var page = await wal.ReadAsync(next, CompletionPageSize, cancellationToken).ConfigureAwait(false);
                if (page.Entries.Count == 0)
                {
                    break;
                }

                foreach (var sequenced in page.Entries)
                {
                    if (sequenced.Sequence >= to)
                    {
                        break;
                    }

                    var record = sequenced.Entry;
                    if (!record.IsPrepared
                        || record.Op is not (MutationKind.Set or MutationKind.Delete)
                        || !committedLate.Contains(record.TransactionId))
                    {
                        continue;
                    }

                    var isTombstone = record.Op == MutationKind.Delete || record.IsTombstone;
                    yield return new SnapshotEntry
                    {
                        Key = record.Key,
                        Value = isTombstone ? Array.Empty<byte>() : (record.Value ?? Array.Empty<byte>()),
                        Timestamp = record.Timestamp,
                        IsTombstone = isTombstone,
                        ExpiresAtTicks = record.ExpiresAtTicks,
                        Delta = record.Delta,
                        Mode = record.Mode,
                    };
                }

                if (page.NextSequence <= next)
                {
                    break;
                }

                next = page.NextSequence;
            }

            // Fail closed when a trim reached into the segment: a prepare it
            // removed cannot be shipped, so the completion would be partial.
            var lowest = await wal.GetLowestRetainedSequenceAsync(cancellationToken).ConfigureAwait(false);
            if (lowest < 0 || lowest > from)
            {
                throw new TimeoutException(
                    $"WAL partition {partition} of tree '{treeName}' was trimmed past the export's opening head {from} "
                    + $"(lowest retained {lowest}) before the export read the sagas that decided during it. Retry the export.");
            }
        }
    }

    /// <summary>
    /// Records the export's cut (issue #5794). Best-effort: without the record a
    /// shipper keeps its conservative marker, so a failure only costs a re-seed.
    /// </summary>
    private async Task RecordExportCutAsync(string treeName, long exportEpoch, string physicalTreeId, long[] openHeads)
    {
        try
        {
            await _grainFactory
                .GetGrain<IReplicationExportEpochGrain>(treeName)
                .RecordCutAsync(new ReplicationExportCut
                {
                    Epoch = exportEpoch,
                    WalTreeId = physicalTreeId,
                    OpenHeads = openHeads,
                })
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                ex,
                "Recording the open heads of export {Epoch} of tree {TreeName} failed; a peer whose lineage moves may be "
                + "re-seeded again.",
                exportEpoch,
                treeName);
        }
    }

    /// <summary>
    /// Every WAL partition's head: the readable head (one past the highest
    /// sequence a read exposes, below any write still in flight) when
    /// <paramref name="readable"/>, else the next sequence an append takes.
    /// </summary>
    private async Task<long[]> ReadHeadsAsync(string physicalTreeId, int partitions, bool readable, CancellationToken cancellationToken)
    {
        var heads = new Task<long>[partitions];
        for (var partition = 0; partition < partitions; partition++)
        {
            var wal = _grainFactory.GetGrain<IWalShardGrain>($"{physicalTreeId}/{partition}");
            heads[partition] = readable
                ? wal.GetReadableHeadAsync(cancellationToken).AsTask()
                : wal.GetNextSequenceAsync(cancellationToken).AsTask();
        }

        return await Task.WhenAll(heads).ConfigureAwait(false);
    }

    /// <summary>
    /// Waits, bounded, until <paramref name="wal"/> exposes every sequence below
    /// <paramref name="head"/>, so a read below it sees each write that landed.
    /// </summary>
    private static async Task AwaitReadableAsync(IWalShardGrain wal, long head, string treeName, int partition, CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow + CompletionReadableWait;
        while (await wal.GetReadableHeadAsync(cancellationToken).ConfigureAwait(false) < head)
        {
            if (DateTimeOffset.UtcNow >= deadline)
            {
                throw new TimeoutException(
                    $"WAL partition {partition} of tree '{treeName}' did not expose sequence {head - 1} within {CompletionReadableWait}; "
                    + "the export cannot read the sagas that decided during it. Retry the export.");
            }

            await Task.Delay(CompletionReadablePoll, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Releases export purge holds a crashed export left behind. A live export
    /// removes its own hold when it ends; one older than
    /// <see cref="StaleExportHoldAge"/> belongs to an export that cannot still
    /// be running, and left in place it would suspend the tree's decision purges
    /// for ever.
    /// </summary>
    private static async Task ReleaseStaleExportHoldsAsync(IWalPurgeHoldGrain purgeHold)
    {
        var holds = await purgeHold.GetAsync().ConfigureAwait(false);
        var cutoff = DateTimeOffset.UtcNow - StaleExportHoldAge;
        foreach (var (consumerId, hold) in holds)
        {
            if (consumerId.StartsWith(ExportPurgeHoldPrefix, StringComparison.Ordinal) && hold.Since < cutoff)
            {
                await purgeHold.RemoveAsync(consumerId).ConfigureAwait(false);
            }
        }
    }

    /// <summary>The purge-hold consumer id prefix of an export's hold (issue #4685).</summary>
    internal const string ExportPurgeHoldPrefix = "snapshot-export/";

    /// <summary>How long a crashed export's purge hold outlives it before the next export releases it.</summary>
    internal static readonly TimeSpan StaleExportHoldAge = TimeSpan.FromHours(24);

    private const int CompletionPageSize = 256;

    private static readonly TimeSpan CompletionReadableWait = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan CompletionReadablePoll = TimeSpan.FromMilliseconds(10);

    /// <summary>Test seam: skips the completion step entirely (issue #4685 perturbation).</summary>
    internal bool SkipCompletionForTesting { get; set; }

    /// <summary>Test seam: ships the completion's decision rows but not its log segment (issue #4685 perturbation).</summary>
    internal bool SkipCompletionSegmentForTesting { get; set; }

    /// <summary>
    /// Test seam: runs after the export's registry snapshot (snap0) is taken
    /// and before any pass reads the tree, so a test can decide a saga
    /// mid-export (#4627).
    /// </summary>
    internal Func<Task>? AfterRegistrySnapshotForTesting { get; set; }

    /// <summary>
    /// Test seam: runs after the prepared-row pass and before the
    /// committed-projection pass, so a test can run a saga the prepared pass
    /// never saw and drain part of it before the committed pass reads it
    /// (#4598).
    /// </summary>
    internal Func<Task>? AfterPreparedPassForTesting { get; set; }

    /// <summary>
    /// Test seam: runs in the committed-projection pass before each key is
    /// read, so a test can run a saga between two of the pass's reads (#4685).
    /// </summary>
    internal Func<string, Task>? BeforeCommittedEntryForTesting { get; set; }

    /// <summary>
    /// Test seam: runs after the committed-projection pass and before the
    /// tombstone pass, so a test can move the tree's alias between them (#5548).
    /// </summary>
    internal Func<Task>? BeforeTombstonePassForTesting { get; set; }

    /// <summary>
    /// Runs every step of <paramref name="source"/> under the export's decisions (issue #7103). The
    /// scope is request-context state, which an async iterator does not keep across its yields: around a
    /// loop that yields, it would hold for the first step only.
    /// </summary>
    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> InDecisionScopeAsync(
        IAsyncEnumerable<KeyValuePair<string, byte[]>> source,
        Dictionary<Guid, TxStatus>? decisions,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await using var rows = source.GetAsyncEnumerator(cancellationToken);
        while (true)
        {
            using (LatticeRegistrySnapshotContext.BeginScope(decisions))
            {
                if (!await rows.MoveNextAsync().ConfigureAwait(false))
                {
                    yield break;
                }
            }

            yield return rows.Current;
        }
    }

    /// <summary>How often the export reads a key that its scan found and that then reads as absent (#7103).</summary>
    private const int MaxUnprovenReads = 3;

    private static readonly TimeSpan UnprovenReadDelay = TimeSpan.FromMilliseconds(200);

    /// <summary>
    /// Whether the key's leaf holds a delete or an expired row for it (issue #7103). A point read says
    /// "absent" for other reasons as well: the leaf still refuses a slot that a split had taken (#7101),
    /// or it runs an earlier version and divides just now.
    /// </summary>
    private async Task<bool> IsDeletedOrExpiredAsync(string treeName, string physicalTreeId, string key)
    {
        try
        {
            var map = await ReadPinnedShardMapAsync(treeName, physicalTreeId).ConfigureAwait(false);
            var rows = await _grainFactory
                .GetGrain<IShardRootGrain>($"{physicalTreeId}/{map.Resolve(key)}")
                .GetVisibleRawEntriesAsync([key])
                .ConfigureAwait(false);
            return rows is [{ } row] && (row.IsTombstone || row.ToLwwValue().IsExpired(DateTimeOffset.UtcNow.UtcTicks));
        }
        catch (StaleShardRoutingException)
        {
            // The key's slot moved to another shard since the map was read.
            return false;
        }
    }

    /// <summary>
    /// Reads the shard map of the physical copy the export pinned when it
    /// opened (issue #5548). One registry read serves both the check and the
    /// map. When the alias has since moved to another copy, the entry's map
    /// describes that copy, and reading through it would mix two copies in one
    /// export, so the read raises the same <see cref="StaleTreeRoutingException"/>
    /// a fenced copy raises; the export surface turns it into the transient
    /// <see cref="LatticeSnapshotExportDeferredException"/> and the receiver
    /// retries with a fresh export of the current copy.
    /// </summary>
    private async Task<ShardMap> ReadPinnedShardMapAsync(string treeName, string physicalTreeId)
    {
        var entry = await _grainFactory.GetLatticeRegistry().GetEntryAsync(treeName).ConfigureAwait(false);
        var current = entry?.PhysicalTreeId ?? treeName;
        if (!string.Equals(current, physicalTreeId, StringComparison.Ordinal))
        {
            throw new StaleTreeRoutingException(treeName, physicalTreeId, current);
        }

        return entry?.ShardMap
            ?? ShardMap.GetOrCreateDefaultShared(
                LatticeConstants.DefaultVirtualShardCount,
                LatticeConstants.DefaultShardCount);
    }

    /// <summary>
    /// Walks every shard's leaf chain on the source tree and emits a
    /// committed tombstone row (<see cref="SnapshotEntry.IsTombstone"/> set,
    /// <see cref="SnapshotEntry.IsPrepared"/> clear) for every key a leaf
    /// still holds as a tombstone, stamped with the tombstone's own HLC. A
    /// tombstone authored after a bounded export's <paramref name="asOfHlc"/>
    /// is left to the incremental stream.
    /// </summary>
    private async IAsyncEnumerable<SnapshotEntry> EnumerateTombstonesAsync(
        string treeName,
        string physicalTreeId,
        HybridLogicalClock asOfHlc,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var shardMap = await ReadPinnedShardMapAsync(treeName, physicalTreeId).ConfigureAwait(false);

        var hasUpperBound = asOfHlc != HybridLogicalClock.Zero;

        // An empty version vector dominates nothing, so every leaf answers
        // with every entry it holds, tombstones included.
        var everything = new VersionVector();

        foreach (var shardIndex in shardMap.GetPhysicalShardIndices())
        {
            cancellationToken.ThrowIfCancellationRequested();

            var shard = _grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}");
            var leafId = await shard.GetLeftmostLeafIdAsync().ConfigureAwait(false);
            while (leafId is not null)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var leaf = _grainFactory.GetGrain<IBPlusLeafGrain>(leafId.Value);
                // The delta and the successor pointer come back in one leaf
                // turn. A split that lands while the consumer drains this
                // leaf's rows only moves entries this read already captured.
                var page = await leaf.GetDeltaSinceAndNextSiblingAsync(everything).ConfigureAwait(false);
                foreach (var (key, lww) in page.Delta.Entries)
                {
                    if (!lww.IsTombstone)
                    {
                        continue;
                    }

                    if (hasUpperBound && lww.Timestamp > asOfHlc)
                    {
                        continue;
                    }

                    yield return new SnapshotEntry
                    {
                        Key = key,
                        Value = Array.Empty<byte>(),
                        Timestamp = lww.Timestamp,
                        IsTombstone = true,
                    };
                }

                leafId = page.NextSibling;
            }
        }
    }

    /// <summary>
    /// Overrides <paramref name="snap0"/> with the recorded verdict of every
    /// <see cref="TxStatus.Indeterminate"/> saga in <paramref name="mutations"/>
    /// not already in <paramref name="recordedResolved"/>, reading them in one
    /// batched call per owning registry key (#4481). A page with no such saga
    /// makes no call.
    /// </summary>
    private async Task ResolveRecordedIndeterminateAsync(
        string treeName,
        IReadOnlyList<PendingMutationSnapshot> mutations,
        Dictionary<Guid, TxStatus> snap0,
        HashSet<Guid> recordedResolved)
    {
        List<Guid>? indeterminate = null;
        foreach (var m in mutations)
        {
            if (snap0.TryGetValue(m.TransactionId, out var status)
                && status == TxStatus.Indeterminate
                && recordedResolved.Add(m.TransactionId))
            {
                (indeterminate ??= new List<Guid>()).Add(m.TransactionId);
            }
        }

        if (indeterminate is null)
        {
            return;
        }

        var recordedRows = await TxRegistryFanOut
            .GetRecordedStatusManyAsync(_grainFactory, treeName, indeterminate)
            .ConfigureAwait(false);
        foreach (var (txid, recorded) in recordedRows)
        {
            if (recorded is TxStatus.Committed or TxStatus.Aborted)
            {
                snap0[txid] = recorded;
            }
        }
    }

    /// <summary>
    /// Walks every shard's leaf chain on the source tree and emits a
    /// <see cref="SnapshotEntry"/> with <see cref="SnapshotEntry.IsPrepared"/>
    /// set for every <c>(transactionId, key)</c> pair in any leaf's
    /// pending-tx bucket whose <paramref name="snap0"/> status is
    /// <see cref="TxStatus.InFlight"/>, <see cref="TxStatus.Indeterminate"/>,
    /// or absent. Sagas snap0 had as
    /// <see cref="TxStatus.Committed"/> / <see cref="TxStatus.Aborted"/>
    /// are intentionally skipped here because the committed-projection
    /// pass under the same registry snapshot has already folded their
    /// per-key visibility into its emitted rows.
    /// <para>
    /// <b>What absence means to the receiver, and why it changed.</b> A txid
    /// absent from <paramref name="snap0"/> means the source has no decision
    /// for it, so the receiver is right to treat it as still preparing. That
    /// reading used to be unsound for one case: a saga that <i>committed</i> and
    /// whose decision then aged out of the retention window was dropped from the
    /// snapshot, so it arrived at the receiver as absence and was read as still
    /// preparing. The terminal that would have corrected it was already outside
    /// the incremental stream the receiver drains after the snapshot, so nothing
    /// on either side could repair the divergence: the source held "committed",
    /// the receiver held "preparing", permanently. The registry now carries such
    /// a row explicitly as <see cref="TxStatus.Indeterminate"/> instead of
    /// dropping it, so absence in this payload once again means only what it
    /// says, and the aged-out case is visible as the distinct thing it is.
    /// </para>
    /// </summary>
    private async IAsyncEnumerable<SnapshotEntry> EnumeratePreparedAsync(
        string treeName,
        string physicalTreeId,
        Dictionary<Guid, TxStatus> snap0,
        HashSet<Guid> recordedResolved,
        HashSet<Guid> preparedSagas,
        HybridLogicalClock asOfHlc,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // The registry's shard map is the producer-side authority on
        // virtual-slot / physical-shard layout. A tree that has been
        // written to always has a persisted map; the null fallback to
        // <see cref="LatticeConstants.DefaultShardCount"/> /
        // <see cref="LatticeConstants.DefaultVirtualShardCount"/>
        // covers a tree that exists in the registry but has not yet
        // had its map materialised (an empty pending-prepare scan in
        // that case is a no-op anyway).
        var shardMap = await ReadPinnedShardMapAsync(treeName, physicalTreeId).ConfigureAwait(false);
        var virtualShardCount = shardMap.VirtualShardCount;

        // Slot range covering every virtual slot. The leaf-side
        // <see cref="IBPlusLeafGrain.GetPendingMutationsForSlotsAsync"/>
        // primitive is slot-filtered (designed for shard splits that
        // migrate a subset of slots); for snapshot export we want every
        // pending mutation across every slot, so we pass the full
        // ascending slot array. The leaf bounds the scan by its own
        // pending-tx footprint, so the steady-state cost is dominated
        // by the saga in-flight set, not the virtual slot fan-out.
        var allSlots = new int[virtualShardCount];
        for (var i = 0; i < virtualShardCount; i++)
        {
            allSlots[i] = i;
        }

        var hasUpperBound = asOfHlc != HybridLogicalClock.Zero;
        var physicalShardIndices = shardMap.GetPhysicalShardIndices();

        foreach (var shardIndex in physicalShardIndices)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var shard = _grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}");
            var leafId = await shard.GetLeftmostLeafIdAsync().ConfigureAwait(false);
            while (leafId is not null)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var leaf = _grainFactory.GetGrain<IBPlusLeafGrain>(leafId.Value);
                // The pending mutations and the successor pointer come back in
                // one leaf turn, so a leaf costs one round trip rather than two.
                var page = await leaf
                    .GetPendingMutationsForSlotsAndNextSiblingAsync(allSlots, virtualShardCount)
                    .ConfigureAwait(false);

                // Resolve every not-yet-resolved Indeterminate saga on this page
                // in one batched registry read (one call per owning key) rather
                // than one GetRecordedStatusAsync per saga; see the per-row
                // comment below for why the recorded verdict overrides snap0.
                await ResolveRecordedIndeterminateAsync(treeName, page.Mutations, snap0, recordedResolved)
                    .ConfigureAwait(false);

                foreach (var m in page.Mutations)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    // Skip sagas snap0 already had as decided. The
                    // committed-projection pass under the same snapshot
                    // already folded them in (Committed -> prepared
                    // value surfaced as committed; Aborted -> dropped).
                    // We emit prepared rows only for sagas that snap0
                    // had as InFlight, Indeterminate, or absent, so the
                    // receiver routes them into its per-tx pending bucket
                    // where the post-snapshot incremental WAL's terminal
                    // record will flip them atomically.
                    //
                    // Indeterminate must be on the SHIPPING side of this test,
                    // not the skipping side. The committed pass runs under the
                    // same snap0 and does not surface an indeterminate saga's
                    // keys, so skipping here too would drop the prepared rows
                    // from the export entirely and lose the write.
                    //
                    // An Indeterminate row whose decision is still STORED
                    // (its tombstone aged out of the readable window) is
                    // resolved to that recorded verdict first (#4481). The
                    // receiver's registry has no row for the saga, so a key
                    // shipped as a prepared row there reads as in flight and
                    // serves its pre-saga value beside the keys the saga's
                    // terminal already drained - a split no mechanism on
                    // either side repairs. The recorded verdict is what the
                    // source's own leaf sweep finishes the stranded prepare
                    // by, so overriding snap0 with it for both passes ships
                    // the saga whole, as committed rows (or not at all on an
                    // abort), exactly as a saga snap0 had as decided. This is
                    // a transfer of state the source owns, not a disclosure
                    // to a reader, so the read path's retention mask does not
                    // apply. An Indeterminate with no stored verdict (an
                    // unreachable cross-tree delegation) still ships as
                    // prepared rows, and a row already purged reads as absent
                    // and exports the split the source itself serves (#4508).
                    // The page's recorded verdicts were resolved above, in one
                    // batched read, by ResolveRecordedIndeterminateAsync.
                    var committedBucket = snap0.TryGetValue(m.TransactionId, out var status)
                        && status == TxStatus.Committed;

                    if (hasUpperBound && m.Timestamp > asOfHlc)
                    {
                        // The prepared mutation was authored after the
                        // snapshot's as-of cut; defer it to the
                        // post-snapshot incremental WAL stream rather
                        // than leaking it across the cut.
                        continue;
                    }

                    if (committedBucket)
                    {
                        // A resident bucket of a committed saga - one snap0
                        // has as Committed whose terminal has not drained this
                        // leaf yet, or a recorded commit behind an aged-out
                        // row - ships as the committed value the terminal (or
                        // the source's leaf sweep) will install. The
                        // committed-projection pass need not enumerate a key
                        // held only in a pending bucket, so this pass emits
                        // it; without it such a saga left the export entirely
                        // and the receiver depended on the incremental stream
                        // re-shipping its prepares. A committed delete ships as a
                        // committed tombstone row, not as an absence: a
                        // bootstrap can land on a receiver copy that still
                        // holds the key's older value (a peer that fell off
                        // the log re-bootstraps in place), and an absence
                        // would leave that value beside the saga's other keys.
                        yield return new SnapshotEntry
                        {
                            Key = m.Key,
                            Value = m.IsTombstone ? Array.Empty<byte>() : (m.Value ?? Array.Empty<byte>()),
                            Timestamp = m.Timestamp,
                            IsTombstone = m.IsTombstone,
                            ExpiresAtTicks = m.ExpiresAtTicks,
                            Delta = m.Delta,
                            Mode = m.Mode,
                        };

                        continue;
                    }

                    if (snap0.TryGetValue(m.TransactionId, out status)
                        && status is TxStatus.Committed or TxStatus.Aborted)
                    {
                        if (status == TxStatus.Committed && m.IsTombstone)
                        {
                            // The committed pass reads a committed saga's
                            // pending delete as an absent key and emits
                            // nothing, so a receiver re-bootstrapping over a
                            // copy that still holds the key would keep it
                            // (#4504). Ship the delete as a committed
                            // tombstone row instead.
                            yield return new SnapshotEntry
                            {
                                Key = m.Key,
                                Value = Array.Empty<byte>(),
                                Timestamp = m.Timestamp,
                                IsTombstone = true,
                            };
                        }

                        continue;
                    }

                    preparedSagas.Add(m.TransactionId);
                    yield return new SnapshotEntry
                    {
                        Key = m.Key,
                        Value = m.Value ?? Array.Empty<byte>(),
                        Timestamp = m.Timestamp,
                        IsPrepared = true,
                        IsTombstone = m.IsTombstone,
                        TransactionId = m.TransactionId,
                        ExpiresAtTicks = m.ExpiresAtTicks,
                        // Carry the typed CRDT delta + merge mode so a
                        // bootstrap-restored prepared CRDT entry folds its
                        // per-replica delta on the receiver's terminal commit
                        // (the union) instead of installing the prepared LWW
                        // value. Plain LWW prepares carry Delta=null /
                        // Mode=LwwRegister and stay on the unchanged path.
                        Delta = m.Delta,
                        Mode = m.Mode,
                        ValueOrder = m.ValueOrder,
                    };
                }

                leafId = page.NextSibling;
            }
        }
    }

    /// <summary>
    /// Names the cross-tree operation on the export's rows of a sub-saga the
    /// source authored as part of one (issue #4683), from the authoring tree's
    /// transaction registry, which keeps the membership for as long as it
    /// stores the decision. Each saga is looked up once per export.
    /// </summary>
    internal sealed class CrossTreeNames(IGrainFactory grainFactory, string treeName)
    {
        private readonly Dictionary<Guid, CrossTreeMembership?> _known = new();

        /// <summary>Looks up <paramref name="txids"/> in one call per registry shard.</summary>
        public async Task PrefetchAsync(IEnumerable<Guid> txids)
        {
            var byRegistry = new Dictionary<GrainId, (ITxRegistryGrain Registry, List<Guid> Txids)>();
            foreach (var txid in txids)
            {
                if (txid == Guid.Empty || _known.ContainsKey(txid))
                {
                    continue;
                }

                var registry = TxRegistryRouting.GetRegistry(grainFactory, treeName, txid);
                var id = registry.GetGrainId();
                if (!byRegistry.TryGetValue(id, out var group))
                {
                    group = (registry, []);
                    byRegistry[id] = group;
                }

                group.Txids.Add(txid);
            }

            foreach (var (registry, group) in byRegistry.Values)
            {
                var found = await registry.GetCrossTreeMembershipsAsync(group).ConfigureAwait(false);
                foreach (var txid in group)
                {
                    _known[txid] = found.TryGetValue(txid, out var membership) ? membership : null;
                }
            }
        }

        /// <summary>
        /// <paramref name="row"/>, naming the cross-tree operation its saga
        /// belongs to when it belongs to one.
        /// </summary>
        public async ValueTask<SnapshotEntry> NameAsync(SnapshotEntry row)
        {
            if (row.TransactionId == Guid.Empty)
            {
                return row;
            }

            if (!_known.TryGetValue(row.TransactionId, out var membership))
            {
                await PrefetchAsync([row.TransactionId]).ConfigureAwait(false);
                membership = _known[row.TransactionId];
            }

            return membership is null
                ? row
                : row with
                {
                    CrossTreeOperationId = membership.OperationId,
                    CrossTreeParticipants = membership.Participants,
                    CrossTreeDecisionStamps = membership.DecisionStamps,
                    CrossTreeDecisionSequences = membership.DecisionSequences,
                };
        }
    }
}
