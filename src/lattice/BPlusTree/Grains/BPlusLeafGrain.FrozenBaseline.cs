using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Frozen-baseline capture partial for <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>. Adds the
/// two read-only seams the per-shard snapshot-baseline capture
/// (<see cref="ShardRootGrain.CaptureSnapshotBaselineAsync"/>) drives across a
/// shard's leaf chain:
/// <list type="number">
/// <item><description>
/// <see cref="FreezeProjectionAsync"/> - copies this leaf's committed cache,
/// its per-partition projection frontier, and its in-flight prepared sagas
/// into a serializable <see cref="LeafBaselineFreeze"/> without mutating any
/// leaf state.
/// </description></item>
/// <item><description>
/// <see cref="FoldTailOntoFrozenAsync"/> - replays only this leaf's own
/// <c>(frontier_p, capturedHead_p]</c> WAL tail on top of the frozen cache
/// (re-seeded from the freeze) and returns the materialised rows, which the
/// shard root unions into the durable per-shard
/// <see cref="State.SnapshotShardBaseline"/>.
/// </description></item>
/// </list>
/// Splitting freeze and fold lets the shard root capture <c>capturedHead</c>
/// uniformly <b>after</b> every leaf has frozen, guaranteeing
/// <c>frontier_p &lt;= capturedHead_p</c> with no overshoot, while folding each
/// leaf's tail exactly once (CRDT folds are not idempotent). The frozen state
/// travels to the shard root and back rather than being held on the leaf
/// between the two calls, so a leaf reactivation in that window cannot lose it.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <inheritdoc />
    /// <inheritdoc />
    public async Task<LeafBaselineFreezePage> FreezeProjectionAndNextSiblingAsync(CancellationToken cancellationToken)
    {
        var freeze = await FreezeProjectionAsync(cancellationToken);
        return new LeafBaselineFreezePage { Freeze = freeze, NextSibling = state.State.NextSibling };
    }

    /// <summary>
    /// The read-only freeze <see cref="FreezeProjectionAndNextSiblingAsync"/>
    /// returns: this leaf's committed projection cache, per-partition projection
    /// frontier and in-flight prepared sagas. Not a grain call.
    /// </summary>
    internal async Task<LeafBaselineFreeze> FreezeProjectionAsync(CancellationToken cancellationToken)
    {
        await AwaitReplayBarrierAsync();
        // A copy must not get an old row of a key that the next leaf has newer or deleted (issue #7087).
        await CompareEndWithNextLeafAsync();

        cancellationToken.ThrowIfCancellationRequested();

        var resolved = await GetOptionsAsync();
        var partitionCount = Math.Max(1, resolved.WalPartitions);

        var treeId = state.State.TreeId
            ?? throw new InvalidOperationException(
                "FreezeProjectionAsync was called on a leaf whose tree id is unset; the shard root "
                + "must only freeze leaves it has already attached.");

        // Before the heads are read. Writes run beside this call while it waits for the log, and what they fold into the cache
        // meanwhile lies below heads that are read afterwards.
        var unread = await ReadPreparesNamedAtBirthAsync(treeId, cancellationToken);

        // Read each partition's WAL head BEFORE copying the cache: every owned record at an
        // offset below the head has already been folded into the warm cache, and
        // any record appended at or above the head lands in the fold tail. The
        // head is therefore the exact per-partition frontier the cache reflects,
        // unlike the persisted checkpoint, which lags the warm cache and would
        // make the tail re-fold records already present (double-counting CRDTs).
        var heads = await CaptureWalHeadsByPartitionAsync(treeId);

        // A bulk write runs beside this call. Its record can be in the log below these heads while its rows are not in the cache
        // yet, and it is confirmed a moment later. The rows and the tail would both lack it, and an incremental backup that goes
        // on from here as well. So the writes that began before the heads were read are waited for. One that began later
        // may be in the rows and in the tail: that is the same row twice.
        if (!await DrainMutationsAdmittedBeforeAsync(allowance: 0))
            throw new TimeoutException($"Leaf {context.GrainId} could not be copied for a snapshot: a write that began before has not ended within {_mutationDrainDeadline}. Open the snapshot again.");

        // Copy the committed cache rows under this single grain turn; the
        // resulting list is a self-contained value snapshot that survives
        // subsequent foreground mutations on this activation.
        //
        // Walked in bounded key windows rather than over the whole-cache view.
        // This seam does genuinely retain every row - `rows` is the return
        // value, and the shard root unions it into the durable per-shard
        // baseline - so the copy itself is unavoidably a function of the leaf's
        // size and no walk can change that. What the window walk removes is the
        // SECOND, permanent copy. The whole-cache view calls HydrateAll, which
        // ends in DetachSnapshot, so a freeze also left every row resident in
        // the leaf's own cache for the life of the activation, with the lazily
        // hydrated frame gone for good and no later eviction able to recover
        // the footprint.
        //
        // That is what forfeits the leaf's cheap division (issue #2771): an
        // oversized leaf can be divided from frame keys alone while the frame
        // is attached, and only then. Baseline capture is the worst possible
        // place to lose it, because ShardRootGrain.CaptureSnapshotBaselineAsync
        // drives this call across every leaf in the shard - so one capture pass
        // detached the whole chain at once, and the oversized leaves it was
        // meant to make durable could no longer divide.
        //
        // The windows are disjoint and exhaustive, so every row is still
        // visited exactly once and `rows` is element-for-element what the
        // one-pass walk produced, in the same ascending key order.
        var rows = new List<LeafSnapshotRow>(Cache.Count);
        foreach (var (startInclusive, endExclusive) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var kv in Cache.EnumerateRange(startInclusive, endExclusive))
            {
                // GetMergeModeWithoutHydrating, not GetMergeMode: the latter
                // ends in TrimToBudget, which evicts rows from the dictionary
                // this loop's enumerator is walking. The key is resident by
                // construction - the walk just yielded it - so the two agree.
                rows.Add(new LeafSnapshotRow(kv.Key, kv.Value, Cache.GetMergeModeWithoutHydrating(kv.Key)));
            }
        }

        // Per-partition frontier the cache already reflects, expressed as the
        // ReadSliceAsync fromExclusive lower bound. The head is exclusive (a
        // record count), so the cache spans [0, head) and the highest cached
        // offset is head - 1; the fold tail (frontier, capturedHead] therefore
        // begins at the first un-cached offset and applies every WAL record
        // exactly once relative to this frozen cache. An empty partition
        // (head 0) yields the -1 "from the beginning" sentinel.
        var frontier = new long[partitionCount];
        for (var p = 0; p < partitionCount; p++)
        {
            var head = p < heads.Length ? heads[p] : 0;
            frontier[p] = head - 1;
        }

        var held = FlattenPendingForFreeze();
        IReadOnlyList<LeafBaselinePendingEntry> pending = unread.Count == 0 ? held
            : [.. held, .. unread.Where(entry => !held.Any(one => one.TransactionId == entry.TransactionId && one.Key == entry.Key) && IsAwaited(entry.TransactionId, entry.Key))];

        return new LeafBaselineFreeze
        {
            Rows = rows,
            FrontierPerPartition = frontier,
            Pending = pending,
            DeletesUnderRows = CaptureDeletesUnderRows(),
            DeletesUnknownUpTo = _deletesUnknownUpTo,
            RowsOfOtherShards = CaptureRowsOfOtherShards(),
            CopiesUnderRows = CaptureCopiesUnderRows(),
            UnplacedChanges = CaptureUnplacedChanges(),
            RowsBelowOpenDeletes = CaptureRowsBelowOpenDeletes(),
            WhatStays = WhatStaysBesideOpenBatches(),
            RecentlyTerminal = _recentlyTerminal is { Count: > 0 } terminal
                ? [.. terminal]
                : Array.Empty<Guid>(),
        };
    }

    /// <summary>Whether the leaf was told at its birth that the batch is open on the key, and has neither its prepare nor its end.</summary>
    private bool IsAwaited(Guid batch, string key) =>
        _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true && !IsTerminalWitnessed(batch, key)
        && StillOpenSinceBirth().Any(open => open.Batch == batch && open.Key == key);

    /// <summary>What <see cref="ReadPreparesNamedAtBirthAsync"/> has found, or <see langword="null"/> where the log has no prepare any more. The log is read once for each batch and key.</summary>
    private Dictionary<(Guid Batch, string Key), LeafBaselinePendingEntry?>? _preparesNamedAtBirth;

    /// <summary>How many of the newest records <see cref="ReadPreparesNamedAtBirthAsync"/> reads first. Each further step is four times as wide.</summary>
    private const int FirstReadForNamedPrepares = 1024;

    /// <summary>
    /// The prepares of the batches that were open when a division made this leaf. It knows their names, and has the prepares only once it has opened again.
    /// The end of such a batch in the tail, or a decision that has not reached the leaf, would find nothing in the base.
    /// They stand anywhere below the birth. A batch that is open was mostly prepared a short while ago, so the log is read from its end backwards.
    /// </summary>
    private async Task<List<LeafBaselinePendingEntry>> ReadPreparesNamedAtBirthAsync(string treeId, CancellationToken cancellationToken)
    {
        var awaited = state.State.BatchesOpenAtBirth is null ? [] : StillOpenSinceBirth().Where(open => IsAwaited(open.Batch, open.Key)).Select(static open => (open.Batch, open.Key)).ToHashSet();
        if (awaited.Count == 0)
        {
            _preparesNamedAtBirth = null;
            return [];
        }

        var found = _preparesNamedAtBirth ??= [];
        foreach (var known in found.Keys.Except(awaited).ToArray())
            found.Remove(known);
        var unknown = awaited.Except(found.Keys).ToArray();
        if (unknown.Length > 0)
        {
            var heads = await CaptureWalHeadsByPartitionAsync(treeId);
            var ownership = LeafReplayOwnership.Capture(state.State, await ResolveReplayShardMapAsync(treeId));
            var options = await GetOptionsAsync();
            foreach (var named in unknown.GroupBy(open => PartitionOfKey(open.Key, heads.Length)))
            {
                var missing = named.ToHashSet();
                var sliceReader = new ReplaySliceReader(grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{named.Key}"), treeId, named.Key, options.WalReplaySliceBudget, ownership.Filter);
                long width = FirstReadForNamedPrepares;
                for (var to = heads[named.Key] - 1; to >= 0 && missing.Count > 0; to -= width, width *= 4)
                {
                    foreach (var (prepare, entry) in await ReadPreparesAsync(sliceReader, named.Key, Math.Max(-1, to - width), to, missing, cancellationToken))
                    {
                        found[prepare] = entry;
                        missing.Remove(prepare);
                    }
                }

                foreach (var prepare in missing)
                    found[prepare] = null;
            }
        }

        return [.. found.Values.OfType<LeafBaselinePendingEntry>()];
    }

    /// <summary>The newest prepares of <paramref name="wanted"/> in the part of the log above <paramref name="from"/> up to <paramref name="to"/>. One that this shard has logged itself goes before another shard's.</summary>
    private async Task<Dictionary<(Guid Batch, string Key), LeafBaselinePendingEntry>> ReadPreparesAsync(
        ReplaySliceReader sliceReader, int partition, long from, long to, HashSet<(Guid Batch, string Key)> wanted, CancellationToken cancellationToken)
    {
        Dictionary<(Guid Batch, string Key), LeafBaselinePendingEntry> found = [];
        HashSet<(Guid Batch, string Key)> own = [];
        while (from < to)
        {
            var slice = await sliceReader.ReadSliceAsync(from, to, null, cancellationToken);
            if (slice.Count == 0 || slice[^1].Offset <= from)
                break;
            foreach (var (offset, mutation) in slice.Select(static entry => (entry.Offset, entry.Mutation)))
            {
                var prepare = (mutation.TransactionId, mutation.Key);
                if (!mutation.IsPrepared || !wanted.Contains(prepare) || (IsOtherShards(mutation) && own.Contains(prepare)))
                    continue;
                if (!IsOtherShards(mutation))
                    own.Add(prepare);
                found[prepare] = AsPending(mutation, partition, offset);
            }

            from = slice[^1].Offset;
        }

        return found;
    }

    private LeafBaselinePendingEntry AsPending(in LatticeMutation prepare, int partition, long offset)
    {
        var isDelete = prepare.IsTombstone || prepare.Kind == MutationKind.Delete;
        CarriedPrepareRecord? carried = CarriedPrepareRecord.Is(prepare) ? new(prepare.ShardIndex, partition, offset) : null;
        return new(prepare.TransactionId, prepare.Key, new()
        {
            Value = isDelete ? null : prepare.Value, Timestamp = prepare.Timestamp, IsTombstone = isDelete, ExpiresAtTicks = isDelete ? 0 : prepare.ExpiresAtTicks,
            OriginClusterId = LatticeRowOrigin.FromRecord(prepare.OriginClusterId, LocalOrigin), VectorClock = prepare.VectorClock,
        }, prepare.Delta, prepare.ChangeKind)
        {
            StampedHere = prepare.PrepareStampOriginal && !prepare.IsMigrated, ValueOrder = prepare.ValueOrder,
            CarriedShard = carried?.Shard, CarriedPartition = carried?.Partition ?? 0, CarriedOffset = carried?.Offset ?? 0,
        };
    }

    /// <summary>
    /// Flattens the leaf's in-memory prepared-saga buckets
    /// (<see cref="_pendingTx"/> plus the parallel
    /// <see cref="_pendingTxDeltas"/> CRDT side-map) into a flat, serializable
    /// list. A prepared saga whose terminal lands in the fold tail must be
    /// re-seeded into the capture-time fold first, or the tail's terminal
    /// would drain an empty bucket and silently lose the committed write.
    /// </summary>
    private IReadOnlyList<LeafBaselinePendingEntry> FlattenPendingForFreeze()
    {
        if (_pendingTx is null || _pendingTx.Count == 0)
        {
            return Array.Empty<LeafBaselinePendingEntry>();
        }

        var pending = new List<LeafBaselinePendingEntry>();
        foreach (var (txId, bucket) in _pendingTx)
        {
            var deltas = _pendingTxDeltas is not null
                && _pendingTxDeltas.TryGetValue(txId, out var db)
                ? db
                : null;
            foreach (var (key, value) in bucket)
            {
                byte[]? delta = null;
                var mode = LatticeMergeMode.LwwRegister;
                if (deltas is not null && deltas.TryGetValue(key, out var dm))
                {
                    delta = dm.Delta;
                    mode = dm.Mode;
                }
                var carried = CarriedPrepareOf(txId, key);
                pending.Add(new LeafBaselinePendingEntry(txId, key, AsHandedOn(txId, key, value), delta, mode)
                {
                    StampedHere = WasStampedHere(txId, key, value),
                    CarriedShard = carried?.Shard,
                    CarriedPartition = carried?.Partition ?? 0,
                    CarriedOffset = carried?.Offset ?? 0,
                    ValueOrder = SaidOrderOf(txId, key),
                });
            }
        }
        return pending;
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<LeafSnapshotRow>> FoldTailOntoFrozenAsync(
        LeafBaselineFreeze freeze,
        long[] capturedHead,
        CancellationToken cancellationToken) =>
        FoldTailOntoFrozenCoreAsync(freeze, capturedHead, decisionGate: null, requireGate: false, cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<LeafSnapshotRow>> FoldTailOntoFrozenGatedAsync(
        LeafBaselineFreeze freeze,
        long[] capturedHead,
        SnapshotDecisionGate decisionGate,
        CancellationToken cancellationToken) =>
        FoldTailOntoFrozenCoreAsync(freeze, capturedHead, decisionGate, requireGate: true, cancellationToken);

    private async Task<IReadOnlyList<LeafSnapshotRow>> FoldTailOntoFrozenCoreAsync(
        LeafBaselineFreeze freeze,
        long[] capturedHead,
        SnapshotDecisionGate? decisionGate,
        bool requireGate,
        CancellationToken cancellationToken)
    {
        await AwaitReplayBarrierAsync();

        ArgumentNullException.ThrowIfNull(freeze);
        ArgumentNullException.ThrowIfNull(capturedHead);
        if (requireGate)
            ArgumentNullException.ThrowIfNull(decisionGate);
        cancellationToken.ThrowIfCancellationRequested();

        var treeId = state.State.TreeId
            ?? throw new InvalidOperationException(
                "FoldTailOntoFrozenAsync was called on a leaf whose tree id is unset; the shard root "
                + "must only fold baseline tails for leaves it has already attached.");

        var folder = new SnapshotProjectionFolder(treeId, ResolveCrdtShapeRegistry(), ResolveEnvelopeCodec(), MetricTreeId, LocalOrigin) { Shard = LogsAsShard, MayHaveBeenCleanedUp = MayHaveBeenCleanedUp, ReplicatesToOthers = ReplicatesToOthers, DeclaredKind = DeclaredMergeMode() };

        // Seed the frozen committed cache and prepared sagas before the tail
        // fold so a terminal in the tail resolves against the real prepared
        // mutation, exactly as a live activation's two-pass replay does.
        foreach (var row in freeze.Rows)
        {
            folder.SeedRow(row.Key, row.Value, row.MergeMode);
        }
        folder.SeedDeletes(freeze.DeletesUnderRows, freeze.DeletesUnknownUpTo, LogsAsShard);
        folder.SeedRowsOfOtherShards(freeze.RowsOfOtherShards);
        folder.SeedCopies(freeze.CopiesUnderRows);
        folder.SeedUnplacedChanges(freeze.UnplacedChanges);
        folder.SeedRowsBelowOpenDeletes(freeze.RowsBelowOpenDeletes);
        folder.SeedWhatStays(freeze.WhatStays);
        foreach (var p in freeze.Pending)
        {
            folder.SeedPending(p.TransactionId, p.Key, p.Value, p.Delta, p.Mode, p.StampedHere, p.Carried(), p.ValueOrder);
        }

        var replayShardMap = await ResolveReplayShardMapAsync(treeId);
        var frontier = freeze.FrontierPerPartition;
        var partitionCount = Math.Min(frontier.Count, capturedHead.Length);

        // The ownership every slice is judged by and pushed down with (issue
        // #3565), captured once for the whole fold so the two cannot diverge.
        var ownership = LeafReplayOwnership.Capture(state.State, replayShardMap);

        // Pass 1: fold each partition's own (frontier, capturedHead] tail.
        // Saga terminals and DeleteRange are deferred to pass 2 for the same
        // multi-partition saga-atomicity and tombstone-ordering reasons the
        // live activation replay defers them.
        var deferred = new List<LatticeMutation>();
        for (var partition = 0; partition < partitionCount; partition++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var fromExclusive = frontier[partition];
            var toInclusive = capturedHead[partition] - 1;
            if (fromExclusive >= toInclusive)
                continue;

            var coordinator = grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(
                $"{treeId}/{partition}");

            // Issue #2899. This site is one of the two that kept the constant
            // while the activation-time replay learned to narrow, and it is
            // fanned out across every frozen leaf of the shard with no replay
            // permit held, so both terms of the peak-memory product were
            // unbounded here. The reader supplies the narrowing, the widening
            // and the counter's priming together, starting at the configured
            // width (issue #2898).
            var sliceReader = new ReplaySliceReader(
                coordinator,
                treeId,
                partition,
                (await GetOptionsAsync()).WalReplaySliceBudget,
                ownership.Filter,
                pressure: StoragePressureRecorder.ForObservedWalPartition(
                    context.ActivationServices, treeId, partition));

            while (fromExclusive < toInclusive)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var slice = await sliceReader.ReadSliceAsync(
                    fromExclusive,
                    toInclusive,
                    (ex, narrowedTo) => ReplayLogger(context)?.LogWarning(
                        ex,
                        "Leaf {GrainId} baseline tail fold of tree {TreeId} partition {Partition} could not "
                        + "afford a commit-log read from offset {FromExclusive}; narrowing the slice budget to "
                        + "{SliceBudget} entries and retrying the same range.",
                        context.GrainId,
                        treeId,
                        partition,
                        fromExclusive,
                        narrowedTo),
                    cancellationToken);

                if (slice.Count == 0)
                    break;

                foreach (var entry in slice)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    if (!ownership.ShouldApply(entry.Mutation))
                    {
                        continue;
                    }

                    if (SnapshotProjectionFolder.IsDeferredKind(entry.Mutation.Kind))
                    {
                        deferred.Add(ownership.OwnedPart(entry.Mutation));
                    }
                    else
                    {
                        folder.Apply(entry.Mutation, partition, entry.Offset);
                    }
                }

                var lastOffset = slice[^1].Offset;
                if (lastOffset <= fromExclusive)
                    break; // defensive: never spin if the slice failed to advance.
                fromExclusive = lastOffset;
            }
        }

        // Pass 2: drain every deferred saga terminal and range-delete tombstone
        // once every partition's per-key Set/Delete/prepare records have been
        // absorbed into the folder.
        folder.CancelChangesBeforeDeletesOf(deferred);
        foreach (var mutation in folder.InApplyOrder(deferred))
        {
            cancellationToken.ThrowIfCancellationRequested();
            folder.Apply(mutation);
        }

        // Issue #4485: resolve every bucket still pending at capturedHead
        // against the capture's decision snapshot (D0), exactly as a live
        // multi-key read resolves it, so a saga Committed in D0 reads post-saga
        // here whether or not its terminal reached this leaf before the capture.
        // Without a gate (a direct caller) a pending bucket reads pre-saga, the
        // pre-#4485 behaviour.
        if (decisionGate is not null && folder.PendingSagaCount > 0)
        {
            var txids = new List<Guid>(folder.PendingTransactionIds);
            var decisions = await GetBatchStatusesAsync(decisionGate, txids);
            folder.ResolvePendingAgainst(decisions, freeze.RecentlyTerminal);
        }

        return folder.Materialize();
    }
}
