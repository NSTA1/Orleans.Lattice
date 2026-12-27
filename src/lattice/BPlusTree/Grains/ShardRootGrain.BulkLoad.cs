using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Bottom-up bulk-load and streaming bulk-append operations.
/// </summary>
internal sealed partial class ShardRootGrain
{
    private static readonly Task<BulkOperationStatus>[] BulkOperationStatusTasks =
    [
        Task.FromResult(BulkOperationStatus.NotRunning),
        Task.FromResult(BulkOperationStatus.Running),
        Task.FromResult(BulkOperationStatus.Completed),
    ];

    /// <summary>
    /// The bulk load running on this activation, read by
    /// <see cref="GetBulkOperationStatusAsync"/> while the load's own turn is suspended
    /// (#5812). The shard root is not reentrant, so at most one load runs at a time.
    /// </summary>
    private string? _runningBulkOperationId;

    /// <summary>
    /// A bulk load that published its root and then faulted in its switch's tail, so
    /// its persisted completion is not the whole of it (review S1 of #5815). It reads
    /// as not running, so its caller re-issues it, and the re-issue's completed-id
    /// short-circuit closes the switch. Activation memory only: a fresh activation
    /// closes the switch by the idle close it arms instead.
    /// </summary>
    private string? _faultedBulkOperationId;

    /// <inheritdoc />
    public Task<BulkOperationStatus> GetBulkOperationStatusAsync(string operationId)
    {
        EnsureInternalOrigin(LatticeOperation.BulkLoad);
        // The load records itself complete when it publishes its root, before its
        // switch's tail has relocated the replaced root and closed by fence. So Running
        // wins, or a caller could proceed or cut over mid-tail; and a load whose tail
        // faulted reads as not running, or nobody would re-issue it to close the switch.
        BulkOperationStatus status;
        if (string.Equals(_runningBulkOperationId, operationId, StringComparison.Ordinal))
        {
            status = BulkOperationStatus.Running;
        }
        else if (string.Equals(_faultedBulkOperationId, operationId, StringComparison.Ordinal))
        {
            status = BulkOperationStatus.NotRunning;
        }
        else
        {
            status = state.State.LastCompletedBulkOperationId == operationId
                ? BulkOperationStatus.Completed
                : BulkOperationStatus.NotRunning;
        }

        return BulkOperationStatusTasks[(int)status];
    }

    public async Task BulkLoadAsync(string operationId, List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        _runningBulkOperationId = operationId;
        try
        {
            await BulkLoadCoreAsync(operationId, sortedEntries);
            ClearFaultedBulkLoad(operationId);
        }
        catch
        {
            NoteBulkLoadFaulted(operationId);
            throw;
        }
        finally
        {
            _runningBulkOperationId = null;
        }
    }

    /// <inheritdoc />
    public async Task BulkLoadRawAsync(string operationId, List<LwwEntry> sortedEntries)
    {
        _runningBulkOperationId = operationId;
        try
        {
            await BulkLoadRawCoreAsync(operationId, sortedEntries);
            ClearFaultedBulkLoad(operationId);
        }
        catch
        {
            NoteBulkLoadFaulted(operationId);
            throw;
        }
        finally
        {
            _runningBulkOperationId = null;
        }
    }

    private void ClearFaultedBulkLoad(string operationId)
    {
        if (string.Equals(_faultedBulkOperationId, operationId, StringComparison.Ordinal))
        {
            _faultedBulkOperationId = null;
        }
    }

    /// <summary>
    /// Review S1 of #5815: a load that faulted after it published its root left its
    /// switch open with its completion persisted. It is remembered so its status reads
    /// as not running and its caller re-issues it, and the idle close is armed so the
    /// switch is closed even when nobody does. A load that faulted before it published
    /// reads as not running already. Runs only on the failure path.
    /// </summary>
    private void NoteBulkLoadFaulted(string operationId)
    {
        if (state.State.LastCompletedBulkOperationId != operationId)
        {
            return;
        }

        _faultedBulkOperationId = operationId;
        if (HasHandOffStorage())
        {
            ArmBulkIdleClose();
        }
    }

    /// <summary>
    /// The completed-id short-circuit of a same-operation re-issue: closes the switch the
    /// load left open. When this activation remembers the load as faulted after it
    /// published, the publish's own persist may be the step that failed, so the shard-root
    /// state is persisted before the re-issue reports success (#5829). A fresh activation
    /// read its completion from storage, so it writes nothing here.
    /// </summary>
    private async Task FinishCompletedBulkLoadAsync(string operationId)
    {
        if (string.Equals(_faultedBulkOperationId, operationId, StringComparison.Ordinal))
        {
            await WriteShardStateAsync();
        }

        await MoveReplacedRootAsync();
        await FinishBulkSwitchAsync(operationId, [], relocated: false, closeNow: true);
    }

    private async Task BulkLoadCoreAsync(string operationId, List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        EnsureInternalOrigin(LatticeOperation.BulkLoad);
        ThrowIfDeleted();
        ThrowIfRetired();
        await AdmitPurgedCopyForBulkWriteAsync();
        if (state.State.LastCompletedBulkOperationId == operationId)
        {
            // A crash after the load published its root and before its switch closed
            // leaves the marker open and the hint stored. What is left on the replaced
            // root is moved now (issue #7149); the switch is closed without the hint.
            await FinishCompletedBulkLoadAsync(operationId);
            await MirrorAppliedRowsAsync(MirroredKeys(sortedEntries), joinCrdt: false, MissingRow.OmitAfterRetry);
            return;
        }

        await EnsureNoRowIsOnReplacedRootAsync(forAsLongAsItTakes: true);
        var seededRoot = await EnsureEmptyForBulkLoadAsync(nameof(BulkLoadAsync), operationId);
        ThrowIfBulkKeysMoved(sortedEntries, static entry => entry.Key);

        if (sortedEntries.Count == 0) return;

        // Stamp every entry's version in one sequential pass up front. The
        // clock is a strictly increasing sequence, so it cannot be ticked from
        // inside the overlapped wave below; ticking it here yields exactly the
        // versions the serial loop assigned, entry for entry.
        var clocks = new HybridLogicalClock[sortedEntries.Count];
        var clock = HybridLogicalClock.Zero;
        for (int i = 0; i < clocks.Length; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            clocks[i] = clock;
        }

        await RunBulkLoadAsync(operationId, seededRoot, LoadSegment, sortedEntries.Count, i => sortedEntries[i].Key, (start, count) =>
        {
            var batch = new Dictionary<string, LwwValue<byte[]>>(count);
            for (int j = 0; j < count; j++)
            {
                var kv = sortedEntries[start + j];
                batch[kv.Key] = LwwValue<byte[]>.Create(kv.Value, clocks[start + j]);
            }

            return batch;
        });

        // An online resize may have copied this shard already, as empty (issue #7153).
        await MirrorAppliedRowsAsync(MirroredKeys(sortedEntries), joinCrdt: false);
    }

    private async Task BulkLoadRawCoreAsync(
        string operationId,
        List<LwwEntry> sortedEntries)
    {
        EnsureInternalOrigin(LatticeOperation.BulkLoad);
        ThrowIfDeleted();
        ThrowIfRetired();
        await AdmitPurgedCopyForBulkWriteAsync();
        if (state.State.LastCompletedBulkOperationId == operationId)
        {
            // A crash after the load published its root and before its switch closed
            // leaves the marker open and the hint stored. What is left on the replaced
            // root is moved now (issue #7149); the switch is closed without the hint.
            await FinishCompletedBulkLoadAsync(operationId);
            return;
        }

        await EnsureNoRowIsOnReplacedRootAsync(forAsLongAsItTakes: true);
        var seededRoot = await EnsureEmptyForBulkLoadAsync(nameof(BulkLoadRawAsync), operationId);
        ThrowIfBulkKeysMoved(sortedEntries, static entry => entry.Key);

        if (sortedEntries.Count == 0) return;

        // Identical B+ tree assembly to BulkLoadAsync - the only difference is
        // that every entry's LwwValue (HLC version AND ExpiresAtTicks /
        // TTL) flows through verbatim instead of being re-stamped with a fresh
        // zero-based clock. Used by snapshot / restore (TreeSnapshotGrain) so
        // TTL metadata survives the transfer end-to-end.
        await RunBulkLoadAsync(operationId, seededRoot, RawLoadSegment, sortedEntries.Count, i => sortedEntries[i].Key, (start, count) =>
        {
            var batch = new Dictionary<string, LwwValue<byte[]>>(count);
            for (int j = 0; j < count; j++)
            {
                var e = sortedEntries[start + j];
                batch[e.Key] = e.ToLwwValue();
            }

            return batch;
        });
    }

    /// <summary>
    /// The bottom-up build shared by <see cref="BulkLoadAsync"/> and
    /// <see cref="BulkLoadRawAsync"/>, once the shard has been found empty.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Switched.</b> A shard that has a root - the empty seeded leaf - opens its
    /// bulk switch before the first leaf is born (the birth hint and the marker), seeds
    /// under it with the bulk-seed stamp class, publishes, relocates whatever a batch
    /// write stored on the replaced root (issue #5642), and closes by fence.
    /// </para>
    /// <para>
    /// <b>Never written (#5812, B2).</b> A shard with no root has no leaf, so it holds
    /// no row for a switch to protect and no write in flight to drain. It opens no
    /// marker and runs no fence: its leaves are seeded unstamped, which every partition
    /// admits and reports. It reads every partition's head before the first leaf is
    /// born and, once its root is published, hands those heads to the leaves as their
    /// checkpoint hint (issue #6152). A write reaches a leaf only after the shard has a
    /// root, so no row of this shard lies below those heads, and a reactivation replays
    /// only the tail written after the load instead of the whole partition. A crash
    /// before the hint lands leaves the leaves reading from the log's start, which is
    /// slower but complete. The skip is decided at publish (review Q2):
    /// with the root-seed gate held, the publish checks that the shard still has no
    /// root and swaps its own in, in one synchronous segment, so a batch write that
    /// seeds a root afterwards finds the loaded one, and one that seeded a root first
    /// sends the load down the switched path: the switch is opened then, without a
    /// hint, before the root is published, and the seeded root's rows are relocated
    /// and fenced as they always are. A failed publish persist keeps the published root
    /// in memory rather than reverting to none.
    /// </para>
    /// </remarks>
    private async Task RunBulkLoadAsync(
        string operationId,
        GrainId? seededRoot,
        string planPrefix,
        int entryCount,
        Func<int, string> keyAt,
        Func<int, int, Dictionary<string, LwwValue<byte[]>>> buildBatch)
    {
        var switched = seededRoot is not null || state.State.RootNodeId is not null;
        var seedRouting = WalRoutingStamp.Unstamped;
        long[]? switchHint = null;
        if (switched)
        {
            // Epic #5605, member 3: the switch's birth hint and its marker, stored before
            // the first leaf is created; the seed is stamped only after the marker is
            // durably open (review C1).
            switchHint = await BeginBulkSwitchAsync(operationId, null);
            seedRouting = await BulkSeedRoutingAsync(operationId);
        }

        // Issue #6152: a never-written shard's leaves bank the pre-seed heads as their
        // replay floor once the root is published, so a reactivation replays only the
        // tail written after the load rather than the whole partition.
        var birthHeads = switched ? null : await CaptureBulkBirthHeadsAsync();

        // Issue #6160: a switched load's leaves take their hint as they are born, before
        // their rows, so no coverage tick finds a loaded leaf holding live data with no
        // checkpoint and replays its partitions from the log's start.
        var seedHint = switchHint is not null && (state.State.RootNodeId ?? seededRoot) is { } replacedRoot
            ? await EarlyBulkBirthHintAsync(
                switchHint,
                await CollectReplacedLeavesAsync(replacedRoot, state.State.RootNodeId is null || state.State.RootIsLeaf))
            : null;

        RecordWrite(entryCount);

        var options = await GetOptionsAsync();
        var maxLeafKeys = options.MaxLeafKeys;
        var maxChildren = options.MaxInternalChildren;

        var (leafIds, separators) = PlanBulkLoadLeaves(operationId, planPrefix, maxLeafKeys, entryCount, keyAt);
        await NoteBulkLoadBegunAsync(operationId, planPrefix == RawLoadSegment, leafIds.Count, maxChildren);
        await SeedBulkLoadLeavesAsync(leafIds, separators, maxLeafKeys, entryCount, seedRouting, buildBatch, seedHint);

        var (root, rootIsLeaf) = await BuildBulkLoadRootAsync(operationId, leafIds, separators, maxChildren);
        if (!switched)
        {
            if (await TryPublishNeverWrittenAsync(operationId, planPrefix, root, rootIsLeaf))
            {
                var hint = BPlusLeafGrain.HeadsAsCheckpoints(birthHeads!);
                await BoundedFanOut.ForEachAsync(
                    leafIds,
                    BoundedFanOut.DefaultWidth,
                    leafId => grainFactory.GetGrain<IBPlusLeafGrain>(leafId).SetCheckpointOffsetHintsAsync(hint));
                return;
            }

            // A batch write seeded a root while the load ran: fall back to the switched
            // path, opening the marker before the root is published. The leaves were
            // born before this open, so no hint is stored for them.
            await BeginBulkSwitchAsync(operationId, null, withHint: false);
        }

        // Not while a leaf of the old root is being linked: the link would go on in the loaded tree.
        await _splitLinkGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        try
        {
            PublishBulkLoadRoot(operationId, planPrefix, root, rootIsLeaf, seededRoot);
        }
        finally
        {
            _splitLinkGate.Release();
        }

        await WriteShardStateAsync();
        var readFrontier = await MoveReplacedRootAsync();

        // Every row the shard held before the switch is now in the loaded tree, so
        // the leaves may read from the birth hint, capped at the replaced root's
        // frontier (issue #5766); with no frontier, or no hint, they read from the
        // log's start. The switch closes by fence.
        await FinishBulkSwitchAsync(operationId, leafIds, relocated: readFrontier is not null, closeNow: true, readFrontier);
    }

    /// <summary>
    /// The never-written publish (#5812, B2; review Q2): with the root-seed gate held,
    /// checks that the shard still has no root and publishes <paramref name="root"/> in
    /// the same synchronous segment. Returns <see langword="false"/>, publishing
    /// nothing, when a batch write seeded a root first. Holding the gate means a root
    /// seed in flight finishes first, and one that starts afterwards finds this root.
    /// The persist follows outside the gate; if it fails, the published root is kept in
    /// memory, and the same operation's retry finds it complete. No write goes into it
    /// before it is stored (<see cref="_shownRootIsUnstored"/>).
    /// </summary>
    private async Task<bool> TryPublishNeverWrittenAsync(string operationId, string segment, GrainId root, bool rootIsLeaf)
    {
        await _ensureRootGate.WaitAsync().ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        try
        {
            if (state.State.RootNodeId is not null)
            {
                return false;
            }

            PublishBulkLoadRoot(operationId, segment, root, rootIsLeaf, seededRoot: null);
        }
        finally
        {
            _ensureRootGate.Release();
        }

        await WriteShardStateAsync();
        return true;
    }

    /// <summary>
    /// The routing a seed under <paramref name="operationId"/>'s switch carries: the
    /// shard root's routing generation, read after the switch's marker opened, and only
    /// while that marker is open (review C1). Otherwise - the gate closed, the marker not
    /// open (a gate that opened after the switch began with it closed), or a generation
    /// that cannot be raised - <see cref="WalRoutingStamp.Unstamped"/>, which seeds
    /// unstamped and reported.
    /// </summary>
    private async Task<WalRoutingStamp> BulkSeedRoutingAsync(string operationId)
    {
        await EnsureRoutingGenerationAsync();
        var routing = AdmissionRoutingStamp();
        if (!routing.IsSet || !HasHandOffStorage())
        {
            AwaitDiagnostics.Count(!routing.IsSet ? "bulk.seed-routing.gate-closed" : "bulk.seed-routing.no-storage");
            return WalRoutingStamp.Unstamped;
        }

        var open = (await LoadHandOffMarkerAsync()).Open.ContainsKey(BulkHandOffToken(operationId));
        AwaitDiagnostics.Count(open ? "bulk.seed-routing.routed" : "bulk.seed-routing.token-not-open");
        return open ? routing : WalRoutingStamp.Unstamped;
    }

    /// <summary>
    /// The purge tombstone's gate for the bulk entry points, which seed their own
    /// root rather than going through <see cref="PrepareForWriteAsync"/>: a bulk
    /// write to a purged copy proceeds only when the registry names the copy live
    /// again, seeding (and lifting the tombstone) as any write does
    /// (issue #4503). A no-op on a shard that was never purged. A write stamped
    /// with the registration it was issued under (<see cref="BulkWriteRegistrationLineage"/>)
    /// is admitted only while the registry still names the copy under that
    /// registration, so a load whose caller gave up cannot land in a later
    /// registration of the same id (issue #5813).
    /// </summary>
    private async Task AdmitPurgedCopyForBulkWriteAsync()
    {
        // A routed bulk write to a tree re-created after a purge must carry the
        // incarnation this shard was seeded under (issue #6903).
        await EnsureRoutedUnderIncarnationAsync();
        if (!state.State.IsPurged) return;
        await PrepareForPurgedCopyAsync(
            forWrite: true,
            purgedAnswersEmpty: false,
            BulkWriteRegistrationLineage.For(TreeId));
    }

    /// <summary>
    /// Refuses a bulk load unless the shard holds no data, returning the empty
    /// root leaf to retire once the load has published its own root.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A shard with no root is empty. So is one whose root is the single leaf
    /// <see cref="EnsureRootAsync"/> seeds, as long as that leaf holds no entry at
    /// all (issue #4251). Any read seeds that leaf - the emptiness probe a reshard
    /// or resize runs first among them - so testing for "no root" alone refused a
    /// tree that had never held a key. The test is made here, against the shard's
    /// contents, rather than by keeping the probe from seeding, because every read
    /// seeds and the probe is only one of them.
    /// </para>
    /// <para>
    /// The leaf must hold no tombstone either, live or pending. A tombstone means
    /// the shard held data that was deleted, and a bulk load stamps its entries
    /// from a zero clock, so such a shard keeps being refused exactly as before.
    /// An internal root, or a promotion or graft in flight, is data by
    /// construction and is refused without asking a leaf.
    /// </para>
    /// </remarks>
    /// <param name="operation">The bulk-load operation name for the refusal message.</param>
    /// <param name="operationId">The load's operation id.</param>
    /// <returns>
    /// The empty seeded root leaf the load replaces, or <see langword="null"/>
    /// when the shard has no root.
    /// </returns>
    /// <remarks>
    /// One root leaf that holds rows is accepted (#5812, review of the member B design):
    /// one under this same operation's bulk switch, still open. An earlier attempt of
    /// the operation seeded its leaves under that switch and stopped before it
    /// published. The seeded root's range meets the marker, so it is held on the
    /// switch's close heads and replays the aborted seeds by key range, as a 10.2.0
    /// reader does. The retry then replaces that root and relocates its rows into the
    /// loaded tree last-writer-wins, as it relocates a batch write's, and the
    /// operation's own rows carry the same stamps on both sides. The marker is read on
    /// this path only.
    /// <para>
    /// <b>No tolerance without a switch (review S1 of #5830).</b> A never-written load
    /// opens no marker, so nothing durable names its seeds, and a seed record carries no
    /// author (review C4'). If anything seeds a root after such a load aborts and before
    /// its retry, that root replays the aborted seeds by key range, as a 10.2.0 reader
    /// does, and the retry is refused here as non-empty, as it is in 10.2.0. The same
    /// holds for a switched load whose abandoned switch the idle close has since closed.
    /// The refusal is loud and loses nothing: the seeds are readable in that root, and
    /// the load is never reported complete.
    /// </para>
    /// </remarks>
    private async Task<GrainId?> EnsureEmptyForBulkLoadAsync(string operation, string operationId)
    {
        if (state.State.RootNodeId is not { } rootId) return null;

        if (RootIsLeafTyped
            && state.State.PendingPromotion is null
            && state.State.PendingBulkGraft is null)
        {
            var stats = await grainFactory.GetGrain<IBPlusLeafGrain>(rootId).GetStatsAsync();
            if (stats.LiveKeys == 0 && stats.Tombstones == 0) return rootId;
            if (HasHandOffStorage()
                && (await LoadHandOffMarkerAsync()).Open.ContainsKey(BulkHandOffToken(operationId)))
            {
                return rootId;
            }
        }

        throw new InvalidOperationException($"{operation} {BulkParts.ShardIsNotEmpty}");
    }

    /// <summary>
    /// Retires the root a bulk load replaced, so it does not linger unreachable
    /// with its materialiser pins holding the tree's WAL, after relocating any row
    /// it holds into the loaded tree (issue #5642).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The load checks that the shard is empty once, before its first await, but
    /// a batch write is <c>[AlwaysInterleave]</c> and runs inside the load's
    /// awaits. It routes to the root still published, the empty seeded leaf, or
    /// seeds one itself on a shard that had no root, and may divide it. Point
    /// writes cannot interleave with the load's serial turn. Once the load has
    /// published its root, every batch write admitted before that is waited out
    /// (<see cref="DrainBatchWritesAdmittedBeforeAsync"/>), so no write can reach
    /// the replaced tree any more. Every
    /// leaf of that replaced tree is then read, and any row it holds,
    /// tombstones included, is merged last-writer-wins into the loaded tree by
    /// routing, before the leaf is
    /// cleared. The batch write's stamp then resolves against the bulk entry for
    /// the same key as it does on every replica. A counter, set or map is joined with
    /// the row it meets, which may have been changed in the loaded tree since (issue #7149).
    /// Without it the acknowledged row
    /// was unreadable until a covering bulk leaf replayed it from the WAL.
    /// </para>
    /// <para>
    /// Runs only after the new root is persisted, so a failure before it leaves
    /// the shard on its seeded root. That write notes the old root, so after a failure
    /// or a crash in between the next call does this again (issue #7149).
    /// </para>
    /// <para>
    /// The clear goes through the shard root's owed-clear record rather than
    /// being awaited directly (issue #4383). By now the bulk operation is
    /// recorded as complete, so a retry of the same operation returns early and
    /// would never come back here; a clear that failed - its snapshot rows being
    /// the part most able to - would otherwise be stranded with nothing left
    /// that names the leaf. Recorded as owed, it is retried by the next reclaim
    /// or orphan-repair pass and swept by a purge.
    /// </para>
    /// </remarks>
    private async Task<long[]?> RetireReplacedRootAsync()
    {
        if (state.State.ReplacedRoot is not { } replaced) return null;

        // Until the stored row names the loaded tree, the old root is the shard's only one, and must not be cleared.
        if (_shownRootIsUnstored)
            await StoreShownRootAsync();

        // The loaded root is published, so a batch write admitted from here on
        // routes into the loaded tree. Wait out the ones admitted before, which may
        // still reach the replaced root, so the read below sees every row any of
        // them stores there and nothing lands between that read and the clear.
        if (!_replacedRootIsQuiet)
        {
            await DrainBatchWritesAdmittedBeforeAsync();
            _replacedRootIsQuiet = true;
        }

        var leafIds = await CollectReplacedLeavesAsync(replaced.RootId, replaced.WasLeaf);
        await PassOnOpenPreparesAsync(leafIds);
        long[]? frontier = null;
        var frontierKnown = true;
        for (var i = 0; i < leafIds.Count; i++)
        {
            var leafId = leafIds[i];
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
            List<LwwEntry> rows;
            long[]? leafFrontier;
            try
            {
                (rows, leafFrontier) = await ReadReplacedLeafAsync(leaf);
            }
            catch (LeafStateRowLostException ex)
            {
                // It will never answer, so waiting for it would refuse every load and split of the shard for good. The loaded
                // leaves find in the log what it held, as far as they read it.
                logger.LogError(
                    ex,
                    "The stored row of leaf {LeafId} is lost, so shard {ShardIndex} of tree '{TreeId}' cannot move what a batch write may have stored there before a bulk load replaced it. It goes on without. Compare the tree with a backup or another region (issue #7149).",
                    leafId, MyShardIndex, TreeId);
                (rows, leafFrontier) = ([], null);
            }

            if (leafFrontier is null)
                frontierKnown = false;
            else if (frontier is null)
                frontier = leafFrontier;
            else
                MinPerPartitionInPlace(frontier, leafFrontier);

            if (rows.Count > 0)
            {
                using (LatticeCrdtJoinMergeContext.BeginScope())
                    await CopyBatch.SendAsync(rows, int.MaxValue, MergeAsync);
                RecordBulkRelocation(rows.Count, LatticeMetrics.BulkRelocationReplacedRoot);
            }

            // If it has divided since it was found, the rest of its rows are on a new leaf.
            if (await NextOfReplacedLeafAsync(leafId) is { } next && !leafIds.Contains(next))
                leafIds.Insert(i + 1, next);
        }

        // One write says that the rows have moved and which leaves are to be cleared. No leaf is cleared before it: whoever
        // finds the note reads them again.
        List<PendingChildLink> links = [];
        List<PendingChildLink> linksInUse = [];
        while (NextLinkOfReplacedRoot(leafIds, links, linksInUse) is { } link)
        {
            var isInUse = await IsInUseAsync(link.PromotedKey, link.ChildId);
            (isInUse ? linksInUse : links).Add(link);
            if (!isInUse && !leafIds.Contains(link.ChildId))
                leafIds.Add(link.ChildId);
        }

        // Nothing is awaited from the last look at the links to the write, so none can be added in between.
        state.State.PendingChildLinks.RemoveAll(link => links.Exists(other => ReferenceEquals(other, link)));
        List<GrainId> owed = [.. leafIds.Except(state.State.PendingLeafClears)];
        state.State.ReplacedRoot = null;
        state.State.PendingLeafClears.AddRange(owed);
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            state.State.ReplacedRoot = replaced;
            state.State.PendingLeafClears.RemoveAll(owed.Contains);
            state.State.PendingChildLinks.AddRange(links);
            throw;
        }

        _donorsBesideReplacedRoot = null;
        foreach (var leafId in leafIds)
            await TryClearPendingLeafAsync(leafId, "replaced bulk-load root");

        return frontierKnown ? frontier : null;

        async Task MergeAsync(Dictionary<string, LwwValue<byte[]>> moved)
        {
            CopyBatch.HoldNotes();

            // Epic #5605: no phase check admitted these rows, so they carry no
            // routing generation and are appended unstamped (S3).
            await MergeRoutedAsync(moved, isCrossShardMigration: false, WalRoutingStamp.Unstamped);

            // A copy that was begun since the rows were stored has not got them.
            await MirrorAppliedRowsAsync(HasShadowTarget() ? [.. moved.Keys] : [], missing: MissingRow.OmitAfterRetry);
        }
    }

    /// <summary>
    /// Gives the loaded leaves what atomic batches have prepared on the replaced root and not ended yet, as a split gives it to
    /// its new shard. A row does not say which batches are open. A delete that came before the loaded leaf had read the
    /// prepare in the log did not name the batch, and took the change that was confirmed later with it (issue #7149).
    /// Before the rows are copied, so that a batch which ends in between is in them or known.
    /// </summary>
    private async Task PassOnOpenPreparesAsync(List<GrainId> leafIds)
    {
        if (leafIds.Count == 0)
            return;
        try
        {
            // One slot for all keys: the root was replaced as a whole.
            await PreparedBucketSweep.RunAsync(grainFactory, TreeId, leafIds[0], this, [0], 1, new PreparedBucketSweepProgress(), carryOriginalStamps: true);
        }
        catch (LeafStateRowLostException)
        {
            // Reported when its rows are read. The loaded leaves find the prepares in the log.
        }
    }

    /// <summary>
    /// The hint the leaves a switched bulk load creates take as they are born
    /// (issue #6160): <paramref name="hint"/>, the load's stored birth hint, capped per
    /// partition at the lowest replay frontier of <paramref name="sourceLeaves"/>, the
    /// replaced root's leaves, read now. <see langword="null"/>, applying nothing, when
    /// no hint is stored, there is no source leaf, or any of them cannot report a
    /// frontier.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Without it the hint landed only after the retire relocated the replaced rows. A
    /// loaded leaf that ticked in between held live data with no checkpoint, took the
    /// starved arm and replayed every partition from the log's start.
    /// </para>
    /// <para>
    /// Reading the frontier this early is safe because the retire relocates every row
    /// of every replaced leaf unconditionally. A leaf's frontier only rises, so this one
    /// is at or below the one the retire reads later. A record a replaced leaf has not
    /// applied lies above it and is replayed by the loaded leaf that owns it, and a row
    /// it applies after this read is relocated at the retire. The later hint only ever
    /// raises this one.
    /// </para>
    /// <para>
    /// A bulk append does not use it. Its narrow of the old rightmost leaf may fail or
    /// time out, leaving that leaf's rows unrelocated, and then the appended leaves must
    /// replay from the log's start; a hint applied before the narrow would skip them.
    /// </para>
    /// </remarks>
    private async Task<long[]?> EarlyBulkBirthHintAsync(long[]? hint, IReadOnlyList<GrainId> sourceLeaves)
    {
        if (hint is null || sourceLeaves.Count == 0 || !BulkGraftSeamsAvailable)
            return null;

        long[]? frontier = null;
        foreach (var leafId in sourceLeaves)
        {
            LeafNarrowResult copied;
            try
            {
                copied = await grainFactory.GetGrain<IBPlusLeafGrain>(leafId).CopyRowsForBulkLoadAsync();
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                return null;
            }

            if (copied.ReadFrontier is not { } leafFrontier)
                return null;
            if (frontier is null)
                frontier = (long[])leafFrontier.Clone();
            else
                MinPerPartitionInPlace(frontier, leafFrontier);
        }

        return frontier is null ? null : CapAtReadFrontier(hint, frontier);
    }

    /// <summary>
    /// Reads a leaf of the root a bulk load replaced: its rows, and, while every silo
    /// serves <see cref="IBPlusLeafGrain.CopyRowsForBulkLoadAsync"/>, its replay
    /// frontier read before them, in one call (issue #5766). An older silo answers that
    /// method with a definite unknown-method fault, or the gate is closed, and the rows
    /// are read as 10.2.0 reads them, with no frontier, so the load applies no hint.
    /// </summary>
    private async Task<(List<LwwEntry> Rows, long[]? Frontier)> ReadReplacedLeafAsync(IBPlusLeafGrain leaf)
    {
        if (BulkGraftSeamsAvailable)
        {
            try
            {
                var copied = await leaf.CopyRowsForBulkLoadAsync();
                return (copied.Rows, copied.ReadFrontier);
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                // An older silo joined and hosts the leaf before the gate saw it.
            }
        }

        var stats = await leaf.GetStatsAsync();
        if (stats.LiveKeys == 0 && stats.Tombstones == 0)
            return ([], null);

        var delta = await leaf.GetDeltaSinceAsync(new VersionVector());
        return ([.. delta.Entries.Select(static row => new LwwEntry(row.Key, row.Value))], null);
    }

    /// <summary>
    /// Lowers each partition of <paramref name="minimum"/> to <paramref name="frontier"/>'s,
    /// in place, so the minimum over a replaced root's leaves allocates nothing beyond the
    /// first leaf's own array. A partition <paramref name="frontier"/> lacks reads as -1,
    /// no frontier; one <paramref name="minimum"/> lacks already reads as -1 where the hint
    /// is capped.
    /// </summary>
    internal static void MinPerPartitionInPlace(long[] minimum, long[] frontier)
    {
        for (var p = 0; p < minimum.Length; p++)
        {
            minimum[p] = Math.Min(minimum[p], p < frontier.Length ? frontier[p] : -1);
        }
    }

    /// <summary>
    /// The leaves of the tree rooted at <paramref name="root"/>, the root a bulk
    /// load replaced: the root itself when it is a leaf, otherwise its leftmost
    /// leaf, and every leaf on the chain to its right. A root that is a leaf has one if it
    /// has divided since. That chain is not linked to
    /// the loaded leaves, which the load chains among themselves.
    /// </summary>
    private async Task<List<GrainId>> CollectReplacedLeavesAsync(GrainId root, bool rootIsLeaf)
    {
        var nodeId = root;
        var leftmost = root;
        while (!rootIsLeaf)
        {
            var routing = await grainFactory.GetGrain<IBPlusInternalGrain>(nodeId).GetRoutingTableAsync();
            if (routing.ChildIds is not { Length: > 0 })
                return [];
            if (routing.ChildrenAreLeaves)
            {
                leftmost = routing.ChildIds[0];
                break;
            }

            nodeId = routing.ChildIds[0];
        }

        var leaves = new List<GrainId>();
        GrainId? next = leftmost;
        while (next is { } id && leaves.Count < MaxReplacedRootLeaves)
        {
            leaves.Add(id);
            next = await NextOfReplacedLeafAsync(id);
        }

        return leaves;
    }

    private async Task<GrainId?> NextOfReplacedLeafAsync(GrainId leafId)
    {
        try
        {
            return await grainFactory.GetGrain<IBPlusLeafGrain>(leafId).GetNextSiblingAsync();
        }
        catch (LeafStateRowLostException)
        {
            // Nobody knows any more what came after it.
            return null;
        }
    }

    /// <summary>
    /// Bound on the leaves <see cref="CollectReplacedLeavesAsync"/> walks. The tree
    /// a bulk load replaces holds only what batch writes added during the load,
    /// so it is small; the bound keeps a corrupt chain from looping.
    /// </summary>
    private const int MaxReplacedRootLeaves = 10_000;

    /// <summary>What the ids of a normal load's leaves have in them.</summary>
    private const string LoadSegment = "bulk";

    /// <summary>The same for a raw load.</summary>
    private const string RawLoadSegment = "bulkraw";

    private Guid BulkLoadLeafKey(string operationId, string segment, int index) =>
        DeterministicGuid($"{context.GrainId.Key}/{segment}/{operationId}/leaf/{index}");

    private Guid BulkLoadParentKey(string operationId, int level, int index) =>
        DeterministicGuid($"{context.GrainId.Key}/bulk/{operationId}/internal/{level}/{index}");

    /// <summary>
    /// Computes every bulk-load leaf's deterministic identity and promoted
    /// separator up front, without issuing a single grain call.
    /// </summary>
    /// <remarks>
    /// Materialising the whole chain first is what makes
    /// <see cref="SeedBulkLoadLeavesAsync"/> safe to overlap: a leaf's sibling
    /// pointers are then known before any leaf is touched, so each leaf can
    /// stamp both of its own links at birth instead of the chain being wired up
    /// one leaf behind the loop. The ids are a pure function of the shard key,
    /// the operation id and the leaf ordinal, exactly as before, so a resumed
    /// bulk load addresses the same grains.
    /// </remarks>
    private (List<GrainId> LeafIds, List<string?> Separators) PlanBulkLoadLeaves(
        string operationId,
        string segment,
        int maxLeafKeys,
        int entryCount,
        Func<int, string> keyAt)
    {
        var leafCount = (entryCount + maxLeafKeys - 1) / maxLeafKeys;
        var leafIds = new List<GrainId>(leafCount);
        var separators = new List<string?>(leafCount);

        for (int i = 0, leafIndex = 0; i < entryCount; i += maxLeafKeys, leafIndex++)
        {
            leafIds.Add(grainFactory.GetGrain<IBPlusLeafGrain>(BulkLoadLeafKey(operationId, segment, leafIndex)).GetGrainId());
            separators.Add(leafIndex == 0 ? null : keyAt(i));
        }

        return (leafIds, separators);
    }

    /// <summary>
    /// Seeds and fills every planned bulk-load leaf in bounded overlapped waves.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Two calls per leaf, not five.</b> The serial version issued
    /// <c>SetTreeIdAsync</c>, <c>SetShardIndexAsync</c>, <c>MergeEntriesAsync</c>
    /// and then wired the sibling chain with a <c>SetNextSiblingAsync</c> on the
    /// previous leaf and a <c>SetPrevSiblingAsync</c> on this one - five gated,
    /// separately-persisted round trips per leaf, awaited one at a time. The
    /// first four collapse into the single <see cref="SiblingInitialization"/>
    /// batch that the leaf-split donor already uses, which acquires the split
    /// gate once and persists once for the whole batch. Because
    /// <see cref="PlanBulkLoadLeaves"/> has already computed the chain, each leaf
    /// stamps <i>both</i> of its links itself, so no leaf is touched by another
    /// leaf's unit of work.
    /// </para>
    /// <para>
    /// <b>Why the waves are safe.</b> Every leaf is a distinct, freshly created
    /// grain, and after the collapse no unit writes to a leaf other than its own,
    /// so the units are mutually independent and their completion order is
    /// immaterial. Nothing can observe an intermediate state either: the shard's
    /// root is published only by <see cref="PublishBulkLoadRoot"/>, after
    /// this method has returned, and <c>BulkLoadAsync</c> refuses to run against
    /// a shard that already has a root. Within a unit the two calls stay ordered,
    /// because the birth seam must seed the durable materialiser block pin before
    /// <c>MergeEntriesAsync</c> makes the leaf's data reachable in the WAL - the
    /// same ordering the serial version had.
    /// </para>
    /// <para>
    /// The batch for a leaf is built inside its unit rather than up front, so the
    /// live batch set stays O(<see cref="BoundedFanOut.DefaultWidth"/>) instead of
    /// holding one dictionary per leaf for the whole load.
    /// </para>
    /// <para>
    /// <b>Each leaf is born declaring the range it owns</b>, from its own
    /// separator to the next leaf's (open at the chain's two ends). The WAL
    /// materialiser replays into a leaf every record its declared range covers,
    /// and a leaf declaring no range covers its whole shard: these leaves used to
    /// be born that way, so a leaf that deactivated re-materialised every later key
    /// of its shard when it next activated - duplicate rows that over-counted, and
    /// a leaf chain that regressed, so range scans suppressed whole leaves (issue
    /// #5460).
    /// </para>
    /// </remarks>
    private async Task SeedBulkLoadLeavesAsync(
        List<GrainId> leafIds,
        List<string?> separators,
        int maxLeafKeys,
        int entryCount,
        WalRoutingStamp seedRouting,
        Func<int, int, Dictionary<string, LwwValue<byte[]>>> buildBatch,
        long[]? seedHint = null)
    {
        var slots = new int[leafIds.Count];
        for (int i = 0; i < slots.Length; i++)
        {
            slots[i] = i;
        }

        var treeId = TreeId;
        var shardIndex = MyShardIndex;

        await BoundedFanOut.ForEachAsync(
            slots,
            BoundedFanOut.DefaultWidth,
            async slot =>
            {
                var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafIds[slot]);

                // A bulk load creates every planned leaf, so each first row write
                // carries a create intent naming its leaf (issue #4654).
                using var createIntent = LatticeNewLeafIntentContext.BeginScope(leafIds[slot]);
                await leaf.InitializeSiblingAsync(new SiblingInitialization
                {
                    TreeId = treeId,
                    ShardIndex = shardIndex,
                    LowKeyInclusive = separators[slot],
                    HighKeyExclusive = slot + 1 < leafIds.Count ? separators[slot + 1] : null,
                    PrevSibling = slot > 0 ? leafIds[slot - 1] : null,
                    NextSibling = slot + 1 < leafIds.Count ? leafIds[slot + 1] : null,
                    AwaitsBirthHint = seedHint is not null,
                });

                if (seedHint is not null)
                {
                    await leaf.SetCheckpointOffsetHintsAsync(seedHint);
                }

                var start = slot * maxLeafKeys;
                var count = Math.Min(maxLeafKeys, entryCount - start);
                var leafBatch = buildBatch(start, count);
                await WalFenceSeamRetry.RunAsync(
                    () => MergeBulkSeedAsync(leaf, leafBatch, seedRouting), WalFenceSeamRetry.CallerShardCoordinator, TreeId);
            });
    }

    /// <summary>
    /// Seeds <paramref name="batch"/> into a leaf the bulk operation has not yet
    /// published (#5812), so the seed claims no append epoch for it. A leaf hosted by
    /// an older build answers the seed method as unknown, and only then is the batch
    /// merged as before, which claims as it always has.
    /// </summary>
    /// <remarks>
    /// A partition that had not loaded the shard's generation loads it when the seed
    /// re-presents it. Concurrent seeds re-presenting the same generation can race, and
    /// the loser is refused at a threshold equal to the generation itself, which is still
    /// current: the seed is re-sent, as a stamped write is re-admitted after a stale
    /// generation (member 2). A refusal above the seed's generation means the switch
    /// closed under it, which fails the seed and the operation. A re-sent seed re-merges
    /// the same rows, which is idempotent.
    /// </remarks>
    private async Task MergeBulkSeedAsync(IBPlusLeafGrain leaf, Dictionary<string, LwwValue<byte[]>> batch, WalRoutingStamp seedRouting)
    {
        WalFenceSeamRetry? retry = null;
        while (true)
        {
            try
            {
                await leaf.MergeBulkSeedAsync(batch, seedRouting);
                return;
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                await leaf.MergeEntriesAsync(batch);
                return;
            }
            catch (WalRoutingGenerationStaleException stale) when (
                stale.Generation == seedRouting.Generation && stale.Refusal <= seedRouting.Generation)
            {
                retry = await WalFenceSeamRetry.NextAsync(retry, WalFenceSeamRetry.CallerShardCoordinator, TreeId);
            }
        }
    }

    /// <summary>
    /// Shared bottom-up internal-node assembly used by both
    /// <see cref="BulkLoadAsync"/> and <see cref="BulkLoadRawAsync"/>. Builds
    /// internal nodes from <paramref name="leafIds"/> / <paramref name="separators"/>
    /// and returns the root, unpublished: nothing reaches it until
    /// <see cref="PublishBulkLoadRoot"/> swaps it in.
    /// </summary>
    private async Task<(GrainId Root, bool IsLeaf)> BuildBulkLoadRootAsync(
        string operationId,
        List<GrainId> leafIds,
        List<string?> separators,
        int maxChildren)
    {
        if (leafIds.Count == 1)
        {
            return (leafIds[0], true);
        }

        var currentLevel = new List<(string? separator, GrainId id)>(leafIds.Count);
        for (int i = 0; i < leafIds.Count; i++)
            currentLevel.Add((separators[i], leafIds[i]));

        bool childrenAreLeaves = true;
        int level = 0;

        while (currentLevel.Count > 1)
        {
            var nodeCount = (currentLevel.Count + maxChildren - 1) / maxChildren;
            var nextLevel = new List<(string? separator, GrainId id)>(nodeCount);
            var plans = new List<(GrainId Id, List<string?> Seps, List<GrainId> Ids)>(nodeCount);
            int nodeIndex = 0;

            for (int i = 0; i < currentLevel.Count; i += maxChildren)
            {
                int end = Math.Min(i + maxChildren, currentLevel.Count);
                var chunkSize = end - i;

                var promotedSeparator = currentLevel[i].separator;

                var seps = new List<string?>(chunkSize) { null };
                var ids = new List<GrainId>(chunkSize) { currentLevel[i].id };
                for (int j = i + 1; j < end; j++)
                {
                    seps.Add(currentLevel[j].separator);
                    ids.Add(currentLevel[j].id);
                }

                var nodeId = grainFactory.GetGrain<IBPlusInternalGrain>(BulkLoadParentKey(operationId, level, nodeIndex++)).GetGrainId();

                plans.Add((nodeId, seps, ids));
                nextLevel.Add((promotedSeparator, nodeId));
            }

            // One level's nodes are siblings: each is a distinct, freshly created
            // grain initialised from a disjoint slice of the level below, and none
            // reads another, so the call that builds a node is independent of
            // every other node's. Issued one node at a time a level cost N
            // sequential round trips; issued in bounded waves it costs
            // ceil(N / BoundedFanOut.DefaultWidth). The levels themselves stay
            // strictly ordered - a level's ids must exist before the level above
            // can name them as children - and the tree is unreachable until the
            // root is published below, so nothing observes a half-built level.
            var levelChildrenAreLeaves = childrenAreLeaves;
            var levelTreeId = TreeId;
            await BoundedFanOut.ForEachAsync(
                plans,
                BoundedFanOut.DefaultWidth,
                async plan =>
                {
                    var node = grainFactory.GetGrain<IBPlusInternalGrain>(plan.Id);
                    await node.InitializeWithChildrenForTreeAsync(
                        levelTreeId, plan.Seps, plan.Ids, levelChildrenAreLeaves);
                });

            currentLevel = nextLevel;
            childrenAreLeaves = false;
            level++;
        }

        return (currentLevel[0].id, false);
    }

    /// <summary>
    /// Publishes a built bulk-load root in memory and records <paramref name="operationId"/>
    /// as complete. Notes the root it replaced, read in the same synchronous step,
    /// so a root a concurrent batch write seeded or divided while the load ran is the one
    /// noted (issue #5642). The caller persists.
    /// </summary>
    private void PublishBulkLoadRoot(string operationId, string segment, GrainId root, bool rootIsLeaf, GrainId? seededRoot)
    {
        using var structuralRouting = EnterStructuralRouting(); // #5876
        NoteReplacedRoot(seededRoot, root);
        NoteStructuralRoutingChange(); // #5876
        state.State.RootNodeId = root;
        state.State.RootIsLeaf = rootIsLeaf;
        state.State.LastCompletedBulkOperationId = operationId;
        ForgetPublishedBulkLoad(operationId, segment == RawLoadSegment);
        _shownRootIsUnstored = true;
    }

    /// <summary>
    /// Refuses a bulk load or append with a key that this shard no longer owns, or has given up its copy of the tree for,
    /// as every other write does (issue #7153). Call before anything is stored. No step of a move runs between the steps
    /// of a bulk call, so what holds here holds until its end.
    /// </summary>
    /// <remarks>
    /// The write fence of a restore across regions is not asked for, as it never was for a bulk call
    /// (<see cref="ThrowIfWriteFenced"/>).
    /// </remarks>
    private void ThrowIfBulkKeysMoved<T>(List<T> entries, Func<T, string> keyOf)
    {
        ThrowIfTreeRejecting();
        ThrowIfRetainedRedirect(LatticeEventConstants.BulkTreeIdRequestContextKey);
        if (state.State.SplitInProgress is null && state.State.MovedAwaySlots.Count == 0)
            return;

        foreach (var entry in entries)
            ThrowIfMovedForKey(keyOf(entry));
    }

    /// <summary>
    /// Stores entries that another copy of the tree may have taken before, stamped with the start of their call: a row or
    /// a delete that is newer stays (issue #7153). Doing it twice changes nothing, so the operation is not remembered.
    /// <para>
    /// A counter, set or map that was changed here meanwhile does not hold what was loaded, so the two are joined. Only
    /// after the entries have replaced what is older, as they do in a load that is sent once.
    /// </para>
    /// </summary>
    private async Task MergeSentAgainAsync(List<KeyValuePair<string, byte[]>> entries, HybridLogicalClock began)
    {
        await EnsureRootAsync(forWrite: true);
        await ResumePendingPromotionAsync();
        var rows = new Dictionary<string, LwwValue<byte[]>>(entries.Count, StringComparer.Ordinal);
        foreach (var (key, value) in entries)
            rows[key] = LwwValue<byte[]>.Create(value, began);

        await MergeRoutedAsync(rows, isCrossShardMigration: false, WalRoutingStamp.Unstamped);

        // A split's other shard and a resize's copy replace what is older too. After the join below, the row does not say
        // any more that it did.
        await ForwardMergedRowsToSplitShadowIfNeededAsync(rows.Keys);
        await MirrorRowsAsync(rows, joinCrdt: false);
        using (LatticeCrdtJoinMergeContext.BeginScope())
            await MergeRoutedAsync(rows, isCrossShardMigration: false, WalRoutingStamp.Unstamped);
        await ForwardMergedRowsToSplitShadowIfNeededAsync(rows.Keys);
        await MirrorAppliedRowsAsync(MirroredKeys(entries), missing: MissingRow.OmitAfterRetry);
    }

    public async Task BulkAppendAsync(string operationId, List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        EnsureInternalOrigin(LatticeOperation.BulkLoad);
        ThrowIfDeleted();
        ThrowIfRetired();
        await AdmitPurgedCopyForBulkWriteAsync();

        // Issue #4618: an online resize mirrors the rows a bulk append stored
        // here to its destination. A retry of an append that already completed
        // (or whose graft it resumes) mirrors by reading its rows back, so a
        // crash between the apply and its mirror is covered by the caller's
        // same-operation retry. The apply may be long past, or the row may have lost to a
        // later delete, so a row that has since been compacted away is not a failure
        // (issue #6959).
        if (state.State.LastCompletedBulkOperationId == operationId)
        {
            await MirrorAppliedRowsAsync(MirroredKeys(sortedEntries), joinCrdt: false, MissingRow.OmitAfterRetry);
            return;
        }

        RecordWrite(sortedEntries.Count);
        var phase = BulkPhaseStart();

        var pending = state.State.PendingBulkGraft;
        var attached = pending is not null && await CompleteBulkGraftAsync(pending);
        ThrowIfBulkKeysMoved(sortedEntries, static entry => entry.Key);
        if (pending is not null)
        {
            if (pending.OperationId == operationId)
            {
                // Attached and still not complete: a rebuild has opened one of its leaves, which may lack entries (issue #7122).
                if (!attached || state.State.LastCompletedBulkOperationId != operationId)
                {
                    await AppendByMergingAsync(pending, sortedEntries, clearLeaves: !attached);
                    return;
                }

                await MirrorAppliedRowsAsync(MirroredKeys(sortedEntries), joinCrdt: false, MissingRow.OmitAfterRetry);
                return;
            }
        }

        if (sortedEntries.Count == 0) return;

        if (RequestContext.Get(LatticeEventConstants.BulkSentAgainRequestContextKey) is HybridLogicalClock began)
        {
            await MergeSentAgainAsync(sortedEntries, began);
            return;
        }

        // The stamped rows, kept only while a resize mirror is active.
        var mirrored = TryGetShadowTarget() is null
            ? null
            : new Dictionary<string, LwwValue<byte[]>>(sortedEntries.Count, StringComparer.Ordinal);

        // A bulk load writes data, so its seed may register a tree that has no
        // row (issue #4219); see PrepareForWriteAsync.
        await EnsureRootAsync(forWrite: true);
        await ResumePendingPromotionAsync();

        var shardKey = context.GrainId.Key.ToString()!;
        var options = await GetOptionsAsync();
        var maxLeafKeys = options.MaxLeafKeys;
        var clock = HybridLogicalClock.Zero;

        GrainId rightmostLeafId;
        IBPlusLeafGrain rightmostLeaf;
        bool graftSeams;
        int existingCount;
        string? rightEdge;
        LeafChainLink chain;

        // GetAppendTailAsync and NarrowHighKeyAsync are new leaf methods, so while an
        // older silo may host the leaf the append takes the 10.2.0 path: fill by count,
        // graft without narrowing, relocate nothing. See BulkGraftSeamsAvailable.
        // Issue #6160: the appended leaves start at the old rightmost leaf's read
        // frontier (NarrowHighKeyAsync caps the switch's hint there), so a rightmost
        // leaf that has not replayed what the WAL already holds makes every leaf this
        // chunk grafts replay that backlog cold on its first activation, and the
        // backlog - and so each chunk's cost - grows with the run. One drive here
        // brings the leaf to the head before the tail is read, so the right edge and
        // the below-edge split see the rows it applies. It runs before the switch
        // opens and outside the narrow: a catch-up inside the narrow reorders the
        // frontier read against the rows it relocates. Best effort - a leaf that
        // cannot be driven now (saturated, or awaiting a rebuild) leaves the append
        // exactly as it was before this drive, starting at its lagging frontier.
        phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.prepare", phase);
        // Decided by node TYPE so a corrupt RootIsLeaf flag over an internal
        // root (issue 899) descends to the rightmost leaf rather than
        // blind-casting the internal root to IBPlusLeafGrain.
        rightmostLeafId = RootIsLeafTyped
            ? state.State.RootNodeId!.Value
            : await TraverseToRightmostLeafAsync();
        var walk = new WalkToTheRight();
        for (var walking = false; ;)
        {
            rightmostLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(rightmostLeafId);
            if (!walking)
            {
                await CatchUpRightmostLeafAsync(rightmostLeaf);
                phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.catch-up", phase);
            }

            chain = await rightmostLeaf.GetKeyRangeAndNextSiblingAsync();
            if (walking && !walk.Reaches(rightmostLeafId, chain))
            {
                throw new InvalidOperationException(
                    $"The leaf chain of shard {MyShardIndex} of tree '{TreeId}' is damaged and does not lead to a last leaf: it comes back to {rightmostLeafId}. Nothing was appended, and a retry will not help: load the data into a new tree.");
            }

            if (chain.NextSibling is { } successor)
            {
                // The parents may not name the new half even now, so the chain is followed.
                rightmostLeafId = await FollowDividedLeafAsync(rightmostLeaf) ?? successor;
                walking = true;
            }
            else if (walking)
            {
                walking = false;
            }
            else
            {
                break;
            }
        }

        (graftSeams, existingCount, rightEdge) = await ReadAppendTailAsync(rightmostLeaf);

        // Entries the right edge cannot take: at or below the shard's highest key,
        // or below the rightmost leaf's own low bound. Either they were grafted by
        // an earlier delivery of this batch (issue #5460) or the batch sorts below
        // rows the shard already holds (issue #5610). See ResolveBelowEdgeAsync.
        var lowBound = RootIsLeafTyped || !graftSeams ? null : chain.KeyRange.LowKeyInclusive;
        var belowEdge = CountBelowEdge(sortedEntries, rightEdge, lowBound);

        // #6166: an earlier attempt of this operation that failed after seeding its leaves
        // fixed their layout - ids are derived from the operation, and a leaf keeps the
        // range it was first born declaring - while the old rightmost leaf, not yet
        // narrowed, replays those seeds and moves its right edge up. Laying the retry out
        // from that moved edge reuses the same leaves under other ranges, and keys land
        // in leaves whose declared range excludes them. Only a re-delivery puts entries
        // below the edge, so only then is the first attempt's layout looked up.
        string? priorLayoutLow = null;
        if (belowEdge > 0 && graftSeams)
        {
            (priorLayoutLow, var leavesTaken) = await PriorAttemptLayoutLowAsync(operationId, rightmostLeafId, lowBound);
            if (priorLayoutLow is not null)
            {
                belowEdge = FirstAtOrAbove(sortedEntries, priorLayoutLow);
            }
            else if (leavesTaken)
            {
                // Issue #7090: the leaves exist and cannot be laid out again, so none is
                // appended: every entry goes where the routing names it.
                belowEdge = sortedEntries.Count;
            }
        }

        int idx = 0;
        if (belowEdge > 0)
        {
            bool merged;
            (idx, clock, merged) = await ResolveBelowEdgeAsync(sortedEntries, belowEdge, clock, mirrored);
            if (merged && idx < sortedEntries.Count)
            {
                // The merge may have divided the rightmost leaf, so the right edge
                // is found again before the append fills it.
                rightmostLeafId = RootIsLeafTyped
                    ? state.State.RootNodeId!.Value
                    : await TraverseToRightmostLeafAsync();
                rightmostLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(rightmostLeafId);
                (_, existingCount, _) = await ReadAppendTailAsync(rightmostLeaf);
            }
        }

        phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.tail", phase);

        // Under the first attempt's layout the fill already landed below its first leaf.
        int space = priorLayoutLow is null ? maxLeafKeys - existingCount : 0;

        if (space > 0 && idx < sortedEntries.Count)
        {
            int take = Math.Min(space, sortedEntries.Count - idx);
            var batch = new Dictionary<string, LwwValue<byte[]>>(take);
            for (int i = 0; i < take; i++, idx++)
            {
                clock = HybridLogicalClock.Tick(clock);
                batch[sortedEntries[idx].Key] = LwwValue<byte[]>.Create(sortedEntries[idx].Value, clock);
            }
            AwaitDiagnostics.Count("bulk.fill");
            await WalFenceSeamRetry.RunAsync(
                () => FillRightmostLeafAsync(rightmostLeaf, batch), WalFenceSeamRetry.CallerShardCoordinator, TreeId);
            CollectMirroredRows(mirrored, batch);

            // Issue #6164: the fill is live writes the drive above did not see,
            // so the frontier the narrow reads would stay where the drive left it
            // - at -1 on a fresh tree, where the cap then drops the birth hint and
            // every leaf this chunk grafts replays the whole WAL later. Banking
            // the fill here keeps the frontier at the head.
            phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.fill", phase);
            if (idx < sortedEntries.Count)
            {
                await CatchUpRightmostLeafAsync(rightmostLeaf);
                phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.catch-up", phase);
            }
        }

        if (idx >= sortedEntries.Count)
        {
            state.State.LastCompletedBulkOperationId = operationId;
            await WriteShardStateAsync();
            await MirrorBulkAppendAsync(mirrored, sortedEntries);
            return;
        }

        // Epic #5605, member 3: the switch's birth hint and its marker, stored before
        // the first appended leaf is created. The marker covers the appended range
        // only; the old rightmost leaf is narrowed to its low bound. #6166: the count of
        // leaves the append creates rides the same write, so the fence that closes the
        // switch can record its heads on each of them.
        var newLeafCount = 1 + (sortedEntries.Count - idx - 1) / maxLeafKeys;
        await BeginBulkSwitchAsync(operationId, sortedEntries[idx].Key, bornLeaves: newLeafCount, narrowedLeaf: rightmostLeafId.GetGuidKey());

        // #5812: the appended leaves are seeded under the open switch with the bulk-seed
        // class, so the seed claims no append epoch for a leaf not yet grafted.
        var seedRouting = await BulkSeedRoutingAsync(operationId);
        var awaitsBirthHint = HasHandOffStorage();
        phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.switch", phase);

        var graftEntries = new List<GraftEntry>();
        var newLeafIds = new GrainId[newLeafCount];
        for (var i = 0; i < newLeafCount; i++)
        {
            newLeafIds[i] = grainFactory.GetGrain<IBPlusLeafGrain>(
                DeterministicGuid($"{shardKey}/append/{operationId}/leaf/{i}")).GetGrainId();
        }

        await ClearLeavesOwedBeforeReuseAsync(newLeafIds);
        int leafIndex = 0;

        while (idx < sortedEntries.Count)
        {
            int take = Math.Min(maxLeafKeys, sortedEntries.Count - idx);
            var separator = sortedEntries[idx].Key;

            var batch = new Dictionary<string, LwwValue<byte[]>>(take);
            for (int i = 0; i < take; i++, idx++)
            {
                clock = HybridLogicalClock.Tick(clock);
                batch[sortedEntries[idx].Key] = LwwValue<byte[]>.Create(sortedEntries[idx].Value, clock);
            }

            var newId = newLeafIds[leafIndex];
            var newLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(newId);

            // The append creates this leaf, so its first row write carries a
            // create intent naming it (issue #4654). The leaf is born declaring
            // the range it owns, up to the next appended leaf's separator and open
            // at the tail (issue #5460; see SeedBulkLoadLeavesAsync).
            var initStarted = phase != 0 ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;
            using (LatticeNewLeafIntentContext.BeginScope(newId))
            {
                await newLeaf.InitializeSiblingAsync(new SiblingInitialization
                {
                    TreeId = TreeId,
                    ShardIndex = MyShardIndex,
                    LowKeyInclusive = separator,
                    HighKeyExclusive = idx < sortedEntries.Count ? sortedEntries[idx].Key : null,
                    PrevSibling = leafIndex > 0 ? newLeafIds[leafIndex - 1] : null,
                    NextSibling = leafIndex + 1 < newLeafCount ? newLeafIds[leafIndex + 1] : null,

                    // #6166: the switch's close applies the birth hint it stored.
                    AwaitsBirthHint = awaitsBirthHint,
                });
            }
            // #6166: the seed phase split per appended leaf - its birth, then its rows.
            var mergeStarted = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.seed.init", initStarted);
            await WalFenceSeamRetry.RunAsync(
                () => MergeBulkSeedAsync(newLeaf, batch, seedRouting), WalFenceSeamRetry.CallerShardCoordinator, TreeId);
            AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.seed.merge", mergeStarted);
            if (mergeStarted != 0)
            {
                AwaitDiagnostics.Count("bulk.append.seed.leaves");
            }

            CollectMirroredRows(mirrored, batch);

            graftEntries.Add(new GraftEntry { SeparatorKey = separator, LeafId = newId });
            leafIndex++;
        }

        phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.seed", phase);
        var graft = new PendingBulkGraft
        {
            OperationId = operationId,
            ExistingRightmostLeafId = rightmostLeafId,
            NewLeaves = graftEntries,
            RootWasLeaf = state.State.RootIsLeaf,
        };
        _linkedGraft = null;
        NoteStructuralRoutingChange(); // #5876
        state.State.PendingBulkGraft = graft;
        await WriteShardStateAsync();

        if (!await CompleteBulkGraftAsync(graft))
        {
            await AppendByMergingAsync(graft, sortedEntries);
            return;
        }

        phase = AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.graft", phase);
        await MirrorBulkAppendAsync(mirrored, sortedEntries);
        AwaitDiagnostics.MarkPhaseMilliseconds("bulk.append.ms.mirror", phase);
    }

    /// <summary>
    /// Links the leaves behind <paramref name="leaf"/>, which the parents name last although it
    /// has a successor (issue #7076). Its division's report was lost with the write that divided
    /// it, or a snapshot made up for the report and the link is only recorded. The new half is the
    /// real last leaf, and an append behind the old one would drop it from the chain for good.
    /// Asked after the catch-up drive, which can end in such a snapshot.
    /// </summary>
    /// <param name="leaf">The leaf the parents name last.</param>
    /// <param name="required">
    /// Whether a recorded link that cannot be carried out now is a failure. A graft that follows
    /// the leaf chain needs no parent's link; it stays recorded for the next operation.
    /// </param>
    private async Task LinkLeavesBehindAsync(IBPlusLeafGrain leaf, bool required = true)
    {
        await ResumePendingChildLinksAsync();
        if (required && state.State.PendingChildLinks.Count != _inFlightChildLinks.Count)
        {
            throw new InvalidOperationException(
                $"Shard {MyShardIndex} of tree '{TreeId}' could not link a divided leaf, so a bulk append would lose keys. Nothing was appended; retry it.");
        }

        SplitResult? split;
        try
        {
            split = await leaf.CompleteRequestedDivisionAsync();
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            // A leaf on 10.6.0 hands the division to every merge, an empty one too. Here it
            // would hold it back while it has asked this shard root to complete it.
            split = await leaf.MergeManyAsync([]);
        }

        await LinkReportedSplitAsync(split);
    }

    /// <summary>
    /// Starts timing one bulk append's phases on the benchmark census (#6166): 0, and so
    /// no timing, when the diagnostic is disabled. Counts the call, so each phase's summed
    /// milliseconds divide into a mean per append.
    /// </summary>
    private static long BulkPhaseStart()
    {
        if (!AwaitDiagnostics.Enabled)
        {
            return 0;
        }

        AwaitDiagnostics.Count("bulk.append.calls");
        return System.Diagnostics.Stopwatch.GetTimestamp();
    }

    /// <summary>
    /// Fills <paramref name="rightmostLeaf"/>'s free space with <paramref name="batch"/>
    /// as the leaf's own routed write (#6166). Sent unrouted, the fill was admitted
    /// unstamped (C4) and raised the partition's unstamped watermark over its keys, which
    /// on a tree of many shards lie in every shard's leaf ranges: each leaf's consistent
    /// cut then owed a read to the newest fill, near the head. A re-claimed generation is
    /// retried under the current one, and a leaf on an earlier build fills unrouted.
    /// <para>
    /// The leaf can have divided since the append looked it up. A merge passes on what its range
    /// no longer covers and reports a division the fill itself causes; the leaf-to-leaf transfer
    /// used before checked no range, so such rows were stored where no read looks (issue #7090).
    /// That transfer told no mutation observer, and a bulk load documents that it tells none, so
    /// the merge is sent as a silent one.
    /// </para>
    /// </summary>
    private async Task FillRightmostLeafAsync(IBPlusLeafGrain rightmostLeaf, Dictionary<string, LwwValue<byte[]>> batch)
    {
        await EnsureRoutingGenerationAsync();
        using var silent = LatticeSilentMergeContext.BeginScope();
        var routing = AdmissionRoutingStamp();
        WalFenceSeamRetry? fenceRetry = null;
        while (!routing.ForcesUnstamped)
        {
            try
            {
                await LinkReportedSplitAsync(await rightmostLeaf.MergeManyStampedAsync(batch, isCrossShardMigration: false, routing));
                return;
            }
            catch (WalRoutingGenerationStaleException stale)
            {
                fenceRetry = await NextRoutingRetryAsync(fenceRetry, stale);
                routing = AdmissionRoutingStamp();
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                break;
            }
        }

        await LinkReportedSplitAsync(await rightmostLeaf.MergeManyAsync(batch));
    }

    private async Task LinkReportedSplitAsync(SplitResult? split)
    {
        while (split is not null)
        {
            split = await PromoteRootAsync(split);
        }
    }

    /// <summary>
    /// Drives <paramref name="rightmostLeaf"/> to the WAL head (issues #6160,
    /// #6164). Best effort: a leaf that cannot be driven now (saturated, or
    /// awaiting a rebuild) keeps its lagging frontier, which only makes the
    /// graft's cap more conservative.
    /// <para>
    /// Issue #6487: the wait is bounded by
    /// <see cref="LatticeOptions.BulkAppendCatchUpBudget"/>. The drive itself
    /// may run for the leaf's whole starvation-drive budget, and this grain is
    /// non-reentrant, so an unbounded wait held every other call to the shard
    /// past the response timeout. A drive still running at the budget is left
    /// to finish on the leaf; the append proceeds at the lagging frontier.
    /// </para>
    /// </summary>
    private async Task CatchUpRightmostLeafAsync(IBPlusLeafGrain rightmostLeaf)
    {
        var budget = (await GetOptionsAsync()).BulkAppendCatchUpBudget;
        var drive = rightmostLeaf.DriveStarvedCheckpointAsync();
        try
        {
            if (budget == Timeout.InfiniteTimeSpan)
            {
                await drive;
            }
            else
            {
                await drive.WaitAsync(budget);
            }
        }
        catch (TimeoutException) when (!drive.IsCompleted)
        {
            ObserveAbandonedDrive(drive);
        }
        catch (Exception ex) when (ex is LatticeSaturatedException or LeafProjectionStaleException)
        {
        }
    }

    /// <summary>
    /// Observes the eventual fault of a catch-up drive the append stopped
    /// waiting for, so it is never reported as an unobserved task exception.
    /// </summary>
    private static void ObserveAbandonedDrive(Task drive) =>
        _ = drive.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    /// <summary>
    /// The low bound an earlier attempt of bulk append <paramref name="operationId"/> gave
    /// its first leaf (#6166), when that attempt seeded its leaves but never grafted them and
    /// the retry must keep their layout; otherwise <see langword="null"/>. The first leaf's
    /// id is derived from the operation, and a leaf keeps the range it was first born
    /// declaring, so the bound outlives the switch's close. It is the layout to keep only
    /// while it lies inside the current rightmost leaf's range, which that attempt was to
    /// narrow, and that leaf is not one of the operation's own: a later operation that
    /// grafted beyond it, or this one having grafted, leaves the below-edge path as it is.
    /// <c>Taken</c> then says that the leaves exist all the same, so the operation must not
    /// create them under other ranges (issue #7090). One call, made only on a re-delivery.
    /// </summary>
    private async Task<(string? Low, bool Taken)> PriorAttemptLayoutLowAsync(string operationId, GrainId rightmostLeafId, string? rightmostLow)
    {
        var first = grainFactory.GetGrain<IBPlusLeafGrain>(
            DeterministicGuid($"{context.GrainId.Key}/append/{operationId}/leaf/0"));
        if (first.GetGrainId() == rightmostLeafId)
        {
            return (null, true);
        }

        var low = (await first.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive;
        return (low is not null && (rightmostLow is null || string.CompareOrdinal(low, rightmostLow) > 0) ? low : null, low is not null);
    }

    /// <summary>The index of the first entry at or above <paramref name="key"/>; the entries sort ordinally.</summary>
    private static int FirstAtOrAbove(List<KeyValuePair<string, byte[]>> sortedEntries, string key)
    {
        int lo = 0, hi = sortedEntries.Count;
        while (lo < hi)
        {
            var mid = (lo + hi) >>> 1;
            if (string.CompareOrdinal(sortedEntries[mid].Key, key) < 0)
                lo = mid + 1;
            else
                hi = mid;
        }

        return lo;
    }

    /// <summary>
    /// Counts the leading entries of <paramref name="sortedEntries"/> the shard's
    /// right edge cannot take: those at or below <paramref name="rightEdge"/>, the
    /// highest live key of the rightmost leaf, or below <paramref name="lowBound"/>,
    /// that leaf's declared low bound.
    /// </summary>
    private static int CountBelowEdge(
        List<KeyValuePair<string, byte[]>> sortedEntries,
        string? rightEdge,
        string? lowBound)
    {
        var count = 0;
        while (count < sortedEntries.Count)
        {
            var key = sortedEntries[count].Key;
            var atOrBelowEdge = rightEdge is not null && string.CompareOrdinal(key, rightEdge) <= 0;
            var belowLow = lowBound is not null && string.CompareOrdinal(key, lowBound) < 0;
            if (!atOrBelowEdge && !belowLow)
                break;
            count++;
        }

        return count;
    }

    /// <summary>
    /// Resolves the first <paramref name="belowEdge"/> entries, which the shard's
    /// right edge cannot take, and returns the index the append continues from,
    /// the clock after stamping, and whether any entry was merged.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A bulk append grafts at the shard's right edge, so it can graft only keys
    /// above every key the shard already holds. Two things put entries below it.
    /// A resumed bulk-load stream re-sends every unacknowledged chunk, including
    /// one a later chunk has already superseded here, and a retry after a fault
    /// part-way through an append finds the rightmost leaf already filled (issue
    /// #5460). Or the batch really does sort below rows the shard holds: a point
    /// write landed above the maximum between two chunks, or an import resumed
    /// into a tree that has since taken writes (issue #5610).
    /// </para>
    /// <para>
    /// <b>A re-delivery appends nothing.</b> When the shard holds every one of
    /// these entries with the identical value (live, no expiry, the same bytes),
    /// the batch is a re-delivery and they are skipped, so nothing is grafted
    /// twice. Key presence alone cannot tell a re-delivery from a refresh that
    /// overwrites the keys with new values, so it is not the test. The rows are
    /// mirrored to an online resize's destination, as a same-operation retry's
    /// rows are, so a crash between an apply and its mirror stays covered.
    /// </para>
    /// <para>
    /// <b>Anything else is merged, never refused.</b> When any of them is missing,
    /// deleted, or held with another value or an expiry, the batch is not a
    /// re-delivery, and every one of them is stamped and merged last-writer-wins
    /// into the leaf the current routing names, as a merge of the same rows would
    /// be, with the split-shadow forward such a merge makes. A
    /// key the shard already holds therefore resolves by its stamp: bulk entries
    /// are stamped at the wall time of the append, so an entry appended after a
    /// point write wins over it, on this shard exactly as on every replica and
    /// view that applies both records, as 10.2.0 resolved it there. The two
    /// treatments are never mixed within a batch. A chunk that succeeded in 10.2.0
    /// still succeeds.
    /// </para>
    /// </remarks>
    private async Task<(int Next, HybridLogicalClock Clock, bool Merged)> ResolveBelowEdgeAsync(
        List<KeyValuePair<string, byte[]>> sortedEntries,
        int belowEdge,
        HybridLogicalClock clock,
        Dictionary<string, LwwValue<byte[]>>? mirrored)
    {
        var keys = new List<string>(belowEdge);
        for (var i = 0; i < belowEdge; i++)
            keys.Add(sortedEntries[i].Key);

        // Not required: whether each key has a row at all is the question here.
        var rows = await AppliedRowsAsync(keys, MissingRow.Omit);
        var redelivery = true;
        for (var i = 0; i < belowEdge && redelivery; i++)
        {
            redelivery = rows.TryGetValue(sortedEntries[i].Key, out var held)
                && HoldsIdentically(held.ToLwwValue(), sortedEntries[i].Value);
        }

        if (redelivery)
        {
            await MirrorRowsAsync(ToRows(rows), joinCrdt: false);
            return (belowEdge, clock, false);
        }

        var batch = new Dictionary<string, LwwValue<byte[]>>(belowEdge, StringComparer.Ordinal);
        for (var i = 0; i < belowEdge; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            batch[sortedEntries[i].Key] = LwwValue<byte[]>.Create(sortedEntries[i].Value, clock);
        }

        // A row stored for a split's moved slot reaches the split destination
        // before the merge returns, as MergeManyAsync forwards it (issue #4522).
        // MergeManyAsync's other check, refusing a slot this shard is handing off,
        // was made before the append began (ThrowIfBulkKeysMoved).
        // Epic #5605: no phase check, so no routing generation; appended unstamped (S3).
        await MergeRoutedAsync(batch, isCrossShardMigration: false, WalRoutingStamp.Unstamped);
        await ForwardMergedRowsToSplitShadowIfNeededAsync(batch.Keys);
        CollectMirroredRows(mirrored, batch);
        RecordBulkRelocation(belowEdge, LatticeMetrics.BulkRelocationBelowEdge);
        return (belowEdge, clock, true);
    }

    /// <summary>
    /// Whether <paramref name="held"/> is exactly the entry a bulk append of
    /// <paramref name="value"/> would have stored: live, with no expiry, and the
    /// same bytes. Only such a row marks a re-delivery; anything else, a value
    /// overwritten since, a deletion, or a refresh carrying new bytes, is merged
    /// (design #5604 change 4).
    /// </summary>
    private static bool HoldsIdentically(in LwwValue<byte[]> held, byte[] value) =>
        !held.IsTombstone
        && held.ExpiresAtTicks == 0
        && held.Value is { } bytes
        && bytes.AsSpan().SequenceEqual(value);

    /// <summary>The single write seam for <see cref="LatticeMetrics.BulkRelocatedRows"/>.</summary>
    private void RecordBulkRelocation(long rows, KeyValuePair<string, object?> source) =>
        LatticeMetrics.BulkRelocatedRows.Add(
            rows,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            source,
            LatticeTenantLabel.ForTree(TreeId));
    private static void CollectMirroredRows(
        Dictionary<string, LwwValue<byte[]>>? mirrored,
        Dictionary<string, LwwValue<byte[]>> batch)
    {
        if (mirrored is null)
            return;

        foreach (var (key, row) in batch)
            mirrored[key] = row;
    }

    /// <summary>
    /// Mirrors a bulk append's stamped rows to an online resize's destination
    /// (issue #4618). Rows are mirrored only once the append has completed here,
    /// so the destination never holds a row this copy has not stored. A mirror
    /// that became active while the append ran reads the rows back.
    /// </summary>
    private Task MirrorBulkAppendAsync(
        Dictionary<string, LwwValue<byte[]>>? mirrored,
        List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        if (mirrored is not null)
            return MirrorRowsAsync(mirrored, joinCrdt: false);

        return TryGetShadowTarget() is null
            ? Task.CompletedTask
            : MirrorAppliedRowsAsync(DistinctKeys(sortedEntries), joinCrdt: false);
    }

    /// <summary>
    /// Completes (or resumes) a bulk-append graft whose intent has been persisted, and returns
    /// whether its leaves are part of the tree. They are not when the shard has gained a leaf
    /// inside their range: see <see cref="AttachBulkGraftAsync"/>.
    /// </summary>
    private async Task<bool> CompleteBulkGraftAsync(PendingBulkGraft graft)
    {
        _graftCompletions++;
        try
        {
            return await CompleteBulkGraftCoreAsync(graft);
        }
        finally
        {
            _graftCompletions--;
        }
    }

    private async Task<bool> CompleteBulkGraftCoreAsync(PendingBulkGraft graft)
    {
        ThrowIfGraftIsHeld(graft);
        using var structuralRouting = EnterStructuralRouting(); // #5876

        // The rightmost leaf stops declaring the keyspace the appended leaves now
        // own, and links the first of them, in one persist (issues #5460, #5654).
        // Narrowing only, so a resumed graft re-runs it harmlessly. The rows it
        // held in that keyspace come back as a copy, are relocated into the
        // appended leaves, and only then dropped from it (issue #5610), so a
        // relocation that fails part-way is handed the same rows when the graft is
        // resumed. A resume narrows whenever the leaf was already narrowed, even
        // with the gate closed, so it never abandons rows a first attempt stranded.
        var (attached, readFrontier) = await AttachBulkGraftAsync(graft);
        if (!attached)
        {
            return false;
        }

        // The appended leaves were born, armed their coverage timers, and are about to
        // wait out the link loop; their read position is set before it, so no first
        // tick finds them starved and replays every partition from its start (#6153).
        var newLeafIds = new GrainId[graft.NewLeaves.Count];
        for (var i = 0; i < newLeafIds.Length; i++)
            newLeafIds[i] = graft.NewLeaves[i].LeafId;
        if (readFrontier is not null)
        {
            await ApplyBulkBirthHintAsync(graft.OperationId, newLeafIds, readFrontier);
        }

        await LinkGraftedLeavesAsync(graft);

        // The appended leaves are routable, and already read from the birth hint when the
        // relocation above moved every row they own whose records predate it; the switch
        // is left for the run's fence (epic #5605, member 3).
        await FinishBulkSwitchAsync(graft.OperationId, newLeafIds, relocated: readFrontier is not null, closeNow: false, readFrontier, applyHint: false);

        // Batch writes interleave, and one can have completed this graft too while this call was slower. The stored graft is
        // then a later append's, or none.
        if (state.State.PendingBulkGraft is { } stored && stored.OperationId == graft.OperationId)
        {
            NoteStructuralRoutingChange(); // #5876
            state.State.PendingBulkGraft = null;
            if (!stored.EntriesMayBeMissing)
                state.State.LastCompletedBulkOperationId = graft.OperationId;
            await WriteShardStateAsync();
        }

        await NoteAttachedBulkAppendAsync(graft.OperationId);
        return true;
    }

    /// <summary>
    /// Whether every silo that may host a leaf serves the bulk-graft leaf methods
    /// <c>GetAppendTailAsync</c> and <c>NarrowHighKeyAsync</c>. A 10.2.0 silo has
    /// neither, so a call to a leaf it hosts fails with an unknown-method fault and
    /// the append, which succeeded in 10.2.0, would fail. The append-fence gate
    /// (epic #5605) is open only while every active silo runs a build that has them,
    /// and closes by itself when an older silo joins, so while it is closed the
    /// append takes the 10.2.0 path. A host with no gate registered runs a single
    /// build.
    /// </summary>
    private bool BulkGraftSeamsAvailable =>
        context.ActivationServices?.GetService(typeof(IWalAppendFenceGate)) is not IWalAppendFenceGate gate
        || gate.IsOpen;

    /// <summary>
    /// Narrows the old rightmost leaf to the first appended separator and links
    /// the first appended leaf in one persist, relocates the rows it held at or
    /// above that separator into the appended leaves, and only then drops exactly
    /// those rows from it (issues #5610, #5654). Copy, deliver, drop: a relocation
    /// that fails, or a shard root that dies before it, leaves the rows on the old
    /// leaf for the resumed graft to be handed again.
    /// <para>
    /// Returns the read position the appended leaves may start from no higher than: the
    /// old leaf's replay frontier when this call narrowed it and every row it held at
    /// or above the separator was relocated into the appended leaves. Otherwise
    /// <see langword="null"/>, and the birth hint is not applied:
    /// <list type="bullet">
    /// <item>a row left on the old leaf has its records below the hint, and the appended
    /// leaves reach it only by replaying from the log's start (review N2 of #5646);</item>
    /// <item>a record of the range that another author appended below the hint and the
    /// old leaf never applied - another shard's range-delete walk, or a duplicate
    /// activation's append - is applied by no leaf unless the appended leaves start at
    /// or below the old leaf's frontier (issue #5752), and a leaf narrowed by an earlier
    /// attempt reports none.</item>
    /// </list>
    /// <c>Attached</c> is <see langword="false"/>, and nothing has changed, when the leaf has
    /// divided and so is not the last one any more (issue #7090).
    /// </para>
    /// </summary>
    private async Task<(bool Attached, long[]? ReadFrontier)> NarrowAndRelocateAsync(
        PendingBulkGraft graft, IBPlusLeafGrain existingLeaf, string? high)
    {
        var separator = graft.NewLeaves[0].SeparatorKey;
        LeafNarrowResult? narrowed = null;

        // With the gate closed, a first attempt with it open may have narrowed the
        // leaf already; its stranded rows must still be moved.
        if (BulkGraftSeamsAvailable || (high is not null && string.CompareOrdinal(high, separator) <= 0))
        {
            var targets = new List<GraftEntry>(graft.NewLeaves);
            targets[0] = targets[0] with { AttachOnlyAtEnd = true };
            try
            {
                narrowed = await existingLeaf.NarrowHighKeyAsync(separator, targets[0].LeafId, targets);
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                // An older silo joined and hosts the leaf before the gate saw it: the
                // 10.2.0 path, which links without narrowing.
            }
        }

        if (narrowed is null)
        {
            // The 10.2.0 path: link without narrowing, and apply no hint. Also taken by a
            // leaf on 10.6.0 that could not drain the writes it admitted before the narrow
            // within its deadline (review B1 of #5702). In every other case the leaf linked
            // the graft itself, and linking it again would undo a division since.
            await existingLeaf.SetNextSiblingAsync(graft.NewLeaves[0].LeafId);
            return (true, null);
        }

        if (narrowed.Successor is not null)
            return (false, null);

        await RelocateStrandedRowsAsync(graft, existingLeaf, narrowed.Rows);
        return (true, narrowed.ReadFrontier);
    }

    /// <summary>
    /// Delivers <paramref name="stranded"/>, which <paramref name="existingLeaf"/> holds outside
    /// its range, into the appended leaves, and only then drops exactly those rows from it.
    /// </summary>
    private async Task RelocateStrandedRowsAsync(PendingBulkGraft graft, IBPlusLeafGrain existingLeaf, List<LwwEntry> stranded)
    {
        if (stranded.Count == 0)
            return;

        await RelocateIntoGraftedLeavesAsync(graft, stranded);

        var relocated = new Dictionary<string, HybridLogicalClock>(stranded.Count, StringComparer.Ordinal);
        foreach (var row in stranded)
            relocated[row.Key] = row.Timestamp;
        try
        {
            await existingLeaf.DropRelocatedRowsAsync(relocated);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            // The rows are delivered and lie outside the leaf's declared span, so
            // no read reaches them there and its replay does not reload them; only
            // the in-memory copy on an older silo's activation is left behind.
        }
    }

    /// <summary>
    /// Reads the rightmost leaf's live count and highest live key in one call, or,
    /// while an older silo may host the leaf, only its count (the 10.2.0 path). An
    /// older silo that joins before the gate sees it answers the new method with a
    /// definite unknown-method fault, which also takes the 10.2.0 path.
    /// </summary>
    private async Task<(bool Seams, int LiveCount, string? RightEdge)> ReadAppendTailAsync(IBPlusLeafGrain leaf)
    {
        if (BulkGraftSeamsAvailable)
        {
            try
            {
                var (count, edge) = await leaf.GetAppendTailAsync();
                return (true, count, edge);
            }
            catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
            }
        }

        return (false, await leaf.CountAsync(), null);
    }

    /// <summary>
    /// Merges the rows the old rightmost leaf held at or above the first appended
    /// separator into the appended leaf whose range declares each one, preserving
    /// their stamps (issue #5610). A row and a bulk entry for the same key resolve
    /// last-writer-wins on their stamps, as on every replica, so the acknowledged
    /// row is never lost and a key only the old leaf held stays readable. Re-run
    /// by a resumed graft against whatever the narrow hands back, so it is
    /// idempotent.
    /// </summary>
    private async Task RelocateIntoGraftedLeavesAsync(PendingBulkGraft graft, List<LwwEntry> rows)
    {
        var byLeaf = new Dictionary<GrainId, List<LwwEntry>>();
        foreach (var row in rows)
        {
            // The appended leaves are ordered by separator, and every row sorts at
            // or above the first, so the owner is the last leaf whose separator is
            // at or below the row's key.
            var owner = graft.NewLeaves[0].LeafId;
            for (var i = 1; i < graft.NewLeaves.Count; i++)
            {
                if (string.CompareOrdinal(row.Key, graft.NewLeaves[i].SeparatorKey) < 0)
                    break;
                owner = graft.NewLeaves[i].LeafId;
            }

            if (!byLeaf.TryGetValue(owner, out var batch))
                byLeaf[owner] = batch = [];
            batch.Add(row);
        }

        // #5812: relocated under the graft's still-open switch, as its seed was, so the
        // relocation claims no append epoch for an appended leaf either.
        var seedRouting = await BulkSeedRoutingAsync(graft.OperationId);
        foreach (var (leafId, rowsOfLeaf) in byLeaf)
        {
            // Issue #7090: an appended leaf over its byte limit can have divided by now, and a
            // seed checks no range, so the rows follow the chain to the half that declares them.
            var (current, batch) = (leafId, rowsOfLeaf);
            var walk = new WalkToTheRight();
            while (true)
            {
                var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(current);
                var chain = await leaf.GetKeyRangeAndNextSiblingAsync();
                List<LwwEntry>? beyond = null;
                if (walk.Reaches(current, chain) && chain is { KeyRange.HighKeyExclusive: { } high, NextSibling: not null })
                {
                    beyond = batch.FindAll(row => string.CompareOrdinal(row.Key, high) >= 0);
                    batch = batch.FindAll(row => string.CompareOrdinal(row.Key, high) < 0);
                }

                // With what the old leaf knows of each: a change of a counter that came through it can be here already, and
                // has the newer stamp. The two are joined then (issue #7149).
                await CopyBatch.SendAsync(
                    batch,
                    int.MaxValue,
                    seed => WalFenceSeamRetry.RunAsync(
                        () => MergeBulkSeedAsync(leaf, seed, seedRouting), WalFenceSeamRetry.CallerShardCoordinator, TreeId));

                if (beyond is not { Count: > 0 })
                    break;

                (current, batch) = (chain.NextSibling!.Value, beyond);
            }
        }

        RecordBulkRelocation(rows.Count, LatticeMetrics.BulkRelocationRightmostLeaf);
    }

    /// <summary>
    /// If a previous bulk-append graft was interrupted, resume it now.
    /// </summary>
    private async Task ResumePendingBulkGraftAsync()
    {
        if (state.State.PendingBulkGraft is not { } graft) return;
        try
        {
            await CompleteBulkGraftAsync(graft);
        }
        catch (Exception ex)
        {
            _graftFault = ex;
            throw;
        }
    }
}
