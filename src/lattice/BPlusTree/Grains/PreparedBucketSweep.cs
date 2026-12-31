using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Running totals of one <see cref="PreparedBucketSweep"/> run, kept outside the
/// sweep so a caller can still report how far a run that faulted got.
/// </summary>
internal sealed class PreparedBucketSweepProgress
{
    /// <summary>Prepared mutations replayed, or settled by a terminal, on the target.</summary>
    public long Replayed;

    /// <summary>Source leaves whose prepared mutations were read.</summary>
    public int LeavesVisited;
}

/// <summary>
/// Carries the prepared (not yet terminal) saga mutations a source shard holds
/// for a set of virtual slots onto a target shard that will serve those slots,
/// so a batch prepared before the target existed is not torn there. A prepared
/// bucket is not a live entry, so a copy of the source's rows never carries it,
/// and the source's mirroring carries only prepares made after it was switched
/// on. Used by an adaptive split for its moved slots (the retroactive sweep) and
/// by an online snapshot for every slot it copies (issue #4455).
/// <para>
/// For each prepared mutation the saga's decision is read under
/// <c>decisionTreeId</c>, the logical tree the saga records it under, and a
/// decision the registry masks is read as recorded (issue #4473): a decided
/// saga's terminal is applied to the target directly, with the prepared value as
/// the committed backstop; an undecided one is replayed as a prepare, which
/// registers the target as a participant, and the target is given a shadow
/// marker for the key. A post-sweep pass re-reads every replayed saga and
/// applies the terminal to those that decided while the sweep ran. Every step is
/// idempotent, so the caller recovers from a fault by re-running the whole sweep.
/// </para>
/// </summary>
internal static class PreparedBucketSweep
{
    /// <summary>
    /// Reads what is open on <paramref name="leaf"/>. All callers of this build do it here. A coordinator of v10.6.0 asks without the mark: it would pass the change of a decided batch on as a
    /// whole value, so for that one the leaf applies such batches first, and the copy gets them with the rows.
    /// </summary>
    internal static async Task<LeafPendingMutationsPage> ReadPageAsync(IBPlusLeafGrain leaf, int[] sortedSlots, int virtualShardCount)
    {
        var before = RequestContext.Get(LatticeEventConstants.SweepTakesChangesRequestContextKey);
        RequestContext.Set(LatticeEventConstants.SweepTakesChangesRequestContextKey, true);
        try
        {
            return await leaf.GetPendingMutationsForSlotsAndNextSiblingAsync(sortedSlots, virtualShardCount);
        }
        finally
        {
            if (before is null)
                RequestContext.Remove(LatticeEventConstants.SweepTakesChangesRequestContextKey);
        }
    }

    /// <summary>
    /// Sweeps the leaf chain starting at <paramref name="firstLeafId"/> for
    /// prepared mutations in <paramref name="sortedSlots"/> and carries each onto
    /// <paramref name="target"/>. Not work-bounded: the caller's recovery contract
    /// is to re-run the whole sweep, and its cost is bounded by saga concurrency.
    /// </summary>
    /// <param name="carryOriginalStamps">
    /// Whether each marked prepare's original stamp P travels with it (issue
    /// #4522): the replayed prepare is bucketed AT P and marked, and a decided
    /// saga's backstop is applied under last-writer-wins at P, so a write
    /// acknowledged after the prepare survives on the target. Sound only when
    /// every write the target holds for the swept slots is stamped on the same
    /// clock lineage as P: an adaptive split, whose shadow-forward ships each
    /// plain write at its source stamp, and an online resize copy, whose mirror
    /// does the same. Both pass <see langword="true"/>.
    /// </param>
    /// <param name="decisionTreeId">The tree containing transaction decisions.</param>
    /// <param name="firstLeafId">The first leaf in the source chain to sweep.</param>
    /// <param name="grainFactory">The factory used to resolve participating grains.</param>
    /// <param name="progress">The resumable sweep progress.</param>
    /// <param name="sortedSlots">The sorted virtual slots included in the sweep.</param>
    /// <param name="target">The destination shard receiving prepared buckets and decided backstops.</param>
    /// <param name="virtualShardCount">The number of virtual slots in the routing map.</param>
    /// <param name="foldOperationId">The shard fold the replayed prepares name (issue #6987), if any.</param>
    internal static async Task RunAsync(
        IGrainFactory grainFactory,
        string decisionTreeId,
        GrainId firstLeafId,
        IShardRootGrain target,
        int[] sortedSlots,
        int virtualShardCount,
        PreparedBucketSweepProgress progress,
        bool carryOriginalStamps = false,
        string? foldOperationId = null)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(decisionTreeId);
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(sortedSlots);
        ArgumentNullException.ThrowIfNull(progress);

        GrainId? leafId = firstLeafId;

        // Track per-txid snapshots so the post-sweep cleanup pass can
        // build per-saga committedValues payloads without re-walking
        // the source chain. Lazily allocated - the steady state is
        // zero pending mutations across the swept slots.
        Dictionary<Guid, List<PendingMutationSnapshot>>? perTxSnapshots = null;

        while (leafId is not null)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId.Value);
            progress.LeavesVisited++;
            var pendingPage = await ReadPageAsync(leaf, sortedSlots, virtualShardCount);

            // One batched pre-check per page (one call per owning registry key)
            // rather than one registry call per snapshot. The pre-check was
            // never atomic with the replay below - a decision landing between
            // the two is the window the post-sweep cleanup closes - so reading
            // the page's decisions together only moves the read earlier within
            // that same window.
            var preStatuses = await PreCheckPageAsync(grainFactory, decisionTreeId, pendingPage.Mutations);
            foreach (var snapshot in pendingPage.Mutations)
            {
                // A prepare the source's own newer row already supersedes can
                // never become the key's visible value whatever its saga's
                // outcome: the source's drain skips it and its read gate hides
                // it. Carrying it over would resurrect it (issue #6206) - a
                // committed backstop is restamped above the destination's row,
                // and a replayed prepare outranks the copied row there because
                // that row is migrated - so the key would read the stale round
                // until a later write overwrote it. The copied row is the value.
                if (snapshot.SupersededByRow)
                    continue;

                // Per-snapshot pre-check: if the saga has already
                // terminalized at sweep-time, the saga's own
                // commit-phase broadcast has finished and the
                // destination cannot be reached via that path
                // (destination was not yet a participant when the
                // broadcast captured its participant set). Replaying
                // the prepare here would install an orphan in
                // destination's _pendingTx that no terminal will
                // ever drain. Instead, apply the terminal directly
                // with the snapshot value as the committedValues
                // backstop; the destination's leaf-side per-key
                // backstop path handles WAL durability and HLC
                // stamping. Aborted sagas drop the entry without
                // surfacing.
                // Read the decision under the LOGICAL tree, where the saga
                // records it; for a resized (aliased) tree the physical copy
                // has no registry rows, so a lookup keyed by physicalTreeId
                // reads InFlight for a committed saga and installs an orphan
                // (issue #4368). The post-sweep cleanup reads the same way.
                // Terminal-intent (issue #4485): this sweep APPLIES the
                // answer, so it acts only on a decision durably recorded on
                // the registry, never on an uncached coordinator verdict. A
                // decision the registry masks is read as recorded (#4473).
                var preStatus = preStatuses is not null
                    && preStatuses.TryGetValue(snapshot.TransactionId, out var checkedStatus)
                    ? checkedStatus
                    : await DecisionForSweepAsync(grainFactory, decisionTreeId, snapshot.TransactionId);
                if (preStatus == TxStatus.Committed)
                {
                    Dictionary<string, byte[]>? committedValues = null;
                    if (!snapshot.IsTombstone && snapshot.Value is not null)
                        committedValues = new Dictionary<string, byte[]>(1) { [snapshot.Key] = snapshot.Value };
                    using (LatticeOriginContext.With(snapshot.OriginClusterId))
                    using (LatticeVectorClockContext.With(snapshot.VectorClock))
                    using (LatticeOriginalPrepareStampContext.With(
                        carryOriginalStamps ? OriginalStamps([snapshot]) : null))
                    using (LatticeTerminalDeleteContext.With(Deletes([snapshot])))
                    using (LatticeTerminalChangeContext.With(Changes([snapshot])))
                    using (LatticeTerminalMadeOnContext.With(MadeOn([snapshot])))
                    using (LatticeValueOrderContext.With(snapshot.Key, snapshot.ValueOrder))
                    {
                        await target.AppendTxTerminalAsync(snapshot.TransactionId, committed: true, committedValues);
                    }
                    progress.Replayed++;
                    continue;
                }
                if (preStatus == TxStatus.Aborted)
                {
                    await target.AppendTxTerminalAsync(snapshot.TransactionId, committed: false);
                    progress.Replayed++;
                    continue;
                }

                // Saga still in flight: replay the prepare normally.
                // The replay's SetAsync also registers destination
                // as a participant via RecordAffectedLeafIfPreparedAsync,
                // so any saga broadcast that runs AFTER this point
                // will reach destination.
                using (LatticeFoldOperationContext.With(foldOperationId))
                {
                    await ReplayPreparedSnapshotAsync(target, snapshot, decisionTreeId, carryOriginalStamps);
                }
                progress.Replayed++;

                // Install the destination-side shadow marker for
                // this in-flight saga. The drain pass that runs
                // AFTER the retroactive sweep imports the source's
                // pre-saga value with IsMigrated=true into dest's
                // Entries; without this marker, a reader observing
                // the saga as Committed after MarkCommittedAsync
                // (but BEFORE the backstop terminal reaches dest)
                // would surface that migrated pre-saga value and
                // split observation against any sibling whose
                // backstop has landed. The marker is cleared
                // automatically by ApplyTxTerminalAsync when the
                // saga's terminal reaches dest.
                //
                // Per-snapshot single-key array allocation is
                // intentional and cold-path: bounded by the count
                // of in-flight sagas at split-begin x keys-per-
                // saga in moved slots (the chaos suite caps this
                // at ~10 entries). Batching across snapshots would
                // entangle ordering with the per-snapshot
                // ReplayPreparedSnapshotAsync above, which must
                // register dest as a participant BEFORE its
                // shadow marker lands so that a terminal arriving
                // mid-replay cannot install an un-clearable marker.
                //
                // On an adaptive split the marker carries the prepare's marked
                // original stamp P (issue #4545), so the destination's read gate
                // releases it once the row it guards is stamped at or above P; a
                // resize copy, whose writes P does not order, installs it without.
                using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
                using (LatticeOriginalPrepareStampContext.With(
                    carryOriginalStamps ? MarkerStamp(snapshot) : null))
                {
                    await target.MarkSagaShadowAsync(snapshot.TransactionId, new[] { snapshot.Key });
                }

                // Track for post-sweep cleanup. Lazy allocation - the
                // chaos-free path leaves the dictionary null.
                perTxSnapshots ??= new Dictionary<Guid, List<PendingMutationSnapshot>>();
                if (!perTxSnapshots.TryGetValue(snapshot.TransactionId, out var list))
                {
                    list = new List<PendingMutationSnapshot>();
                    perTxSnapshots[snapshot.TransactionId] = list;
                }
                list.Add(snapshot);
            }
            leafId = pendingPage.NextSibling;
        }

        // Post-sweep cleanup: close the orphan window for sagas
        // that were in-flight at per-snapshot pre-check time but
        // have since terminalized. Such a saga's broadcast may have
        // made its last participant fetch before the sweep registered
        // destination, sent the terminal only to source, and called
        // ForgetAsync - leaving the prepared entry on destination
        // orphaned. The registry's GetStatusManyAsync returns
        // Committed/Aborted while the decision is still reported -
        // including for TxDecisionRetention after ForgetAsync
        // tombstones it - then Indeterminate until the row is pruned,
        // and InFlight (the default fallback) once it is gone. An
        // Indeterminate answer is followed by the recorded decision within
        // the owning registry's settlement batch (issue #4473). A failed
        // batch propagates before cleanup effects; recovery reruns the sweep.
        // For Committed/Aborted we
        // apply the terminal directly. For anything else we leave the
        // entry pending - either the saga is genuinely still in flight
        // (its eventual broadcast will reach destination, which is now
        // registered as a participant) or its decision is no longer
        // stored and the entry is a true orphan. The latter is shadowed by
        // any later prepare for the same key via the highest-HLC
        // tie-break in TryFindPendingForKey.
        if (perTxSnapshots is { Count: > 0 })
        {
            var txids = new List<Guid>(perTxSnapshots.Keys);
            var statuses = await TxRegistryFanOut.GetStatusManyForSettlementAsync(
                grainFactory, decisionTreeId, txids);
            foreach (var (txid, status) in statuses)
            {
                // Only a DECIDED status authorises acting. Anything else -
                // genuinely in flight, or a decision the registry currently
                // cannot determine - leaves the entry pending. Testing for
                // the decided cases rather than excluding InFlight matters:
                // the `committed` flag below is derived by elimination, so
                // an undecided status that slipped past this guard would be
                // silently treated as an abort and the prepared entry
                // discarded.
                if (status is not (TxStatus.Committed or TxStatus.Aborted)) continue;

                var committed = status == TxStatus.Committed;
                Dictionary<string, byte[]>? committedValues = null;
                if (committed)
                {
                    committedValues = new Dictionary<string, byte[]>();
                    foreach (var snap in perTxSnapshots[txid])
                    {
                        if (!snap.IsTombstone && snap.Value is not null)
                            committedValues[snap.Key] = snap.Value;
                    }
                }
                using (LatticeOriginContext.With(perTxSnapshots[txid][0].OriginClusterId))
                using (LatticeOriginalPrepareStampContext.With(
                    committed && carryOriginalStamps ? OriginalStamps(perTxSnapshots[txid]) : null))
                using (LatticeTerminalDeleteContext.With(committed ? Deletes(perTxSnapshots[txid]) : null))
                using (LatticeTerminalChangeContext.With(committed ? Changes(perTxSnapshots[txid]) : null))
                using (LatticeTerminalMadeOnContext.With(committed ? MadeOn(perTxSnapshots[txid]) : null))
                using (LatticeValueOrderContext.With(committed ? ValueOrders(perTxSnapshots[txid]) : null))
                {
                    await target.AppendTxTerminalAsync(txid, committed, committedValues);
                }
            }
        }
    }

    /// <summary>
    /// Whether <paramref name="snapshot"/> is a last-writer-wins prepare, whose
    /// committed value is applied at its own stamp (issue #4522), as opposed to a
    /// CRDT-delta prepare, which folds at its terminal's stamp.
    /// </summary>
    internal static bool IsLastWriterWins(PendingMutationSnapshot snapshot) =>
        snapshot.Mode == LatticeMergeMode.LwwRegister && snapshot.Delta is null;

    /// <summary>
    /// The stamp a shadow marker installed for <paramref name="snapshot"/> may
    /// carry (issue #4545): its original stamp P when the snapshot is a marked
    /// last-writer-wins prepare, tombstone or not, else <see langword="null"/>,
    /// which keeps the marker on the pre-#4545 read gate.
    /// </summary>
    internal static Dictionary<string, HybridLogicalClock>? MarkerStamp(PendingMutationSnapshot snapshot) =>
        snapshot.StampIsOriginal && IsLastWriterWins(snapshot)
            ? new Dictionary<string, HybridLogicalClock>(1, StringComparer.Ordinal) { [snapshot.Key] = snapshot.Timestamp }
            : null;

    /// <summary>
    /// The keys that <paramref name="snapshots"/> delete, for the terminal that settles them on the
    /// target (issue #6990), or <see langword="null"/>.
    /// </summary>
    private static Dictionary<string, bool>? Deletes(IEnumerable<PendingMutationSnapshot> snapshots)
    {
        Dictionary<string, bool>? deletes = null;
        foreach (var snapshot in snapshots)
        {
            if (snapshot.IsTombstone)
                (deletes ??= new Dictionary<string, bool>(StringComparer.Ordinal))[snapshot.Key] = false;
        }

        return deletes;
    }

    /// <summary>The CRDT changes among <paramref name="snapshots"/>, for the same terminal (issue #7141), or <see langword="null"/>.</summary>
    private static Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? Changes(IEnumerable<PendingMutationSnapshot> snapshots)
    {
        Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? changes = null;
        foreach (var snapshot in snapshots)
        {
            if (snapshot is { IsTombstone: false, Delta: { } delta } && snapshot.Mode != LatticeMergeMode.LwwRegister)
                (changes ??= new(StringComparer.Ordinal))[snapshot.Key] = (delta, snapshot.Mode);
        }

        return changes;
    }

    /// <summary>What the changes were made on, as their prepares say (<see cref="LatticeTerminalMadeOnContext"/>).</summary>
    private static Dictionary<string, HybridLogicalClock>? MadeOn(IEnumerable<PendingMutationSnapshot> snapshots)
    {
        Dictionary<string, HybridLogicalClock>? deletes = null;
        foreach (var snapshot in snapshots)
        {
            if (snapshot.MadeOnDelete is { } delete)
                (deletes ??= new(StringComparer.Ordinal))[snapshot.Key] = delete;
        }

        return deletes;
    }

    /// <summary>By which order each value among <paramref name="snapshots"/> counts, for the same terminal, if its prepare says it.</summary>
    private static Dictionary<string, BatchValueOrder>? ValueOrders(IEnumerable<PendingMutationSnapshot> snapshots)
    {
        Dictionary<string, BatchValueOrder>? orders = null;
        foreach (var snapshot in snapshots)
        {
            if (snapshot.ValueOrder is { } order)
                (orders ??= new(StringComparer.Ordinal))[snapshot.Key] = order;
        }

        return orders;
    }

    /// <summary>
    /// The original stamp of each marked snapshot of a value or a delete, keyed by key, or
    /// <see langword="null"/> when none is marked. An unmarked snapshot's stamp
    /// may be a forwarding destination's own clock rather than the prepare's,
    /// so it is never carried (issue #4522). The prepare of another cluster's batch is
    /// never marked, but it has the stamp of its source on every shard. Without it the
    /// target would store the value as a write of its own, over which nothing wins that
    /// the source shard deletes or writes later (issue #7066).
    /// </summary>
    private static Dictionary<string, HybridLogicalClock>? OriginalStamps(IEnumerable<PendingMutationSnapshot> snapshots)
    {
        Dictionary<string, HybridLogicalClock>? stamps = null;
        foreach (var snapshot in snapshots)
        {
            if ((snapshot.StampIsOriginal || HasStampOfItsSource(snapshot)) && (snapshot.IsTombstone || snapshot.Value is not null))
                (stamps ??= new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal))[snapshot.Key] = snapshot.Timestamp;
        }

        return stamps;
    }

    private static bool HasStampOfItsSource(in PendingMutationSnapshot snapshot) =>
        !string.IsNullOrEmpty(snapshot.OriginClusterId) && IsLastWriterWins(snapshot);

    /// <summary>
    /// The saga's decision as the sweep acts on it: the reported status, or,
    /// when the registry masks a decision it still stores
    /// (<see cref="TxStatus.Indeterminate"/>), the recorded one. Treating a masked
    /// decision as in flight replayed the prepare, which the destination refuses
    /// for a decided saga (#4445), leaving only an activation-scoped shadow
    /// marker: a destination reactivation, or a terminal carrying no value for
    /// the moved key, then served the migrated pre-saga value (issue #4473). The
    /// sweep is finishing work its shard owns, the use
    /// <see cref="ITxRegistryGrain.GetRecordedStatusAsync"/> exists for, and a
    /// decided saga takes the terminal-with-backstop branch.
    /// </summary>
    private static Task<TxStatus> DecisionForSweepAsync(IGrainFactory grainFactory, string decisionTreeId, Guid txid) =>
        TxRegistryRouting.GetRegistry(grainFactory, decisionTreeId, txid).GetStatusForSettlementAsync(txid);

    /// <summary>
    /// Reads the <see cref="DecisionForSweepAsync"/> verdict for every distinct
    /// saga of a page's non-superseded snapshots in one batched call per owning
    /// registry key, through the same settlement read (with its recorded
    /// fallback). Returns <see langword="null"/>, without a call, when the page
    /// holds no such snapshot.
    /// </summary>
    private static async Task<IReadOnlyDictionary<Guid, TxStatus>?> PreCheckPageAsync(
        IGrainFactory grainFactory,
        string decisionTreeId,
        IReadOnlyList<PendingMutationSnapshot> mutations)
    {
        List<Guid>? txids = null;
        HashSet<Guid>? seen = null;
        foreach (var snapshot in mutations)
        {
            if (!snapshot.SupersededByRow && (seen ??= new HashSet<Guid>()).Add(snapshot.TransactionId))
            {
                (txids ??= new List<Guid>()).Add(snapshot.TransactionId);
            }
        }

        return txids is null
            ? null
            : await TxRegistryFanOut.GetStatusManyForSettlementAsync(grainFactory, decisionTreeId, txids);
    }

    /// <summary>
    /// Replays a single <see cref="Orleans.Lattice.BPlusTree.PendingMutationSnapshot"/> through
    /// the destination shard's standard write path. The four ambient
    /// scopes - transaction id, prepared flag, origin cluster, vector
    /// clock, HLC override - propagate via Orleans
    /// <see cref="Orleans.Runtime.RequestContext"/> so the destination
    /// leaf reads the same values at its HLC-tick site that the source
    /// leaf observed at prepare time. The destination's
    /// <c>BPlusLeafGrain.CommitSetAsync</c> then routes the mutation
    /// into its own pending-tx map (because <c>LatticePreparedContext.Current</c>
    /// is true) under the original <c>(txid, key)</c> identity.
    /// <para>
    /// Tombstones are replayed via <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.DeleteAsync"/>
    /// rather than the TTL-aware <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetAsync(string, byte[], long)"/>
    /// overload, so the destination's <c>CommitDeleteAsync</c> path
    /// stamps the prepared tombstone correctly. Non-tombstone replays
    /// use the TTL-aware Set overload so <c>ExpiresAtTicks</c> is
    /// preserved verbatim.
    /// </para>
    /// </summary>
    internal static async Task ReplayPreparedSnapshotAsync(
        IShardRootGrain target, PendingMutationSnapshot snapshot, string registryTreeId, bool carryOriginalStamp = false)
    {
        var previousTxId = LatticeTransactionContext.Current;
        LatticeTransactionContext.Set(snapshot.TransactionId);
        try
        {
            using var preparedScope = LatticePreparedContext.BeginScope();
            // A sweep replay can reach the destination after the saga decided
            // (the saga may decide between the sweep's pre-check and this
            // replay landing), so it is a forwarded prepare (#4445). Its
            // decision is recorded under the logical tree, as the pre-check
            // reads it (#4368).
            using var forwardedScope = LatticeForwardedPrepareContext.BeginScope(registryTreeId);
            using var originScope = LatticeOriginContext.With(snapshot.OriginClusterId);
            using var vcScope = LatticeVectorClockContext.With(snapshot.VectorClock);
            using var hlcScope = LatticeHlcOverrideContext.With(snapshot.Timestamp);
            // Replay the batch membership the source stamped, so the copy
            // reaches the destination's WAL as a member of its atomic batch
            // (#4499): a replicating peer tallies it and exempts it from the
            // causal-apply gate exactly as it does the dispatched prepare. A
            // snapshot without membership (a sender predating the slot, or a
            // non-batch prepare) opens no scope.
            using var batchScope = snapshot.AtomicBatchSize > 0
                ? LatticeAtomicBatchContext.With((snapshot.AtomicBatchSize, snapshot.AtomicBatchIndex))
                : null;
            // Issue #4522: carry the prepare's original stamp when the source
            // leaf's prepare was marked and the caller's target orders writes on
            // P's clock lineage, so the target buckets it AT P and marks it.
            // Clear any prepared route so the replay is never classified as an
            // original prepare by route.
            using var routeScope = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var stampScope = LatticeOriginalPrepareStampContext.With(
                carryOriginalStamp && snapshot.StampIsOriginal
                    ? new Dictionary<string, HybridLogicalClock>(1, StringComparer.Ordinal) { [snapshot.Key] = snapshot.Timestamp }
                    : null);
            // Carry the typed CRDT delta so the destination leaf's prepared
            // commit records it in its pending-tx delta side-map and folds it
            // on the saga's terminal (the per-replica union) rather than
            // installing the resharded LWW value verbatim. A plain LWW
            // snapshot (Delta null / Mode LwwRegister) opens no scope and
            // replays byte-for-byte as before.
            using var deltaScope = snapshot.Mode != LatticeMergeMode.LwwRegister
                    && snapshot.Delta is not null
                ? LatticeDeltaContext.With(snapshot.Delta)
                : null;
            using var kindScope = LatticeStagedKindContext.With(snapshot.Key, snapshot.Mode);
            using var orderScope = LatticeValueOrderContext.With(snapshot.Key, snapshot.ValueOrder);
            // Only what was there before the prepare. A later delete spared the open change, and a batch that ends after it can still remove that.
            using var madeOnScope = LatticeTerminalMadeOnContext.With(snapshot.MadeOnDelete < snapshot.Timestamp ? MadeOn([snapshot]) : null);

            if (snapshot.IsTombstone)
            {
                await target.DeleteAsync(snapshot.Key);
            }
            else
            {
                // Empty byte[] is the conventional value-of-a-tombstone
                // placeholder. Snapshots only carry a non-null
                // Value when IsTombstone is false, but defensively
                // substitute Array.Empty so the destination's
                // SetAsync(byte[]) parameter contract is satisfied
                // regardless of upstream shape.
                var value = snapshot.Value ?? Array.Empty<byte>();
                if (snapshot.ExpiresAtTicks > 0)
                    await target.SetAsync(snapshot.Key, value, snapshot.ExpiresAtTicks);
                else
                    await target.SetAsync(snapshot.Key, value);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(previousTxId);
        }
    }
}
