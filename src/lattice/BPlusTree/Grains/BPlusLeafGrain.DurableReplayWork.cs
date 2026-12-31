using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Durable unresolved-replay-work partial for <see cref="BPlusLeafGrain"/>
/// (issue #2165).
/// <para>
/// Activation-time replay defers two classes of record and, because neither
/// survives a teardown, used to clamp the incremental flush ceiling below them
/// for the whole of the activation:
/// </para>
/// <list type="number">
/// <item>An <b>unresolved saga prepare</b>. Applying it populates the
/// activation-scoped <c>_pendingTx</c> bucket, which no snapshot captures, so
/// advancing the checkpoint past it would lose the prepared write when its
/// terminal arrived in a later activation.</item>
/// <item>An <b>undrained deferred terminal</b> (<c>TxCommit</c> /
/// <c>TxAbort</c> / <c>DeleteRange</c>) on a partition that pass 1 does not
/// absorb last. Its mutation is genuinely unapplied until pass 2.</item>
/// </list>
/// <para>
/// Issue #2089 narrowed the resulting livelock by awarding the single pass-1
/// drain slot to the partition with the largest backlog, and said in terms
/// what it had left behind: "This NARROWS the livelock, it does not remove it
/// - the other N-1 partitions still cannot drain in pass 1. Removing it needs
/// a durable record of unresolved deferred work so a resumed replay need not
/// re-read it." This file is that record.
/// </para>
/// <para>
/// The mechanism is deliberately small. Every deferred record is written
/// verbatim into <see cref="LeafNodeState.UnresolvedReplayWork"/> before the
/// flush that advances past it, so the two land in the SAME
/// <c>WriteStateAsync</c> - the checkpoint can never become durable without
/// the record that licenses it, and the pair can never be torn. A resumed
/// activation replays the ledger back into <c>_pendingTx</c> and the pass-2
/// deferred list before it reads a single WAL slice, so the work is
/// reconstructed rather than re-read, and the partition banks forward progress
/// on every activation instead of recomputing the identical pin.
/// </para>
/// <para>
/// Nothing here widens the pass-1 drain slot. The cross-partition dependency
/// argument that keeps that slot at one - a terminal in partition P may have
/// prepares in an unabsorbed partition Q, and a range delete in P may target
/// Sets in Q - is untouched and still holds: deferred work is still applied in
/// pass 2, and only in pass 2. What changes is that the ceiling no longer has
/// to wait for pass 2 to be REACHED before it can move.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Membership mirror of <see cref="LeafNodeState.UnresolvedReplayWork"/>,
    /// keyed by (partition, offset). The clamp sites consult it once per
    /// candidate offset, so the list is never scanned linearly on the flush
    /// path. Rebuilt from the persisted list on first use per activation and
    /// kept in step by every mutating helper below.
    /// </summary>
    private HashSet<(int Partition, long Offset)>? _durableReplayWorkIndex;

    /// <summary>
    /// Rebuilds <see cref="_durableReplayWorkIndex"/> from the persisted list.
    /// Cheap and idempotent; the list is empty in the steady state.
    /// <c>LatticeOptions.MaxDurableUnresolvedReplayWork</c> bounds only its
    /// deferred terminals: resident unresolved prepares are recorded past it
    /// (see <see cref="EnsureUnresolvedPrepareRecorded"/>).
    /// </summary>
    private HashSet<(int Partition, long Offset)> DurableReplayWorkIndex()
    {
        if (_durableReplayWorkIndex is not null)
            return _durableReplayWorkIndex;

        var index = new HashSet<(int, long)>();
        var work = state.State.UnresolvedReplayWork;
        if (work is not null)
        {
            foreach (var entry in work)
                index.Add((entry.Partition, entry.Offset));
        }
        return _durableReplayWorkIndex = index;
    }

    /// <summary>
    /// Reports whether (<paramref name="partition"/>,
    /// <paramref name="offset"/>) is durably recorded, and therefore whether
    /// the flush ceiling may advance past it. Consulted by both clamp sites -
    /// <c>TryFlushRecoveredCeilingAsync</c>'s deferred-offset bound and
    /// <see cref="MinUnresolvedPrepareOffsetForPartition"/>'s prepare bound -
    /// so the two can never disagree about which offsets are covered. A prepare that a
    /// newer one repeats counts as recorded (issue #7020).
    /// </summary>
    internal bool IsUnresolvedReplayWorkRecorded(int partition, long offset) =>
        _repeatedPrepares?.Contains((partition, offset)) == true
        || (_durableReplayWorkIndex is null
            ? state.State.UnresolvedReplayWork is { Count: > 0 } && DurableReplayWorkIndex().Contains((partition, offset))
            : _durableReplayWorkIndex.Contains((partition, offset)));

    /// <summary>
    /// Records one piece of unresolved replay work durably, returning
    /// <see langword="true"/> when the caller may therefore let the flush
    /// ceiling advance past <paramref name="offset"/>.
    /// <para>
    /// Returns <see langword="false"/> once the ledger reaches
    /// <paramref name="cap"/>, EXCEPT for the one offer whose refusal would
    /// freeze the partition outright - see the liveness-priority admission
    /// below (issue #2746). An ordinary refusal is a safe degradation rather
    /// than an error: the caller then clamps exactly as it did before this
    /// change, which is slow but has shipped in every previous release. The
    /// cap bounds the persisted leaf row against a long run of deferred
    /// terminals. It no longer covers the pathological case of sagas whose
    /// terminals never arrive: in production their resident prepares bypass
    /// it (see <see cref="EnsureUnresolvedPrepareRecorded"/>, issue #2183), and
    /// reach this method only when the ledger is disabled or through the
    /// issue #2183 control seam.
    /// </para>
    /// <para>
    /// The write is to the in-memory state row only. It becomes durable when
    /// the checkpoint flush that it licenses persists the row, which is what
    /// makes the pair atomic: there is no window in which the checkpoint is
    /// durable and the record is not.
    /// </para>
    /// </summary>
    /// <param name="consumedBelowOffset">
    /// The highest offset this activation has scanned in this partition,
    /// strictly below <paramref name="offset"/>. Callers pass the replay loop's
    /// running <c>maxScanned</c>, which has not yet taken
    /// <paramref name="offset"/> into account at the point of the offer, so it
    /// is exactly "what precedes this entry in the window".
    /// </param>
    /// <param name="windowStartCheckpoint">
    /// The partition checkpoint this activation's replay window opened at, which
    /// is the value <paramref name="consumedBelowOffset"/> is seeded from.
    /// </param>
    /// <param name="cap">The maximum number of durable unresolved-work entries.</param>
    /// <param name="mutation">The unresolved mutation to retain for replay.</param>
    /// <param name="offset">The mutation offset in the partition.</param>
    /// <param name="partition">The WAL partition containing the mutation.</param>
    private bool TryRecordUnresolvedReplayWork(
        int partition,
        long offset,
        in LatticeMutation mutation,
        int cap,
        long consumedBelowOffset,
        long windowStartCheckpoint)
    {
        if (cap <= 0)
            return false;

        var index = DurableReplayWorkIndex();
        if (index.Contains((partition, offset)))
            return true;

        // An applied entry that only waits for a snapshot takes no slot, so it cannot
        // clamp the checkpoint (issue #6964). The list as a whole is still bounded, at
        // twice the cap, for a leaf whose every capture fails.
        var work = state.State.UnresolvedReplayWork ??= [];
        if ((UnappliedReplayWorkCount >= cap || work.Count >= 2L * cap)
            && !RefusalWouldFreezePartition(consumedBelowOffset, windowStartCheckpoint)
            && !HasRoomPastLimit(mutation))
            return false;

        work.Add(new UnresolvedReplayWorkEntry(partition, offset, mutation));
        index.Add((partition, offset));
        (_replayWorkNotInStoredRow ??= []).Add((partition, offset));
        return true;
    }

    /// <summary>
    /// The first record this attempt could not note in the row, for
    /// <see cref="NoteReplayStoppedAtLimit"/>; <see langword="null"/> when none.
    /// </summary>
    private (int Partition, long Offset)? _refusedReplayWork;

    /// <summary>
    /// Whether the row holds as much unapplied replay work as it may, so that a replay cut
    /// short would keep almost nothing of what it reads next.
    /// </summary>
    private bool IsReplayWorkFull =>
        _options is { MaxDurableUnresolvedReplayWork: > 0 and var limit }
        && UnappliedReplayWorkCount >= limit;

    /// <summary>
    /// Once the row is full, has the partition of this leaf's batch outcomes read last
    /// (issue #7030). Read earlier, every outcome waits for the values in the other partitions
    /// and needs a place in the row; with none left, each opening that was cut short started
    /// again where the one before had. Read last, an outcome is applied as it is read, and the
    /// values the other partitions hold always have a place.
    /// </summary>
    private void MoveOutcomesLastWhenReplayWorkIsFull(int[] order, Func<int, bool> hasMoreToRead)
    {
        if (!IsReplayWorkFull || state.State.ShardIndex is null)
            return;

        var outcomes = CommitPartition(order.Length);
        if (!hasMoreToRead(outcomes))
            return;

        var at = Array.IndexOf(order, outcomes);
        Array.Copy(order, at + 1, order, at, order.Length - at - 1);
        order[^1] = outcomes;
    }

    /// <summary>
    /// The most the records in the row may take, serialized, for the row to take one over
    /// <see cref="LatticeOptions.MaxDurableUnresolvedReplayWork"/>. A row larger than its store
    /// accepts is not stored at all, and an opening then keeps nothing. The smallest limit the
    /// documentation lists is 400 KB, and Azure Table Storage takes about 960 KB.
    /// </summary>
    internal const long MaxReplayWorkBytesPastLimit = 256 * 1024;

    /// <summary>
    /// Whether the row may hold more records than the limit while this activation opens the leaf,
    /// because an attempt was cut short there (issue #7014).
    /// </summary>
    private bool _replayWorkMayPassLimit;

    /// <summary>
    /// What the records in the row take, or -1 until this attempt asks. One that leaves the row during
    /// the attempt still counts.
    /// </summary>
    private long _replayWorkBytes = -1;

    /// <summary>Whether the row takes <paramref name="mutation"/> over the limit.</summary>
    private bool HasRoomPastLimit(in LatticeMutation mutation)
    {
        if (!_replayWorkMayPassLimit || ReplayWorkSerializer is null)
            return false;

        if (_replayWorkBytes < 0)
        {
            _replayWorkBytes = 0;
            foreach (var entry in state.State.UnresolvedReplayWork ?? [])
                _replayWorkBytes += StoredBytes(entry.Mutation);
        }

        var bytes = StoredBytes(mutation);
        if (_replayWorkBytes + bytes > MaxReplayWorkBytesPastLimit)
            return false;
        _replayWorkBytes += bytes;
        return true;
    }

    private Orleans.Serialization.Serializer? ReplayWorkSerializer =>
        context.ActivationServices?.GetService<Orleans.Serialization.Serializer>();

    /// <summary>What a record takes in the row, with its partition and offset.</summary>
    private long StoredBytes(in LatticeMutation mutation) =>
        ReplayWorkSerializer!.SerializeToArray(mutation).LongLength + 16;

    /// <summary>
    /// Says that an attempt cut short lost progress to the limit of the row's replay work, and lets
    /// the next one of this activation hold more: with a full row it would keep about one record
    /// per partition, however much it reads (issue #7014).
    /// </summary>
    private void NoteReplayStoppedAtLimit()
    {
        if (_refusedReplayWork is not { } refused || _options is not { MaxDurableUnresolvedReplayWork: > 0 and var limit })
            return;

        ResolveLogger()?.LogWarning(
            "Leaf {LeafId} of tree {TreeId} was cut short while catching up with its log, and its row holds {Held} "
            + "records it cannot apply yet, at the limit MaxDurableUnresolvedReplayWork of {Limit}. The next attempt "
            + "reads log partition {Partition} again from offset {Offset}. {Outlook}",
            context.GrainId,
            MetricTreeId,
            state.State.UnresolvedReplayWork?.Count ?? 0,
            limit,
            refused.Partition,
            refused.Offset,
            _replayWorkMayPassLimit
                ? "The row has also used the room past the limit an opening may take, so the next one keeps little of what it reads. Raise the limit if the grain storage accepts a larger row."
                : "It may keep more records than this one. If this repeats for the same leaf, raise the limit.");
        _replayWorkMayPassLimit = !_replayBarrierSatisfied;
    }

    /// <summary>
    /// Liveness-priority admission (issue #2746). Reports whether refusing the
    /// offer currently in front of the cap would freeze this partition's
    /// checkpoint outright, rather than merely slowing it down.
    /// <para>
    /// A refused offset goes back on the in-memory clamp, which holds the
    /// incremental flush ceiling at <c>offset - 1</c>. Whether that is a safe
    /// degradation or a permanent freeze turns on one question: <b>does that
    /// ceiling retire any entry?</b>
    /// </para>
    /// <list type="bullet">
    /// <item>If entries precede the offer in this window, the ceiling lands at
    /// or above the last of them, so the next activation opens on a strictly
    /// shorter window. The partition banks real progress on every activation
    /// and drains eventually. This is the "slow but shipped" behaviour the cap
    /// has always had, and it is left exactly as it was.</item>
    /// <item>If the offer is the window's FIRST entry, the ceiling lands at
    /// <c>offset - 1</c>, which is where the window already opened. Zero
    /// entries are retired, so the next activation re-reads the identical
    /// window, defers the identical terminal, is refused identically and banks
    /// nothing again. That is not a slow path, it is a livelock, and no amount
    /// of retrying escapes it.</item>
    /// </list>
    /// <para>
    /// So the second case - and only the second - is admitted past the cap.
    /// The reasoning is exactly issue #2183's for an unresolved prepare: a
    /// permanently pinned ceiling is strictly worse than a persisted row one
    /// entry longer. The difference is that #2183 could admit
    /// unconditionally, because nothing drains a prepare whose saga never
    /// terminates, whereas a deferred terminal DOES drain in pass 2 - so the
    /// cap keeps its full force here for every offer that is not at the head
    /// of the window.
    /// </para>
    /// <para>
    /// <b>This needs no threshold, budget, or tunable, and deliberately has
    /// none.</b> The predicate is self-limiting: at most one offer per
    /// partition per activation can be the window's first entry, because the
    /// entry that satisfies it immediately advances <c>maxScanned</c> past the
    /// checkpoint and no later offer in that partition can satisfy it again.
    /// The ledger can therefore exceed the cap by at most one row per
    /// partition, each one bought with a strictly shorter replay window on the
    /// next activation. A host-tuned constant here would be a latent defect on
    /// every other host; there is nothing to tune.
    /// </para>
    /// <para>
    /// Self-healing by construction, with no operator action and no
    /// configuration change: a leaf already frozen in this state opens its
    /// next window on the very terminal that froze it, which is by definition
    /// the head entry, so the first activation after this change admits it and
    /// the ceiling moves. Nothing is migrated and no persisted shape changes -
    /// the admitted row is an ordinary
    /// <see cref="UnresolvedReplayWorkEntry"/>, indistinguishable from one
    /// admitted under the cap, so rows written by older builds read back
    /// unchanged.
    /// </para>
    /// </summary>
    /// <remarks>
    /// The comparison is against the window's opening checkpoint rather than
    /// against a literal zero or a "first offset" sentinel, which matters for
    /// the reason issue #2703 documents: partition 0's checkpoint lives in a
    /// scalar slot with no initializer, so an unassigned value decodes as 0
    /// rather than at the -1 "nothing applied" sentinel. Seeding
    /// <paramref name="consumedBelowOffset"/> from the same checkpoint the
    /// caller opened the window with makes the two sides of this comparison
    /// agree by construction whichever encoding is in play, so the predicate
    /// cannot silently invert on a partition-0 leaf the way #2703's
    /// <c>checkpoint &gt;= 0</c> test did.
    /// </remarks>
    private static bool RefusalWouldFreezePartition(long consumedBelowOffset, long windowStartCheckpoint) =>
        consumedBelowOffset <= windowStartCheckpoint;

    /// <summary>
    /// Test seam for the issue #2183 regression control arm. Production always
    /// records a resident unresolved prepare unconditionally (see
    /// <see cref="EnsureUnresolvedPrepareRecorded"/>); flipping this to
    /// <see langword="false"/> reproduces the pre-fix behaviour - the prepare
    /// is recorded through the capped path and DROPPED once the ledger is full,
    /// which pins the ceiling permanently - on the same build, so the two arms
    /// differ only in the fix and not in configuration.
    /// </summary>
    internal bool RecordUnresolvedPreparesBeyondCap { get; set; } = true;

    /// <summary>
    /// Records a resident unresolved saga prepare durably, ALWAYS, bypassing
    /// the <c>MaxDurableUnresolvedReplayWork</c> cap that bounds deferred
    /// terminals (issue #2183).
    /// <para>
    /// The cap is a safe bound for a deferred TERMINAL: dropping one at the cap
    /// falls back to the in-memory clamp, and pass 2 still drains it, so the
    /// clamp is transient. It is NOT a safe bound for an unresolved PREPARE:
    /// nothing drains a prepare whose saga never terminates, so a dropped
    /// prepare pins the flush ceiling at (prepare - 1) forever and the leaf
    /// banks no durable forward progress at all - the latent livelock issue
    /// #2183 fixes, demonstrated by the two-arm control in
    /// <c>BPlusLeafGrainTests.ReplayFlushCeiling</c>. This is a latent defect
    /// fixed on UNIT evidence; it is NOT the freeze observed on the deployed
    /// repocontext leaf, whose ledger was measured near-empty (so its cap was
    /// never hit) - that field freeze is an activation aborted mid-replay by a
    /// digest-publish timeout (issue #2220), a different mechanism on a
    /// disjoint path. Dropping a prepare is also unsafe for
    /// the aged-out-commit reason #2190 documents: a prepare whose commit
    /// terminal has truncated on another partition reads InFlight - or, once
    /// its decision has aged out of the registry's retention window,
    /// Indeterminate - yet committed, so it must be preserved, not discarded.
    /// </para>
    /// <para>
    /// Preserving every resident unresolved prepare lets the persisted row grow
    /// for as long as a saga can leave a prepare permanently unresolved. That
    /// is the residual population after issue #2190's self-terminalisation: a
    /// prepare the registry does not report as terminal, which since issue
    /// #2318 is two distinct statuses -
    /// <see cref="TxStatus.InFlight"/> when the saga never reached a terminal
    /// decision at all, and <see cref="TxStatus.Indeterminate"/> when it did
    /// but that decision aged out of <c>TxDecisionRetention</c>. Nothing
    /// reaps either, because removal is wired only to the terminal-replay paths
    /// and the operator rebuild. That orphan source is tracked as issue #2304,
    /// which also records why an age-based reaper is unsafe: a prepare whose
    /// decision aged out reads Indeterminate yet may be committed, so
    /// discarding it loses an acknowledged write.
    /// The growth is bounded by the count of genuinely
    /// unresolved prepares, one per batch and key (issue #7020), is observable, and resolves the instant each saga
    /// terminates through <see cref="ResolveUnresolvedReplayWorkForTransaction"/>.
    /// That is strictly preferable to the alternative it replaces, which is
    /// silent permanent write loss.
    /// </para>
    /// <para>
    /// Idempotent: a prepare already recorded at (partition, offset) is left
    /// untouched, so a restore-then-re-read cannot double it.
    /// </para>
    /// <para>
    /// Issue #2183 observability. Recording at or beyond <paramref name="thresholdCap"/>
    /// is a persist hazard on Azure Table: its ~960 KB grain-state limit rejects an
    /// oversized write and bounds persisted row growth. The larger SQLite
    /// limit on the default <c>local</c> profile permits growth that can exhaust
    /// memory or the read budget during activation, before grain-level repair
    /// can run. A successful persist is not proof of a safe activation read.
    /// Alert on every profile using
    /// <see cref="LatticeMetrics.LeafUnresolvedPrepareLedgerBeyondCap"/>; a
    /// warning also fires once per activation. This is observability ONLY -
    /// the prepare is still recorded unconditionally; nothing caps or drops it.
    /// </para>
    /// <para>
    /// The threshold test is <c>&gt;=</c>, not <c>&gt;</c> (issue #2756). The
    /// capped deferred-terminal recorder refuses at
    /// <c>work.Count &gt;= cap</c> BEFORE adding, so the ledger stops growing
    /// having reached exactly <paramref name="thresholdCap"/>, and that resting
    /// value is the one at which deferred terminals' durable records begin being
    /// refused (the terminals themselves stay in memory for pass 2, issue #3190). A strict
    /// <c>&gt;</c> here only ever fired at cap + 1, which a ledger held at the
    /// cap by the deferred recorder never reaches - so the signal was blind at
    /// precisely the value that matters. Inclusive is a widening of the
    /// observability window by one, and changes no behaviour.
    /// </para>
    /// </summary>
    private void EnsureUnresolvedPrepareRecorded(int partition, long offset, in LatticeMutation mutation, int thresholdCap)
    {
        var index = DurableReplayWorkIndex();
        if (!index.Add((partition, offset)))
            return;

        var work = state.State.UnresolvedReplayWork ??= [];
        var entry = new UnresolvedReplayWorkEntry(partition, offset, mutation);
        if (thresholdCap <= 0 || !ReplaceRepeatedPrepare(work, entry))
            work.Add(entry);
        if (_replayWorkBytes >= 0)
            _replayWorkBytes += StoredBytes(mutation);
        (_replayWorkNotInStoredRow ??= []).Add((partition, offset));
        ResumeDivisionThatAwaitedPrepares();

        if (thresholdCap > 0 && work.Count >= thresholdCap)
        {
            LatticeMetrics.LeafUnresolvedPrepareLedgerBeyondCap.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagPartition, partition),
                LatticeTenantLabel.ForTree(state.State.TreeId));

            if (!_warnedUnresolvedPrepareLedgerBeyondCap)
            {
                _warnedUnresolvedPrepareLedgerBeyondCap = true;
                ResolveLogger()?.LogWarning(
                    "Leaf {TreeId} has {Count} unresolved replay-work entries, at or beyond the "
                    + "MaxDurableUnresolvedReplayWork cap of {Cap} (issue #2183). A resident "
                    + "prepare is never dropped, so the row grows for as long as a saga "
                    + "leaves a prepare unresolved (registry status InFlight, or "
                    + "Indeterminate once its decision has aged out; that orphan "
                    + "source is issue #2304). Persist risk: Azure Table grain storage rejects "
                    + "writes above its ~960 KB grain-state limit, bounding persisted row growth. Read risk: "
                    + "the larger SQLite limit on the default `local` profile permits "
                    + "growth that can exhaust memory or the read budget during activation, "
                    + "before grain-level repair can run. Alert on every profile using "
                    + "orleans.lattice.leaf.unresolved_prepare_ledger_beyond_cap. "
                    + "Observability only; the ceiling still advances.",
                    state.State.TreeId, work.Count, thresholdCap);
            }
        }
    }

    /// <summary>
    /// One-shot throttle for the issue #2183 beyond-cap warning: naturally
    /// resets to <see langword="false"/> each activation (a fresh grain
    /// instance), so the warning surfaces once per activation while the metric
    /// records every crossing.
    /// </summary>
    private bool _warnedUnresolvedPrepareLedgerBeyondCap;

    /// <summary>
    /// Strikes the record for (<paramref name="partition"/>,
    /// <paramref name="offset"/>) off the ledger once its work has actually
    /// been applied - a deferred terminal draining in pass 2. Ignores an
    /// offset that was never recorded. An entry a snapshot may claim past stays
    /// until a snapshot holds its effect; see <see cref="KeepUntilSnapshotHoldsEffect"/>. One that
    /// <paramref name="hasNoEffect"/> goes at once.
    /// </summary>
    private void ResolveUnresolvedReplayWork(int partition, long offset, bool hasNoEffect = false)
    {
        var work = state.State.UnresolvedReplayWork;
        if (work is null || work.Count == 0)
            return;

        for (var i = 0; i < work.Count; i++)
        {
            if (work[i].Partition != partition || work[i].Offset != offset)
                continue;
            if (!hasNoEffect && work[i].Mutation.Kind != MutationKind.TxAbort && KeepUntilSnapshotHoldsEffect(work[i]))
                return;
            RemoveReplayWorkAt(work, i);
            return;
        }
    }

    /// <summary>
    /// Takes one entry off the ledger. It leaves the entries that wait for a snapshot as well: how much is unapplied is
    /// told from the two counts, and a snapshot does not name what it lacks when that says "nothing".
    /// </summary>
    private void RemoveReplayWorkAt(List<UnresolvedReplayWorkEntry> work, int i)
    {
        var entry = (work[i].Partition, work[i].Offset);
        work.RemoveAt(i);
        _durableReplayWorkIndex?.Remove(entry);
        _replayWorkAwaitingSnapshot?.Remove(entry);
    }

    /// <summary>
    /// Strikes every record belonging to <paramref name="transactionId"/> off
    /// the ledger. Called from the saga terminal paths alongside
    /// <c>RemovePendingTxOffsetsForTransaction</c>, so a committed or aborted
    /// saga releases its durable footprint at exactly the moment it releases
    /// its in-memory clamp. A saga whose per-key prepares hashed across several
    /// WAL partitions has one record per partition; all of them go. A committed
    /// saga's record a snapshot may claim past stays until a snapshot holds the
    /// committed row (<see cref="KeepUntilSnapshotHoldsEffect"/>); an aborted one
    /// changed no row, so nothing is owed. An end that says it ends the whole batch stays until it is applied itself:
    /// another shard's end of the batch does less (issue #7131).
    /// </summary>
    private void ResolveUnresolvedReplayWorkForTransaction(Guid transactionId, bool committed)
    {
        var work = state.State.UnresolvedReplayWork;
        if (work is null || work.Count == 0 || transactionId == Guid.Empty)
            return;

        for (var i = work.Count - 1; i >= 0; i--)
        {
            if (work[i].Mutation.TransactionId != transactionId)
                continue;
            if (committed && work[i].Mutation is { Kind: MutationKind.TxCommit, EndsAllKeys: true }
                && (work[i].Partition != LatticeApplyOffsetContext.CurrentPartition || work[i].Offset != LatticeApplyOffsetContext.Current))
                continue;
            if (committed
                ? KeepUntilSnapshotHoldsEffect(work[i])
                : _replayWorkAwaitingSnapshot?.Contains((work[i].Partition, work[i].Offset)) == true)
                continue;
            RemoveReplayWorkAt(work, i);
        }
    }

    /// <summary>
    /// Reconstructs previously recorded replay work at the start of an
    /// activation, BEFORE pass 1 reads a single WAL slice - the whole point of
    /// the ledger.
    /// <para>
    /// A recorded prepare is re-applied through the identical
    /// <see cref="ILeafProjection.Apply(in LatticeMutation)"/> path a re-read
    /// would have taken, so <c>_pendingTx</c> is rebuilt exactly as before. A
    /// recorded terminal is appended to <paramref name="deferredTerminals"/> so
    /// pass 2 drains it in the ordinary way. Neither is added back to the
    /// in-memory <c>DeferredOffsetLedger</c>: doing so would re-impose the very
    /// clamp the record exists to lift, leaving the fix inert.
    /// </para>
    /// <para>
    /// A record at an offset the imminent replay will re-read anyway (above
    /// the effective checkpoint for its partition, which is the case whenever
    /// the cold-cache override drives the checkpoint back to -1) is DROPPED
    /// rather than restored, so the WAL read remains the single source for it
    /// and nothing is applied twice. Checkpointed prepares outside a split donor's
    /// current span are retained even on a cold rebuild: its filtered WAL read
    /// cannot recover their payloads for delivery to the new owner. The invariant is exactly: the ledger
    /// covers the offsets this replay will not re-read.
    /// </para>
    /// </summary>
    private void RestoreUnresolvedReplayWork(
        ILeafProjection projection,
        int partitionCount,
        long? checkpointOverride,
        List<DeferredTerminal> deferredTerminals)
    {
        var work = state.State.UnresolvedReplayWork;
        if (work is null || work.Count == 0)
            return;

        // Deterministic reconstruction order: partition, then WAL offset. The
        // persisted order is already this, but a row written by a different
        // sweep order must not change what the leaf rebuilds.
        var ordered = new List<UnresolvedReplayWorkEntry>(work);
        ordered.Sort(static (a, b) =>
        {
            var byPartition = a.Partition.CompareTo(b.Partition);
            return byPartition != 0 ? byPartition : a.Offset.CompareTo(b.Offset);
        });

        List<UnresolvedReplayWorkEntry>? kept = null;
        foreach (var entry in ordered)
        {
            if (_replayWorkAwaitingSnapshot?.Contains((entry.Partition, entry.Offset)) == true)
            {
                // Applied by this activation already; it waits for a snapshot.
                (kept ??= []).Add(entry);
                continue;
            }

            if (entry.Partition < 0 || entry.Partition >= partitionCount)
            {
                // The tree's partition count shrank under this leaf. The record
                // is not addressable by this activation, but discarding it
                // would lose the work outright, so keep it untouched for an
                // activation that can address it.
                (kept ??= []).Add(entry);
                continue;
            }

            // The pending checkpoint, not the persisted one: a drive need not read every
            // partition again, and may fail, so an entry the checkpoint has passed is kept
            // (issue #6972). Dropping it saved that checkpoint without it.
            var checkpoint = Math.Max(
                checkpointOverride ?? GetCurrentCheckpointForPartition(entry.Partition),
                BirthReadPosition(entry.Partition, partitionCount) ?? -1);
            // A cold rebuild re-reads the WAL, but its narrowed live span
            // excludes prepares retained by a donor before its split. Keep
            // those payloads until their terminal reaches the new owner,
            // wherever the checkpoint stands (issue #6972); the range-filtered
            // read cannot reconstruct them.
            var retainedMovedPrepare = entry.Mutation.IsPrepared
                && !DeclaresKey(entry.Mutation.Key);
            // An entry a stored snapshot may claim past is kept whatever the
            // checkpoint says (issue #6964): a projection rebuild resets the
            // checkpoint, but the log may already be trimmed behind that snapshot.
            // One only offered counts too (issue #7004), since its save may still
            // land; the entry is then read again as well, which changes nothing.
            // So does what a snapshot taken during a cold rebuild would claim before
            // the rebuild has read that far again (issue #7019).
            if (entry.Offset > checkpoint && !retainedMovedPrepare
                && !MayBeClaimedBySnapshot(entry.Partition, entry.Offset)
                && !(checkpointOverride == -1L && entry.Offset <= Math.Max(
                    UnanchoredCoverageFor(entry.Partition),
                    ColdReplayFrontierForPartition(entry.Partition))))
                continue; // Replay re-reads it; the WAL stays the single source.

            (kept ??= []).Add(entry);

            using (LatticeApplyOffsetContext.BeginScope(entry.Partition, entry.Offset))
            {
                if (entry.Mutation.IsPrepared)
                {
                    projection.Apply(entry.Mutation);
                }
                else
                {
                    deferredTerminals.Add(
                        new DeferredTerminal(entry.Partition, entry.Offset, entry.Mutation));
                }
            }
        }

        // Without the ledger a prepare is protected by its offset alone, so none may count as recorded.
        if (kept is { Count: > 1 } && _options?.MaxDurableUnresolvedReplayWork > 0)
            DropRepeatedPrepares(kept);

        state.State.UnresolvedReplayWork = kept;
        _durableReplayWorkIndex = null;
    }

    // Issue #6964. A snapshot claims the checkpoint, and the checkpoint passes an
    // entry of the ledger as soon as it is recorded, so a snapshot captured before
    // the entry is applied claims an effect its rows do not hold. Until a later
    // snapshot holds it, the entry in the leaf's row is that effect's only other
    // copy: dropping it when the effect lands in memory lost acknowledged saga
    // writes, and undid range deletes, on the next activation.

    /// <summary>
    /// Entries of the ledger whose effect this activation has applied, kept because a
    /// stored snapshot may claim past them without holding it.
    /// </summary>
    private HashSet<(int Partition, long Offset)>? _replayWorkAwaitingSnapshot;

    /// <summary>
    /// The highest offset per partition any capture of this activation may have made
    /// durable: a capture that failed with a fault may still have landed.
    /// </summary>
    private long[]? _offeredSnapshotCoverage;

    /// <summary>
    /// Whether the snapshot store keeps <see cref="LeafSnapshotBlob.UnappliedReplayRecords"/>,
    /// or <see langword="null"/> until it has said so. A store on a silo that predates the
    /// member drops it, so a crash between the snapshot that holds an entry's effect and the
    /// row write that drops the entry has it applied again over rows that may be newer. Only an
    /// entry that cannot undo a newer row is kept there; the others are struck when applied,
    /// as before. See <see cref="IsHarmlessToApplyAgain"/>.
    /// </summary>
    private bool? _storeKeepsUnappliedReplayRecords;

    /// <summary>
    /// Entries this activation added since its last confirmed row write. A crash loses them, so
    /// no snapshot may claim past one of them, even one that names it as missing.
    /// </summary>
    private HashSet<(int Partition, long Offset)>? _replayWorkNotInStoredRow;

    /// <summary>The same, for the entries a row write now in flight carries.</summary>
    private HashSet<(int Partition, long Offset)>? _replayWorkInRowWrite;

    private void BeginStoringReplayWork() =>
        (_replayWorkInRowWrite, _replayWorkNotInStoredRow) = (_replayWorkNotInStoredRow, null);

    /// <summary>Settles the row write in flight: only a confirmed write stores the entries it carried.</summary>
    private void EndStoringReplayWork(bool stored)
    {
        if (!stored && _replayWorkInRowWrite is { } lost)
        {
            lost.UnionWith(_replayWorkNotInStoredRow ?? []);
            _replayWorkNotInStoredRow = lost;
        }

        _replayWorkInRowWrite = null;
    }

    /// <summary>
    /// Writes the row before a capture when this activation holds entries the stored row lacks,
    /// so the claim need not wait for the next checkpoint write, which an idle leaf may never
    /// make. When the write fails, <see cref="HoldClaimBelowUnstoredReplayWork"/> holds the
    /// claim back instead.
    /// </summary>
    private async Task StoreReplayWorkBeforeCaptureAsync()
    {
        if (_replayWorkNotInStoredRow is null && _replayWorkInRowWrite is null)
            return;

        try
        {
            await PersistAsync();
        }
        catch (Exception ex) when (ex is not Orleans.Storage.InconsistentStateException)
        {
            ResolveLogger()?.LogWarning(ex,
                "Leaf {GrainId}: could not store its deferred replay work before a snapshot; the snapshot claims less.",
                context.GrainId);
        }
    }

    /// <summary>
    /// Lowers a snapshot's claim below every unapplied entry the stored row does not hold. The
    /// snapshot would name such an entry as missing, but after a crash nothing could supply it.
    /// </summary>
    private void HoldClaimBelowUnstoredReplayWork(long[] coverage)
    {
        if (_replayWorkNotInStoredRow is null && _replayWorkInRowWrite is null)
            return;

        foreach (var entry in state.State.UnresolvedReplayWork ?? [])
        {
            var key = (entry.Partition, entry.Offset);
            if (entry.Partition >= 0 && entry.Partition < coverage.Length
                && (_replayWorkNotInStoredRow?.Contains(key) == true || _replayWorkInRowWrite?.Contains(key) == true)
                && _replayWorkAwaitingSnapshot?.Contains(key) != true)
                coverage[entry.Partition] = Math.Min(coverage[entry.Partition], entry.Offset - 1);
        }
    }

    /// <summary>
    /// How many entries of the ledger this activation has not applied. Those it has applied wait for a snapshot and are
    /// all in the ledger, see <see cref="RemoveReplayWorkAt"/>.
    /// </summary>
    private int UnappliedReplayWorkCount =>
        (state.State.UnresolvedReplayWork?.Count ?? 0) - (_replayWorkAwaitingSnapshot?.Count ?? 0);

    /// <summary>Whether the ledger holds an entry this activation has not applied.</summary>
    private bool HasUnappliedReplayWork => UnappliedReplayWorkCount > 0;

    /// <summary>The entries that wait for a snapshot and are not in the ledger. There must be none.</summary>
    internal IEnumerable<(int Partition, long Offset)> AppliedReplayWorkOutsideLedgerForTest =>
        (_replayWorkAwaitingSnapshot ?? []).Where(applied => state.State.UnresolvedReplayWork?.Exists(w => (w.Partition, w.Offset) == applied) != true);

    /// <summary>Whether the ledger holds a range delete this activation has not applied.</summary>
    private bool HasUnappliedRangeDelete()
    {
        if (!HasUnappliedReplayWork)
            return false;

        foreach (var entry in state.State.UnresolvedReplayWork!)
        {
            if (entry.Mutation.Kind == MutationKind.DeleteRange
                && _replayWorkAwaitingSnapshot?.Contains((entry.Partition, entry.Offset)) != true)
                return true;
        }

        return false;
    }

    /// <summary>Whether an applied entry waits for a snapshot, so a capture is worth making.</summary>
    private bool HasReplayWorkAwaitingSnapshot => _replayWorkAwaitingSnapshot is { Count: > 0 };

    /// <summary>
    /// Decides, as the effect of a recorded entry lands, whether the entry must stay:
    /// <see langword="true"/> when a snapshot that may be stored claims past it.
    /// </summary>
    private bool KeepUntilSnapshotHoldsEffect(in UnresolvedReplayWorkEntry entry)
    {
        // The effect of a prepare whose key moved lies in the leaf that declares it, which
        // stored it before this leaf settled the prepare; no snapshot of this leaf will hold it.
        if (entry.Mutation.IsPrepared && !DeclaresKey(entry.Mutation.Key))
            return false;

        if (!MayBeClaimedBySnapshot(entry.Partition, entry.Offset)
            || (_storeKeepsUnappliedReplayRecords == false && !IsHarmlessToApplyAgain(entry.Mutation)))
            return false;

        (_replayWorkAwaitingSnapshot ??= []).Add((entry.Partition, entry.Offset));
        return true;
    }

    /// <summary>
    /// Whether applying a record over rows newer than it changes nothing: a range delete and a
    /// last-writer-wins prepare that carries its original stamp are merged at their own stamps,
    /// and a commit drains only the prepares kept with it. A prepare without that stamp is
    /// drained at a fresh one, which can beat a newer migrated row.
    /// </summary>
    private static bool IsHarmlessToApplyAgain(in LatticeMutation mutation) =>
        mutation.IsPrepared
            ? mutation.PrepareStampOriginal && mutation.ChangeKind == LatticeMergeMode.LwwRegister
            : mutation.Kind is MutationKind.DeleteRange or MutationKind.TxCommit;

    private bool MayBeClaimedBySnapshot(int partition, long offset) =>
        offset <= DurableSnapshotCoverageForPartition(partition)
        || (_offeredSnapshotCoverage is { } offered && partition < offered.Length && offset <= offered[partition]);

    /// <summary>
    /// The entries a capture claiming <paramref name="coverage"/> must name as missing
    /// from its rows. Called in the turn that copies the rows.
    /// </summary>
    private UnappliedReplayRecord[] CollectUnappliedReplayRecords(long[] coverage)
    {
        if (!HasUnappliedReplayWork)
            return [];

        var missing = new List<UnappliedReplayRecord>();
        foreach (var entry in state.State.UnresolvedReplayWork!)
        {
            if (entry.Partition >= 0 && entry.Partition < coverage.Length
                && entry.Offset <= coverage[entry.Partition]
                && _replayWorkAwaitingSnapshot?.Contains((entry.Partition, entry.Offset)) != true)
                missing.Add(new UnappliedReplayRecord(entry.Partition, entry.Offset));
        }

        return [.. missing];
    }

    /// <summary>Raises <see cref="_offeredSnapshotCoverage"/> and returns what it was.</summary>
    private long[]? OfferSnapshotCoverage(long[] coverage)
    {
        var before = _offeredSnapshotCoverage;
        var offered = (long[])coverage.Clone();
        for (var p = 0; before is not null && p < Math.Min(offered.Length, before.Length); p++)
            offered[p] = Math.Max(offered[p], before[p]);
        _offeredSnapshotCoverage = offered;
        return before;
    }

    /// <summary>
    /// Drops from the ledger the entries whose effect a stored snapshot now holds. The row
    /// loses them in the next ordinary write, so a crash before it leaves them, and the
    /// snapshot, which does not name them, says they are not owed.
    /// </summary>
    private void ReleaseReplayWorkHeldBySnapshot((int Partition, long Offset)[]? held)
    {
        foreach (var entry in held ?? [])
            StrikeAwaitingReplayWork(entry);
    }

    /// <summary>
    /// Settles a capture the store declined: nothing it claimed became durable, so an
    /// entry only that claim passed owes nothing and is struck.
    /// </summary>
    private void WithdrawSnapshotOffer(long[]? before)
    {
        _offeredSnapshotCoverage = before;
        foreach (var entry in _replayWorkAwaitingSnapshot?.ToArray() ?? [])
        {
            if (!MayBeClaimedBySnapshot(entry.Partition, entry.Offset))
                StrikeAwaitingReplayWork(entry);
        }
    }

    private void StrikeAwaitingReplayWork((int Partition, long Offset) entry)
    {
        if (_replayWorkAwaitingSnapshot?.Remove(entry) != true)
            return;

        state.State.UnresolvedReplayWork?.RemoveAll(w => w.Partition == entry.Partition && w.Offset == entry.Offset);
        _durableReplayWorkIndex?.Remove(entry);
    }

    /// <summary>
    /// Asks the store, once a capture that matters to the ledger is kept, whether it keeps
    /// <see cref="LeafSnapshotBlob.UnappliedReplayRecords"/>; when it does not, keeps only
    /// the entries that are safe without it. A fault leaves the answer open and the entries in place.
    /// </summary>
    private async Task LearnWhetherStoreKeepsUnappliedReplayRecordsAsync(
        ILeafSnapshotStorageGrain store, CancellationToken cancellationToken)
    {
        try
        {
            _storeKeepsUnappliedReplayRecords =
                (await store.LoadAsync(cancellationToken))?.StoreKeepsUnappliedReplayRecords == true;
        }
        catch (Exception ex)
        {
            ResolveLogger()?.LogDebug(ex, "Leaf {GrainId}: could not read back the stored snapshot.", context.GrainId);
            return;
        }

        if (_storeKeepsUnappliedReplayRecords == true || !HasReplayWorkAwaitingSnapshot)
            return;

        foreach (var entry in state.State.UnresolvedReplayWork?.ToArray() ?? [])
        {
            if (!IsHarmlessToApplyAgain(entry.Mutation))
                StrikeAwaitingReplayWork((entry.Partition, entry.Offset));
        }
    }

    /// <summary>
    /// Reconciles the ledger with a snapshot this activation has just loaded into its empty
    /// cache: an entry the snapshot claims past and does not name is already in its rows, so it
    /// is dropped rather than applied again over rows that may be newer.
    /// </summary>
    private void AdoptUnappliedReplayRecords(LeafSnapshotBlob blob)
    {
        _storeKeepsUnappliedReplayRecords = blob.StoreKeepsUnappliedReplayRecords;
        if (blob.UnappliedReplayRecords is not { } missing || state.State.UnresolvedReplayWork is not { Count: > 0 } work)
            return;

        var coverage = blob.SnapshotOffsetsByPartition is { Length: > 0 } offsets ? offsets : [blob.ScalarOffsetOrSentinel()];
        work.RemoveAll(entry => entry.Partition >= 0 && entry.Partition < coverage.Length
            && entry.Offset <= coverage[entry.Partition]
            && !missing.Contains(new UnappliedReplayRecord(entry.Partition, entry.Offset)));
        _durableReplayWorkIndex = null;
    }
}
