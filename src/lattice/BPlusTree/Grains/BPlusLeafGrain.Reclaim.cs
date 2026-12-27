using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Leaf-side support for empty-leaf chain reclaim: the inverse direction of a
/// split.
/// <para>
/// A split allocates a leaf when a key range grows. Nothing gave the range's
/// leaf count a way back down when the range later shrank, so a chain kept
/// every leaf it had ever reached and a range scan went on paying for the
/// high-water mark rather than for the rows that are actually live. These two
/// seams are what let the shard root fold an emptied leaf out of the chain:
/// one read that answers "may this leaf go?", and one write that hands its
/// abandoned key range to the predecessor that will own it afterwards.
/// </para>
/// <para>
/// Neither seam moves data, because the only leaf either is ever applied to is
/// one that holds no live rows. That is the property that makes reclaim safe
/// to run online: there is no migration window in which a row exists in two
/// places or neither.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Non-zero once this leaf has been retired from the tree. From that
    /// point a mutation is refused rather than applied, because the leaf is
    /// already out of the routing table and the range it used to own now
    /// belongs to its predecessor, so a write still arriving here is
    /// misdirected and must be re-routed rather than silently applied to a
    /// leaf that is about to be cleared.
    /// </summary>
    private int _reclaimRetired;

    /// <summary>
    /// Mutations admitted through <see cref="EnterMutationScope"/> that have
    /// not yet completed. A retire decision refuses to latch while this is
    /// non-zero: such a mutation was admitted while the leaf was still routed,
    /// so it is a legitimate write whose rows may not have reached the
    /// projection yet, and the emptiness check below would not see them.
    /// </summary>
    private int _mutationsInFlight;

    /// <summary>
    /// Admits a mutation, or refuses it when this leaf has already been
    /// retired from the tree.
    /// <para>
    /// This is the interlock that makes empty-leaf reclaim safe against a
    /// concurrent write. Reclaim decides on the evidence of a probe and then
    /// acts across several further grain calls; the leaf mutation surface is
    /// <c>[AlwaysInterleave]</c> and the commit path takes no gate, so without
    /// an interlock a write can be routed, WAL-appended, applied and
    /// acknowledged inside that window and then erased by the clear. That is a
    /// silent loss of an acknowledged write, and an unrecoverable one: after
    /// the fold the key routes to the predecessor, whose projection checkpoint
    /// is already past the offset the lost write occupies, so no replay ever
    /// re-materialises it.
    /// </para>
    /// <para>
    /// The counter is what closes the window, and the order of the two
    /// statements below is the whole argument. A mutation publishes itself
    /// first and reads the latch second; a retire writes the latch first and
    /// reads the counter second. Whichever of the two runs first, the other
    /// sees it - so a mutation is either refused by the latch or observed by
    /// the count, and cannot be both admitted and unseen.
    /// </para>
    /// </summary>
    private MutationScope EnterMutationScope()
    {
        _mutationsInFlight++;

        if (_reclaimRetired != 0 || state.State.ReclaimRetired)
        {
            _reclaimRetired = 1;
            _mutationsInFlight--;
            throw new LeafRetiredException(context.GrainId.ToString());
        }

        _mutationsInCurrentEpoch++;
        return new MutationScope(this, _mutationEpoch, BeginWrite());
    }

    /// <summary>
    /// Writes in flight in two groups, by the time they began (issue #7051), each with the leaf's
    /// clock before the first of them. Two are enough: the recent group becomes the older one once
    /// that is empty, so the clock follows a leaf that is never idle.
    /// </summary>
    private int _olderWrites, _recentWrites;

    private HybridLogicalClock _clockBeforeOlderWrites, _clockBeforeRecentWrites;

    private long _writeGroup;

    /// <summary>
    /// Begins a write that is no mutation in the sense of <see cref="EnterMutationScope"/>: a saga
    /// terminal, which nothing may refuse or wait for. Every mutation begins one itself.
    /// </summary>
    private WriteInFlight BeginWrite()
    {
        if (_recentWrites++ == 0)
        {
            _clockBeforeRecentWrites = state.State.Clock;
        }

        return new WriteInFlight(this, _writeGroup);
    }

    /// <summary>A write from before it has its stamp until its row is in the cache.</summary>
    private readonly struct WriteInFlight(BPlusLeafGrain grain, long group) : IDisposable
    {
        public void Dispose()
        {
            if (group == grain._writeGroup)
            {
                grain._recentWrites--;
            }
            else
            {
                grain._olderWrites--;
            }
        }
    }

    /// <summary>
    /// <paramref name="clock"/>, or an earlier clock that is below the stamp of every write still
    /// in flight. Such a write has its stamp, and may have its record in the log, before its row
    /// is in the cache (issue #7051).
    /// </summary>
    private HybridLogicalClock ClockBelowWritesInFlight(HybridLogicalClock clock)
    {
        if (_olderWrites == 0 && _recentWrites > 0)
        {
            (_olderWrites, _recentWrites) = (_recentWrites, 0);
            _clockBeforeOlderWrites = _clockBeforeRecentWrites;
            _writeGroup++;
        }

        return _olderWrites > 0 && _clockBeforeOlderWrites < clock ? _clockBeforeOlderWrites : clock;
    }

    /// <summary>
    /// Decrements the leaf's in-flight mutation count on
    /// <see cref="IDisposable.Dispose"/>, so the count falls on every exit
    /// path of the mutation body including an exceptional one.
    /// </summary>
    private readonly struct MutationScope(BPlusLeafGrain grain, long epoch, WriteInFlight write) : IDisposable
    {
        public void Dispose()
        {
            grain._mutationsInFlight--;
            grain.EndMutationInEpoch(epoch);
            write.Dispose();
        }
    }

    /// <summary>
    /// The mutation admission epoch (issue #5706). A drain raises it, so a mutation
    /// admitted afterwards counts in <see cref="_mutationsInCurrentEpoch"/> and one
    /// admitted before in <see cref="_mutationsInEarlierEpochs"/>.
    /// </summary>
    private long _mutationEpoch;

    /// <summary>Mutations in flight that were admitted in the current epoch.</summary>
    private int _mutationsInCurrentEpoch;

    /// <summary>Mutations in flight that were admitted before the latest drain began.</summary>
    private int _mutationsInEarlierEpochs;

    /// <summary>Completed whenever <see cref="_mutationsInEarlierEpochs"/> falls.</summary>
    private TaskCompletionSource? _earlierMutationsFell;

    private void EndMutationInEpoch(long epoch)
    {
        if (epoch == _mutationEpoch)
        {
            _mutationsInCurrentEpoch--;
            return;
        }

        _mutationsInEarlierEpochs--;
        if (_earlierMutationsFell is { } fell)
        {
            _earlierMutationsFell = null;
            fell.TrySetResult();
        }
    }

    /// <summary>
    /// How long a drain of in-flight mutations waits before giving up. A mutation
    /// is a grain call bounded by the caller's response timeout, so a drain that
    /// outlasts this is waiting on something that will not finish soon, or on the
    /// mutation that called it.
    /// </summary>
    internal static readonly TimeSpan MutationDrainDeadline = TimeSpan.FromSeconds(10);

    /// <summary>This activation's drain deadline; <see cref="MutationDrainDeadline"/> unless a test shortens it.</summary>
    private TimeSpan _mutationDrainDeadline = MutationDrainDeadline;

    /// <summary>Test seam: shortens this activation's drain deadline.</summary>
    internal void SetMutationDrainDeadlineForTest(TimeSpan deadline) => _mutationDrainDeadline = deadline;

    /// <summary>
    /// Waits until at most <paramref name="allowance"/> of the mutations admitted
    /// before this call are still in flight (issue #5706). A mutation admitted
    /// afterwards is not waited for. Returns <see langword="false"/> when
    /// <see cref="MutationDrainDeadline"/> passes first.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why a narrowing waits for this.</b> A commit checks its key against the
    /// declared span before it awaits the WAL append, and stores the row after it.
    /// In between, the record is durable at an allocated offset that the leaf has
    /// not applied. A split and a bulk append give the leaves that take over a
    /// range a read position captured from the WAL's head, and then narrow this
    /// leaf. If this activation died with such a commit unapplied, after the
    /// narrow, its own replay would skip the record as out of span and the new
    /// leaf's replay would start above it: no leaf on the origin would apply a
    /// record replicas and views apply. Every record allocated before the head was
    /// captured belongs to a mutation admitted before it, so draining the
    /// mutations admitted before the narrow, after the head was captured, closes
    /// the window. A mutation admitted afterwards allocates at or above the head,
    /// which the new leaf replays.
    /// </para>
    /// <para>
    /// <paramref name="allowance"/> is the number of the caller's own mutation
    /// scopes: a split runs inside the mutation that triggered it, whose rows are
    /// already applied. Concurrent drains are safe: each counts every mutation
    /// admitted before the latest flip, which only waits for more.
    /// </para>
    /// <para>
    /// <b>What is drained.</b> Every path that appends a record for a data key and
    /// applies it afterwards runs in a mutation scope: the set, delete, batch,
    /// conditional, merge and CRDT entry points (saga prepares included, which
    /// commit through them), and the replayed-terminal prepare
    /// (<c>ApplyPreparedReplayCommitAsync</c>). Two appends are deliberately
    /// unscoped. The saga terminal backstop (<c>ApplyTxTerminalAsync</c>) appends
    /// terminal records, which replay applies whatever the span, so no narrow can
    /// make a leaf skip one, and passes a value on when a narrow took its key meanwhile. The tombstone reap (<c>CompactTombstonesCoreAsync</c>)
    /// appends reap records, whose loss only defers a reap.
    /// </para>
    /// </remarks>
    private ValueTask<bool> DrainMutationsAdmittedBeforeAsync(int allowance)
    {
        _mutationsInEarlierEpochs += _mutationsInCurrentEpoch;
        _mutationsInCurrentEpoch = 0;
        _mutationEpoch++;

        // The common case: nothing admitted earlier is still in flight, so the
        // drain completes synchronously and allocates nothing.
        return _mutationsInEarlierEpochs <= allowance
            ? new ValueTask<bool>(true)
            : new ValueTask<bool>(WaitForEarlierMutationsAsync(allowance));
    }

    private async Task<bool> WaitForEarlierMutationsAsync(int allowance)
    {
        // One timer for the whole wait, released on every exit (review N1 of #5702):
        // a drain that completes early leaves no deadline timer behind.
        using var deadline = new CancellationTokenSource(_mutationDrainDeadline);
        while (_mutationsInEarlierEpochs > allowance)
        {
            _earlierMutationsFell ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            try
            {
                await _earlierMutationsFell.Task.WaitAsync(deadline.Token);
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested)
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public async Task<LeafReclaimProbe> GetReclaimProbeAsync()
    {
        await AwaitReplayBarrierAsync();

        // Reuse CountAsync rather than reading Cache.Count directly: it is the
        // method that already knows about expiry, tombstones, the in-progress
        // split boundary and prepared-but-uncommitted rows. A leaf that looks
        // empty by raw cache count but holds an unexpired tombstone or a
        // pending prepare is not empty for reclaim purposes, and duplicating
        // that judgement here is how the two would drift apart.
        var liveRows = await CountAsync(null, null);

        return new LeafReclaimProbe
        {
            LiveRowCount = liveRows,
            PrevSibling = state.State.PrevSibling,
            NextSibling = state.State.NextSibling,
            LowKeyInclusive = state.State.LowKeyInclusive,
            HighKeyExclusive = state.State.HighKeyExclusive,
            HasBlockingState = HasReclaimBlockingState(),

            // Gated on HasInterruptedSplit, never the raw field: SplitSiblingId
            // survives the division that set it, so publishing it ungated would
            // make every leaf that has ever split refuse to fold its successor
            // forever. See LeafReclaimProbe.SplitTargetSiblingId.
            SplitTargetSiblingId = HasInterruptedSplit ? state.State.SplitSiblingId : null,
            PendingReclaimSuccessorId = state.State.PendingReclaimSuccessorId,
            PendingReclaimNextId = state.State.PendingReclaimNextId,
            SealedSlotCount = state.State.MovedAwaySlots?.Length ?? 0,
        };
    }

    /// <inheritdoc />
    public async Task<bool> TryBeginRetirementAsync()
    {
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();
        if (_warmRescueInFlight)
            return false;

        // Latch FIRST, before any await THAT COULD CARRY AN OBSERVATION ACROSS
        // IT. The replay-gate await above is deliberately outside that rule and
        // does not weaken it: nothing has been observed at that point, so there
        // is no judgement for a concurrent mutation to invalidate. Its effect is
        // only to delay the whole decision until the projection is real, which
        // is required - a retirement decision taken against an un-replayed
        // projection would see an empty leaf and retire a populated one.
        //
        // Everything that makes this decision
        // sound depends on the leaf being frozen while it is taken, and the
        // latch is the only thing that freezes it.
        //
        // Probing before latching does not work, and the reason is worth
        // stating because it reads as though it would. CountAsync is awaited,
        // so a mutation can be admitted, apply its rows and complete entirely
        // within that await - after the count observed zero and before the
        // latch is set. It is then invisible to both checks: the count ran too
        // early to see its rows, and the in-flight counter runs too late to
        // see the mutation, which has already decremented it. The window is
        // narrow but it is exactly the acknowledged-then-erased loss this gate
        // exists to prevent, so the order has to close it by construction
        // rather than shorten it.
        state.State.ReclaimRetired = true;
        _reclaimRetired = 1;
        if (_mutationsInFlight != 0)
        {
            state.State.ReclaimRetired = false;
            _reclaimRetired = 0;
            return false;
        }

        await PersistAsync();

        var retire = false;
        try
        {
            // From here no mutation is in flight and none can be admitted, so
            // the leaf's contents cannot change and the judgement below is
            // taken against state that is frozen for the rest of the fold.
            // This re-runs what the probe ran, but against the state as it is
            // NOW rather than as it was several grain calls ago.
            if (HasReclaimBlockingState()) return false;
            if (await CountAsync(null, null) != 0) return false;

            retire = true;
            return true;
        }
        finally
        {
            // Unlatch on every path that did not commit to retiring,
            // including an exceptional one. A latched leaf that is still
            // routed refuses writes that will re-route straight back to it, so
            // failing to unlatch trades a data-loss risk for a livelock.
            if (!retire) await SetRetirementLatchAsync(false);
        }
    }

    /// <inheritdoc />
    public async Task AbandonRetirementAsync()
    {
        using var routingMutation = EnterLeafRoutingMutation();
        await SetRetirementLatchAsync(false);
    }

    /// <inheritdoc />
    public async Task<bool> TryBeginOrphanRetirementAsync()
    {
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();
        if (_warmRescueInFlight)
            return false;

        // Latch FIRST, for exactly the reason TryBeginRetirementAsync latches
        // first, and the reasoning there is the reasoning here - read it. The
        // only difference between the two methods is WHICH judgement the latch
        // freezes, so the freeze itself has to happen identically.
        state.State.ReclaimRetired = true;
        _reclaimRetired = 1;
        if (_mutationsInFlight != 0)
        {
            state.State.ReclaimRetired = false;
            _reclaimRetired = 0;
            return false;
        }

        await PersistAsync();

        var retire = false;
        try
        {
            // Split, seal and prepared-transaction state can all resurrect
            // rows this leaf does not currently hold, and the caller's
            // key-duplication proof is taken against the rows it holds NOW.
            // A leaf that can acquire more rows later invalidates that proof
            // after the fact, so it is refused on the same evidence an
            // empty-leaf fold refuses it.
            if (HasReclaimBlockingState()) return false;

            // NOTE THE ABSENCE, because it is the whole point of this method
            // existing separately: there is NO emptiness check here.
            //
            // TryBeginRetirementAsync requires CountAsync == 0 and derives its
            // entire safety from it - what is measured empty is what is
            // destroyed. An orphan is characteristically NOT empty: rows
            // materialise at activation by replaying the WAL through
            // ShouldApplyDuringReplay, whose predicate keys on
            // (ShardIndex, LowKeyInclusive, HighKeyExclusive) and never on leaf
            // identity, so an orphan sharing bounds with a live leaf
            // materialises a full shadow copy of its range. Gating on
            // emptiness therefore refuses precisely the leaves that need
            // retiring, which is why the empty-leaf pass has never been able
            // to dispose of one (issue 3269).
            //
            // The safety argument is replaced, not dropped, and it is the
            // CALLER'S to make, because it needs the tree and this leaf can
            // only see itself. ShardRootGrain.OrphanRepair must have proven,
            // before it calls this, that (a) no descent reaches this leaf and
            // (b) every key this leaf holds is readable from the
            // descent-reachable leaf that owns it. Under (a) no write can
            // arrive, so the row set is frozen without needing the latch to
            // freeze it; under (b) clearing this leaf destroys no uniquely
            // held row. Calling this method without both proofs is a data-loss
            // bug, so it is internal to the tree and has exactly one caller.
            retire = true;
            return true;
        }
        finally
        {
            // Unlatch on every path that did not commit, including an
            // exceptional one, for the same reason as the empty-leaf latch.
            if (!retire) await SetRetirementLatchAsync(false);
        }
    }

    /// <summary>
    /// Drops a split boundary that a widen has just absorbed, so the leaf
    /// stops advertising that keys it now owns belong to somebody else.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>SplitKey</c> means "keys at or above this value moved to my
    /// successor", and every <c>LeafCacheGrain</c> acts on it by pruning
    /// exactly those keys from its mirror on every refresh - including an
    /// empty one, because the prune runs before the is-empty early return.
    /// That is sound while the successor owns them, and it is why the prune
    /// was written unconditional: a split leaf never regains keys above its
    /// split point, so re-applying the boundary costs nothing.
    /// </para>
    /// <para>
    /// Leaf reclaim is the feature that makes that premise false. Folding an
    /// empty successor away widens this leaf back over the boundary, so it
    /// owns those keys again and replay legitimately materialises them -
    /// while the boundary it still publishes says they belong elsewhere.
    /// Every cache then prunes rows this leaf holds, which reads as a null
    /// through the cache while a direct read returns the row, and no refresh
    /// of any kind heals it because each one re-applies the same prune.
    /// </para>
    /// <para>
    /// Only once the split has finished. <c>SplitState</c> is the guard on
    /// the two forwarding sites - the recovery branch in <c>SetCoreAsync</c>
    /// and the matching one on the merge path - and both dereference
    /// <c>SplitKey</c> with a null-forgiving operator, encoding
    /// "SplitInProgress implies SplitKey is not null". Nulling the key under
    /// an in-flight split would break that invariant, and since
    /// <c>CompareOrdinal(key, null) &gt;= 0</c> holds for every non-null key,
    /// every write would then be forwarded to the sibling instead of only the
    /// keys above the boundary. Gating on the split being finished preserves
    /// the invariant exactly, and is the honest reading besides: while a
    /// split really is in flight there is no stale boundary to clear, because
    /// the keys above it really do belong elsewhere.
    /// </para>
    /// <para>
    /// <c>SplitSiblingId</c> goes with the key it qualifies: after a fold it
    /// can name the leaf reclaim has just retired, and a reference to a
    /// retired grain left in persisted state invites a future reader to
    /// follow it. <c>SplitState</c> itself is a monotone lattice merged
    /// across replicas and is deliberately not reset - driving it backwards
    /// is not an operation the type supports.
    /// </para>
    /// <para>
    /// The caller must have already applied the widen, and must revert
    /// <c>SplitKey</c> and <c>SplitSiblingId</c> alongside the bound if the
    /// persist fails, so that no observer can ever see one without the other.
    /// </para>
    /// </remarks>
    /// <param name="newHighKeyExclusive">
    /// The bound the leaf is widening to; <see langword="null"/> is unbounded
    /// and therefore always past the boundary.
    /// </param>
    /// <returns>Whether a boundary was cleared.</returns>
    private bool TryClearAbsorbedSplitBoundary(string? newHighKeyExclusive)
    {
        if (state.State.SplitKey is not { } splitKey) return false;

        // Issue #3265: HasInterruptedSplit, not the dead equality test. This
        // arm clears SplitKey and SplitSiblingId, which are precisely the
        // fields a resumed division needs, so answering "no split in flight"
        // on a leaf that has one destroys the evidence recovery runs on.
        if (HasInterruptedSplit) return false;

        // A widen that stops at or below the boundary has not absorbed it,
        // and the successor still owns the keys above it.
        if (newHighKeyExclusive is not null
            && string.CompareOrdinal(newHighKeyExclusive, splitKey) <= 0)
        {
            return false;
        }

        state.State.SplitKey = null;
        state.State.SplitSiblingId = null;
        return true;
    }

    /// <summary>
    /// Whether this leaf carries state that forbids reclaim however empty it
    /// looks. Each condition is a case where removing the leaf from the chain
    /// would lose information that is not held anywhere else.
    /// </summary>
    private bool HasReclaimBlockingState()
    {
        // A split that has persisted its intent but not completed owns rows
        // that are mid-flight between this leaf and a sibling that may not
        // exist yet. The row count above can legitimately read zero in that
        // window, so it is exactly the case the count cannot detect.
        // Issue #3265: HasInterruptedSplit, not the dead equality test, or the
        // window this comment describes stops being detected on exactly the
        // leaves that divide most often.
        // Issue #7100: nor may the leaf go while it owes the link of its new
        // leaf. Nothing else records that debt, and without the link no descent
        // ever reaches the rows that moved there.
        if (NeedsSplitRecovery)
            return true;

        // The moved-away seal is deliberately sticky: it is what stops a
        // donor resurfacing an orphan snapshot for a slot that has migrated
        // to another shard. Deleting the leaf would delete the seal, and the
        // seal outliving the rows is the entire point of it.
        //
        // This guards the leaf being REMOVED. The mirror-image hazard on the
        // leaf being WIDENED is guarded separately by
        // HasWidenBlockingState, which is where the asymmetry issue #2143
        // reported is closed; read that first if you are here about seals.
        if (HasWidenBlockingState())
            return true;

        // A prepared saga bucket commits onto this leaf later. Unlinking now
        // would land those rows on a leaf no scan can reach.
        if (_pendingTx is { Count: > 0 }) return true;
        if (_pendingTxDeltas is { Count: > 0 }) return true;

        // A destination-side shadow marker means a cross-shard saga is
        // relying on this leaf's read gate; the gate has to outlive the
        // reclaim decision.
        if (_shadowedSagas is { Count: > 0 }) return true;

        return false;
    }

    /// <summary>
    /// Whether this leaf carries state that forbids WIDENING it over a range
    /// it does not currently declare, however legitimately that range has
    /// been vacated.
    /// <para>
    /// This is the mirror image of <see cref="HasReclaimBlockingState"/> and
    /// the two must not be conflated. That one asks "may this leaf be
    /// removed" and is asked of a fold's victim. This one asks "may this leaf
    /// take over somebody else's range" and is asked of a fold's predecessor.
    /// Issue #2143 is the report that only the first question was ever being
    /// asked, so a sealed predecessor could be widened into the legitimate
    /// owner of keys it would then refuse to serve.
    /// </para>
    /// <para>
    /// There is a third question neither of these can answer, because both
    /// concern leaves that already exist: may a NEW leaf be minted over part of a
    /// sealed leaf's range without the seal? That is a division, and it is
    /// answered at the birth seam by <see cref="MovedAwaySealInheritance"/>
    /// instead of by a predicate here (issue 3121).
    /// </para>
    /// <para>
    /// The moved-away seal is the answer to the second question and it is the
    /// only one, because it is the only leaf state that makes a leaf refuse a
    /// key it legitimately owns. Every other arm of
    /// <see cref="HasReclaimBlockingState"/> - a prepared saga bucket, a
    /// shadowed saga, an in-flight split - forbids destroying the leaf while
    /// being perfectly compatible with growing it, so reusing that predicate
    /// here would decline healthy folds on any busy tree.
    /// </para>
    /// <para>
    /// The seal is tested whole rather than intersected with the range being
    /// absorbed, and that is precision rather than conservatism.
    /// <c>IsKeyMovedAway</c> hashes a key into a virtual slot
    /// (<c>ShardMap.GetVirtualSlot</c>) and tests membership, so the seal is
    /// keyed by HASH, not by range: a sealed slot is a residue class
    /// scattered across the whole keyspace, not a contiguous span. There is
    /// therefore no "slots inside the absorbed range" to compute - any
    /// non-empty seal intersects any non-trivial range absorbed - and a
    /// narrower test would be more code and wrong.
    /// </para>
    /// <para>
    /// READ THIS BEFORE CHANGING THE FIELD THIS TESTS. The declination is
    /// TEMPORARY because <c>MovedAwaySlots</c> is cleared:
    /// <c>UnmarkSlotsMovedAwayAsync</c> nulls it when consolidation drains the
    /// slots back, so a previously-sealed predecessor folds again with no
    /// operator action. <c>MovedAwayVirtualShardCount</c> is NOT cleared - it
    /// is deliberately retained forever as the wire signal that distinguishes
    /// "never sealed" from "seal just lifted" for a
    /// <see cref="LeafCacheGrain"/>. Re-keying this predicate onto that stamp
    /// reads more naturally and would be permanent: every leaf that had ever
    /// sealed anything would refuse to absorb a successor for the rest of its
    /// life, on precisely the post-shard-split trees where this path is
    /// reachable at all, silently but for a debug log. Test the slots.
    /// </para>
    /// <para>
    /// Latent today, and guarded anyway. <c>MovedAwaySlots</c> is written only
    /// by <c>MarkSlotsMovedAwayAsync</c>, reached only through a shard split
    /// or consolidation, and reclaim does not currently fold a sealed
    /// predecessor in that configuration. That is safety by reachability,
    /// which stops holding silently the moment reclaim and shard-count changes
    /// are made to co-exist - and the end state it would produce is invisible
    /// to every structural invariant the tree has, because the chain still
    /// tiles, routing still lands correctly, and only the read returns null.
    /// </para>
    /// </summary>
    private bool HasWidenBlockingState()
        => state.State.MovedAwaySlots is { Length: > 0 } || _rowsPastTheEnd is not null;

    /// <summary>
    /// Compare-and-swap on this leaf's successor pointer: unlinks
    /// <paramref name="expectedNext"/> and widens onto the range it gives up,
    /// in one persist, and only if this leaf still points at it.
    /// </summary>
    /// <remarks>
    /// <para>
    /// DO NOT REPLACE THE COMPARISON BELOW WITH AN UNCONDITIONAL WRITE. It is
    /// not a redundant equality check, and the reason is not local to this
    /// method, which is exactly why it is written out here rather than left on
    /// the interface for a reader to go and find.
    /// </para>
    /// <para>
    /// Empty-leaf reclaim is a multi-grain sequence (shard root, parent
    /// internal node, predecessor leaf, successor leaf) while
    /// <c>_splitGate</c> is per-grain, so reclaim and split are NOT serialised
    /// with respect to each other. A split of THIS leaf can therefore land in
    /// between the shard root reading our sibling pointer and writing it. That
    /// split inserts a new leaf S between us and the leaf L the reclaim means
    /// to fold away, and moves live rows into S. Writing the pointer the
    /// reclaim planned would then set our successor past S entirely: S is
    /// unlinked from the chain while still holding rows that were live
    /// throughout, so they are invisible to every scan and lost on the next
    /// projection rebuild. That is silent data loss caused by the reclaim path
    /// in the growth direction - the direction that was already correct.
    /// </para>
    /// <para>
    /// There are TWO declinations here, not one, and they cover opposite
    /// orderings of the same race. The comparison covers a split that landed
    /// after the reclaim built its plan. The <c>NeedsSplitRecovery</c> check
    /// covers a reclaim that built its plan after the split intent landed -
    /// in which case the plan names the split's own new sibling, the
    /// comparison agrees, and only this leaf's split state shows that the
    /// successor is about to receive rows. See issue #2160.
    /// </para>
    /// <para>
    /// Declining is safe where corrupting is not: reclaim is background work,
    /// and the next pass sees a settled topology. Covered by
    /// <c>LeafReclaimSplitRaceIntegrationTests</c>, which drives the
    /// interleaving with a real split and asserts the moved rows survive.
    /// </para>
    /// <para>
    /// The unlink and the widen share one persist for a second, independent
    /// reason: performed as two writes there is a window in which this leaf has
    /// taken over routing for the vacated range while still declaring the
    /// narrower span the WAL materialiser filters by, so a write landing in
    /// that window survives in cache and vanishes on the next rebuild.
    /// </para>
    /// </remarks>
    public async Task<LeafUnlinkOutcome> TryUnlinkSuccessorAsync(
        GrainId expectedNext,
        GrainId? newNext,
        string? absorbHighKeyExclusive)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        await AwaitReplayBarrierAsync();

        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            if (state.State.PendingReclaimSuccessorId is not null)
                return LeafUnlinkOutcome.DeclinedReclaimPending;

            // The compare half of the compare-and-swap, and the whole reason
            // this method exists rather than a bare sibling setter. Reclaim is
            // a multi-grain sequence and the split gate is per-grain, so a
            // split of THIS leaf can land between the caller reading our
            // sibling pointer and writing it. That split inserts a new leaf
            // between us and the successor the caller means to remove, and a
            // blind write would point us past it - orphaning a leaf holding
            // the rows the split had just moved into it. Declining is the only
            // safe answer; reclaim is background work and the next pass sees
            // the settled topology.
            if (state.State.NextSibling != expectedNext) return LeafUnlinkOutcome.DeclinedPredecessorMoved;

            // The SAME hazard arriving in the OPPOSITE order, which the
            // comparison above cannot see. See issue #2160.
            //
            // The check above catches a split that landed AFTER the reclaim
            // built its plan: the plan names the pre-split successor, our
            // pointer names the new sibling, they differ, we decline. But
            // SplitAsync persists the intent first; CompleteSplitAsync publishes
            // NextSibling once the sibling S has a durable birth row (#4775),
            // before any rows move. The reclaim walk follows NextSibling, so a
            // pass starting after that publication builds its plan naming S
            // itself - and then expectedNext == S ==
            // our NextSibling, the comparison agrees, and the fold proceeds.
            //
            // S passes the reclaim probe for a reason that is not a bug in the
            // probe: CompleteSplitAsync seeds S's key range BEFORE awaiting
            // MergeEntriesAsync, so in that window S is a fresh grain with a
            // declared range, zero rows, SplitState.Unsplit and no
            // MovedAwaySlots. HasReclaimBlockingState() on S is legitimately
            // false. The evidence that S must not be touched is not on S at
            // all - it is here, on the leaf that is splitting into it.
            //
            // Unlinking S then lets CompleteSplitAsync merge the split's rows
            // into a leaf that is retired and out of the chain. The retirement
            // latch is durable, so if S deactivates in between, the merge
            // still refuses rather than landing rows on an unreachable leaf.
            // The guard remains necessary: that refusal would strand the
            // split after its durable intent has published S.
            //
            // Declining costs nothing that matters: reclaim is background work
            // and the next pass sees a settled topology, exactly as for the
            // comparison above. The shard root releases the retirement latch it
            // took on S on this path (ShardRootGrain.LeafReclaim.cs, the
            // !unlinked arm calls AbandonRetirementAsync), so a declination
            // does not leave S refusing writes.
            // Issue #3265: HasInterruptedSplit, not the dead equality test.
            // This declination's whole argument is that the evidence lives on
            // the splitting leaf rather than on S, so reading that evidence
            // through a predicate that is false on any leaf which has split
            // before would unlink S on precisely the donors most likely to be
            // mid-division.
            //
            // Issue #7100: any division, and until its new leaf is linked. Before the
            // chain names S, the successor is the division's old next leaf, and the
            // division still has to set that leaf's back link. Afterwards the shard root
            // still has to link S, even when S has become empty. Either call fails for
            // good on a leaf that was cleared in between.
            if (NeedsSplitRecovery)
            {
                return LeafUnlinkOutcome.DeclinedSplitInFlight;
            }

            // THIRD declination, and the only one that is about US rather
            // than about the successor. See issue #2143.
            //
            // The two checks above ask whether the successor is safe to
            // remove. This one asks whether THIS leaf is safe to widen, which
            // nothing asked before: HasReclaimBlockingState refuses to fold a
            // VICTIM carrying a moved-away seal, but the fold's whole purpose
            // is to make the PREDECESSOR the legitimate owner of the range the
            // victim gives up, and no equivalent question was put to it.
            //
            // Widening a sealed leaf produces a leaf that owns keys it will
            // refuse to serve. GetAsync opens with `if (IsKeyMovedAway(key))
            // return null`, and that gate is keyed by the key's HASH, so it
            // does not care that the key sits in a range this leaf has only
            // just absorbed. The result is invisible to every structural
            // invariant the tree has - the leaf chain tiles perfectly, there
            // are no routing orphans, a descent lands on a leaf correctly
            // declaring the key's span, a cache probe reports the row present
            // - and the read still returns null.
            //
            // Declining is safe for the same reason the two checks above are:
            // reclaim is background work, the caller unlatches the victim on
            // this path (ShardRootGrain.TryReclaimLeafAsync calls
            // AbandonRetirementAsync when this returns false), and nothing has
            // been mutated yet, so the tree is left exactly as it was found.
            // And the declination is temporary - consolidation lifts the seal
            // through UnmarkSlotsMovedAwayAsync, after which this leaf folds
            // again. See HasWidenBlockingState.
            //
            // ONLY WHEN THIS CALL ACTUALLY WIDENS. The hazard is the widen, not
            // the unlink: an orphaned-leaf unsplice passes this leaf's own high
            // bound as the absorb, which provably changes no bound, so a sealed
            // predecessor stays the owner of exactly the range it already
            // declared. Declining that unsplice refused every orphan behind any
            // leaf a reshard had ever sealed, while the dry-run audit, which never
            // reaches this method, reported the same leaf repairable (#5550).
            var prevHigh = state.State.HighKeyExclusive;
            var widens = prevHigh is not null
                && (absorbHighKeyExclusive is null
                    || string.CompareOrdinal(absorbHighKeyExclusive, prevHigh) > 0);

            // Issue #7087: with the successor's range, reads by key come here for its keys too, and would find old rows of them.
            if (widens)
            {
                if (!await EndWhereTheNextLeafBeginsAsync(holdsGate: true)) return LeafUnlinkOutcome.DeclinedReclaimPending;
                prevHigh = state.State.HighKeyExclusive;
            }

            if (widens && HasWidenBlockingState()) return LeafUnlinkOutcome.DeclinedWidenSealed;

            // Issue #7040: a row above the old bound would be readable under the new one. The
            // successor owned its key and holds no live row, so whatever is left here is old.
            if (widens && !await DropRowsAboveRangeAsync()) return LeafUnlinkOutcome.DeclinedReclaimPending;

            var prevNext = state.State.NextSibling;
            var prevNextBegan = state.State.NextLeafBegan;
            var prevSplitKey = state.State.SplitKey;
            var prevSplitSiblingId = state.State.SplitSiblingId;
            var prevPendingSuccessorId = state.State.PendingReclaimSuccessorId;
            var prevPendingNextId = state.State.PendingReclaimNextId;

            state.State.NextSibling = newNext;
            state.State.PendingReclaimSuccessorId = expectedNext;
            state.State.PendingReclaimNextId = newNext;

            // Widen in the SAME persist as the unlink. Split into two writes,
            // there is a window in which this leaf has taken over routing for
            // the successor's range while still declaring the narrower span
            // that the WAL materialiser filters by, so a write landing in that
            // window survives in cache and vanishes on the next projection
            // rebuild. One write, no window.
            if (widens)
            {
                SetHighKeyExclusive(absorbHighKeyExclusive);
                state.State.NextLeafBegan = null;

                // And drop a split boundary this widen has just absorbed, in
                // that same write, for the same reason the widen is in it.
                // See TryClearAbsorbedSplitBoundary.
                TryClearAbsorbedSplitBoundary(absorbHighKeyExclusive);
            }

            try
            {
                await PersistAsync();
            }
            catch
            {
                // Class B revert: an activation that believes it has absorbed a
                // range storage says it has not would route and replay-filter
                // against a topology no peer shares. The absorbed split
                // boundary is part of the same decision and reverts with it.
                state.State.NextSibling = prevNext;
                SetHighKeyExclusive(prevHigh);
                state.State.NextLeafBegan = prevNextBegan;
                state.State.SplitKey = prevSplitKey;
                state.State.SplitSiblingId = prevSplitSiblingId;
                state.State.PendingReclaimSuccessorId = prevPendingSuccessorId;
                state.State.PendingReclaimNextId = prevPendingNextId;
                throw;
            }

            return LeafUnlinkOutcome.Unlinked;
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <inheritdoc />
    public async Task AbsorbSuccessorRangeAsync(string? highKeyExclusive)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        _warmCacheTopologyChanged = true;
        await AwaitReplayBarrierAsync();

        // See SetNextSiblingAsync for the gate rationale.
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            var current = state.State.HighKeyExclusive;

            // A null high bound already means "unbounded to the right", so
            // this leaf covers whatever the successor covered and there is
            // nothing to widen.
            if (current is null) return;

            // The rows would be read again (issue #7087).
            if (_rowsPastTheEnd is not null) return;

            // Widen only, and never narrow. A null argument widens to
            // unbounded (the successor was the chain tail); otherwise the
            // successor's bound is taken only when it is genuinely further
            // right. Making the operation monotonic is what makes it
            // idempotent, so a reclaim re-driven after a crash converges
            // instead of walking the bound backwards onto a range this leaf
            // has since been given.
            if (highKeyExclusive is not null
                && string.CompareOrdinal(highKeyExclusive, current) <= 0)
            {
                return;
            }

            var prevHighKey = current;
            var prevNextBegan = state.State.NextLeafBegan;
            var prevSplitKey = state.State.SplitKey;
            var prevSplitSiblingId = state.State.SplitSiblingId;

            SetHighKeyExclusive(highKeyExclusive);
            state.State.NextLeafBegan = null;

            // A widen can absorb a split boundary here too, on the resume
            // path, and it has to be cleared in the same persist for the same
            // reason. See TryClearAbsorbedSplitBoundary.
            TryClearAbsorbedSplitBoundary(highKeyExclusive);

            try
            {
                await PersistAsync();
            }
            catch
            {
                // Class B revert: leaving the widened bound in memory while
                // storage still holds the narrow one would have this
                // activation claim ownership of a range no peer routes to it,
                // and the WAL materialiser filters by exactly this bound. The
                // absorbed split boundary is part of the same decision and
                // reverts with it, so no observer can see one without the
                // other.
                SetHighKeyExclusive(prevHighKey);
                state.State.NextLeafBegan = prevNextBegan;
                state.State.SplitKey = prevSplitKey;
                state.State.SplitSiblingId = prevSplitSiblingId;
                throw;
            }
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <inheritdoc />
    public async Task CompletePendingReclaimAsync(GrainId retiredLeafId)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();

        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            if (state.State.PendingReclaimSuccessorId != retiredLeafId)
                return;

            var previousNext = state.State.PendingReclaimSuccessorId;
            var previousAfterNext = state.State.PendingReclaimNextId;
            state.State.PendingReclaimSuccessorId = null;
            state.State.PendingReclaimNextId = null;

            try
            {
                await PersistAsync();
            }
            catch
            {
                state.State.PendingReclaimSuccessorId = previousNext;
                state.State.PendingReclaimNextId = previousAfterNext;
                throw;
            }
        }
        finally
        {
            _splitGate.Release();
        }
    }

    private async Task SetRetirementLatchAsync(bool retired)
    {
        var previous = state.State.ReclaimRetired;
        if (previous == retired)
        {
            _reclaimRetired = retired ? 1 : 0;
            return;
        }

        state.State.ReclaimRetired = retired;
        _reclaimRetired = retired ? 1 : 0;

        try
        {
            await PersistAsync();
        }
        catch
        {
            // Persistence may have committed before the exception surfaced.
            // Fail closed in this activation; a later activation uses the
            // durable value that storage actually accepted.
            state.State.ReclaimRetired = previous || retired;
            _reclaimRetired = state.State.ReclaimRetired ? 1 : 0;
            throw;
        }
    }
}
