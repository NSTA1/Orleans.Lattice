using System.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Empty-leaf chain reclaim: the direction the tree never had.
/// <para>
/// A leaf is allocated when a key range grows past one leaf's capacity, and
/// the split that allocates it is careful and well covered. Nothing ever gave
/// the leaf count a way back down. A range that grew to a thousand leaves and
/// was then emptied kept all thousand: every one of them an activation to
/// schedule, a state row to store, and a hop in every range scan that walks
/// the chain. The cost is paid in proportion to the high-water mark of the
/// range rather than to the rows that are actually live, and it never
/// subsides.
/// </para>
/// <para>
/// This pass folds an emptied leaf out of the chain. It is deliberately
/// conservative: it moves no data, it touches only leaves that hold no live
/// rows and carry no state that could resurrect any, and every step is
/// idempotent so a pass re-driven after a crash converges rather than
/// compounding. What it must never do is trade a slow scan for a corrupt
/// tree, so the ordering below is chosen so that no key is ever claimed by
/// two leaves at once - the WAL materialiser filters by each leaf's owned
/// span, and two overlapping spans would materialise the same record twice.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// Guards against two overlapping reclaim passes on one activation. A pass
    /// mutates topology, so a second concurrent pass would race the first over
    /// the same parent node. Zero means idle, one means a pass is running.
    /// </summary>
    private int _leafReclaimInProgress;

    /// <summary>
    /// Upper bound on how many leaves one reclaim pass will walk, whatever it
    /// finds. A chain that is longer than this is exactly the pathology the
    /// pass exists to shrink, so it makes progress over several passes rather
    /// than holding one activation turn for the length of a degenerate chain.
    /// It is also the cycle guard: a corrupt chain that loops back on itself
    /// terminates the walk instead of spinning.
    /// </summary>
    private const int MaxLeafReclaimWalk = 10_000;

    /// <summary>
    /// How many leaves a pass may probe for each leaf it is allowed to fold.
    /// The walk has to be allowed to run past its candidates - a chain of a
    /// thousand healthy leaves with two empties at the end is the ordinary
    /// case - but it must not be allowed to run to the end of the chain every
    /// time, because probing a leaf activates it and counts its rows, and this
    /// method is not <c>[AlwaysInterleave]</c>. Left unbounded, a pass over a
    /// long chain head-of-line blocks every single-key read and write on the
    /// shard behind thousands of sequential cross-grain calls, and forces an
    /// activation of every leaf in the shard - the exact cost the feature
    /// exists to remove, worst on the degenerate chains it targets.
    /// <para>
    /// <b>The worst-case cost of one pass, stated rather than left implicit.</b>
    /// At default settings a pass probes at most 1024 leaves (see
    /// <see cref="_leafReclaimResumeLowKey"/> for the arithmetic), and on the
    /// healthy path each probe is exactly one grain call -
    /// <c>RepairRangeGapAsync</c> and the back-pointer repair both decide
    /// locally and issue nothing. So the bound is 1024 <em>sequential</em>
    /// leaf activations inside one non-reentrant turn. Warm and co-located
    /// that is sub-second; cold against remote storage, where each activation
    /// pays a state read, it is seconds. That is affordable for background
    /// tidy-up. Point <c>SetAsync</c>, <c>SetManyAsync</c> and its predicated
    /// variant, and optimistic point reads are <c>[AlwaysInterleave]</c> and
    /// are not blocked by it. Serial single-key reads, deletes, and scan pages
    /// are blocked for the length of the pass.
    /// </para>
    /// <para>
    /// <b>Coupling warning.</b> That bound is a multiple of an operator-tunable
    /// knob. Raising <see cref="LatticeOptions.CompactionLeafBatchSize"/> to
    /// 625 or beyond saturates <see cref="MaxLeafReclaimWalk"/>, making a
    /// single pass eligible to walk 10,000 leaves sequentially while holding
    /// the turn. The knob reads as a compaction batch size and does not look
    /// like it controls a non-reentrant walk, so the coupling is recorded at
    /// both ends.
    /// </para>
    /// <para>
    /// <b>That coupling no longer reaches the caller's response timeout,
    /// because the probe count is no longer the only bound.</b> A pass also
    /// stops on <see cref="LatticeOptions.BackgroundDrainMaxDuration"/>,
    /// whichever binds first (issue 2131). The distinction is that a probe
    /// count bounds the WORK a pass does while the deadline bounds how long it
    /// HOLDS the shard, and only the second is denominated in the same quantity
    /// as the timeout it has to stay inside. A probe is not a fixed cost - warm
    /// and co-located it is sub-millisecond, cold against remote storage it is
    /// a state read - so one probe budget is a sub-second pass in one
    /// deployment and a timeout in another, and no value of it is correct for
    /// both. Raising the knob now buys a longer pass only where a pass is cheap
    /// enough to finish, and is truncated into a resumable partial pass where
    /// it is not.
    /// </para>
    /// <para>
    /// <b>Every probe counts, and the deadline is consulted before the walk is
    /// entered.</b> The probe budget covers all of a pass's
    /// <c>GetReclaimProbeAsync</c> calls - the resume or head probe that enters
    /// the walk and the re-probe of the predecessor after each fold, as well as
    /// the per-candidate probe in the loop - so the reported probe count is the
    /// true count. And entering the walk checks the deadline before each of its
    /// descents and probes, so a pass whose prologue has already consumed the
    /// deadline stands down without probing rather than starting a walk it has
    /// no time left for (issue 2682). What no check between calls can bound is
    /// a single call already in flight; the deadline limits how many are
    /// started, not how long one takes.
    /// </para>
    /// </summary>
    private const int LeafReclaimProbesPerFold = 16;

    /// <summary>
    /// Where the next reclaim pass resumes its walk, as the low bound of the
    /// last leaf the previous pass visited, or <see langword="null"/> to start
    /// at the head of the chain.
    /// <para>
    /// Bounding the walk without a resume position would make successive
    /// passes re-walk the same prefix forever, so a chain longer than one
    /// pass's budget would never have its tail reclaimed at all. The cursor is
    /// per-activation on purpose: it steers where a pass starts and never what
    /// it does, so losing it on a reactivation costs one re-walked prefix and
    /// can never affect correctness. Persisting it would buy little and add a
    /// state field that has to be migrated.
    /// </para>
    /// <para>
    /// The cursor serves both of the walk's bounds identically. A pass that
    /// stops on the probe budget and a pass that stops on
    /// <see cref="LatticeOptions.BackgroundDrainMaxDuration"/> are standing on
    /// the same thing - a leaf they have finished with and a chain that
    /// continues past it - so the stop point is derived from that leaf's probe
    /// in one place, with no branch per bound (issue 2131).
    /// </para>
    /// <para>
    /// The one case where that trade bites, stated as a threshold an operator
    /// can actually evaluate rather than as an adjective. A pass probes at
    /// most <c>maxLeaves * LeafReclaimProbesPerFold</c> leaves from the
    /// cursor; the sole production caller is <c>TombstoneCompactionGrain</c>,
    /// which passes <see cref="LatticeOptions.CompactionLeafBatchSize"/>, so
    /// the reach is <b>1024 leaves at default settings</b> (64 x 16).
    /// <see cref="MaxLeafReclaimWalk"/> is a cycle guard and an upper clamp,
    /// not the operative number - it only binds once a caller passes 625 or
    /// more, which no default path does. Do not read 10,000 as the reach, and
    /// note the reach is now a ceiling rather than a promise: the deadline can
    /// stop a pass short of it, which is a shorter prefix per pass but never a
    /// re-walked one, because the cursor advances either way.
    /// </para>
    /// <para>
    /// The stall condition is therefore <b>distributional, not a matter of
    /// size</b>, and the distinction is the whole point: it takes more than
    /// 1024 <em>consecutive non-reclaimable</em> leaves at the head of the
    /// chain, sustained across activations, because a shard that recycles its
    /// activation between passes always restarts at the head. A large tree
    /// does not qualify; a large tree with a long contiguous run of live
    /// leaves at its head and its empties only beyond leaf 1024 does.
    /// </para>
    /// <para>
    /// Which means this bound does not undercut the feature on the trees it
    /// exists to treat. Candidates are empty leaves, and a bloated chain is by
    /// definition dense in them, so the walk meets one almost at once, folds
    /// up to <c>maxLeaves</c>, and each folded leaf leaves the chain
    /// permanently. <b>The worse the bloat, the more certainly a pass makes
    /// progress</b> - bloat is self-clearing under this design, and the stall
    /// shape is close to its opposite. Do not reason about it from leaf count:
    /// on a tree suffering this bug, leaf count is decoupled from key count by
    /// construction, so estimating one from the other assumes the pathology is
    /// absent on precisely the tree that has it. Persisting the cursor is the
    /// fix if a chain with that head-run shape is ever observed.
    /// </para>
    /// </summary>
    private string? _leafReclaimResumeLowKey;

    /// <inheritdoc />
    public async Task<int> ReclaimEmptyLeavesAsync(int maxLeaves)
    {
        if (maxLeaves <= 0) return 0;

        // A single-leaf tree has nothing to fold, and a shard with no root has
        // no chain at all. Decided by node TYPE rather than the persisted
        // RootIsLeaf flag, matching every other chain walk on this grain.
        if (state.State.RootNodeId is null) return 0;

        // Structural churn at the shard level moves whole slot ranges between
        // shards and rewrites the moved-away seals this pass reads. Reclaim is
        // background tidy-up, so it yields rather than interleaving.
        if (state.State.SplitInProgress is not null) return 0;

        // A single-leaf tree still enters when it owes a clear from an earlier
        // fold, so that clear is not stranded behind a check it can never pass.
        if (RootIsLeafTyped && state.State.PendingLeafClears.Count == 0) return 0;

        if (Interlocked.CompareExchange(ref _leafReclaimInProgress, 1, 0) != 0) return 0;
        try
        {
            // Start the deadline where the pass starts HOLDING the turn, not
            // where it reaches its walk loop. Preparing the grain and resolving
            // the resume position are both runs of grain calls on a cold
            // activation, and time spent in them head-of-line-blocks the shard
            // exactly as time spent probing does. Measuring only the loop is
            // the hole issue 1992 closed for the page fills; reclaim inherits
            // the fix rather than repeating the mistake.
            var startTimestamp = LeafWalkBudget.StartClock();

            await PrepareForOperationAsync();

            // Clears owed by earlier folds first. Those leaves are off the
            // chain, so the walk below cannot find them; this record is the
            // only path back to them. A no-op when nothing is owed.
            var clearedPendingLeaves = await RetryPendingLeafClearsAsync();

            if (RootIsLeafTyped) return 0;

            try
            {
                return await ReclaimEmptyLeavesCoreAsync(maxLeaves, startTimestamp, clearedPendingLeaves);
            }
            finally
            {
                await FlushPendingLeafClearsAsync();
            }
        }
        finally
        {
            Volatile.Write(ref _leafReclaimInProgress, 0);
        }
    }

    private async Task<int> ReclaimEmptyLeavesCoreAsync(
        int maxLeaves,
        long startTimestamp,
        HashSet<GrainId> clearedPendingLeaves)
    {
        // Hoisted out of the walk: the descent path is scratch space reused
        // for every candidate rather than a fresh allocation per leaf, which
        // on a degenerate chain is the difference between one allocation and
        // thousands.
        var path = new Stack<GrainId>();

        var options = await GetOptionsAsync();

        var reclaimed = 0;

        // The walk is allowed to run past its candidates, but not to the end
        // of a long chain: every probe activates a leaf and counts its rows,
        // and this pass holds the shard root's activation turn while it does.
        // See LeafReclaimProbesPerFold. The arithmetic is widened because
        // int.MaxValue is an ordinary argument here - it is how a caller asks
        // for an unbounded pass - and multiplying it would wrap negative and
        // silently clamp the walk to almost nothing.
        var visitBudget = (int)Math.Clamp(
            (long)maxLeaves * LeafReclaimProbesPerFold,
            LeafReclaimProbesPerFold,
            MaxLeafReclaimWalk);

        // Two independent bounds, whichever binds first. The probe count bounds
        // the WORK a pass does; the wall clock bounds how long it HOLDS the
        // shard, and only the second is denominated in the quantity the caller's
        // Orleans response timeout is also denominated in. A probe count cannot
        // stand in for it, because the cost of a probe is not a constant: warm
        // and co-located it is sub-millisecond, cold against remote storage it
        // is a state read, and the same 1024-probe budget is therefore a
        // sub-second pass in one deployment and a timeout in another. That is
        // the cliff issue 2131 closes - below the timeout the pass succeeds,
        // above it the pass fails outright and reclaims nothing, precisely on
        // the large cold trees reclaim exists to tidy.
        var budget = LeafWalkBudget.ForBackgroundDrain(visitBudget, options, startTimestamp);

        // The budget is built BEFORE the walk is entered, not after, because
        // entering it is itself probing (issue 2682). Every pass enters through
        // a resume descent and probe or a head descent and probe, and those
        // used to run ahead of the budget: uncounted, so a pass that reported
        // "probed 0" had in fact probed once, and unbounded, so the deadline
        // was first consulted only after that entry had completed however long
        // it took. Both are closed here - the entry consults the deadline
        // before each of its grain calls and every probe it issues is counted.
        var entry = await StartLeafReclaimWalkAsync(path, budget);
        for (var i = 0; i < entry.ProbesIssued; i++)
        {
            budget.RecordLeafVisited();
        }

        if (!entry.Entered)
        {
            // The deadline passed before the walk could be entered, or the head
            // of the chain is a rowless leaf (issue #6875), which the walk cannot
            // step past because only its own row names its successor. Nothing was
            // folded and the resume cursor is left where it was, so the next
            // pass starts from the same position rather than losing it.
            LogLeafReclaimPass(startTimestamp, reclaimed, budget.LeavesVisited, visitBudget,
                entry.RowlessHead ? "rowless-leaf" : "deadline");
            return reclaimed;
        }

        var prevId = entry.PrevId;
        var prevProbe = entry.PrevProbe;
        var pendingReclaimBlocked = false;
        var rowlessSuccessor = false;
        var seals = new LeftoverSeals();
        await LiftLeftoverSealAsync(seals, prevId, prevProbe);

        // The head leaf is never a reclaim candidate: it owns the range below
        // the first separator in the tree and has no predecessor to inherit
        // it. The walk therefore always considers the leaf AFTER prevId.
        while ((prevProbe.PendingReclaimSuccessorId is not null || prevProbe.NextSibling is not null)
            && !budget.ShouldYield())
        {
            // The predecessor's durable marker is the recovery path for a
            // fold or orphan unsplice interrupted after its link committed.
            // Complete it before considering another successor, because the
            // marker is a single-slot obligation and must not be overwritten.
            if (prevProbe.PendingReclaimSuccessorId is not null)
            {
                budget.RecordLeafVisited();
                if (!await TryCompletePendingReclaimAsync(prevId, prevProbe, path, clearedPendingLeaves))
                {
                    // A marker leaf quarantined rowless (issue #6893) parks the
                    // cursor at the head, exactly as a rowless successor does.
                    if (RowlessLeaves.IsQuarantined(TreeId, prevProbe.PendingReclaimSuccessorId!.Value))
                    {
                        rowlessSuccessor = true;
                    }
                    else
                    {
                        pendingReclaimBlocked = true;
                    }

                    break;
                }

                budget.RecordLeafVisited();
                prevProbe = await ResolveLeafGrain(prevId).GetReclaimProbeAsync();
                if (prevProbe.PendingReclaimSuccessorId is not null)
                {
                    pendingReclaimBlocked = true;
                    break;
                }
            }

            if (prevProbe.NextSibling is not { } currentId) break;

            // A successor met rowless on an earlier pass is not called again
            // until its backoff elapses (issue #6875). The walk cannot step past
            // it - only the leaf's own row names its successor - so it stops
            // here, exactly as it does when the probe below finds it rowless.
            if (RowlessLeaves.IsQuarantined(TreeId, currentId))
            {
                rowlessSuccessor = true;
                break;
            }

            budget.RecordLeafVisited();

            LeafReclaimProbe currentProbe;
            try
            {
                currentProbe = await ResolveLeafGrain(currentId).GetReclaimProbeAsync();
            }
            catch (LeafStateRowLostException ex)
            {
                QuarantineRowlessLeaf(currentId, ex);
                rowlessSuccessor = true;
                break;
            }

            RowlessLeaves.Release(TreeId, currentId);

            // Repair first, always, whether or not this leaf is a candidate.
            // A gap between the predecessor's high bound and this leaf's low
            // bound is the fingerprint of a reclaim that was interrupted after
            // it unrouted a leaf but before it widened the predecessor onto the
            // vacated range. Left alone, a write into that gap routes to the
            // predecessor but falls outside the span its WAL materialiser
            // accepts, so the row would survive in the cache and vanish on the
            // next projection rebuild. Closing the gap is monotonic and
            // harmless when there is nothing to close.
            await RepairRangeGapAsync(prevId, prevProbe, currentProbe);

            await LiftLeftoverSealAsync(seals, currentId, currentProbe);

            // A back pointer that does not name the predecessor we walked in
            // from is the fingerprint of a fold that unlinked a leaf and then
            // failed before it could re-point the successor. Nothing reads the
            // back pointer to route, so it is not a correctness bug on its
            // own, but leaving it dangling at a retired leaf hides the
            // interruption from every later walk.
            if (currentProbe.PrevSibling != prevId)
            {
                await ResolveLeafGrain(currentId).SetPrevSiblingAsync(prevId);
            }

            if (reclaimed < maxLeaves
                && IsReclaimCandidate(currentProbe)
                && await TryReclaimLeafAsync(prevId, prevProbe, currentId, currentProbe, path))
            {
                reclaimed++;

                // The predecessor has absorbed this leaf's range and now points
                // past it, so re-probe it and carry on from there rather than
                // stepping onto a leaf that has just been retired. It is a probe
                // like any other and is counted as one (issue 2682): every fold
                // costs its candidate's probe AND this one.
                budget.RecordLeafVisited();
                prevProbe = await ResolveLeafGrain(prevId).GetReclaimProbeAsync();

                if (prevProbe.PendingReclaimSuccessorId is not null)
                {
                    pendingReclaimBlocked = true;
                    break;
                }

                // Budget spent. Stop walking, not just folding: probing the
                // rest of the chain would activate every remaining leaf and
                // count its rows for a decision this pass can no longer act
                // on.
                if (reclaimed == maxLeaves) break;

                continue;
            }

            prevId = currentId;
            prevProbe = currentProbe;
        }

        WarnOfKeptSeals(seals);

        // Record where to resume. A walk that ran out of chain reached the
        // tail, so the next pass starts at the head again and re-examines
        // whatever has emptied since. A walk that stopped on EITHER bound has
        // chain left to its right, and resuming there is what stops successive
        // passes re-walking the same prefix forever and never reaching the
        // tail of a chain longer than one pass's budget.
        //
        // The time-stop needs no branch of its own here, and that is the whole
        // reason a wall-clock bound composes with this design rather than
        // complicating it: both bounds leave the walk standing on a leaf it has
        // finished with, so the cursor is derived from the same probe either
        // way and a partial pass is already correct.
        _leafReclaimResumeLowKey = rowlessSuccessor
            // Back to the head, never to the predecessor: a cursor parked in
            // front of a quarantined leaf would make every later pass start there
            // and stop at once, and the prefix before it would never be walked
            // again while the quarantine lasts.
            ? null
            : pendingReclaimBlocked
            ? prevProbe.LowKeyInclusive
            : prevProbe.NextSibling is null
                ? null
                : prevProbe.HighKeyExclusive;

        // Which of the exits the walk took. The two bounds are reported
        // apart rather than as one "budget" because they answer different
        // operator questions: probe-budget says raise CompactionLeafBatchSize,
        // deadline says the shard is slow enough that a pass cannot finish and
        // raising the batch size would achieve nothing. Collapsing them would
        // make the log unable to distinguish the case this bound exists for.
        var stopReason =
            rowlessSuccessor ? "rowless-leaf"
            : pendingReclaimBlocked ? "pending-reclaim"
            : prevProbe.NextSibling is null ? "end-of-chain"
            : reclaimed >= maxLeaves ? "fold-budget"
            : budget.LeavesVisited >= visitBudget ? "probe-budget"
            : "deadline";

        // Every pass reports, including the ones that folded nothing.
        //
        // This line used to be gated on `reclaimed > 0`, which silenced the
        // single most expensive case there is. A pass that folds nothing does
        // not stop early - the early break fires only when reclaimed reaches
        // maxLeaves - so a fruitless pass probes its ENTIRE budget and then
        // returns without a trace, while a pass that folded on its second
        // probe and stopped logs a line. The instrument was therefore
        // anti-correlated with cost: the cheaper the pass, the more likely it
        // was to be visible. Any count of reclaim lines in a log is a floor on
        // the passes that ran, never a census of them, and reading it as a
        // census understates long passes specifically.
        //
        // That matters more now than it did, because this method acquired a
        // wall-clock bound (issue 2131) and a bound nobody can observe firing
        // is not a bound anyone can validate. Elapsed time, leaves probed,
        // leaves folded and the reason the walk stopped are reported together
        // so that a field measurement can answer "did the deadline fire, and
        // on what" from the log alone, rather than by inference from a silence
        // that has two indistinguishable causes.
        //
        // Credit for spotting the gate belongs to the worker on issue 2278;
        // it lands here because this method was already being changed.
        LogLeafReclaimPass(startTimestamp, reclaimed, budget.LeavesVisited, visitBudget, stopReason);

        return reclaimed;
    }

    /// <summary>
    /// Emits the one line every reclaim pass reports, whichever exit it took.
    /// <paramref name="probed"/> is every <c>GetReclaimProbeAsync</c> call the
    /// pass issued - the entry probe and every post-fold re-probe included -
    /// so a pass that reports <c>probed 0</c> genuinely probed nothing
    /// (issue 2682).
    /// </summary>
    private void LogLeafReclaimPass(long startTimestamp, int reclaimed, int probed, int visitBudget, string stopReason)
        => logger.LogInformation(
            "Shard {ShardIndex} of tree '{TreeId}' finished an empty-leaf reclaim pass in {ElapsedMs}ms: "
            + "folded {Reclaimed}, probed {Visited} of a {ProbeBudget}-probe budget, stopped on {StopReason}.",
            MyShardIndex,
            TreeId,
            (long)Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds,
            reclaimed,
            probed,
            visitBudget,
            stopReason);

    /// <summary>
    /// Chooses the leaf a pass starts from: the recorded resume position when
    /// the previous pass stopped short of the chain tail, and the head of the
    /// chain otherwise.
    /// <para>
    /// The resume position is a key rather than a leaf identity on purpose. A
    /// leaf id recorded by one pass may have been folded away, split, or
    /// migrated by the time the next pass runs, whereas routing on a key is a
    /// total function and always lands on whichever leaf owns that span now.
    /// </para>
    /// <para>
    /// Entering the walk is itself probing, so it runs under the pass's budget
    /// (issue 2682). The deadline is consulted before every grain call made
    /// here - each descent and each probe - and the pass stands down with
    /// <c>Entered = false</c> the moment it has passed, rather than first
    /// completing an entry whose cost it cannot bound. <c>ProbesIssued</c>
    /// reports every probe actually sent, including one whose resume attempt
    /// then failed and fell back to the head, so the caller can count each of
    /// them against the budget. The budget is taken by value because this
    /// method only reads it; the caller does the counting.
    /// </para>
    /// </summary>
    private async Task<(bool Entered, int ProbesIssued, GrainId PrevId, LeafReclaimProbe PrevProbe, bool RowlessHead)> StartLeafReclaimWalkAsync(
        Stack<GrainId> path,
        LeafWalkBudget budget)
    {
        var probesIssued = 0;

        if (_leafReclaimResumeLowKey is { } resumeKey)
        {
            try
            {
                if (budget.ShouldYield()) return (false, probesIssued, default, default, false);

                path.Clear();
                var resumeId = await ResolveWriteLeafAsync(resumeKey, path);

                if (budget.ShouldYield()) return (false, probesIssued, default, default, false);

                // A quarantined rowless leaf is not called (issue #6875); the
                // walk falls back to the head exactly as for a failed resume.
                if (!RowlessLeaves.IsQuarantined(TreeId, resumeId))
                {
                    probesIssued++;
                    try
                    {
                        var resumeProbe = await ResolveLeafGrain(resumeId).GetReclaimProbeAsync();
                        RowlessLeaves.Release(TreeId, resumeId);
                        return (true, probesIssued, resumeId, resumeProbe, false);
                    }
                    catch (LeafStateRowLostException ex)
                    {
                        QuarantineRowlessLeaf(resumeId, ex);
                    }
                }

                _leafReclaimResumeLowKey = null;
            }
            catch (Exception ex)
            {
                // A resume position is an optimisation, never a requirement.
                // Falling back to the head costs one re-walked prefix.
                logger.LogDebug(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' could not resume its leaf-reclaim walk at '{ResumeKey}'; restarting from the head of the chain.",
                    MyShardIndex,
                    TreeId,
                    resumeKey);
                _leafReclaimResumeLowKey = null;
            }
        }

        if (budget.ShouldYield()) return (false, probesIssued, default, default, false);

        var headId = (await GetLeftmostLeafIdAsync())!.Value;

        if (budget.ShouldYield()) return (false, probesIssued, default, default, false);

        if (RowlessLeaves.IsQuarantined(TreeId, headId))
        {
            return (false, probesIssued, default, default, true);
        }

        probesIssued++;
        try
        {
            var headProbe = await ResolveLeafGrain(headId).GetReclaimProbeAsync();
            RowlessLeaves.Release(TreeId, headId);
            return (true, probesIssued, headId, headProbe, false);
        }
        catch (LeafStateRowLostException ex)
        {
            QuarantineRowlessLeaf(headId, ex);
            return (false, probesIssued, default, default, true);
        }
    }

    /// <summary>
    /// The silo's record of leaves a maintenance walk found rowless (issue #6875).
    /// </summary>
    private RowlessLeafQuarantine RowlessLeaves =>
        _rowlessLeaves ??= RowlessLeafQuarantine.Resolve(context.ActivationServices);

    private RowlessLeafQuarantine? _rowlessLeaves;

    /// <summary>
    /// Quarantines a leaf the reclaim walk found rowless, counting it and warning
    /// once per leaf. The leaf's data operations are untouched and still fail
    /// closed; only background maintenance stops calling it.
    /// </summary>
    private void QuarantineRowlessLeaf(GrainId leafId, LeafStateRowLostException fault)
    {
        if (RowlessLeaves.Quarantine(TreeId, MetricTreeId, MyShardIndex, leafId))
        {
            logger.LogWarning(
                fault,
                "Leaf {LeafId} of shard {ShardIndex} of tree '{TreeId}' is routed but has no state row, so the empty-leaf "
                + "reclaim walk quarantined it: maintenance skips it, with backoff, until it is seen with a row again. "
                + "Reads and writes routed to its key range still fail closed. Remedy: restore the leaf, or the tree, from "
                + "a backup; for a derived or rebuildable tree, rebuild the tree (issue #6875).",
                leafId,
                MyShardIndex,
                TreeId);
        }
    }

    /// <summary>What one reclaim pass knows and has found about leftover seals (issue #7101).</summary>
    private sealed class LeftoverSeals
    {
        /// <summary>Whether the shard map was read, successfully or not.</summary>
        public bool MapWasRead { get; set; }

        /// <summary>The slots the map gives this shard and the shard does not list as moved.</summary>
        public int[] Owned { get; set; } = [];

        /// <summary>The number of slots of the map <see cref="Owned"/> was read from.</summary>
        public int VirtualShardCount { get; set; }

        /// <summary>How many leaves keep a seal that is not listed.</summary>
        public int Kept { get; set; }

        /// <summary>The first of the <see cref="Kept"/> leaves.</summary>
        public GrainId FirstKept { get; set; }
    }

    /// <summary>
    /// Lifts the moved-away seal from a leaf that refuses more slots than this shard lists as moved
    /// (issue #7101). A leaf born by a division while a merge lifted the seals could keep its copy,
    /// and its keys cannot be read until it is gone.
    /// </summary>
    /// <remarks>
    /// Only slots that the shard map sends to this shard and that this shard does not list are
    /// lifted. A slot is listed, or being moved, whenever a leaf is sealed for it, and the calls that
    /// change either are serial turns like this pass, which does not run during a move. So one read
    /// of the map serves the whole pass. Without a map entry nothing is lifted: the seal could be
    /// all that is left of a right one.
    /// </remarks>
    private async Task LiftLeftoverSealAsync(LeftoverSeals seals, GrainId leafId, LeafReclaimProbe probe)
    {
        var listed = state.State.MovedAwaySlots.Count;
        if (probe.SealedSlotCount <= listed
            || TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return;
        }

        if (!seals.MapWasRead)
        {
            await ReadOwnedSlotsAsync(seals);
        }

        var remaining = probe.SealedSlotCount;
        if (seals.Owned.Length > 0)
        {
            var leaf = ResolveLeafGrain(leafId);
            await leaf.UnmarkSlotsMovedAwayAsync(seals.Owned, seals.VirtualShardCount);
            remaining = (await leaf.GetReclaimProbeAsync()).SealedSlotCount;
        }

        if (remaining < probe.SealedSlotCount)
        {
            logger.LogInformation(
                "Shard {ShardIndex} of tree '{TreeId}' lifted a leftover seal from leaf {LeafId}: the keys of {LiftedSlots} slot(s) "
                + "can be read there again.",
                MyShardIndex,
                TreeId,
                leafId,
                probe.SealedSlotCount - remaining);
        }

        if (remaining > listed && seals.Kept++ == 0)
        {
            seals.FirstKept = leafId;
        }
    }

    private async Task ReadOwnedSlotsAsync(LeftoverSeals seals)
    {
        seals.MapWasRead = true;
        ShardMap? map;
        try
        {
            map = await grainFactory.GetLatticeRegistry().GetShardMapAsync(TreeId);
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Shard {ShardIndex} of tree '{TreeId}' could not read the shard map; its leaves keep their seals until a later pass.",
                MyShardIndex,
                TreeId);
            return;
        }

        var listed = state.State.MovedAwaySlots;
        if (map is null || (listed.Count > 0 && state.State.MovedAwayVirtualShardCount != map.VirtualShardCount))
        {
            return;
        }

        var owned = new List<int>();
        for (var slot = 0; slot < map.Slots.Length; slot++)
        {
            if (map.Slots[slot] == MyShardIndex && !listed.ContainsKey(slot))
            {
                owned.Add(slot);
            }
        }

        seals.Owned = [.. owned];
        seals.VirtualShardCount = map.VirtualShardCount;
    }

    private void WarnOfKeptSeals(LeftoverSeals seals)
    {
        if (seals.Kept == 0)
        {
            return;
        }

        logger.LogWarning(
            "Shard {ShardIndex} of tree '{TreeId}' keeps a leftover seal on {LeafCount} leaf/leaves, the first is {LeafId}: they refuse "
            + "more slots than the shard lists as moved away, and the shard map could not be read or does not show that those slots "
            + "belong to this shard. Reads of keys in those slots may fail with StaleShardRoutingException (issue #7101).",
            MyShardIndex,
            TreeId,
            seals.Kept,
            seals.FirstKept);
    }

    /// <summary>
    /// Whether a leaf may be folded out of the chain on the evidence of its
    /// probe alone. Every condition here is necessary but none is sufficient:
    /// the parent's shape is checked separately, because it needs a lookup
    /// this walk should not pay for a leaf that is plainly not a candidate.
    /// </summary>
    private static bool IsReclaimCandidate(in LeafReclaimProbe probe)
    {
        // Holds rows. This is the ordinary case and the cheapest rejection.
        if (probe.LiveRowCount != 0) return false;

        // Mid-split, sealed, or carrying a prepared transaction. See
        // BPlusLeafGrain.HasReclaimBlockingState for why each of these
        // outlives an empty row count.
        if (probe.HasBlockingState) return false;

        // The chain head has no predecessor to inherit its range.
        if (probe.PrevSibling is null) return false;

        // An unbounded low bound marks a leaf that owns everything below the
        // first separator, which is the head's role; a leaf with no low bound
        // that is not the head is a topology this pass does not understand,
        // and declining is free.
        if (probe.LowKeyInclusive is null) return false;

        return true;
    }

    /// <summary>
    /// Widens <paramref name="prevId"/>'s high bound up to
    /// <paramref name="currentProbe"/>'s low bound when two chain-adjacent
    /// leaves have stopped tiling the keyspace.
    /// <para>
    /// Read what this compares before relying on it: both operands are the
    /// DECLARED SPANS of two leaves that are still chain-adjacent, so it can
    /// only ever see a SPAN gap. It is blind to a ROUTING gap, and the
    /// distinction matters because a routing gap is the one that loses writes.
    /// A leaf that has been unrouted still sits in the chain declaring its
    /// full span, so its predecessor's high bound still equals its low bound,
    /// this method finds the invariant intact and returns having done nothing.
    /// Routing gaps are prevented by the fold ordering - the predecessor is
    /// widened onto the range before anything stops routing to the leaf - and
    /// are NOT repaired here. Nothing in the safety argument may lean on this
    /// method to sweep one up.
    /// </para>
    /// <para>
    /// What finishes an interrupted fold is <see cref="TryReclaimLeafAsync"/>'s
    /// own already-unrouted branch: a descent on the leaf's own low bound that
    /// lands elsewhere is the fingerprint of a fold interrupted after it
    /// retired routing, and the fold is then completed rather than repaired.
    /// </para>
    /// <para>
    /// That leaves this method covering span gaps only, and no fold can
    /// produce one, because the unlink and the widen are a single
    /// compare-and-swap. It is retained as a cheap invariant check on a
    /// topology this pass does not otherwise verify - it costs three local
    /// comparisons on the healthy path and no grain call - and it logs before
    /// it acts, so a span gap arriving from anywhere else is repaired loudly
    /// rather than walked past.
    /// </para>
    /// </summary>
    private async Task RepairRangeGapAsync(
        GrainId prevId,
        LeafReclaimProbe prevProbe,
        LeafReclaimProbe currentProbe)
    {
        // A null predecessor bound already means unbounded to the right, and a
        // null successor low bound is not a bound this can widen onto.
        if (prevProbe.HighKeyExclusive is not { } prevHigh) return;
        if (currentProbe.LowKeyInclusive is not { } currentLow) return;

        // Not a gap: v10.6.0 had divided the predecessor twice at once, and gave the second new leaf a range that begins
        // above its end. The predecessor ends where that range ends (issue #7087).
        if (currentProbe.HighKeyExclusive is { } currentHigh && string.CompareOrdinal(currentLow, currentHigh) > 0) return;

        // The healthy invariant is equality. Only a strictly narrower
        // predecessor is a gap; a wider one is the transient overlap a reclaim
        // creates on purpose and repairs itself by retiring the successor.
        if (string.CompareOrdinal(prevHigh, currentLow) >= 0) return;

        logger.LogInformation(
            "Shard {ShardIndex} of tree '{TreeId}' closing leaf-range gap: leaf {PrevLeaf} ended at '{PrevHigh}' while its successor starts at '{CurrentLow}'.",
            MyShardIndex,
            TreeId,
            prevId,
            prevHigh,
            currentLow);

        await ResolveLeafGrain(prevId).AbsorbSuccessorRangeAsync(currentLow);
    }

    /// <summary>
    /// Folds <paramref name="currentId"/> out of the chain, handing its range
    /// to <paramref name="prevId"/>, and returns whether it did.
    /// <para>
    /// The ordering is the whole of the safety argument, so it is worth
    /// stating plainly. The leaf is first asked to latch itself retired, which
    /// both re-checks the emptiness this pass decided on several calls ago and
    /// stops its contents changing from that point: after it, what was
    /// measured is what will be destroyed. The predecessor then takes over the
    /// chain link and the vacated range in a single compare-and-swap: the
    /// compare is what stops a split that landed underneath us from having its
    /// new leaf pointed past and orphaned, and the single write is what stops
    /// the predecessor ever routing a range its WAL replay filter would
    /// reject. Routing is retired only after that, and the leaf's state is
    /// cleared last, once nothing can reach it by routing or by the chain.
    /// </para>
    /// <para>
    /// Routing is retired LAST, not first, and that is the whole of the
    /// safety argument. The predecessor takes over the range before anything
    /// stops routing to this leaf, so there is never a moment when a routed
    /// leaf does not declare the span being sent to it. This is the same order
    /// the SPLIT path has always used - the sibling is initialised owning
    /// [splitKey, donorHigh) and the rows are moved before the donor narrows
    /// its own high bound - so the fold's transient state is now an overlap,
    /// as split's is, rather than a gap.
    /// </para>
    /// <para>
    /// The earlier ordering retired routing first and opened exactly such a
    /// gap: a write landing in it was accepted and acknowledged by the
    /// predecessor, whose replay filter then rejected the key because its
    /// declared span had not been widened yet, so the row lived in cache and
    /// vanished on the next projection rebuild.
    /// </para>
    /// <para>
    /// Retiring routing first used to look necessary because widening the
    /// predecessor while the leaf was still routed would let a write reach the
    /// leaf while both claimed the range - a permanent duplicate, because the
    /// leaf was then no longer empty and so was never reclaimed again. The
    /// retirement latch is what voids that: the leaf is frozen and refusing
    /// writes before the widen, so it cannot accept the write that rule
    /// existed to protect against.
    /// </para>
    /// <para>
    /// Because nothing destructive precedes the compare-and-swap, a declined
    /// fold has nothing to compensate: the leaf is unlatched and the tree is
    /// exactly as it was found. Between the swap and the routing retirement
    /// the leaf is routed but latched, so a write there is refused and
    /// retried rather than lost - a bounded, visible failure in place of a
    /// silent one.
    /// </para>
    /// <para>
    /// At no point is a key claimed by two leaves at once, and every step is
    /// idempotent. The steps before the leaf leaves the chain are finished by
    /// the next pass's walk; the final clear of the leaf's grain state is not
    /// reachable by any walk once the leaf is unlinked, so it is recorded in
    /// <see cref="State.ShardRootState.PendingLeafClears"/> before it is
    /// attempted and a failed clear is retried from that record.
    /// </para>
    /// </summary>
    private async Task<bool> TryReclaimLeafAsync(
        GrainId prevId,
        LeafReclaimProbe prevProbe,
        GrainId currentId,
        LeafReclaimProbe currentProbe,
        Stack<GrainId> path)
    {
        // FIRST, and before anything is latched, descended or asked. See issue
        // #2160.
        //
        // The predecessor is dividing INTO this leaf. That makes it the one
        // participant in the fold that must not be touched, and it is the one
        // the fold cannot detect by looking at it: between CompleteSplitAsync
        // seeding the new sibling's key range and awaiting its first
        // MergeEntriesAsync, the sibling is a brand new grain with a declared
        // range, zero rows, SplitState.Unsplit and no seal. Its own
        // HasReclaimBlockingState() is legitimately false and no probe of it
        // can ever say otherwise. The evidence lives on the predecessor, and
        // prevProbe already carries it.
        //
        // WHY THIS CANNOT BE LEFT TO THE COMPARE-AND-SWAP, which declines the
        // same case correctly one call later. The fold latches the victim
        // BEFORE it asks: TryBeginRetirementAsync, then
        // TryUnlinkSuccessorAsync, then AbandonRetirementAsync on the declined
        // arm. So a declination there still leaves the victim latched across
        // the ask - and MergeEntriesAsync calls EnterMutationScope() as its
        // second statement, which throws LeafRetiredException while the latch
        // is set. That exception is NOT covered by this grain's retirement
        // backoff, which guards the write-dispatch path only, and
        // CompleteSplitAsync has no try/catch at its merge call site. It
        // escapes, and the tail of the division never runs: no straggler
        // sweep, no re-narrow to the split key, no clearing of SplitInFlight,
        // and - because the separator is published by the caller after
        // CompleteSplitAsync returns - no parent separator either. The sibling
        // is left spliced into the chain, holding whatever batches already
        // merged, and unreachable by descent. That is an orphaned leaf.
        //
        // The latch window is not a knife edge either, and the reason is the
        // reverse of reassuring: TryUnlinkSuccessorAsync awaits _splitGate,
        // which the division holds for its whole duration, so the declining
        // call BLOCKS BEHIND THE VERY MERGE IT IS ABOUT TO DECLINE. The latch
        // is therefore held open across it by construction rather than by bad
        // luck.
        //
        // The check is race-free, and reading it off prevProbe is what makes it
        // so. SplitAsync persists SplitInFlight, SplitKey, SplitSiblingId and
        // NextSibling in ONE block before a single PersistAsync(), and the walk
        // reaches this leaf only by following prevProbe.NextSibling - so the
        // same read that sent the walk here necessarily observed the marker.
        // There is no interval in which one is visible and the other is not.
        // A division that lands AFTER this probe is the opposite ordering and
        // is caught by the compare-and-swap, which stays exactly where it is.
        if (prevProbe.SplitTargetSiblingId == currentId)
        {
            logger.LogInformation(
                "Shard {ShardIndex} of tree '{TreeId}' declined to fold leaf {LeafId}: its predecessor {PrevLeaf} "
                + "is mid-division into it, so it is about to receive rows. Folding it would retire the division's "
                + "target and strand those rows on a leaf no descent reaches. The next pass sees a settled topology.",
                MyShardIndex,
                TreeId,
                currentId,
                prevId);

            return false;
        }

        // Find the internal node that routes to this leaf by descending on the
        // leaf's own low bound. Routing is not retired here - it is retired
        // once the predecessor owns the range - but whether it CAN be retired
        // has to be settled before the fold commits to anything, because a
        // leftmost child cannot be unrouted at all and folding one would strand
        // its range.
        path.Clear();
        var routedLeafId = await ResolveWriteLeafAsync(currentProbe.LowKeyInclusive!, path);

        GrainId? retireRoutingFrom = null;

        if (routedLeafId == currentId)
        {
            if (path.Count == 0) return false;

            var parentId = path.Peek();
            var childIds = await ResolveInternalGrain(parentId).GetChildIdsAsync();

            // The leftmost child carries the null separator and is the
            // catch-all for everything below the first real separator in this
            // node, so it has no predecessor here to widen onto its range and
            // it stays. Reclaiming it would need a parent-level coalesce,
            // which is a larger change than this one.
            if (childIds.IndexOf(currentId) <= 0) return false;

            retireRoutingFrom = parentId;
        }

        // Otherwise the leaf is already unrouted: routing is a total function,
        // so a descent on a leaf's own low bound that lands anywhere else means
        // no key reaches this leaf any more. That is the fingerprint of a fold
        // interrupted after it retired routing, and the right response is to
        // finish it rather than to strand an empty leaf in the chain forever.

        var leaf = ResolveLeafGrain(currentId);

        // The decision point. This re-runs the emptiness judgement against the
        // leaf as it is now rather than as the probe found it several calls
        // ago, and latches the leaf closed to further writes. Taking it HERE,
        // before anything destructive, is what makes the rest of the fold
        // safe: from this point the leaf's contents cannot change, so the
        // state measured is the state destroyed. Nothing has been mutated yet,
        // so a refusal simply leaves the tree as it was found.
        if (!await leaf.TryBeginRetirementAsync())
        {
            logger.LogDebug(
                "Shard {ShardIndex} of tree '{TreeId}' abandoned the fold of leaf {LeafId}: it is no longer empty, so a write reached it after the reclaim probe.",
                MyShardIndex,
                TreeId,
                currentId);

            return false;
        }

        // Epic #5605, member 2: the reclaim's hand-off marker opens on the survivor
        // before its range widens onto this leaf's.
        await OpenReclaimHandOffAsync(prevId, currentId);

        // Unlink and widen in one compare-and-swap. A false return means a
        // split moved the predecessor underneath us and inserted a leaf
        // between it and this one; the fold is abandoned with nothing
        // changed on the predecessor.
        var outcome = await ResolveLeafGrain(prevId).TryUnlinkSuccessorAsync(
            currentId,
            currentProbe.NextSibling,
            currentProbe.HighKeyExclusive);

        if (outcome != LeafUnlinkOutcome.Unlinked)
        {
            // One line per cause, because these are unrelated races
            // and reporting all of them as the first one is what let a
            // production audit read the guard's silence as the guard never
            // firing. See LeafUnlinkOutcome.
            switch (outcome)
            {
                case LeafUnlinkOutcome.DeclinedSplitInFlight:
                    // Information, not Debug: this is the #2160 ordering,
                    // and a deployed container does not enable Debug - so
                    // at Debug its absence from a log proves nothing, which
                    // is precisely how this went undiagnosed. Rare by
                    // construction, because the walk now declines this case
                    // before it ever latches; reaching here means the
                    // division landed after the probe.
                    logger.LogInformation(
                        "Shard {ShardIndex} of tree '{TreeId}' declined to fold leaf {LeafId}: its predecessor "
                        + "{PrevLeaf} has a division that has not ended or whose new leaf is not linked yet, and "
                        + "that division may still need the leaf. A later pass folds it.",
                        MyShardIndex, TreeId, currentId, prevId);
                    break;

                case LeafUnlinkOutcome.DeclinedWidenSealed:
                    logger.LogDebug(
                        "Shard {ShardIndex} of tree '{TreeId}' declined to fold leaf {LeafId}: its predecessor "
                        + "{PrevLeaf} carries a moved-away seal, so widening it onto the vacated range would make "
                        + "it the owner of keys its own read gate refuses to serve. The seal lifts on consolidation.",
                        MyShardIndex, TreeId, currentId, prevId);
                    break;

                case LeafUnlinkOutcome.DeclinedReclaimPending:
                    logger.LogWarning(
                        "Shard {ShardIndex} of tree '{TreeId}' deferred folding leaf {LeafId}: predecessor "
                        + "{PrevLeaf} still owes completion of an earlier reclaim.",
                        MyShardIndex, TreeId, currentId, prevId);
                    break;

                default:
                    logger.LogDebug(
                        "Shard {ShardIndex} of tree '{TreeId}' declined to fold leaf {LeafId}: its predecessor "
                        + "{PrevLeaf} no longer points at it, so a split landed underneath the reclaim.",
                        MyShardIndex, TreeId, currentId, prevId);
                    break;
            }

            var mayAbandonRetirement = outcome != LeafUnlinkOutcome.DeclinedReclaimPending;
            if (!mayAbandonRetirement)
            {
                // The predecessor can only accept a pending marker for one
                // successor. If it names this victim, its latch must stay
                // closed; otherwise this candidate never committed and may
                // be safely reopened.
                var latestPredecessorProbe = await ResolveLeafGrain(prevId).GetReclaimProbeAsync();
                mayAbandonRetirement = latestPredecessorProbe.PendingReclaimSuccessorId != currentId;
            }

            if (mayAbandonRetirement)
            {
                await leaf.AbandonRetirementAsync();

                // The survivor never widened: nothing of this leaf's is foreign to
                // it, so its marker closes at once (member 2). A pending reclaim
                // keeps its marker open until that reclaim completes.
                await CloseReclaimHandOffAsync(prevId, currentId);
            }

            return false;
        }

        // Past the compare-and-swap the fold has committed: the predecessor
        // owns the range and points past this leaf, so nothing that follows
        // can be undone and a failure in it must not be reported as a failed
        // fold - doing so would have the pass treat a leaf it has already
        // unlinked as still present. Each step is idempotent and is
        // re-attempted by the walk's own repair, so log and carry on.
        //
        // Retiring routing is the one step here that is not merely tidy-up:
        // until it lands the leaf is routed but latched, so its range refuses
        // writes. That is bounded and visible rather than silent, but it is
        // worth a retry rather than a single attempt.
        if (retireRoutingFrom is { } parentToRetireFrom)
        {
            if (!await RetireRoutingAsync(parentToRetireFrom, currentId))
            {
                // The predecessor's persisted marker keeps this work
                // discoverable. Do not clear a leaf that may still be routed.
                return true;
            }
        }

        if (currentProbe.NextSibling is { } nextId)
        {
            try
            {
                await ResolveLeafGrain(nextId).SetPrevSiblingAsync(prevId);
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' folded leaf {LeafId} out of the chain but could not re-point its successor {NextLeaf} at predecessor {PrevLeaf}; the pending reclaim marker retains the repair obligation.",
                    MyShardIndex,
                    TreeId,
                    currentId,
                    nextId,
                    prevId);
                return true;
            }
        }

        // The clear is NOT something a later walk can rediscover: the leaf is
        // off the chain now, so no walk reaches it again. Issue #2207: a clear
        // that failed here used to be swallowed with a promise that "the next
        // pass" would finish it, and no pass ever could, orphaning the leaf's
        // storage row and its WAL materialiser pin. It is recorded durably as
        // owed first, and a failure is retried from that record.
        if (await ClearRemovedLeafAsync(currentId, "folded"))
        {
            // Member 2: the folded leaf's entries are retired and its marker on the
            // survivor closes with the heads read after the retirement.
            await CloseReclaimHandOffAsync(prevId, currentId);
            await ResolveLeafGrain(prevId).CompletePendingReclaimAsync(currentId);
        }
        else
        {
            // The predecessor marker remains the durable retry path when the
            // pending-clear record could not be written before a failed clear.
            return true;
        }

        _leafGrains.TryRemove(currentId, out _);

        logger.LogDebug(
            "Shard {ShardIndex} of tree '{TreeId}' reclaimed empty leaf {LeafId}; predecessor {PrevLeaf} now owns up to '{HighKey}'.",
            MyShardIndex,
            TreeId,
            currentId,
            prevId,
            currentProbe.HighKeyExclusive ?? "(unbounded)");

        return true;
    }

    /// <summary>
    /// Resumes the durable obligation left by an unlink that was interrupted
    /// before routing, back-link or grain-state cleanup completed.
    /// </summary>
    private async Task<bool> TryCompletePendingReclaimAsync(
        GrainId predecessorId,
        LeafReclaimProbe predecessorProbe,
        Stack<GrainId> path,
        HashSet<GrainId> clearedPendingLeaves)
    {
        if (predecessorProbe.PendingReclaimSuccessorId is not { } retiredLeafId)
            return true;

        if (RowlessLeaves.IsQuarantined(TreeId, retiredLeafId))
            return false;

        var retiredLeaf = ResolveLeafGrain(retiredLeafId);
        LeafReclaimProbe retiredProbe;
        try
        {
            retiredProbe = await retiredLeaf.GetReclaimProbeAsync();
            RowlessLeaves.Release(TreeId, retiredLeafId);
        }
        catch (LeafStateRowLostException ex)
        {
            // Issue #6893. The fold clears the leaf's grain state before it
            // completes this marker, and a cleared leaf has no row of any kind,
            // so a fresh activation of it fails closed (issue #4654) rather than
            // answering with no range. That is the expected state of a fold
            // interrupted after its clear, and it must not fail every later pass.
            // It is accepted as cleared only for the leaf this marker names, and
            // only when routing corroborates that the fold committed; otherwise
            // the leaf may be one whose row was lost while it is still routed,
            // and it is quarantined rather than written off.
            if (!await IsFoldedOutOfRoutingAsync(predecessorId, predecessorProbe, retiredLeafId))
            {
                QuarantineRowlessMarkerLeaf(predecessorId, retiredLeafId, ex);
                return false;
            }

            logger.LogInformation(
                "Shard {ShardIndex} of tree '{TreeId}' found leaf {LeafId}, named by predecessor {PrevLeaf}'s pending "
                + "reclaim marker, already cleared: the predecessor owns its range and routing no longer reaches it, so "
                + "the interrupted fold is completed (issue #6893).",
                MyShardIndex,
                TreeId,
                retiredLeafId,
                predecessorId);

            // A cleared leaf has no range left to descend on.
            retiredProbe = default;
        }

        // A successfully cleared grain has no range left to descend on; its
        // routing retirement necessarily completed before the clear. Otherwise
        // re-evaluate the live route rather than trusting an activation-local
        // parent path from the attempt that wrote the marker.
        if (retiredProbe.LowKeyInclusive is { } lowKey)
        {
            path.Clear();
            var routedLeafId = await ResolveWriteLeafAsync(lowKey, path);
            if (routedLeafId == retiredLeafId)
            {
                if (path.Count == 0
                    || !await RetireRoutingAsync(path.Peek(), retiredLeafId))
                {
                    return false;
                }
            }
        }

        if (predecessorProbe.PendingReclaimNextId is { } nextId)
        {
            try
            {
                await ResolveLeafGrain(nextId).SetPrevSiblingAsync(predecessorId);
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' could not repair successor {NextLeaf}'s back link "
                    + "while completing reclaim of leaf {LeafId}; the pending marker retains the repair obligation.",
                    MyShardIndex,
                    TreeId,
                    nextId,
                    retiredLeafId);
                return false;
            }
        }

        if (!clearedPendingLeaves.Contains(retiredLeafId))
        {
            // A failed clear was already attempted earlier in this pass, either
            // by the pending-clear retry or by the original fold. Do not retry
            // it twice while holding the shard-root turn.
            if (state.State.PendingLeafClears.Contains(retiredLeafId))
                return false;

            if (!await ClearRemovedLeafAsync(retiredLeafId, "previously unlinked"))
                return false;

            clearedPendingLeaves.Add(retiredLeafId);
        }

        await CloseReclaimHandOffAsync(predecessorId, retiredLeafId);
        await ResolveLeafGrain(predecessorId).CompletePendingReclaimAsync(retiredLeafId);
        _leafGrains.TryRemove(retiredLeafId, out _);
        return true;
    }

    /// <summary>
    /// Whether routing corroborates that a fold of <paramref name="retiredLeafId"/>
    /// into <paramref name="predecessorId"/> committed and retired its route
    /// (issue #6893): the predecessor no longer points at the leaf, and a fresh
    /// descent on the predecessor's own low bound lands on the predecessor
    /// through routing entries that send the WHOLE of its declared range to it.
    /// <para>
    /// The predecessor's compare-and-swap widened it onto the folded leaf's range
    /// in the same persist that wrote the marker, so the folded range lies inside
    /// the predecessor's declared range. A routing entry still naming the folded
    /// leaf would carry a separator inside that range, which would bound the
    /// predecessor's routed range below its declared high bound. Each node's own
    /// declared high bound bounds it too, so a node mid-division is never read as
    /// routing a range it is handing to its right half. The tables are fetched
    /// fresh rather than from this activation's cache: this is a rare recovery
    /// decision and a stale table is the one thing that could mislead it.
    /// </para>
    /// </summary>
    private async Task<bool> IsFoldedOutOfRoutingAsync(
        GrainId predecessorId,
        LeafReclaimProbe predecessorProbe,
        GrainId retiredLeafId)
    {
        if (predecessorProbe.NextSibling == retiredLeafId) return false;
        if (state.State.RootNodeId is not { } nodeId) return false;
        if (state.State.RootIsLeaf) return nodeId == predecessorId;

        var key = predecessorProbe.LowKeyInclusive ?? string.Empty;
        string? routedHigh = null;
        var routedHighBounded = false;

        for (var level = 0; level < MaxTreeDescentLevels; level++)
        {
            var table = await ResolveInternalGrain(nodeId).GetRoutingTableAsync();
            var separators = table.SeparatorKeys;
            var index = 0;
            for (var i = separators.Length - 1; i >= 0; i--)
            {
                if (separators[i] is not { } separator || string.CompareOrdinal(key, separator) >= 0)
                {
                    index = i;
                    break;
                }
            }

            if (index + 1 < separators.Length) Tighten(separators[index + 1]);
            if (table.HighKeyExclusive is { } nodeHigh) Tighten(nodeHigh);

            nodeId = table.ChildIds[index];
            if (table.ChildrenAreLeaves)
            {
                if (nodeId != predecessorId) return false;
                if (!routedHighBounded) return true;
                return predecessorProbe.HighKeyExclusive is { } declaredHigh
                    && string.CompareOrdinal(routedHigh, declaredHigh) >= 0;
            }
        }

        return false;

        void Tighten(string? bound)
        {
            if (bound is null) return;
            if (!routedHighBounded || string.CompareOrdinal(bound, routedHigh) < 0)
            {
                routedHigh = bound;
                routedHighBounded = true;
            }
        }
    }

    /// <summary>
    /// Quarantines a rowless leaf named by a pending-reclaim marker whose fold
    /// routing does not corroborate (issue #6893), counting it and warning once.
    /// The marker is kept: it is the only durable record of the obligation.
    /// </summary>
    private void QuarantineRowlessMarkerLeaf(GrainId predecessorId, GrainId leafId, LeafStateRowLostException fault)
    {
        if (RowlessLeaves.Quarantine(TreeId, MetricTreeId, MyShardIndex, leafId))
        {
            logger.LogWarning(
                fault,
                "Leaf {LeafId} of shard {ShardIndex} of tree '{TreeId}' is named by predecessor {PrevLeaf}'s pending "
                + "reclaim marker but has no state row, and routing does not show the fold retired it, so the empty-leaf "
                + "reclaim walk quarantined it and kept the marker: maintenance skips it, with backoff, until it is seen "
                + "with a row again. Reads and writes routed to it still fail closed (issues #6875, #6893).",
                leafId,
                MyShardIndex,
                TreeId,
                predecessorId);
        }
    }

    /// <summary>
    /// Retires the routing entry for a leaf the predecessor has already
    /// absorbed.
    /// <para>
    /// This runs AFTER the compare-and-swap that widens the predecessor onto
    /// the range, which is what makes it safe. Retiring routing first would
    /// leave the range routed to a predecessor that does not yet declare it,
    /// and the two admission rules disagree: the write path admits by routing
    /// and performs no span check, while WAL replay admits by declared span.
    /// A write landing in that window is appended, merged, and acknowledged,
    /// and then filtered out the moment the projection is rebuilt - durable,
    /// readable, and gone on restart.
    /// </para>
    /// <para>
    /// Doing it in this order trades that gap for a transient overlap: until
    /// this lands, the predecessor and the folded leaf both declare the range.
    /// The two are not equally bad. An overlap costs at most a double
    /// materialisation of a record, which is visible and recoverable; a gap
    /// silently destroys an acknowledged write. And here the overlap cannot
    /// even cost that much, because the leaf is latched closed by
    /// <c>TryBeginRetirementAsync</c> before the swap and is empty, so it can
    /// neither accept a new record nor replay an old one.
    /// </para>
    /// <para>
    /// A failure is retried and then reported to the caller. The predecessor
    /// keeps the durable completion marker, and the caller must not clear the
    /// victim while a routing entry may still point at it.
    /// </para>
    /// </summary>
    private async Task<bool> RetireRoutingAsync(GrainId parentId, GrainId currentId)
    {
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await ResolveInternalGrain(parentId).RemoveChildAsync(currentId);

                // Every routing decision this activation has cached for the
                // parent still names the removed child. Not invalidating here
                // would keep routing writes onto a leaf that has been cleared.
                InvalidateRoutingTable(parentId);
                return true;
            }
            catch (Exception ex) when (attempt < MaxRetries)
            {
                logger.LogDebug(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' could not retire routing for folded leaf {LeafId} on attempt {Attempt}; retrying.",
                    MyShardIndex,
                    TreeId,
                    currentId,
                    attempt + 1);
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' folded leaf {LeafId} onto its predecessor but could not retire its routing entry; the range is served by the predecessor and the stale entry refuses writes to the empty leaf until a later pass closes it.",
                    MyShardIndex,
                    TreeId,
                    currentId);
                return false;
            }
        }
    }
}
