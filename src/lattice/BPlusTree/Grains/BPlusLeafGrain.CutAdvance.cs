using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The consistent-cut advance (issue #6166), and the guard and stamp it shares with the
/// split's cut uplift (#5837, D4) and the live advance (#5572).
/// <para>
/// A leaf that applies no writes of its own - a leaf a sorted bulk append left behind its
/// right edge, say - never live-advances, so its checkpoint moved only by replay. Each
/// stall drive then re-read every record appended since, by every author, and a leaf
/// reactivated after a long seed re-read the whole seed behind its birth before serving a
/// read: per leaf, a span that grows with the log, so the seed grew superlinearly and
/// reads collapsed behind the replay permits.
/// </para>
/// <para>
/// The split already knows how to pass such a span without reading it: the consistent
/// cut (<see cref="IWalShardGrain.GetSplitCutAsync"/>) reads each partition's readable
/// head with every bound the leaf must have read past, in one locked step, and a leaf
/// whose read position is at or above those bounds and every close head, read in a view
/// taken after the cut, has read every record below the head it could own. The split
/// raises its sibling's hint, and its own read position, to that head. The stall drive
/// now does the same before it replays: the same cut read, the same view, the same guard
/// (<see cref="CutAdvanceTarget"/>), so where the cut lets the leaf pass the span it
/// replays nothing. Where it does not, the drive runs as before. A warm activation does
/// the same before its replay (<see cref="TryAdvanceActivationFromCutAsync"/>), since a
/// leaf deactivated during the seed runs no drive.
/// </para>
/// <para>
/// Cost: the cut is one call per partition, made only where a drive was about to make
/// more, and the scratch it reads into is one pair of arrays per activation, allocated on
/// the first cut advance.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The cut the latest cut advance read; per activation, reused.</summary>
    private WalSplitCut[]? _cutAdvanceScratch;

    /// <summary>The cut reads in flight for <see cref="_cutAdvanceScratch"/>; cleared after each read.</summary>
    private Task<WalSplitCut>[]? _cutAdvanceReads;

    /// <summary>
    /// The highest close head bearing on the leaf at <paramref name="partition"/>: its own
    /// marker's, and its shard marker's. Every advance that passes other authors' records
    /// must have read to one below it.
    /// </summary>
    private static long LiveAdvanceCloseHead(LiveAdvanceHandOff handOff, string? low, string? high, int partition) =>
        Math.Max(
            HandOffMarkerCore.RequiredHead(handOff.LeafMarker, low, high, partition),
            HandOffMarkerCore.HeadAt(handOff.ShardCloseHeads, partition));

    /// <summary>
    /// For the benchmark census (#6166), which close holds a cut at <paramref name="partition"/>:
    /// the leaf's own marker or the shard's bulk-switch closes, with the leaf's birth-close
    /// state and whether its range is still open at the tail - the two cases in which a leaf
    /// reads the shard's closes, which a later fence of the run may have raised to near the
    /// head. Called only when the diagnostic is enabled.
    /// </summary>
    private static string CloseHoldSource(LiveAdvanceHandOff handOff, string? low, string? high, int partition)
    {
        var fromShard = HandOffMarkerCore.HeadAt(handOff.ShardCloseHeads, partition)
            >= HandOffMarkerCore.RequiredHead(handOff.LeafMarker, low, high, partition);
        var birth = handOff.LeafMarker.BulkBirthClose switch
        {
            LeafHandOffState.BulkBirthCloseRecorded => "birth-recorded",
            LeafHandOffState.BulkBirthCloseRevoked => "birth-revoked",
            _ => "birth-none",
        };
        return string.Concat(fromShard ? ".shard." : ".leaf.", birth, high is null ? ".open-high" : ".bounded");
    }

    /// <summary>
    /// Stamps <paramref name="target"/> as partition <paramref name="partition"/>'s
    /// checkpoint. A <paramref name="live"/> stamp records the live advance's origin and
    /// is not counted as replay progress by the stall check; any other stamp is a read
    /// position the leaf has earned, as a replay's is.
    /// </summary>
    private async Task StampAdvanceAsync(int partition, long target, bool live)
    {
        var stampedFrom = GetCurrentCheckpointForPartition(partition);
        if (live)
        {
            _liveAdvanceStamp = (partition, target);
        }

        await StampCheckpointHintAsync(partition, target);
        _liveAdvanceStamp = null;
        if (live)
        {
            _checkpointLiveAdvancedSinceStallCheck += Math.Max(0, GetCurrentCheckpointForPartition(partition) - stampedFrom);
        }
    }

    /// <summary>
    /// Whether a cut read by <paramref name="reader"/> may raise a read position under
    /// <paramref name="view"/>, read after it: no hand-off is open on the leaf, and the
    /// reader carried every donor close the view shows pending.
    /// </summary>
    private bool IsCutUsable(LiveAdvanceHandOff? view, in WalAppendStamp reader, out LiveAdvanceHandOff handOff)
    {
        if (view is { Clear: true } clear
            && _appendFence is { } fence
            && fence.CarriesEveryPendingClose(in reader))
        {
            handOff = clear;
            return true;
        }

        handOff = default;
        return false;
    }

    /// <summary>
    /// The read position partition <paramref name="partition"/> may take from
    /// <paramref name="cut"/> - its head minus one - when <paramref name="current"/> is at or
    /// above every close head and every bound the cut reported (#5837, D4); otherwise -1,
    /// noting the catch-up read owed where the cut's bounds or concrete close heads alone
    /// hold it (#5851, W1-W5), which the coverage-lag tick dispatches.
    /// </summary>
    /// <param name="catchUp">The catch-up read's target when one is owed; otherwise -1.</param>
    private long CutAdvanceTarget(
        int partition,
        int partitions,
        long current,
        in WalSplitCut cut,
        LiveAdvanceHandOff handOff,
        string? low,
        string? high,
        out long catchUp)
    {
        var closeHead = LiveAdvanceCloseHead(handOff, low, high, partition);
        if (current >= closeHead - 1 && current >= Math.Max(cut.ForeignHigh, cut.UnstampedWatermark))
        {
            catchUp = -1;
            return cut.Head - 1;
        }

        catchUp = LeafLiveAdvanceCore.SplitCatchUpTarget(
            current: current,
            closeHead: closeHead,
            closesConcrete: AreCloseHeadsConcrete(handOff, low, high),
            boundPending: HandOffMarkerCore.HasPendingDonorBound(handOff.LeafMarker, low, high),
            foreignHigh: cut.ForeignHigh,
            watermark: cut.UnstampedWatermark);
        NoteReportedBoundCatchUp(partition, partitions, catchUp);
        return -1;
    }

    /// <summary>
    /// Reads every partition's consistent cut for the range the leaf owns now into
    /// <paramref name="into"/>, the calls issued together through <paramref name="reads"/>,
    /// which is cleared after. K2, K4 (#5851): the range is read in the same turn as the cut.
    /// </summary>
    private async Task ReadConsistentCutAsync(string treeId, WalAppendStamp reader, WalSplitCut[] into, Task<WalSplitCut>[] reads)
    {
        var low = state.State.LowKeyInclusive;
        var high = state.State.HighKeyExclusive;
        var started = AwaitDiagnostics.Enabled ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;
        try
        {
            for (var p = 0; p < into.Length; p++)
            {
                reads[p] = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{p}").GetSplitCutAsync(reader, low, high, CancellationToken.None);
            }

            for (var p = 0; p < into.Length; p++)
            {
                into[p] = await reads[p];
            }
        }
        finally
        {
            Array.Clear(reads);
            if (started != 0L)
            {
                // #6166: the cut's fan-out, queue included; its execution is a locked read.
                AwaitDiagnostics.Count("leaf.cut.fanout");
                AwaitDiagnostics.Add("leaf.cut.fanout.us", (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMicroseconds);
            }
        }
    }

    /// <summary>What a stall drive does after <see cref="TryAdvanceCheckpointFromCutAsync"/> (#6166).</summary>
    internal enum CutAdvanceOutcome
    {
        /// <summary>The cut could not be used: the drive replays to the head, as before.</summary>
        NotTaken,

        /// <summary>Every checkpointed partition stands at or above its cut head minus one: nothing is left to replay.</summary>
        Reached,

        /// <summary>
        /// A hand-off open on the shard's marker overlaps the leaf, or the hand-off view could
        /// not be read for a reason that clears on its own (an undecided descent while a bulk
        /// graft moves the shard's routing, a failed read). A replay now would be read again
        /// past what holds it, so the drive waits for the next stall check.
        /// </summary>
        Deferred,

        /// <summary>
        /// Every partition not at its cut head is held only by a read to a known target
        /// (<see cref="CutCatchUpBoundsForReplay"/>): the drive replays to those targets, never
        /// to the head, and the next stall check takes the cut.
        /// </summary>
        CatchUp,
    }

    /// <summary>The per-partition catch-up targets the latest cut advance found; per activation, reused; -1 where none.</summary>
    private long[]? _cutCatchUpBounds;

    /// <summary>
    /// The <see cref="ReplayReadCap"/> bound of a partition a capped catch-up owes nothing
    /// (#5941): the drive leaves it to the stall drive, and reads, probes and classifies
    /// nothing there.
    /// </summary>
    internal const long ReplayOutOfScope = long.MinValue;

    /// <summary>The catch-up targets <see cref="CutAdvanceOutcome.CatchUp"/> reported.</summary>
    internal long[]? CutCatchUpBoundsForReplay => _cutCatchUpBounds;

    /// <summary>
    /// Inclusive per-partition bounds one replay reads no further than (#6166); unset, it reads
    /// to the head. A cap only shortens the read, and the checkpoint moves only to what it
    /// read, so it never passes a record it did not read. A partition capped at
    /// <see cref="ReplayOutOfScope"/> is no part of the replay (#5941): it is neither probed,
    /// classified nor read.
    /// <para>
    /// The replay that computed it carries it as an argument, with its own copy of the bounds.
    /// Kept on the activation, it was read by whichever replay ran: an activation's replay
    /// skipped every partition an interleaved catch-up drive did not owe, then served reads
    /// without their records (issue #6982).
    /// </para>
    /// </summary>
    private readonly struct ReplayReadCap(long[]? bounds)
    {
        private readonly long[]? _bounds = (long[]?)bounds?.Clone();

        /// <summary>Whether the replay is capped at all.</summary>
        internal bool IsSet => _bounds is not null;

        /// <summary>
        /// A call waits for this drive, so it also reads what is stored above an append that is still open
        /// (issue #7097). No other drive does: see <see cref="IsMergedInto"/> for the harm it can do, which this
        /// one avoids.
        /// </summary>
        internal bool ReadsAboveGap { get; init; }

        /// <summary>
        /// The exclusive head the replay reads <paramref name="partition"/> to: <paramref name="head"/>,
        /// or one past the partition's bound, or zero - nothing to read - where it is out of scope.
        /// </summary>
        internal long HeadFor(int partition, long head)
        {
            if (_bounds is not { } bounds || partition >= bounds.Length)
                return head;

            var bound = bounds[partition];
            return bound == ReplayOutOfScope ? 0L
                : bound >= 0 && bound + 1 < head ? bound + 1
                : head;
        }

        /// <summary>Whether the capped catch-up leaves <paramref name="partition"/> out (#5941).</summary>
        internal bool IsOutOfScope(int partition) =>
            _bounds is { } bounds && partition < bounds.Length && bounds[partition] == ReplayOutOfScope;
    }

    /// <summary>
    /// The one partition that holds the commit and abort records this leaf's shard has logged: a
    /// shard's terminals are routed by its index, and a leaf keeps its shard for life. A batch over
    /// several shards has one in the partition of each other shard too. Called
    /// only where <see cref="IsLiveAdvanceOverlapExcluded"/> found the index set.
    /// </summary>
    private int CommitPartition(int partitions) => state.State.ShardIndex.GetValueOrDefault() % partitions;

    /// <summary>
    /// Advances each partition to its consistent cut's head where the cut and a view read
    /// after it prove the leaf has read every record below the head it could own (issue
    /// #6166); the guard is the split's (<see cref="CutAdvanceTarget"/>). Never on a write. A
    /// never-checkpointed partition reads from -1 and is judged by the same guard; a
    /// stale-latched one is left to the starvation drive.
    /// <para>
    /// The cut's bounds leave out commits and aborts, which is safe while no prepare is
    /// pending. An opening leaf cannot tell before it has read its prepares, so it passes its
    /// <see cref="CommitPartition"/> only where it passes every other partition too, and so
    /// has no unread prepare (#7005). Prepares its row still holds refuse the whole cut.
    /// </para>
    /// </summary>
    /// <param name="partitions">The tree's WAL partition count.</param>
    /// <param name="atActivation">
    /// The caller is the activation's replay (<see cref="TryAdvanceActivationFromCutAsync"/>):
    /// the cache holds no record an earlier activation appended above the checkpoint, so the
    /// cut is read for no activation, and every activation's records bound it.
    /// </param>
    /// <returns>What the drive that asked should do next.</returns>
    /// <param name="backlogGate">
    /// An activation's backlog gate (#6166): when non-negative, a cut whose heads leave at
    /// most this many offsets behind the leaf's checkpoints is read for its heads alone and
    /// declined as <c>backlog-under-gate</c>, before the view and the stamps.
    /// </param>
    internal async Task<CutAdvanceOutcome> TryAdvanceCheckpointFromCutAsync(int partitions, bool atActivation = false, long backlogGate = -1)
    {
        _cutHeadsRead = false;
        if (_liveAdvanceInFlight
            || !IsCutAdvanceQuiescent(atActivation)
            || _appendFence is not { } fence
            || !IsLiveAdvanceOverlapExcluded()
            || !IsPreArmGateOpen()
            || state.State.TreeId is not { Length: > 0 } treeId)
        {
            _cutDecline = _liveAdvanceInFlight ? "in-flight"
                : !IsCutAdvanceQuiescent(atActivation) ? "not-quiescent"
                : _appendFence is null ? "no-fence"
                : !IsLiveAdvanceOverlapExcluded() ? "overlap-not-excluded"
                : !IsPreArmGateOpen() ? "pre-arm-gate-closed"
                : "no-tree";
            return CutAdvanceOutcome.NotTaken;
        }

        _liveAdvanceInFlight = true;
        try
        {
            // #6166: an activation's cut, step by step, for the benchmark census.
            var step = atActivation ? AwaitDiagnostics.StartedAt() : 0;

            // #5851, LA4: a reader must carry every close the marker carries, or the view read
            // after the cut mismatches it and the cut is not usable (IsCutUsable). An
            // activation's first cut no longer reads the hand-off state first to learn them
            // (#6166): most markers carry none, and the read was a third of every first-touch
            // activation after a seed. The view after the cut records the closes on the fence,
            // so a cut that missed one is read once more with them, never used without them.
            var reReadForCloses = !_carriedClosesRead;
            if (_cutAdvanceScratch is not { } cut || cut.Length != partitions)
            {
                cut = _cutAdvanceScratch = new WalSplitCut[partitions];
                _cutAdvanceReads = new Task<WalSplitCut>[partitions];
                _cutCatchUpBounds = new long[partitions];
            }

            WalAppendStamp reader;
            LiveAdvanceHandOff handOff;
            while (true)
            {
                if (!fence.TryGetCutReader(out reader))
                {
                    _cutDecline = "no-reader";
                    return CutAdvanceOutcome.NotTaken;
                }

                if (atActivation)
                {
                    // No activation token: every activation's records are foreign to it, as a
                    // resumed close reads them (#5837, rule R).
                    reader = reader with { Activation = Guid.Empty };
                }

                try
                {
                    await ReadConsistentCutAsync(treeId, reader, cut, _cutAdvanceReads!);
                    AwaitDiagnostics.Elapsed("leaf.replay.cut.step.cut-read", "leaf.replay.cut.step.cut-read.us", step);
                    step = atActivation ? AwaitDiagnostics.StartedAt() : 0;
                    _cutHeadsRead = true;
                }
                catch (Exception ex)
                {
                    ResolveLogger()?.LogDebug(
                        ex,
                        "Leaf {LeafId}: could not read a consistent cut; its checkpoint advances by replay (#6166).",
                        context.GrainId);
                    _cutDecline = "cut-read-failed";
                    return CutAdvanceOutcome.NotTaken;
                }

                if (backlogGate >= 0)
                {
                    // #6166: the cut's heads are the readable heads a sweep probes, so the
                    // activation's backlog gate is judged here, before the view a small backlog
                    // would not repay.
                    long backlog = 0;
                    for (var p = 0; p < partitions; p++)
                    {
                        var checkpoint = GetCurrentCheckpointForPartition(p);
                        if (checkpoint >= 0 && cut[p].Head - 1 > checkpoint)
                            backlog += cut[p].Head - 1 - checkpoint;
                    }

                    if (backlog <= backlogGate)
                    {
                        _cutDecline = "backlog-under-gate";
                        return CutAdvanceOutcome.NotTaken;
                    }
                }

                // Read after the cut, so every record the cut's heads pass predates the view.
                var view = await ReadLiveAdvanceHandOffAsync();
                AwaitDiagnostics.Elapsed("leaf.replay.cut.step.view", "leaf.replay.cut.step.view.us", step);
                step = atActivation ? AwaitDiagnostics.StartedAt() : 0;
                if (IsCutUsable(view, in reader, out handOff))
                {
                    break;
                }

                if (reReadForCloses && view is { Clear: true } && _carriedClosesRead)
                {
                    // The view taught the fence the closes this reader did not carry.
                    reReadForCloses = false;
                    if (AwaitDiagnostics.Enabled)
                        AwaitDiagnostics.Count("leaf.cut.closes-reread");
                    continue;
                }

                _cutDecline = view is null ? (_handOffViewTransient ? "view-transient" : "view-unreachable")
                    : view.Value.ShardHeldOpen ? "shard-held-open"
                    : !view.Value.Clear ? "view-not-clear"
                    : "closes-not-carried";
                return view is { ShardHeldOpen: true } || (view is null && _handOffViewTransient)
                    ? CutAdvanceOutcome.Deferred
                    : CutAdvanceOutcome.NotTaken;
            }

            var low = state.State.LowKeyInclusive;
            var high = state.State.HighKeyExclusive;
            var bounds = _cutCatchUpBounds!;
            var reached = true;
            var boundedOnly = true;
            string? heldBy = null;
            var stamped = false;
            CutAdvanceOutcome? declined = null;

            // The stamps record their advances pending and the persist they make due is
            // made once, after the last (#6166). Stamped one by one, a cut over a bulk seed's
            // gap persisted the leaf, published its digest and reported its cursors once per
            // partition: P storage writes per activation and per stall drive.
            _deferringCutStampPersists = true;
            var commitPartition = CommitPartition(partitions);
            try
            {
                for (var i = 0; i < partitions; i++)
                {
                    // The commit partition comes last, once it is known whether another is held.
                    var p = i == partitions - 1 ? commitPartition : i < commitPartition ? i : i + 1;
                    bounds[p] = -1;

                    // Re-checked per partition: a stamp may await a persist, and a write or a
                    // prepare can interleave with it; an own append below the head must be
                    // applied before the head is passed.
                    if (!IsCutAdvanceQuiescent(atActivation))
                    {
                        _cutDecline = "not-quiescent-mid-cut";
                        declined = CutAdvanceOutcome.NotTaken;
                        break;
                    }

                    // A never-checkpointed partition's read position is -1: it has read
                    // every record below offset 0, so the guard applies to it as to any
                    // other, as the split's uplift and the model's FreeCommit apply it.
                    // Excluded, a leaf born or caught up while a partition was still empty
                    // replayed that whole partition on every drive and activation (#6166).
                    var current = GetCurrentCheckpointForPartition(p);
                    if (IsPartitionStaleLatched(p))
                    {
                        reached = false;
                        boundedOnly = false;
                        heldBy ??= "partition-stale-latched";
                        continue;
                    }

                    var target = CutAdvanceTarget(p, partitions, current, in cut[p], handOff, low, high, out var catchUp);
                    if (target < 0)
                    {
                        reached = false;
                        bounds[p] = catchUp;
                        boundedOnly &= catchUp > current;
                        if (heldBy is null && AwaitDiagnostics.Enabled)
                        {
                            var closeHead = LiveAdvanceCloseHead(handOff, low, high, p);
                            heldBy = (catchUp > current ? "catch-up-" : "unbounded-")
                                + (current < closeHead - 1 ? "close" + CloseHoldSource(handOff, low, high, p) : current < cut[p].ForeignHigh ? "foreign" : "watermark");
                        }

                        continue;
                    }

                    if (atActivation && p == commitPartition && !reached && target > current)
                    {
                        // A held partition may hold a prepare this opening has not read, and no
                        // bound names its commit (#7005). The bounded read leaves this partition
                        // alone; the cut after it finds the prepare pending, or passes both.
                        bounds[p] = ReplayOutOfScope;
                        _openingReport?.NoteCommitPartitionLeft();
                        continue;
                    }

                    bounds[p] = target > current ? target : current;
                    if (target > current)
                    {
                        if (atActivation)
                            _openingReport?.NoteCut(p, current, target);
                        else
                            LogCommitPartitionPassed(p, partitions, current, target, live: false);
                        await StampAdvanceAsync(p, target, live: false);
                        stamped = true;
                    }
                }
            }
            finally
            {
                _deferringCutStampPersists = false;
            }

            AwaitDiagnostics.Elapsed("leaf.replay.cut.step.stamps", "leaf.replay.cut.step.stamps.us", step);
            step = atActivation ? AwaitDiagnostics.StartedAt() : 0;
            if (stamped && IsResidualPendingCheckpointPersistDue(await GetOptionsAsync()))
            {
                await FlushPendingCheckpointAsync(persistEvenWithoutPendingAdvance: false);
                AwaitDiagnostics.Elapsed("leaf.replay.cut.step.flush", "leaf.replay.cut.step.flush.us", step);
            }

            if (declined is { } early)
            {
                return early;
            }

            _cutDecline = heldBy ?? "reached";
            return reached ? CutAdvanceOutcome.Reached
                : boundedOnly ? CutAdvanceOutcome.CatchUp
                : CutAdvanceOutcome.NotTaken;
        }
        finally
        {
            _liveAdvanceInFlight = false;
        }
    }

    /// <summary>
    /// At a warm activation, advances each checkpointed partition the consistent cut proves
    /// past (#6166) before the replay reads it. A leaf that applies no writes of its own and
    /// was deactivated during a long bulk seed otherwise re-read the whole seed behind its
    /// checkpoint before serving its first read, holding a replay permit throughout; the
    /// stall drive's cut never reached it, since a deactivated leaf runs no drive.
    /// <para>
    /// Runs only where it saves calls: the backlog the sweep probed, read in slices of
    /// <paramref name="sliceBudget"/>, must take more reads than the cut makes (one per
    /// partition and the hand-off view's two). A single-partition tree probes no head, so it
    /// never runs. Allocates nothing; the replay resumes from each partition's current checkpoint, which the cut's stamps raise.
    /// </para>
    /// </summary>
    /// <param name="sweep">The replay's sweep order, with the heads it probed.</param>
    /// <param name="partitions">The tree's WAL partition count.</param>
    /// <param name="sliceBudget">The replay's slice width.</param>
    /// <param name="allowCatchUp">
    /// Whether a catch-up the cut owes may cap this replay at its targets
    /// (<see cref="ReplayReadCap"/>), as a stall drive's does; the caller then takes the cut
    /// again once the capped read is done.
    /// </param>
    /// <param name="census">The activation's census scratch; <see langword="null"/> unless the diagnostic is enabled.</param>
    /// <returns>Whether the cut stamped any partition, and the cap the replay reads under.</returns>
    private async Task<(bool Advanced, ReplayReadCap ReadCap)> TryAdvanceActivationFromCutAsync(
        List<(int Partition, long? ProbedHead, WalSplitCut Cut)> sweep,
        int partitions,
        int sliceBudget,
        bool allowCatchUp,
        ActivationReplayCensus? census)
    {
        if (partitions <= 1)
        {
            CountCut(allowCatchUp, "single-partition", census);
            return default;
        }

        long backlog = 0;
        foreach (var (partition, probedHead, _) in sweep)
        {
            var checkpoint = GetCurrentCheckpointForPartition(partition);
            if (probedHead is { } head && checkpoint >= 0 && head - 1 > checkpoint)
            {
                backlog += head - 1 - checkpoint;
            }
        }

        if (backlog <= (long)Math.Max(1, sliceBudget) * (partitions + 2))
        {
            CountCut(allowCatchUp, "backlog-under-gate", census);
            return default;
        }

        // The fence exists once the writer is resolved; the cut is read for its closes.
        ResolveCommitLogWriter();
        var before = SumCurrentCheckpoints(partitions);
        ReplayReadCap readCap = default;
        using (AwaitDiagnostics.Begin("leaf.replay.cut", context.GrainId))
        {
            var outcome = await TryAdvanceCheckpointFromCutAsync(partitions, atActivation: true);
            CountCut(allowCatchUp, outcome, _cutDecline, census);
            if (outcome == CutAdvanceOutcome.CatchUp && allowCatchUp)
            {
                readCap = new ReplayReadCap(_cutCatchUpBounds);
            }
        }

        // A checkpoint only moves forward, so the sum rises exactly where one was stamped.
        return (SumCurrentCheckpoints(partitions) > before, readCap);
    }

    /// <summary>Whether the latest <see cref="TryAdvanceCheckpointFromCutAsync"/> read every partition's cut.</summary>
    private bool _cutHeadsRead;

    /// <summary>Test seam: <see cref="TryTakeActivationCutFirstAsync"/> with no census.</summary>
    internal async Task<(List<(int Partition, long? ProbedHead, WalSplitCut Cut)> Sweep, bool Advanced)?> TryTakeActivationCutFirstForTestAsync(int partitions, int sliceBudget) =>
        await TryTakeActivationCutFirstAsync(partitions, sliceBudget, census: null) is { } taken ? (taken.Sweep, taken.Advanced) : null;

    /// <summary>
    /// A warm activation's first cut, taken before any head probe (#6166): the cut reads every
    /// partition's readable head, one call to each WAL shard, where the sweep's probes made two
    /// calls to each for the same value. The sweep is then ordered from the cut's heads, and
    /// the backlog gate is judged on them after the read, before the view. On the 10M rig the
    /// probes were about a third of each first-touch activation after the seed.
    /// </summary>
    /// <returns>
    /// The sweep, whether the cut stamped any partition and the cap the replay reads under, or
    /// <see langword="null"/> when no cut was read, in which case the caller probes as before.
    /// </returns>
    private async Task<(List<(int Partition, long? ProbedHead, WalSplitCut Cut)> Sweep, bool Advanced, ReplayReadCap ReadCap)?> TryTakeActivationCutFirstAsync(
        int partitions, int sliceBudget, ActivationReplayCensus? census)
    {
        ResolveCommitLogWriter();
        var before = SumCurrentCheckpoints(partitions);
        CutAdvanceOutcome outcome;
        using (AwaitDiagnostics.Begin("leaf.replay.cut", context.GrainId))
        {
            outcome = await TryAdvanceCheckpointFromCutAsync(
                partitions, atActivation: true, backlogGate: (long)Math.Max(1, sliceBudget) * (partitions + 2));
        }

        if (_cutDecline == "backlog-under-gate")
            CountCut(firstPass: true, "backlog-under-gate", census);
        else
            CountCut(firstPass: true, outcome, _cutDecline, census);

        if (!_cutHeadsRead)
            return null;

        return (
            PassOneSweepFromCut(_cutAdvanceScratch!),
            SumCurrentCheckpoints(partitions) > before,
            outcome == CutAdvanceOutcome.CatchUp ? new ReplayReadCap(_cutCatchUpBounds) : default);
    }

    /// <summary>The sum of every partition's current checkpoint.</summary>
    private long SumCurrentCheckpoints(int partitions)
    {
        long sum = 0;
        for (var p = 0; p < partitions; p++)
        {
            sum += GetCurrentCheckpointForPartition(p);
        }

        return sum;
    }

    /// <summary>
    /// Why the latest <see cref="TryAdvanceCheckpointFromCutAsync"/> ended as it did, for the
    /// benchmark census (<see cref="AwaitDiagnostics.Count"/>); a constant, never allocated.
    /// </summary>
    private string _cutDecline = string.Empty;

    /// <summary>
    /// Counts an activation cut declined before it ran, on the benchmark census; a first
    /// pass also names the activation's class on <paramref name="census"/>.
    /// </summary>
    private static void CountCut(bool firstPass, string reason, ActivationReplayCensus? census = null)
    {
        if (AwaitDiagnostics.Enabled)
        {
            AwaitDiagnostics.Count(string.Concat(firstPass ? "leaf.replay.cut.first." : "leaf.replay.cut.final.", reason));
            if (firstPass && census is not null)
            {
                census.Class = reason;
            }
        }
    }

    /// <summary>
    /// Counts an activation cut's outcome and its reason on the benchmark census; a first
    /// pass also names the activation's class on <paramref name="census"/>.
    /// </summary>
    private static void CountCut(bool firstPass, CutAdvanceOutcome outcome, string reason, ActivationReplayCensus? census = null)
    {
        if (AwaitDiagnostics.Enabled)
        {
            var cutClass = string.Concat(outcome.ToString(), ".", reason);
            AwaitDiagnostics.Count(string.Concat(firstPass ? "leaf.replay.cut.first." : "leaf.replay.cut.final.", cutClass));
            if (firstPass && census is not null)
            {
                census.Class = cutClass;
            }
        }
    }

    /// <summary>
    /// Counts, on the benchmark census (#6166), where one partition of an activation's replay
    /// starts: the offsets it owes to the probed head (summed, and bucketed by power of two
    /// so the tail is visible), whether the partition was never persisted - a held birth hint
    /// (#5877, H2) or a leaf no capture covered - and whether a pending advance put the start
    /// past the persisted checkpoint. Called only when the diagnostic is enabled.
    /// </summary>
    private static void CountActivationReplayStart(ActivationCut pass, int partition, long persisted, long start, long? probedHead, ActivationReplayCensus? census)
    {
        var prefix = pass == ActivationCut.Final ? "leaf.replay.activation.final." : "leaf.replay.activation.first.";
        AwaitDiagnostics.Count(string.Concat(prefix, "partitions"));
        if (persisted < 0)
        {
            AwaitDiagnostics.Count(string.Concat(prefix, "never-persisted"));
            if (pass != ActivationCut.Final && census is not null)
            {
                census.NeverPersistedPartitions++;
            }
        }

        if (start > persisted)
        {
            AwaitDiagnostics.Count(string.Concat(prefix, "pending-ahead"));
        }

        if (probedHead is { } head)
        {
            var owed = Math.Max(0, head - 1 - start);
            AwaitDiagnostics.Add(string.Concat(prefix, "owed-offsets"), owed);
            if (pass != ActivationCut.Final && census is not null)
            {
                census.OwedOffsets += owed;
            }
            AwaitDiagnostics.Count(string.Concat(prefix, "owed.log2-", (owed == 0 ? 0 : 64 - System.Numerics.BitOperations.LeadingZeroCount((ulong)owed)).ToString(System.Globalization.CultureInfo.InvariantCulture)));
            if (owed > 4096)
            {
                // Which partition a heavy span owes: one shard whose cut head lags shows as one name.
                AwaitDiagnostics.Count(string.Concat(prefix, "owed-heavy.partition-", partition.ToString(System.Globalization.CultureInfo.InvariantCulture)));
                if (pass != ActivationCut.Final && census is not null)
                {
                    census.OwedHeavyPartitions++;
                }
            }
        }
    }

    /// <summary>
    /// One activation replay's benchmark census (#6166), attributed to its first cut's class:
    /// the offsets its passes actually read - a catch-up reads only to its close, where the
    /// owed counts measure to the head - the partitions that owed a heavy span, and the
    /// replay's elapsed time. Allocated once per activation replay, only when the diagnostic is
    /// enabled; otherwise the replay passes <see langword="null"/> and allocates nothing.
    /// </summary>
    private sealed class ActivationReplayCensus
    {
        /// <summary>A replay read past this many offsets, over every partition and pass, counts as heavy.</summary>
        internal const long HeavyReadOffsets = 65_536;

        private readonly long _started = System.Diagnostics.Stopwatch.GetTimestamp();
        private readonly long _slicesAtStart;
        private readonly long _sliceEntriesAtStart;
        private readonly long _sliceTicksAtStart;
        private readonly long _applyTicksAtStart;
        private readonly long _yieldTicksAtStart;
        private readonly long _ceilingFlushTicksAtStart;

        /// <summary>Starts the census from the leaf's running slice, entry and time counts.</summary>
        internal ActivationReplayCensus(long slicesRead, long sliceEntries, long sliceTicks, long applyTicks, long yieldTicks, long ceilingFlushTicks)
        {
            _slicesAtStart = slicesRead;
            _sliceEntriesAtStart = sliceEntries;
            _sliceTicksAtStart = sliceTicks;
            _applyTicksAtStart = applyTicks;
            _yieldTicksAtStart = yieldTicks;
            _ceilingFlushTicksAtStart = ceilingFlushTicks;
        }

        private static long TicksToMs(long ticks) => (long)(ticks * 1000.0 / System.Diagnostics.Stopwatch.Frequency);

        /// <summary>The per-partition steps of the replay loop the census times outside the slice loop.</summary>
        internal enum Step
        {
            /// <summary>The fall-off detector's classification.</summary>
            Classify,

            /// <summary>The whole partition replay call, its slice loop included.</summary>
            PartitionCall,

            /// <summary>The warm-cache proof's tail read.</summary>
            WarmProof,
        }

        private readonly long[] _stepTicks = new long[(int)Step.WarmProof + 1];

        /// <summary>Charges the time since <paramref name="started"/> (a stopwatch timestamp) to <paramref name="step"/>.</summary>
        internal void AddStep(Step step, long started) =>
            _stepTicks[(int)step] += System.Diagnostics.Stopwatch.GetTimestamp() - started;

        /// <summary>Where the replay's time went, by <see cref="Phase"/>, in stopwatch ticks.</summary>
        private readonly long[] _phaseTicks = new long[(int)Phase.Settle + 1];

        private long _lapStarted = System.Diagnostics.Stopwatch.GetTimestamp();

        /// <summary>The spans of an activation replay the census splits its time into.</summary>
        internal enum Phase
        {
            /// <summary>Options and the sweep's head probe of every partition.</summary>
            Sweep,

            /// <summary>The consistent cut, its view read and its stamps.</summary>
            Cut,

            /// <summary>A warm activation's queue wait for its permit, after its cut (issue #6166).</summary>
            Permit,

            /// <summary>The registry's shard map, the permit returned and queued for again around it.</summary>
            ShardMap,

            /// <summary>The per-partition loop: the fall-off check, the read and the warm proof.</summary>
            Partitions,

            /// <summary>The deferred terminals, the reconciliation and the flushes after the loop.</summary>
            Settle,
        }

        /// <summary>Charges the time since the last lap to <paramref name="phase"/>.</summary>
        internal void Lap(Phase phase)
        {
            var now = System.Diagnostics.Stopwatch.GetTimestamp();
            _phaseTicks[(int)phase] += now - _lapStarted;
            _lapStarted = now;
        }

        /// <summary>The first cut's outcome and reason, as its <c>leaf.replay.cut.first.*</c> name carries them.</summary>
        internal string? Class;

        /// <summary>The offsets read, summed over every partition and pass.</summary>
        internal long ReadOffsets;

        /// <summary>The partitions whose first pass owed more than 4096 offsets to the head.</summary>
        internal int OwedHeavyPartitions;

        /// <summary>
        /// The offsets the first pass owed to each partition's probed head, summed: the leaf's
        /// checkpoint lag at activation, in WAL offsets behind the head (#6917).
        /// </summary>
        internal long OwedOffsets;

        /// <summary>The partitions the first pass found never persisted (a held birth hint, or no capture).</summary>
        internal int NeverPersistedPartitions;

        /// <summary>Adds one partition's read span; a pass that read nothing adds nothing.</summary>
        internal void AddRead(long offsets)
        {
            if (offsets > 0)
            {
                ReadOffsets += offsets;
            }
        }

        /// <summary>
        /// Writes the replay's totals under <c>leaf.replay.activation.by-cut.{class}</c>, with
        /// the slices it read, the entries they returned, and the time spent reading them,
        /// applying entries, yielding the turn and flushing the ceiling between slices, from the
        /// leaf's running counts. Returns the same figures as one event detail (#6917), so the
        /// caller can tie them to its grain.
        /// </summary>
        internal string Report(long slicesRead, long sliceEntries, long sliceTicks, long applyTicks, long yieldTicks, long ceilingFlushTicks)
        {
            var prefix = string.Concat("leaf.replay.activation.by-cut.", Class ?? "unclassified");
            AwaitDiagnostics.Count(prefix);
            AwaitDiagnostics.Add(string.Concat(prefix, ".read-offsets"), ReadOffsets);
            AwaitDiagnostics.Add(string.Concat(prefix, ".slices"), slicesRead - _slicesAtStart);
            AwaitDiagnostics.Add(string.Concat(prefix, ".slice-entries"), sliceEntries - _sliceEntriesAtStart);
            AwaitDiagnostics.Add(string.Concat(prefix, ".slice-ms"), TicksToMs(sliceTicks - _sliceTicksAtStart));
            AwaitDiagnostics.Add(string.Concat(prefix, ".apply-ms"), TicksToMs(applyTicks - _applyTicksAtStart));
            AwaitDiagnostics.Add(string.Concat(prefix, ".yield-ms"), TicksToMs(yieldTicks - _yieldTicksAtStart));
            AwaitDiagnostics.Add(string.Concat(prefix, ".ceiling-flush-ms"), TicksToMs(ceilingFlushTicks - _ceilingFlushTicksAtStart));
            AwaitDiagnostics.Add(string.Concat(prefix, ".classify-ms"), TicksToMs(_stepTicks[(int)Step.Classify]));
            AwaitDiagnostics.Add(string.Concat(prefix, ".partition-call-ms"), TicksToMs(_stepTicks[(int)Step.PartitionCall]));
            AwaitDiagnostics.Add(string.Concat(prefix, ".warm-proof-ms"), TicksToMs(_stepTicks[(int)Step.WarmProof]));
            AwaitDiagnostics.Add(
                string.Concat(prefix, ".ms"),
                (long)System.Diagnostics.Stopwatch.GetElapsedTime(_started).TotalMilliseconds);
            if (ReadOffsets > HeavyReadOffsets)
            {
                AwaitDiagnostics.Count(string.Concat(prefix, ".read-heavy"));
            }

            for (var phase = Phase.Sweep; phase <= Phase.Settle; phase++)
            {
                var ticks = _phaseTicks[(int)phase];
                if (ticks > 0)
                {
                    AwaitDiagnostics.Add(
                        string.Concat(prefix, ".ms.", PhaseName(phase)),
                        (long)(ticks * 1000.0 / System.Diagnostics.Stopwatch.Frequency));
                }
            }

            if (OwedHeavyPartitions > 0)
            {
                AwaitDiagnostics.Add(string.Concat(prefix, ".owed-heavy-partitions"), OwedHeavyPartitions);
            }

            return string.Create(
                System.Globalization.CultureInfo.InvariantCulture,
                $"class={Class ?? "unclassified"} owed={OwedOffsets} read={ReadOffsets} slices={slicesRead - _slicesAtStart} entries={sliceEntries - _sliceEntriesAtStart} neverPersisted={NeverPersistedPartitions} replayMs={(long)System.Diagnostics.Stopwatch.GetElapsedTime(_started).TotalMilliseconds}");
        }
    }

    /// <summary>The census name of an activation replay phase.</summary>
    private static string PhaseName(ActivationReplayCensus.Phase phase) => phase switch
    {
        ActivationReplayCensus.Phase.Sweep => "sweep",
        ActivationReplayCensus.Phase.Cut => "cut",
        ActivationReplayCensus.Phase.Permit => "permit",
        ActivationReplayCensus.Phase.ShardMap => "shard-map",
        ActivationReplayCensus.Phase.Partitions => "partitions",
        _ => "settle",
    };

    /// <summary>Counts a stall drive's cut outcome and its reason on the benchmark census.</summary>
    private void CountDriveCut(CutAdvanceOutcome outcome)
    {
        if (AwaitDiagnostics.Enabled)
        {
            AwaitDiagnostics.Count(string.Concat("leaf.drive.cut.", outcome.ToString(), ".", _cutDecline));
        }
    }
}
