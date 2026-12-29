using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The replay barrier (issue #2871). WAL replay no longer runs <i>on</i> the leaf's
/// activation critical path; it runs behind a once-only guarded barrier that
/// <b>data operations</b> await, while the activation itself completes
/// immediately.
/// <para>
/// <b>Why the activation cannot own the replay.</b> Replay runs behind a
/// per-silo concurrency permit, so losing the race for a permit used to destroy
/// the whole activation. That one fact produced three separate symptoms: a
/// cancelled activation banks no snapshot, so its durable materialiser pin stays
/// at Zero and blocks its tree's WAL cursor floor; the remedy for a blocked pin
/// (the WAL GC blocked-leaf reactivation sweep, issues #2768 / #2870) has to make
/// a grain call into the very activation that cannot complete, so its
/// <c>GetTreeIdAsync()</c> probe times out; and no setting of the permit ceiling
/// avoids it, because too many permits exhausts the heap and too few queues past
/// the activation timeout, and both ends of the dial cancel activations.
/// </para>
/// <para>
/// <b>The barrier is STARTED by the activation, not by the first data operation, and
/// that distinction is load-bearing.</b> A purely lazy barrier - replay runs only
/// when a data operation arrives - satisfies every acceptance criterion #2871
/// wrote down and still leaves WAL GC blocked: the sweep's remedy works by
/// causing the leaf to <i>activate and repair itself</i>, and the probe is only
/// the trigger. Under a lazy barrier the probe would return instantly, the sweep's
/// <c>undelivered</c> arm would fall to zero and <c>completed</c> would rise,
/// while <c>healed</c> stayed at zero forever - the metric would read fixed while
/// nothing was reclaimed. It is the main case rather than an edge case, because a
/// quiesced tree (issue #2692) is precisely one where the data operation that
/// would trigger a lazy replay is the thing that never arrives. So the activation
/// arms the barrier and returns; the repair still runs on a touch alone.
/// </para>
/// <para>
/// <b>Failure is re-armable, never terminal.</b> A barrier task that faults or is
/// cancelled clears itself, so the next data operation - or the next WAL GC touch
/// - starts a fresh replay. A permanently faulted barrier would recreate the wedge
/// this issue exists to remove, with extra steps. The failing request sees the
/// fault; the activation stays usable.
/// </para>
/// <para>
/// <b>Failure is also observable.</b> Moving replay off the activation path
/// trades a loud failure (a destroyed activation) for a quiet one (a live,
/// healthy-looking activation whose data operations hang), so every terminal
/// state of the barrier is counted on
/// <see cref="LatticeMetrics.LeafReplayBarrierOutcomes"/>, zero-primed when the barrier
/// is armed so a zero on <c>faulted</c> is a measured zero rather than an
/// unpublished series.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The in-flight (or completed) replay for this activation, or
    /// <see langword="null"/> when no replay is armed - which is the state after
    /// a fault, a cancellation, or a retirement.
    /// </summary>
    private Task? _replayBarrier;

    /// <summary>
    /// Set once the barrier has completed successfully, so the overwhelmingly common
    /// case (every data operation after the first replay) costs one field read and
    /// allocates nothing.
    /// </summary>
    private bool _replayBarrierSatisfied;

    /// <summary>
    /// Cancels the in-flight replay when the activation goes away, or when an
    /// operation supersedes the replay outright
    /// (<see cref="ClearGrainStateAsync"/>, <see cref="RebuildProjectionFromWalAsync"/>).
    /// </summary>
    private CancellationTokenSource? _replayBarrierCts;

    /// <summary>What callers' waits for the replay, and the time it has stood still, are measured with. A test sets it by hand.</summary>
    internal TimeProvider ReplayBarrierClock { get; set; } = TimeProvider.System;

    /// <summary>
    /// Time on <see cref="ReplayBarrierClock"/> when the current replay was armed, so a
    /// request whose wait budget fires can tell a replay merely queued behind a busy
    /// permit gate from one parked for many budgets (issue #6447).
    /// </summary>
    private long _replayBarrierArmedAt;

    /// <summary>
    /// Time on <see cref="ReplayBarrierClock"/> when the replay last moved on, or was armed
    /// (issue #7011). A replay is given up for the time it has stood still, never for its
    /// age: while the leaf's list of deferred records is full a replay that is cut keeps
    /// next to nothing, so one that needs longer than the age allowed never opened the leaf.
    /// It ends, because the log it reads ends at the heads it took when it started.
    /// </summary>
    private long _replayBarrierProgressAt;

    /// <summary>
    /// Notes that the replay moved on: it was given its permit, read a slice, came to the next
    /// record to apply, or heard from the registry how a batch stands.
    /// </summary>
    private void NoteReplayBarrierProgress() => _replayBarrierProgressAt = ReplayBarrierClock.GetTimestamp();

    /// <summary>
    /// How many <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> periods a
    /// replay may stand still before a request whose budget fires abandons it and
    /// lets the next request re-arm it (issues #6447, #7011).
    /// </summary>
    internal const int ReplayBarrierAbandonMultiple = 4;

    /// <summary>
    /// The admitted replay a range read has already refused once as stalled (issue
    /// #6695). A second stalled refusal of the same replay abandons it, so a replay
    /// wedged on a dependency lost with a silo is re-armed against the surviving
    /// activations instead of refusing every range read until the abandon multiple.
    /// </summary>
    private Task? _replayStallRefusedBarrier;

    /// <summary>
    /// Set once a replay on this activation has stalled out a range read's wait
    /// budget or failed transiently, and cleared when a replay completes (issue
    /// #6691). While set, a range read does not wait a fresh budget on a
    /// re-armed replay: the replay that preceded it already cost a caller one,
    /// and the scan's retry layers would otherwise wait it again per attempt.
    /// </summary>
    private bool _replayRangeWaitSpent;

    /// <summary>
    /// Set once an operation has waited a whole budget for this leaf to open, and cleared when it
    /// is open (issue #7015). Calls to a leaf, and most calls to its shard root, are served one at
    /// a time, so a wait per call would keep the other leaves of the shard from being read.
    /// </summary>
    private bool _replayWaitSpent;

    /// <summary>
    /// Set when the replay has been deliberately retired for the remainder of this
    /// activation, because the state it would rebuild has been discarded. Distinct
    /// from <see cref="_replayBarrierSatisfied"/>: nothing replayed, and nothing
    /// should.
    /// </summary>
    private bool _replayBarrierRetired;

    /// <summary>
    /// The silo's stop-routing latch (issue #5100), resolved once per activation.
    /// <see langword="null"/> on a directly constructed grain or a host that does
    /// not register one, in which case no coordinator call is ever skipped.
    /// </summary>
    private SiloStopRoutingLatch? _stopRoutingLatch;

    /// <summary>Whether <see cref="_stopRoutingLatch"/> has been resolved.</summary>
    private bool _stopRoutingLatchResolved;

    /// <summary>
    /// Resolves the silo's stop-routing latch, caching the result. Never throws.
    /// </summary>
    private SiloStopRoutingLatch? ResolveStopRoutingLatch()
    {
        if (_stopRoutingLatchResolved)
            return _stopRoutingLatch;

        try
        {
            _stopRoutingLatch = context.ActivationServices?.GetService<SiloStopRoutingLatch>();
        }
        catch
        {
            _stopRoutingLatch = null;
        }

        _stopRoutingLatchResolved = true;
        return _stopRoutingLatch;
    }

    /// <summary>
    /// Whether this silo is stopping and the replay coordinator grain type has
    /// already been proven unplaceable cluster-wide, so any coordinator call can
    /// only fail (issue #5100).
    /// </summary>
    private bool IsReplayCoordinatorWithdrawn()
        => ResolveStopRoutingLatch()?.IsWithdrawn(StopRoutedGrainType.ReplayCoordinator) == true;

    /// <summary>
    /// Throws <see cref="OperationCanceledException"/> in place of a replay
    /// coordinator call that could only fail because the coordinator type is
    /// withdrawn and this silo is stopping (issue #5100). Replay treats a
    /// cancellation as the silo-stop outcome it is: the waiting request fails,
    /// the barrier disarms, and no fault warning is logged.
    /// </summary>
    private void ThrowIfReplayCoordinatorWithdrawn()
    {
        if (IsReplayCoordinatorWithdrawn())
        {
            throw new OperationCanceledException(
                "The replay coordinator grain type is no longer hosted by any active silo and this silo is stopping (issue #5100).");
        }
    }

    /// <summary>
    /// Offers a replay coordinator call's fault to the stop-routing latch, so a
    /// catalog-withdrawal fault during a stop stops every later coordinator call
    /// from this silo. Never throws.
    /// </summary>
    private void ObserveReplayCoordinatorFault(Exception fault)
    {
        try
        {
            ResolveStopRoutingLatch()?.Observe(StopRoutedGrainType.ReplayCoordinator, fault);
        }
        catch
        {
            // Observation must never replace the fault being handled.
        }
    }

    /// <summary>
    /// Set by <see cref="EnsureReplayStarted"/> and never cleared, recording that
    /// <b>this activation requires a replay</b> - as distinct from
    /// <see cref="_replayBarrier"/>, which is merely the attempt currently in
    /// flight and is nulled whenever an attempt fails.
    /// </summary>
    /// <remarks>
    /// <para>
    /// It is what lets a failed replay be re-armed by the next request without
    /// letting a request <i>invent</i> a replay that was never armed. Those two
    /// states are otherwise indistinguishable: both present as
    /// <c>_replayBarrier is null</c>, and conflating them is a bug in whichever
    /// direction it is resolved. Treat a null barrier as "nothing to wait for" and
    /// a request arriving after a faulted replay reads an unreplayed projection -
    /// the silent wrong-data hole this issue's acceptance criteria are built
    /// around. Treat it as "arm one" and a grain whose activation hook never ran
    /// starts a replay nobody asked for.
    /// </para>
    /// <para>
    /// The second case is not hypothetical, and it is not only a test artefact.
    /// Orleans guarantees the activation hook runs before any request reaches the
    /// grain, so in a silo the flag is always set by the time a data operation
    /// arrives and this condition never fires. Off that path - a directly
    /// constructed grain - the old code ran no replay either, because the replay
    /// WAS the activation hook. Keying on the flag preserves that exactly, rather
    /// than making every construction of the type start WAL traffic.
    /// </para>
    /// </remarks>
    private bool _replayBarrierArmed;

    /// <summary>
    /// <see langword="true"/> while this activation's cache does not provably hold
    /// every row through its projection checkpoint, so the checkpoint is not an
    /// honest snapshot-coverage claim (issue #4451). Set when a replay is armed;
    /// cleared once the replay's start decision anchors the cache on a snapshot
    /// rehydrate or a pre-populated cache, or once a cold rebuild converges.
    /// </summary>
    /// <remarks>
    /// While it is set, an ordinary capture is routed through cold-progress
    /// banking (<see cref="TryBankColdReplayProgressAsync"/>), whose claim is the
    /// re-read frontier - what the cache actually holds - and is declined when
    /// there is nothing honest to bank. Stamping the checkpoint instead is what
    /// let a capture mid cold rebuild claim coverage over rows it did not carry,
    /// licensing the WAL GC to trim the only copy of them.
    /// </remarks>
    private bool _cacheUnanchored;

    /// <summary>
    /// Whether this activation's cache has ever been complete: loaded from a snapshot, or
    /// rebuilt in full. Unlike <see cref="_cacheUnanchored"/> it survives a re-armed replay.
    /// Only a cache that was complete may be kept in place of a snapshot (issue #6985): rows
    /// alone do not prove it, since a partial replay leaves some too.
    /// </summary>
    private bool _cacheAnchored;

    /// <summary>
    /// <see langword="true"/> from the moment this activation's replay chooses a
    /// cold rebuild until that rebuild converges (issue #4467). A cold rebuild that
    /// faults part-way leaves a partial cache behind, and a non-empty cache would
    /// otherwise pass for an anchor: the re-armed replay would resume warm from the
    /// persisted checkpoint and never rebuild the rows between its re-read frontier
    /// and that checkpoint. While this is set the replay stays cold.
    /// </summary>
    private bool _coldRebuildPending;

    /// <summary>
    /// Each partition's persisted checkpoint at the moment this activation's
    /// replay first chose a cold rebuild, or <see langword="null"/> when no cold
    /// rebuild is pending. Read by <see cref="BuildUnanchoredCoverage"/>: a
    /// checkpoint at or below this value is one the rebuild has not yet re-read
    /// through, so it is not an honest coverage claim (issue #4451).
    /// </summary>
    private long[]? _coldRebuildEntryCheckpoints;

    /// <summary>
    /// Test seam: <see langword="true"/> while a replay is armed and has not yet
    /// completed. Exists so a test asserting that a metadata getter answers
    /// "while a replay is pending" can establish that the replay really <i>is</i>
    /// pending at the moment of the call, rather than passing against a leaf with
    /// nothing to replay.
    /// </summary>
    internal bool IsReplayPending
        => !_replayBarrierSatisfied && !_replayBarrierRetired && _replayBarrier is { IsCompleted: false };

    /// <summary>
    /// Test seam: the armed replay task, so a test can wait for the background
    /// replay to settle without racing it through a data operation (which would
    /// await the barrier and so could not observe the pending state it is asserting).
    /// </summary>
    internal Task? ReplayBarrierForTest => _replayBarrier;

    /// <summary>
    /// Arms the replay if it is not already armed, and returns <b>without waiting
    /// for it</b>. Never throws.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Called from the activation hook, and from <see cref="GetTreeIdAsync"/> -
    /// the WAL GC sweep's probe. The second call site is what makes the sweep's
    /// remedy work on a leaf whose previous replay faulted: the touch re-arms it.
    /// It is a deliberate side effect on a getter, and it is the narrow one that
    /// matters, because a touch whose only purpose is to cause the repair would
    /// otherwise cause nothing at all.
    /// </para>
    /// <para>
    /// The task is started on the grain's own scheduler, so its continuations are
    /// ordinary grain turns that interleave with requests at await points rather
    /// than running concurrently with them. The leaf stays single-threaded.
    /// </para>
    /// </remarks>
    private void EnsureReplayStarted()
    {
        _replayBarrierArmed = true;

        if (_replayBarrierSatisfied || _replayBarrierRetired || _openingGivenUp || _replayBarrier is not null)
            return;

        var cts = new CancellationTokenSource();
        _replayBarrierCts = cts;
        _replayRetainedSignal = null;
        _leavesPassed = null;
        _replayBarrierArmedAt = ReplayBarrierClock.GetTimestamp();
        NoteReplayBarrierProgress();

        // Until this replay's start decision anchors the cache - a snapshot
        // rehydrate, a pre-populated cache, or a converged cold rebuild - the
        // checkpoint says nothing about what the cache holds (issue #4451).
        // Set synchronously, before the replay's first turn, so no capture can
        // slip into the window between arming and deciding.
        _cacheUnanchored = true;

        LatticeMetrics.PrimeReplayBarrierOutcomes(state.State.TreeId);

        // Started, deliberately not awaited: this is the whole point of the
        // change. The fault is observed twice over - by whoever awaits the barrier,
        // and by the continuation below - so a replay nobody is waiting on cannot
        // become an unobserved task exception.
        var earlier = _openingAttempts is { IsCompleted: false } running ? running : null;
        var barrier = RunReplayBarrierAsync(earlier, cts.Token);
        _replayBarrier = barrier;
        _openingAttempts = earlier is null ? barrier : Task.WhenAll(earlier, barrier);

        _ = barrier.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        if (earlier is not null)
        {
            _ = _openingAttempts.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    /// <summary>
    /// Awaited by every data-path entry point before it reads or writes the
    /// projection. Completes immediately once the replay has been applied.
    /// </summary>
    /// <remarks>
    /// A <see cref="ValueTask"/> rather than a <see cref="Task"/> so the satisfied
    /// path - which is every call after the first replay - allocates nothing.
    /// </remarks>
    /// <param name="refuseWhileParkedForPermit">
    /// True for a range read (issue #6523): a scan walks cold leaves one after
    /// another, so waiting inline at each for a replay parked in the permit queue
    /// compounds into a non-retryable caller timeout. Such a read is refused fast
    /// instead. Every other entry point keeps the single bounded wait.
    /// </param>
    /// <param name="refuseOnceWaitSpent">
    /// True for an operation on given keys that a caller of the tree asks for: once one wait
    /// has run out, it is refused at once until the leaf is open (issue #7015). The steps of
    /// splits, merges and batches keep their wait, because some give up after a few attempts.
    /// </param>
    private ValueTask AwaitReplayBarrierAsync(bool refuseWhileParkedForPermit = false, bool refuseOnceWaitSpent = false)
    {
        // A leaf with no state row that was not reached through a path creating
        // it may be one whose row was lost, and has nothing to serve but an empty
        // cache; it fails closed rather than report every key it held absent
        // (issue #4654).
        if (IsUnadmittedRowlessActivation)
            return new ValueTask(AwaitAdmissionThenReplayBarrierAsync());

        // _replayBarrierArmed, NOT _replayBarrier: a faulted replay nulls the
        // latter, and the next request must re-arm rather than sail past it.
        if (_replayBarrierSatisfied || _replayBarrierRetired || !_replayBarrierArmed)
            return ValueTask.CompletedTask;

        return new ValueTask(JoinReplayBarrierAsync(refuseWhileParkedForPermit, refuseOnceWaitSpent));
    }

    /// <summary>
    /// The door of every write of one key: <see cref="AwaitReplayBarrierAsync"/>, before the leaf does anything. Its refusal
    /// says so (<see cref="LatticeSaturatedException.NothingApplied"/>), and the router may send the write again.
    /// </summary>
    private ValueTask AwaitReplayBarrierForWriteAsync()
    {
        var open = AwaitReplayBarrierAsync(refuseOnceWaitSpent: true);
        return open.IsCompletedSuccessfully ? open : MarkRefusalAsync(open);

        static async ValueTask MarkRefusalAsync(ValueTask open)
        {
            try
            {
                await open;
            }
            catch (LatticeSaturatedException refused)
            {
                refused.NothingApplied = true;
                throw;
            }
        }
    }

    /// <summary>
    /// The slow half of <see cref="AwaitReplayBarrierAsync"/>: arms the replay if it
    /// is not armed, waits for it, and - on a failure - disarms it so the next
    /// request re-attempts rather than inheriting a dead barrier.
    /// </summary>
    private async Task JoinReplayBarrierAsync(bool refuseWhileParkedForPermit, bool refuseOnceWaitSpent)
    {
        // Read before the barrier is captured, so no await separates the
        // capture from the wait (issue #6447).
        var budget = (await GetOptionsAsync()).LeafReplayBarrierWaitBudget;

        if (_openingGivenUp)
            throw CreateOpeningGivenUpRefusal();

        var repeated = LatticeOpeningLeafContext.TakeRepeated();
        EnsureReplayStarted();

        var barrier = _replayBarrier;
        if (barrier is null)
            return;

        // A retained replay keeps its gate position but has not been admitted
        // (issue #6006): a caller is refused fast rather than waiting behind it,
        // and the barrier stays armed so the replay keeps its place.
        if (_replayRetention is { } retained)
            throw retained.Create();

        // Issue #6523. A range read refuses an ordinary replay parked in the
        // permit queue too: waiting for it inline holds this non-reentrant turn,
        // and a range walk visiting several such leaves in sequence outlives
        // its caller's deadline and fails as a non-retryable timeout. A point
        // read waits once, within its budget, as before.
        if (refuseWhileParkedForPermit && _replayParkedForPermit)
            throw CreateParkedForPermitRefusal();

        // Issue #6691. The same holds for an ADMITTED replay that is stalled - a
        // WAL slice read failing at its deadline under storage back-pressure. A
        // replay already pending for a whole wait budget has had a caller wait it
        // out; another inline wait would only repeat that, once per cold leaf and
        // once per retry of the walk, so a range read is refused at once.
        if (refuseWhileParkedForPermit && !barrier.IsCompleted
            && ReplayBarrierClock.GetElapsedTime(_replayBarrierArmedAt) is var stalledFor && stalledFor >= budget)
        {
            // Keep the abandon rule a waiting request would have applied, so a
            // range-only workload still re-arms a replay parked for good. Issue
            // #6695: an admitted replay already refused once as stalled is
            // abandoned on the next refusal too. Its dependency calls may be
            // routed to a silo that died, and range reads - every authorized
            // request's membership walk among them - must not be refused for
            // several budgets while it waits that out. Only admitted replays
            // reach here, so a replay queued for a permit keeps its position. One
            // that still moves is slow rather than lost, and is kept (issue #7011).
            var stillFor = ReplayBarrierClock.GetElapsedTime(_replayBarrierProgressAt);
            var abandonStalled = stillFor >= budget * ReplayBarrierAbandonMultiple
                || (stillFor >= budget && ReferenceEquals(_replayStallRefusedBarrier, barrier));
            if (abandonStalled)
            {
                _replayStallRefusedBarrier = null;
                GiveUpReplay(stillFor >= budget * ReplayBarrierAbandonMultiple ? "four wait budgets" : "second range read");
            }
            else
            {
                _replayStallRefusedBarrier = barrier;
            }

            _replayRangeWaitSpent = true;
            throw CreateStalledReplayRefusal(stalledFor, abandonStalled);
        }

        // Issue #6691 recurrence. A replay re-armed after an abandon or a
        // transient fault is young, so the check above does not fire, and each
        // ShardActivationRetry attempt of the walk waited a fresh budget on it.
        // Attempt one waiting, attempt two abandoning and attempt three waiting
        // again outlived the 30 s grain call, so the cursor timed out with no
        // page. The re-armed replay keeps running in the background; the range
        // read is refused at once.
        if (refuseWhileParkedForPermit && _replayRangeWaitSpent && !barrier.IsCompleted)
            throw CreateRearmedReplayRefusal(ReplayBarrierClock.GetElapsedTime(_replayBarrierArmedAt));

        if (refuseOnceWaitSpent && (_replayWaitSpent || repeated) && !barrier.IsCompleted)
        {
            // Nobody waits here any more, so the rule for a replay that stands still applies here.
            var pendingFor = ReplayBarrierClock.GetElapsedTime(_replayBarrierArmedAt);
            var givenUp = ReplayBarrierClock.GetElapsedTime(_replayBarrierProgressAt) >= budget * ReplayBarrierAbandonMultiple;
            if (givenUp)
                GiveUpReplay("four wait budgets");
            throw CreateWaitSpentRefusal(pendingFor, givenUp);
        }

        // Wait on the barrier's OWN cancellation token rather than on the replay
        // task alone. Awaiting the task by itself makes acceptance criterion 3 -
        // "a cancelled wait fails the request and leaves the activation usable" -
        // conditional on every await inside the replay being prompt about its
        // token, because a replay parked in an await that ignores cancellation
        // keeps its waiters parked with it however long that await runs. That is
        // the same shape of wedge this issue exists to remove, merely moved from
        // the activation to the request, and the awaits below reach host-supplied
        // storage whose cancellation behaviour is not ours to assume. WaitAsync
        // fails the waiter at the moment of cancellation and leaves the replay
        // task itself untouched, so the guarantee is structural rather than
        // inherited from the least cooperative call on the replay path.
        CancellationToken cancellation;
        try
        {
            cancellation = _replayBarrierCts?.Token ?? CancellationToken.None;
        }
        catch (ObjectDisposedException)
        {
            // The source was cancelled and disposed between the two reads, which
            // means cancellation has already happened.
            cancellation = new CancellationToken(canceled: true);
        }

        // Issue #6447. The activation-lifetime token alone leaves the wait
        // unbounded: a replay parked in its permit wait parks this request, and,
        // because leaf calls do not interleave, every request queued behind it,
        // for as long as the activation lives. The budget bounds each request.
        using var expiry = new CancellationTokenSource(budget, ReplayBarrierClock);
        using var budgetCts = CancellationTokenSource.CreateLinkedTokenSource(cancellation, expiry.Token);

        RetainedReplayRefusal? retainedWhileWaiting = null;
        var parkedWhileWaiting = false;
        try
        {
            using var awaitDiag = AwaitDiagnostics.Begin("leaf.replay-wait", context.GrainId, "tree=" + state.State.TreeId);

            // Woken as well when the replay becomes retained, or parks in the
            // permit queue (issue #6523), so a caller already waiting is refused
            // at once rather than waiting out the queue.
            var retainedSignal = (_replayRetainedSignal ??= new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            var first = await Task.WhenAny(barrier, retainedSignal).WaitAsync(budgetCts.Token);
            if (!ReferenceEquals(first, barrier) && _replayRetention is { } retainedNow)
                retainedWhileWaiting = retainedNow;
            else if (!ReferenceEquals(first, barrier) && refuseWhileParkedForPermit && _replayParkedForPermit)
                parkedWhileWaiting = true;
            else
                await barrier.WaitAsync(budgetCts.Token);
        }
        catch (OperationCanceledException ex) when (!cancellation.IsCancellationRequested && budgetCts.IsCancellationRequested)
        {
            // The budget fired, not the activation-lifetime token. The request
            // fails; the replay keeps running and keeps its gate position, because
            // cancelling a replay that is merely queued behind a busy gate would
            // send it to the back of the queue on every expiry and could starve it
            // for ever. Only a replay that has stood still for longer than
            // ReplayBarrierAbandonMultiple budgets is treated as parked: it is
            // cancelled and disarmed so the next request arms a fresh one. Replay
            // application is idempotent, so the abandoned attempt costs only work.
            _replayWaitSpent = !_replayBarrierSatisfied;
            var pending = ReplayBarrierClock.GetElapsedTime(_replayBarrierArmedAt);
            var abandoned = ReferenceEquals(_replayBarrier, barrier)
                && ReplayBarrierClock.GetElapsedTime(_replayBarrierProgressAt) >= budget * ReplayBarrierAbandonMultiple;
            if (abandoned)
                GiveUpReplay("four wait budgets");

            // Issue #6691. A range read surfaces the expiry as retryable
            // saturation: the read is side-effect free, so the refusal is safe to
            // retry, whereas a timeout reaches the client as an unknown outcome.
            if (refuseWhileParkedForPermit)
            {
                // Issue #6695: this refusal counts as the replay's first stalled
                // refusal, so the next range read abandons it if it is still pending.
                if (!abandoned && ReferenceEquals(_replayBarrier, barrier))
                    _replayStallRefusedBarrier = barrier;

                _replayRangeWaitSpent = true;
                throw CreateStalledReplayRefusal(pending, abandoned);
            }

            // Issue #6865. A point operation reaches the same expiry. Every leaf entry
            // that awaits the barrier does so before it applies or stages anything, so
            // a write has not been applied: refuse it as retryable saturation, carrying
            // the deadline, rather than a bare timeout the caller cannot tell from an
            // unknown outcome. The #6695 stalled-refusal bookkeeping stays scoped to
            // range reads; the abandon rule above is unchanged.
            throw CreatePointReplayTimeoutRefusal(new TimeoutException(
                $"Leaf '{context.GrainId}' of tree '{state.State.TreeId}' waited longer than {budget} " +
                $"(LeafReplayBarrierWaitBudget) for its WAL replay, pending for {pending}" +
                (abandoned ? "; the replay was abandoned and the next request re-arms it." : "; the replay is still running."),
                ex));
        }
        catch
        {
            // Disarm, so the NEXT request re-arms a fresh replay. The alternative
            // - leaving the barrier permanently faulted - would wedge every data
            // operation on this activation for as long as it lived, which is the
            // condition this issue exists to remove rather than to relocate.
            //
            // Guarded on identity so a request that lost a race and is observing
            // an already-superseded barrier cannot disarm its replacement.
            //
            // On the cancellation path this can disarm a replay that is still
            // running, so a later request arms a second one alongside it. That is
            // deliberate and bounded: cancellation comes only from deactivation or
            // from retirement, and retirement short-circuits the wait entirely, so
            // in production nothing re-arms afterwards. Where it can happen, replay
            // application is idempotent - entries are merged, not appended - so the
            // cost is duplicated work rather than a wrong projection, and it is the
            // cheaper side of the trade against leaving the activation unusable.
            if (ReferenceEquals(_replayBarrier, barrier))
                _replayBarrier = null;

            // Issue #6447. A slice read that outlived its per-read deadline is a
            // transient stall of the WAL path, not a replay fault: surface it as
            // retriable saturation. The deadline exception is internal and
            // unserializable, so its text is folded in rather than nested.
            if (barrier.Exception?.InnerException is ReplaySliceReadDeadlineExceededException deadlineExceeded)
            {
                _replayRangeWaitSpent = true;
                throw new LatticeSaturatedException(
                    $"Leaf '{context.GrainId}' could not complete its WAL replay: {deadlineExceeded.Message} " +
                    "The next request re-arms the replay.",
                    state.State.TreeId ?? string.Empty,
                    LatticeSaturationSource.ReplayPermitAdmission);
            }

            // Issue #6497. After a silo loss the replay's dependency calls (the
            // snapshot load, the coordinator reads) fail on activations cancelled
            // or stranded on the dead silo. That is the same transient condition:
            // the barrier is already disarmed, so surface retriable saturation and
            // let the next request re-arm at once rather than failing as Internal.
            // On a stopping host the cancelled surface is deliberate (the stop
            // routing latch short-circuits the replay), so it is kept as is.
            if (!cancellation.IsCancellationRequested
                && ResolveStopRoutingLatch()?.IsStopping != true
                && (barrier.IsCanceled || IsTransientReplayDependencyFault(barrier.Exception?.InnerException)))
            {
                var cause = barrier.Exception?.InnerException is { } fault
                    ? DescribeTransientReplayDependencyFault(fault)
                    : "a dependency call was cancelled";
                _replayRangeWaitSpent = true;
                throw new LatticeSaturatedException(
                    $"Leaf '{context.GrainId}' could not complete its WAL replay: {cause}. " +
                    "The next request re-arms the replay.",
                    state.State.TreeId ?? string.Empty,
                    LatticeSaturationSource.ReplayPermitAdmission);
            }

            // Fails THIS REQUEST and leaves the activation usable (#2871
            // acceptance criterion 3).
            throw;
        }

        // Outside the disarming catch: a retained replay is still the live one.
        if (retainedWhileWaiting is not null)
            throw retainedWhileWaiting.Create();

        // Likewise a replay that parked in the permit queue keeps its place.
        if (parkedWhileWaiting)
            throw CreateParkedForPermitRefusal();
    }

    /// <summary>Cancels the replay for a caller, so that the next request starts another, and says why.</summary>
    private void GiveUpReplay(string rule)
    {
        var stoodStill = ReplayBarrierClock.GetElapsedTime(_replayBarrierProgressAt);
        var age = ReplayBarrierClock.GetElapsedTime(_replayBarrierArmedAt);
        _replayBarrier = null;
        CancelReplayBarrier();
        ResolveLogger()?.LogInformation(
            "Leaf {LeafId} of tree {TreeId} gave up its catch-up with the log (rule: {Rule}). It had stood still for {StoodStill} and was {Age} old. "
            + "The leaf's checkpoints were {Checkpoints}, and this activation had applied {Applied} records. The next request starts another (issue #7011).",
            context.GrainId,
            MetricTreeId,
            rule,
            stoodStill,
            age,
            string.Join(',', Enumerable.Range(0, Math.Max(1, _options?.WalPartitions ?? 1)).Select(GetCurrentCheckpointForPartition)),
            _replayEntriesAppliedThisActivation);
    }

    /// <summary>
    /// Records that this activation's replay is parked waiting for a gate
    /// permit, and refuses every caller already waiting on its barrier
    /// (issue #6523). Cleared when the permit wait ends.
    /// </summary>
    private void MarkReplayParkedForPermit()
    {
        if (_replayParkedForPermit)
            return;

        _replayParkedForPermit = true;
        var signal = _replayRetainedSignal;
        _replayRetainedSignal = null;
        signal?.TrySetResult();
    }

    /// <summary>
    /// The retryable refusal a caller receives while this activation's replay
    /// is parked in the replay permit queue (issue #6523).
    /// </summary>
    private LatticeSaturatedException CreateParkedForPermitRefusal()
        => new(
            $"Leaf {context.GrainId} is cold and its WAL replay is queued for a replay permit; " +
            "refusing rather than holding the leaf turn until it is admitted. Retry with backoff.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission);

    /// <summary>
    /// The retryable refusal a range read receives when this activation's
    /// admitted replay has been pending for at least one
    /// <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> (issue #6691).
    /// </summary>
    private LatticeSaturatedException CreateStalledReplayRefusal(TimeSpan pending, bool abandoned)
        => new(
            $"Leaf {context.GrainId} is cold and its WAL replay has been pending for {pending} " +
            "(LeafReplayBarrierWaitBudget exceeded)" +
            (abandoned ? "; the replay was abandoned and the next request re-arms it. " : "; the replay is still running. ") +
            "Refusing the range read rather than holding the leaf turn. Retry with backoff.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission);

    /// <summary>
    /// The retryable refusal a point read or write receives when its wait for this
    /// activation's WAL replay outlives <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/>
    /// (issue #6865). Nothing was applied or staged, because every entry awaits the
    /// barrier first, so the outcome is known; <paramref name="deadline"/> is the inner
    /// exception.
    /// </summary>
    private LatticeSaturatedException CreatePointReplayTimeoutRefusal(TimeoutException deadline)
        => new(
            $"{deadline.Message} Refusing the request before it applied anything, so a write was not applied. Retry with backoff.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission,
            deadline);

    /// <summary>
    /// The retryable refusal an operation on given keys receives while the leaf opens, after an
    /// earlier one has waited a whole budget (issue #7015). It carries no
    /// <see cref="TimeoutException"/>: the shard root would repeat the call at once.
    /// </summary>
    private LatticeSaturatedException CreateWaitSpentRefusal(TimeSpan pending, bool abandoned)
        => new(
            $"Leaf {context.GrainId} is still reading its log: its WAL replay has been pending for {pending}, and an earlier " +
            "request has already waited a whole LeafReplayBarrierWaitBudget for it" +
            (abandoned ? "; the replay was abandoned and the next request re-arms it. " : "; the replay is still running. ") +
            "Refusing the request at once, before it applied anything, so that the other leaves of the shard stay reachable. Retry with backoff.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission);

    /// <summary>
    /// The retryable refusal a range read receives when this activation's replay
    /// was re-armed after an earlier one stalled or failed transiently, and has
    /// not yet completed (issue #6691).
    /// </summary>
    private LatticeSaturatedException CreateRearmedReplayRefusal(TimeSpan pending)
        => new(
            $"Leaf {context.GrainId} is cold and its WAL replay was re-armed after an earlier attempt stalled or failed; " +
            $"the re-armed replay has been pending for {pending} and is still running. " +
            "Refusing the range read rather than waiting another LeafReplayBarrierWaitBudget. Retry with backoff.",
            state.State.TreeId ?? string.Empty,
            LatticeSaturationSource.ReplayPermitAdmission);

    /// <summary>
    /// True when a replay fault is a dependency call that failed because its
    /// target activation was cancelled or stranded on a lost silo (issue #6497):
    /// a foreign <see cref="OperationCanceledException"/>, or the Orleans
    /// silo-churn rejections <see cref="ShardActivationRetry.IsTransientSiloChurn"/>
    /// recognises, anywhere in the inner chain. A snapshot load wrapped in
    /// <see cref="LeafSnapshotUnavailableException"/> qualifies through its inner
    /// exception; the replay still fails closed, only the surface changes.
    /// </summary>
    internal static bool IsTransientReplayDependencyFault(Exception? fault)
    {
        if (fault is null)
            return false;

        for (var e = fault; e is not null; e = e.InnerException)
        {
            if (e is OperationCanceledException)
                return true;
        }

        return ShardActivationRetry.IsTransientSiloChurn(fault);
    }

    private static string DescribeTransientReplayDependencyFault(Exception fault)
    {
        var innermost = fault;
        while (innermost.InnerException is not null)
            innermost = innermost.InnerException;
        return $"a dependency call failed transiently ({innermost.GetType().Name}: {innermost.Message})";
    }

    /// <summary>
    /// Runs the replay and records its terminal state on
    /// <see cref="LatticeMetrics.LeafReplayBarrierOutcomes"/>.
    /// </summary>
    /// <param name="earlier">The attempts that have not ended yet, or <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the replay.</param>
    private async Task RunReplayBarrierAsync(Task? earlier, CancellationToken cancellationToken)
    {
        // Review S2 of #5830: a replay re-armed by a bulk seed's barrier wait is detached
        // work, and its replayed terminals append; it must not append as the seed.
        LeaveBulkSeedScope();

        // Read before the first await. The tree id is what the outcome is tagged
        // by, and a birth seam (SetTreeIdAsync / InitializeSiblingAsync) can now
        // interleave with this task, so sampling it later would tag the same
        // replay under two different trees.
        var treeId = state.State.TreeId;

        // Yield before any replay work, unconditionally. Without this the replay
        // runs as far as its first genuine await INSIDE the caller's turn, so a
        // leaf whose WAL slices happen to be served synchronously - from a
        // co-located cache, or a coordinator that answers from memory - would
        // still block the activation hook for the whole replay. That is precisely
        // the failure #2871 exists to remove, and leaving it to depend on whether
        // some seam below happens to be asynchronous would make the guarantee
        // incidental rather than structural. One yield buys an unconditional one:
        // OnActivateAsync and GetTreeIdAsync return having executed no replay
        // work at all.
        await Task.Yield();

        try
        {
            // Replay is coordinator calls end to end. Once this stopping silo has
            // proven the coordinator type gone from the cluster, every one of
            // them would be refused and logged at Error by the messaging layer,
            // so end as cancelled - the silo-stop outcome - without sending any
            // (issue #5100). The waiting request fails exactly as a stop-time
            // cancellation already fails it.
            ThrowIfReplayCoordinatorWithdrawn();

            if (earlier is not null)
            {
                await AwaitEarlierOpeningAttemptsAsync(earlier, cancellationToken);
            }

            // An earlier attempt may have read everything after all: a cancellation that comes
            // after its last check does not stop it.
            if (!_replayBarrierSatisfied)
            {
                using (AwaitDiagnostics.Begin("leaf.replay", context.GrainId, "tree=" + treeId))
                {
                    try
                    {
                        await ExecuteActivationReplayAsync(cancellationToken);
                    }
                    catch (PositionBeyondTheLogException)
                    {
                        await CorrectPositionsBeyondTheLogAsync(cancellationToken);
                        await ExecuteActivationReplayAsync(cancellationToken);
                    }
                }
            }

            if (_openingGivenUp)
                throw new OperationCanceledException("The activation was given up while this attempt ran.");

            _replayBarrierSatisfied = true;
            _leavesPassed = null;
            NoteOpenedWhileDividing();
            _settledBySnapshot = null;
            KeepHeldChangesStillNeeded();
            _replayRangeWaitSpent = false;
            _replayWaitSpent = false;
            _replayWorkMayPassLimit = false;
            RecordReplayBarrierOutcome(treeId, LatticeMetrics.ReplayBarrierCompleted);
            RequestDivisionOnceRead();
            _ = DividePutOffLeafAsync();
        }
        catch (OperationCanceledException)
        {
            RecordReplayBarrierOutcome(treeId, LatticeMetrics.ReplayBarrierCanceled);
            throw;
        }
        catch (ReplaySliceReadDeadlineExceededException deadlineExceeded)
        {
            // Issue #6026. A slice read that outlived its per-read deadline is a
            // transient storage stall, not a replay fault: the absorbed prefix is
            // banked (issue #6767) and the next data operation re-arms from it, so
            // it is counted on its own arm and logged below the fault warning.
            RecordReplayBarrierOutcome(treeId, LatticeMetrics.ReplayBarrierSliceReadDeadline);
            try
            {
                if (ShouldLogCursorPublishFailure())
                {
                    ResolveLogger()?.LogInformation(
                        "Deferred WAL replay for leaf {GrainId} on tree {TreeId} gave up a slice read at its deadline "
                        + "({Fault}); its progress is banked and the next data operation re-arms it.",
                        context.GrainId,
                        treeId,
                        deadlineExceeded.Message);
                }
            }
            catch
            {
                // Intentionally swallowed. Losing the diagnostic is a bounded loss;
                // losing the exception it describes is not.
            }

            throw;
        }
        catch (Exception ex)
        {
            RecordReplayBarrierOutcome(treeId, LatticeMetrics.ReplayBarrierFaulted);

            // A coordinator call refused because the coordinator type is gone
            // from the cluster while this silo stops latches it withdrawn, so
            // every later replay on this silo skips the call (issue #5100).
            ObserveReplayCoordinatorFault(ex);

            // An admission refusal is expected backpressure, not a replay fault,
            // so it is aggregated into a periodic summary with no exception
            // attached rather than reported through the fault warning below
            // (issue #3906). It still fails the request and is still rethrown.
            if (IsOwnReplayAdmissionRefusal(ex))
            {
                // A retained replay aging out was already reported when its
                // callers were refused (issue #6006); it is not a second refusal.
                if (!_retainedReplayExpired)
                    ReportReplayAdmissionRefusal(treeId);
                _retainedReplayExpired = false;
                throw;
            }

            // Rate-limited alongside the counter, reusing the activation path's
            // existing per-silo token so a reactivation storm cannot self-amplify
            // into a log flood.
            //
            // Guarded for the same reason RecordReplayBarrierOutcome is: this runs
            // on the terminal path of a background task, and resolving a logger is
            // not free of failure - the factory is host-supplied and CreateLogger
            // can throw. An unguarded throw here would propagate out of the catch
            // block and REPLACE `ex`, so a logging-sink fault would present as the
            // replay fault and the real cause would never be seen.
            try
            {
                if (ShouldLogCursorPublishFailure())
                {
                    if (IsTransientReplayDependencyFault(ex))
                    {
                        // Issue #6497: a dependency stranded on a lost silo is
                        // expected churn, recovered by the next re-arm.
                        ResolveLogger()?.LogInformation(
                            "Deferred WAL replay for leaf {GrainId} on tree {TreeId} failed transiently ({Fault}); "
                            + "the next data operation re-arms it.",
                            context.GrainId,
                            treeId,
                            ex.GetBaseException().GetType().Name);
                    }
                    else
                    {
                        ResolveLogger()?.LogWarning(
                            ex,
                            "Deferred WAL replay failed for leaf {GrainId} on tree {TreeId}. The activation is still alive and "
                            + "metadata getters continue to answer, so this failure is NOT visible as an activation failure; the "
                            + "symptom is that data operations on this leaf fail until a replay succeeds. The barrier is re-armed on "
                            + "the next data operation or the next WAL GC touch.",
                            context.GrainId,
                            treeId);
                    }
                }
            }
            catch
            {
                // Intentionally swallowed. Losing the diagnostic is a bounded loss;
                // losing the exception it describes is not.
            }

            throw;
        }
    }

    /// <summary>
    /// Waits, for at most <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/>, until the
    /// leaf has opened, so a starvation drive never replays beside the activation's own replay
    /// (issue #6985). A drive that did filled the empty cache while the snapshot was loading;
    /// the leaf then kept those rows in place of the snapshot and lost every row only the
    /// snapshot held.
    /// </summary>
    /// <remarks>
    /// Starts the replay again if it has failed, as a data operation does, so a leaf without
    /// traffic is not left closed. A leaf that does not open is reported as refused admission,
    /// which the WAL GC's sweep retries without charging the leaf; its pin still holds the log.
    /// </remarks>
    /// <returns>The verdict to return instead of driving, or <see langword="null"/> when the leaf is open.</returns>
    private async Task<LeafStarvationDriveOutcome?> AwaitOpenBeforeDriveAsync(LatticeOptions options)
    {
        if (_replayBarrierRetired)
            return LeafStarvationDriveOutcome.AdmissionRefused;

        // Never armed: a directly constructed grain (see _replayBarrierArmed).
        if (_replayBarrierSatisfied || !_replayBarrierArmed)
            return null;

        EnsureReplayStarted();
        if (_replayBarrier is { } barrier)
        {
            try
            {
                await barrier.WaitAsync(options.LeafReplayBarrierWaitBudget);
            }
            catch (TimeoutException) when (!barrier.IsCompleted)
            {
                return LeafStarvationDriveOutcome.AdmissionRefused;
            }
            catch (Exception ex)
            {
                if (ReferenceEquals(_replayBarrier, barrier))
                    _replayBarrier = null;

                if (ex is LeafProjectionStaleException)
                    throw;

                return IsReadMemoryPressure(ex) ? LeafStarvationDriveOutcome.MemoryRefused
                    : ex is ReplaySliceReadDeadlineExceededException ? LeafStarvationDriveOutcome.TimedOut
                    : LeafStarvationDriveOutcome.AdmissionRefused;
            }
        }

        return _replayBarrierSatisfied ? null : LeafStarvationDriveOutcome.AdmissionRefused;
    }

    /// <summary>
    /// Adds one to the replay-barrier outcome counter, never throwing: this runs on
    /// the terminal path of a background task, where an incidental failure in the
    /// observation would replace the fault the caller needs to see.
    /// </summary>
    private void RecordReplayBarrierOutcome(string? treeId, KeyValuePair<string, object?> outcome)
    {
        try
        {
            LatticeMetrics.LeafReplayBarrierOutcomes.Add(
                1,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
                outcome,
                LatticeTenantLabel.ForTree(treeId ?? string.Empty));
        }
        catch
        {
            // Intentionally swallowed. Losing the diagnostic is a bounded loss;
            // losing the exception it describes is not.
        }
    }

    /// <summary>
    /// Retires the replay for the remainder of this activation, because the state
    /// it would rebuild has just been discarded or is about to be rebuilt from
    /// scratch. Cancels any in-flight replay so it cannot repopulate the cache
    /// behind the caller.
    /// </summary>
    private void RetireReplayBarrier()
    {
        if (_warmRescueInFlight)
            throw new InvalidOperationException("Cannot reset a leaf while its warm stale-cache rescue is persisting.");
        _replayBarrierRetired = true;
        _replayBarrier = null;

        // The state any cold rebuild was re-reading has been discarded, so its
        // progress claims nothing about the cache any more (issue #4451).
        _cacheAnchored = false;
        _coldRebuildPending = false;
        _coldRebuildEntryCheckpoints = null;
        _coldReplayFrontierByPartition = null;
        _cacheRebuiltFromWalStartThisActivation = false;
        CancelReplayBarrier();
    }

    /// <summary>
    /// Test seam: cancels the armed replay by exactly the production mechanism
    /// deactivation uses.
    /// </summary>
    /// <remarks>
    /// Before issue #2871 the replay ran inside the activation hook, so the
    /// activation's own <see cref="CancellationToken"/> bounded it and a fixture
    /// could drive a mid-replay cancellation simply by cancelling that token. It no
    /// longer does, and that is the point of the change rather than an oversight:
    /// Orleans documents that token as signalling "activation should abort
    /// promptly", and binding the replay to it is precisely what let a replay be
    /// destroyed by the activation deadline. The replay is now bounded by the
    /// activation's LIFETIME instead - the source cancelled in the deactivation
    /// hook - so a fixture that wants a mid-replay cancellation must ask for one
    /// here.
    /// </remarks>
    internal void CancelReplayBarrierForTest() => CancelReplayBarrier();

    /// <summary>
    /// Cancels and disposes the barrier's cancellation source. Called from the
    /// deactivation hook so a replay cannot outlive the activation that armed it.
    /// </summary>
    private void CancelReplayBarrier()
    {
        var cts = _replayBarrierCts;
        if (cts is null)
            return;

        _replayBarrierCts = null;
        try
        {
            cts.Cancel();
        }
        catch
        {
            // A cancellation callback that throws must not break teardown.
        }
        finally
        {
            cts.Dispose();
        }
    }
}
