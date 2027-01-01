namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// One writer admission slot shared by the batch dispatches to one WAL partition
/// that boarded it while every slot was in use
/// (<see cref="LatticeOptions.WalMergeConcurrentDispatches"/>), and the merged
/// <see cref="IWalShardGrain.AppendMergedAsync"/> calls that carry their appends.
/// </summary>
/// <remarks>
/// <para>
/// <b>Boarding.</b> The first dispatch to find no free slot creates the carrier,
/// which waits for a slot through the partition's existing admission semaphore
/// (<see cref="WalCommitLogWriter.PartitionTracker.AcquireAsync"/>). Until it gets
/// one it is open, and every later dispatch to the partition boards it instead of
/// queueing for a slot of its own. A member whose admission deadline passes first
/// leaves; when the last member leaves, the wait is abandoned.
/// </para>
/// <para>
/// <b>Waves.</b> Once the slot is granted boarding closes and every member is
/// admitted; each then runs its own dispatch, fenced or not, and hands each grain
/// call it would make to the carrier as a part. The first wave leaves when every
/// member has submitted a part or finished without one, or
/// <see cref="DepartureGrace"/> after admission, whichever is first. The carrier
/// has at most one call in flight: anything submitted meanwhile - a straggler, or a
/// member's retry after its outcome - leaves as the next wave when the call
/// returns. The slot is released when every member has finished.
/// </para>
/// <para>
/// <b>What is preserved.</b> Each member keeps its own saturation gate, admission
/// deadline, fence stamp, dispatch deadline, result, failure and retries; the
/// partition appends each part exactly as the separate call it replaces. Because a
/// carrier holds one slot and has one call in flight, the semaphore still caps the
/// grain calls a silo has in flight to the partition, and the watchdog's pending
/// stamp is per carrier, so the saturation sampler's depth still counts calls
/// against the cap. A member alone on its carrier calls the grain itself, as a
/// dispatch with a slot of its own does.
/// </para>
/// <para>
/// <b>Locks.</b> The tracker's gate is taken before this carrier's, never the
/// reverse: <see cref="TryBoard"/> runs under the tracker's gate, and nothing here
/// calls into the tracker while holding <c>_sync</c>.
/// </para>
/// </remarks>
internal sealed class WalDispatchCarrier
{
    /// <summary>
    /// How long an admitted carrier waits for every member to submit before the
    /// first wave leaves without the stragglers. Every member resumes when the
    /// carrier is admitted and normally submits within milliseconds, scheduling
    /// delay on a busy silo included, so the first wave usually leaves as soon as the
    /// last one does; this only bounds what a pathological straggler - one whose
    /// first append-epoch claim at the partition is slow - can cost the others. Its
    /// part leaves with the next wave.
    /// </summary>
    internal static readonly TimeSpan DepartureGrace = TimeSpan.FromMilliseconds(250);

    private readonly WalCommitLogWriter.PartitionTracker _tracker;
    private readonly int _maxPending;
    private readonly int _walPartitions;
    private readonly object _sync = new();
    private readonly TaskCompletionSource _admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _abandoned = new();
    private readonly List<Part> _queue = new();
    private WalCommitLogWriter.PendingAppend? _pending;
    private IWalShardGrain? _grain;
    private int _aboard;
    private int _settled;
    private int _finished;
    private bool _open = true;
    private bool _holdsSlot;
    private bool _launched;
    private bool _graceElapsed;
    private bool _sending;
    private bool _released;

    /// <summary>Creates a carrier for <paramref name="tracker"/>'s partition.</summary>
    /// <param name="tracker">The partition's writer tracker, which owns the admission semaphore.</param>
    /// <param name="writer">The writer whose dispatches it takes.</param>
    /// <param name="maxPending">The partition's admission cap (<see cref="LatticeOptions.WalMaxPendingBatches"/>).</param>
    /// <param name="walPartitions">The tree's WAL partition count, for the dispatch histogram's tags.</param>
    internal WalDispatchCarrier(WalCommitLogWriter.PartitionTracker tracker, WalCommitLogWriter writer, int maxPending, int walPartitions)
    {
        _tracker = tracker;
        Writer = writer;
        _maxPending = maxPending;
        _walPartitions = walPartitions;
    }

    /// <summary>The writer whose dispatches it takes. They all go to that writer's log.</summary>
    internal WalCommitLogWriter Writer { get; }

    /// <summary>The partition's writer tracker.</summary>
    internal WalCommitLogWriter.PartitionTracker Tracker => _tracker;

    /// <summary>Completes when the carrier holds a slot; faults when the wait failed (a drain).</summary>
    internal Task Admitted => _admitted.Task;

    /// <summary>The number of members aboard.</summary>
    internal int Aboard
    {
        get
        {
            lock (_sync)
            {
                return _aboard;
            }
        }
    }

    /// <summary>Boards one more member; <see langword="false"/> once boarding has closed.</summary>
    internal bool TryBoard()
    {
        lock (_sync)
        {
            if (!_open)
            {
                return false;
            }

            _aboard++;
            return true;
        }
    }

    /// <summary>Starts the wait for a slot, off any grain context.</summary>
    /// <param name="drainToken">The owning writer's drain token.</param>
    internal void Start(CancellationToken drainToken) => _ = Task.Run(() => AcquireAsync(drainToken));

    private async Task AcquireAsync(CancellationToken drainToken)
    {
        try
        {
            await _tracker.AcquireAsync(_maxPending, Timeout.InfiniteTimeSpan, _abandoned.Token, drainToken);
        }
        catch (OperationCanceledException) when (_abandoned.IsCancellationRequested && !drainToken.IsCancellationRequested)
        {
            // Every member left before a slot came free.
            return;
        }
        catch (Exception ex)
        {
            _tracker.CloseBoarding(this);
            int stranded;
            lock (_sync)
            {
                _open = false;
                stranded = _aboard;
            }

            // The semaphore wait counted one drain release; the counter is one per
            // parked caller, and every member aboard was parked.
            if (drainToken.IsCancellationRequested)
            {
                for (var i = 1; i < stranded; i++)
                {
                    _tracker.CountDrainRelease();
                }
            }

            _admitted.TrySetException(ex);
            return;
        }

        _tracker.CloseBoarding(this);
        var pending = new WalCommitLogWriter.PendingAppend(_tracker.TreeId, _tracker.Partition, entryCount: 0, batchBytes: 0);
        var preDepth = _tracker.LinkReturningPreDepth(pending);
        int aboard;
        lock (_sync)
        {
            _open = false;
            _holdsSlot = true;
            _pending = pending;
            aboard = _aboard;
            if (aboard == 0)
            {
                _released = true;
            }
        }

        if (aboard == 0)
        {
            // Every member left while the slot was being granted.
            _tracker.Unlink(pending);
            _tracker.ReleaseAdmission();
            return;
        }

        _tracker.RecordCarrierDispatched(preDepth);
        _admitted.TrySetResult();
        if (aboard > 1)
        {
            _ = ElapseGraceAsync();
        }
    }

    /// <summary>
    /// Takes <paramref name="seat"/> off a carrier that has not been admitted, and
    /// abandons the wait when it was the last member aboard. On a carrier admitted
    /// in the meantime the member is aboard after all, so it finishes instead.
    /// </summary>
    internal void Leave(WalDispatchSeat seat)
    {
        bool admitted;
        var abandon = false;
        lock (_sync)
        {
            admitted = _holdsSlot;
            if (!admitted)
            {
                _aboard--;
                if (_aboard == 0 && _open)
                {
                    _open = false;
                    abandon = true;
                }
            }
        }

        if (admitted)
        {
            Finish(seat);
            return;
        }

        if (abandon)
        {
            _tracker.CloseBoarding(this);
            _abandoned.Cancel();
        }
    }

    /// <summary>
    /// Hands one of <paramref name="seat"/>'s grain calls to the carrier, returning
    /// its outcome, or <see langword="null"/> when the member is alone aboard and
    /// calls the grain itself.
    /// </summary>
    internal Task<WalMergedAppendOutcome>? TrySubmit(WalDispatchSeat seat, IWalShardGrain grain, IReadOnlyList<WalRecord> entries, WalAppendStamp? stamp)
    {
        Part part;
        Part[]? wave;
        lock (_sync)
        {
            if (!seat.Settled)
            {
                seat.Settled = true;
                _settled++;
            }

            if (_aboard == 1)
            {
                return null;
            }

            part = new Part(entries, stamp);
            _queue.Add(part);
            _grain ??= grain;
            wave = TakeWaveLocked();
        }

        if (wave is not null)
        {
            Send(wave);
        }

        return part.Outcome;
    }

    /// <summary>
    /// Records that <paramref name="seat"/>'s dispatch is over. A member that never
    /// submitted settles here, which can release the first wave; the last member to
    /// finish releases the slot.
    /// </summary>
    internal void Finish(WalDispatchSeat seat)
    {
        Part[]? wave = null;
        var release = false;
        lock (_sync)
        {
            if (seat.Finished)
            {
                return;
            }

            seat.Finished = true;
            if (!seat.Settled)
            {
                seat.Settled = true;
                _settled++;
            }

            _finished++;
            if (_holdsSlot && !_released && _finished == _aboard)
            {
                // Nobody waits on anything still queued: every member has finished,
                // which for one with a queued part means its dispatch deadline passed.
                _released = true;
                release = true;
                _queue.Clear();
            }
            else
            {
                wave = TakeWaveLocked();
            }
        }

        if (wave is not null)
        {
            Send(wave);
        }

        if (release)
        {
            _tracker.Unlink(_pending!);
            _tracker.ReleaseAdmission();
        }
    }

    /// <summary>
    /// The queued parts, when they may leave now: no call is in flight, and the
    /// first wave has been released by every member settling or the grace passing.
    /// Marks the carrier as sending. Called under <c>_sync</c>.
    /// </summary>
    private Part[]? TakeWaveLocked()
    {
        if (_sending || _released || _queue.Count == 0)
        {
            return null;
        }

        if (!_launched)
        {
            if (_settled < _aboard && !_graceElapsed)
            {
                return null;
            }

            _launched = true;
        }

        var wave = _queue.ToArray();
        _queue.Clear();
        _sending = true;
        return wave;
    }

    private async Task ElapseGraceAsync()
    {
        await Task.Delay(DepartureGrace);
        Part[]? wave;
        lock (_sync)
        {
            _graceElapsed = true;
            wave = TakeWaveLocked();
        }

        if (wave is not null)
        {
            Send(wave);
        }
    }

    private void Send(Part[] wave)
    {
        var entries = 0;
        foreach (var part in wave)
        {
            entries += part.Entries.Count;
        }

        var pending = _pending!;
        pending.EntryCount = entries;
        pending.AdvanceTo(WalCommitLogWriter.WalAppendStage.SentToShard);
        _tracker.RecordCarrierEntries(_walPartitions, _maxPending, entries);

        // The call is shared by every member, so it carries none of their ambient
        // context: it is sent from the thread pool with the execution context's
        // flow suppressed, as an in-silo infrastructure call.
        var grain = _grain!;
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = Task.Run(() => SendWaveAsync(grain, wave, pending));
            return;
        }

        using (ExecutionContext.SuppressFlow())
        {
            _ = Task.Run(() => SendWaveAsync(grain, wave, pending));
        }
    }

    private async Task SendWaveAsync(IWalShardGrain grain, Part[] wave, WalCommitLogWriter.PendingAppend pending)
    {
        try
        {
            await SendAsync(grain, wave, pending);
        }
        finally
        {
            Part[]? next;
            lock (_sync)
            {
                _sending = false;
                next = TakeWaveLocked();
            }

            if (next is not null)
            {
                Send(next);
            }
        }
    }

    private async Task SendAsync(IWalShardGrain grain, Part[] wave, WalCommitLogWriter.PendingAppend pending)
    {
        if (wave.Length == 1 || _tracker.IsMergeSuspended)
        {
            await SendEachAsync(grain, wave, pending);
            return;
        }

        var parts = new WalMergedAppendPart[wave.Length];
        for (var i = 0; i < wave.Length; i++)
        {
            parts[i] = new WalMergedAppendPart(wave[i].Entries, wave[i].Stamp);
        }

        WalMergedAppendOutcome[] outcomes;
        try
        {
            outcomes = await grain.AppendMergedAsync(parts, CancellationToken.None);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            // The partition's silo runs an earlier build and refused the call while
            // deserialising it, so nothing was appended: send each part on its own.
            _tracker.SuspendMerge();
            await SendEachAsync(grain, wave, pending);
            return;
        }
        catch (Exception ex)
        {
            // Ambiguous, as a failed separate call would be: every part sees it.
            Fail(wave, pending, ex);
            return;
        }

        if (outcomes.Length != wave.Length)
        {
            Fail(wave, pending, new InvalidOperationException(
                $"WAL partition {_tracker.Partition} of tree '{_tracker.TreeId}' answered a merged dispatch of {wave.Length} parts with {outcomes.Length} outcomes."));
            return;
        }

        pending.AdvanceTo(WalCommitLogWriter.WalAppendStage.Acked);
        for (var i = 0; i < wave.Length; i++)
        {
            wave[i].Complete(outcomes[i]);
        }
    }

    private static void Fail(Part[] wave, WalCommitLogWriter.PendingAppend pending, Exception exception)
    {
        pending.AdvanceTo(WalCommitLogWriter.WalAppendStage.Failed);
        foreach (var part in wave)
        {
            part.Complete(new WalMergedAppendOutcome(null, null, exception));
        }
    }

    /// <summary>Sends each part as its own call, one at a time, so the carrier still has one call in flight.</summary>
    private static async Task SendEachAsync(IWalShardGrain grain, Part[] wave, WalCommitLogWriter.PendingAppend pending)
    {
        foreach (var part in wave)
        {
            try
            {
                part.Complete(part.Stamp is { } stamp
                    ? new WalMergedAppendOutcome(null, await grain.AppendBatchStampedAsync(part.Entries, stamp, CancellationToken.None), null)
                    : new WalMergedAppendOutcome(await grain.AppendBatchAsync(part.Entries, CancellationToken.None), null, null));
            }
            catch (Exception ex)
            {
                part.Complete(new WalMergedAppendOutcome(null, null, ex));
            }
        }

        pending.AdvanceTo(WalCommitLogWriter.WalAppendStage.Acked);
    }

    /// <summary>One grain call a member handed to the carrier.</summary>
    private sealed class Part(IReadOnlyList<WalRecord> entries, WalAppendStamp? stamp)
    {
        private readonly TaskCompletionSource<WalMergedAppendOutcome> _outcome = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<WalRecord> Entries { get; } = entries;

        public WalAppendStamp? Stamp { get; } = stamp;

        public Task<WalMergedAppendOutcome> Outcome => _outcome.Task;

        public void Complete(WalMergedAppendOutcome outcome) => _outcome.TrySetResult(outcome);
    }
}
