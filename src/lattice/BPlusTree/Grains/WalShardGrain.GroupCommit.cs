namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// When a batch that is not full opens a flush of its own, and when it waits for more
/// entries (epic #7131). Below
/// <see cref="LatticeOptions.WalAppendCoalescingInFlightThreshold"/> flushes in flight,
/// such flushes start at least 1/<see cref="GatherDivisor"/> of a storage call apart: a
/// lone write leaves at once, and the slices of one fan-out, which arrive close together,
/// share a flush instead of each paying a storage call. A slower store widens the
/// distance by itself, so more entries share a call when calls are dear.
/// <para>
/// The wait can never strand a batch. It is entered only behind a flush in flight, and
/// that flush drains the pending batch when it settles, whether or not the timer fires.
/// </para>
/// </summary>
internal sealed partial class WalShardGrain
{
    /// <summary>The share of a storage call that two flush starts are kept apart, as a divisor.</summary>
    internal const int GatherDivisor = 8;

    /// <summary>Upper bound of that distance, so one very slow storage call does not hold later writes back.</summary>
    internal static readonly TimeSpan MaxGatherTime = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// The clock the gathering reads and waits on. Replaced only by tests.
    /// </summary>
    internal TimeProvider GatherClock { get; set; } = TimeProvider.System;

    /// <summary>
    /// A wait shorter than this is not begun: the write leaves at once. A timer on Windows
    /// ends only at the next tick of its clock, about 15.6 ms apart, so a wait of 2 ms
    /// would there take most of a storage call. Replaced only by tests.
    /// </summary>
    internal TimeSpan ShortestGatherWait { get; set; } =
        OperatingSystem.IsWindows() ? TimeSpan.FromMilliseconds(15.625) : TimeSpan.Zero;

    /// <summary>Flushes started by this activation. Guarded by <see cref="_stateGate"/>.</summary>
    private long _flushesStarted;

    /// <summary>When the latest flush started, on <see cref="GatherClock"/>. Guarded by <see cref="_stateGate"/>.</summary>
    private long _lastFlushStartedTicks;

    /// <summary>
    /// Smoothed duration of a flush that landed, in <see cref="GatherClock"/> ticks. Zero until this
    /// activation's first one has: until then nothing gathers below the threshold. A flush that
    /// fails or is given up leaves it as it was. Guarded by <see cref="_stateGate"/>.
    /// </summary>
    private double _flushTicksAverage;

    /// <summary>The value of <see cref="_flushesStarted"/> the latest gather timer was armed at. Guarded by <see cref="_stateGate"/>.</summary>
    private long _gatherArmedAt = -1;

    /// <summary>
    /// Decides whether the arrival that just joined the pending batch flushes it now, and
    /// arms the timer that will when it does not. Must be called under <see cref="_stateGate"/>.
    /// </summary>
    private bool OpensPartialFlushLocked(int coalesceThreshold)
    {
        if (coalesceThreshold <= 0 || _inFlight.Count == 0)
        {
            return true;
        }

        if (_inFlight.Count >= coalesceThreshold)
        {
            return false;
        }

        var wait = GatherTimeLeftLocked();
        if (wait <= TimeSpan.Zero || wait < ShortestGatherWait || _drainCts is { IsCancellationRequested: true })
        {
            return true;
        }

        if (_gatherArmedAt != _flushesStarted)
        {
            _gatherArmedAt = _flushesStarted;
            _ = FlushGatheredAsync(wait, _flushesStarted);
        }

        return false;
    }

    private TimeSpan GatherTimeLeftLocked()
    {
        var clock = GatherClock;
        var distance = clock.GetElapsedTime(0, (long)(_flushTicksAverage / GatherDivisor));
        if (distance > MaxGatherTime)
        {
            distance = MaxGatherTime;
        }

        return distance - clock.GetElapsedTime(_lastFlushStartedTicks);
    }

    /// <summary>Records that a flush starts. Must be called under <see cref="_stateGate"/>.</summary>
    private long NoteFlushStartedLocked()
    {
        _flushesStarted++;
        return _lastFlushStartedTicks = GatherClock.GetTimestamp();
    }

    /// <summary>
    /// Folds the duration of a flush that landed into the average. One flush counts for at most
    /// twice the average, so a single very slow call raises it by no more than a fifth, while
    /// storage that stays slow is followed within some flushes. Must be called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private void NoteFlushLandedLocked(long startedTicks)
    {
        double elapsed = GatherClock.GetTimestamp() - startedTicks;
        _flushTicksAverage = _flushTicksAverage == 0
            ? elapsed
            : _flushTicksAverage + ((Math.Min(elapsed, 2 * _flushTicksAverage) - _flushTicksAverage) / 5);
    }

    /// <summary>
    /// Flushes the pending batch once <paramref name="wait"/> has passed, unless a flush has
    /// started since: that one took the batch along.
    /// </summary>
    private async Task FlushGatheredAsync(TimeSpan wait, long flushesStarted)
    {
        // Timers count whole milliseconds and cut the rest off.
        var delay = TimeSpan.FromMilliseconds(Math.Ceiling(wait.TotalMilliseconds));
        try
        {
            await Task.Delay(delay, GatherClock, _drainCts?.Token ?? CancellationToken.None).ConfigureAwait(true);
        }
        catch (OperationCanceledException)
        {
            // The deactivation drain flushes the pending batch itself.
            return;
        }

        bool kickFlush;
        lock (_stateGate)
        {
            // A write that comes after this has to wait again if a flush that landed raised the
            // distance meanwhile, and needs a timer of its own.
            if (_gatherArmedAt == flushesStarted)
            {
                _gatherArmedAt = -1;
            }

            kickFlush = _flushesStarted == flushesStarted
                && _stickyFailure is null
                && _pendingSegments.Count > 0
                && _inFlight.Count < Options.WalMaxPendingBatches;
        }

        if (kickFlush)
        {
            StartFlush();
        }
    }
}
