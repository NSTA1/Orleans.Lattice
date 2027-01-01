using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Asynchronous leaf-split completion, leaf side (issues #5847 and #6942): a point
/// write under concurrent load that leaves the leaf over capacity registers the
/// division with its shard root and is acknowledged; the shard root drives it (see
/// <c>ShardRootGrain.LeafDivision.cs</c>). A batch write does so only with
/// <see cref="LatticeOptions.AsyncBatchLeafSplitCompletion"/> on. A lone point
/// writer divides inline, and so does every merge and typed CRDT write.
/// </summary>
/// <remarks>
/// <para>
/// The division itself is unchanged - <see cref="SplitIfNeededUnderGateAsync"/>
/// and <see cref="CompleteRecoverySplitUnderGateAsync"/> - and so is the link
/// obligation that keeps a completed division recoverable
/// (<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.UnlinkedSplitSiblingId"/>,
/// issue #4795). What moves is the driver: when the shard root takes the request
/// it asks for the division (<see cref="CompleteRequestedDivisionAsync"/>)
/// instead of a write carrying it, and links the result as it links one a write
/// returns. When it declines - a lone point writer, a serial turn active, a
/// deactivation pending, or as many divisions as it will hold - the write divides
/// inline exactly as before.
/// </para>
/// <para>
/// <b>Why a deferred batch division needs bounds.</b> A batch write never held the
/// shard root's serial turns off, but a deferred division must until it links, or a
/// serial operation issued after the write is acknowledged can see it half-done.
/// Unbounded, that wait reached 24 s at the median, and up to 105 s, on the local
/// two-silo rig under an insert-heavy batch load. The shard root bounds it by
/// yielding to a waiting serial turn between divisions and by capping how many
/// divisions it holds. The leaf supplies the third bound: a division whose run is
/// parked behind serial turns cannot start, so a write that finds the leaf at twice
/// its capacity (<see cref="IsLeafAtTwiceCapacity"/>) divides it inline even while a
/// request is outstanding. That write does not wait for a division already under way:
/// the wait could deadlock with the drain that division runs (issue #5706), so a leaf
/// can still pass the bound while it is dividing, as it always could.
/// </para>
/// <para>
/// Merges never offer: the shard root runs one as a serial turn, during which it
/// takes no division. A saga prepare never divides a leaf at all.
/// </para>
/// <para>
/// One request is outstanding per activation: an over-capacity write while one is
/// outstanding returns at once, short of twice the capacity. A watchdog armed with the request re-requests it
/// after a back-off while the leaf still has work - the division declined to start,
/// the shard root lost it, or its link did not land - so a division completes with
/// no further write. An activation that finds an unfinished or unlinked division
/// arms the watchdog too, and so does a batch write that fails with a division it has
/// yet to report (<see cref="WatchUnreportedDivision"/>), and a division that has to wait
/// for the log or for writes under way (<see cref="PutDivisionOff"/>), and a leaf that is still
/// over its limit after a division or as the new half (<see cref="RequestNextDivision"/>), and whoever wants the
/// log of a leaf whose division has broken off (<see cref="HaveDivisionGoOn"/>). This is the
/// <c>SplitCompletesWithoutWrite</c> property of <c>spec/bplustree/SplitLink.tla</c>.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>First watchdog delay after a division is requested.</summary>
    internal static readonly TimeSpan DivisionWatchdogInitialDelay = TimeSpan.FromSeconds(1);

    /// <summary>Ceiling on the watchdog delay, which doubles per re-request.</summary>
    internal static readonly TimeSpan DivisionWatchdogMaxDelay = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Re-requests the watchdog makes without the division completing before it
    /// leaves the leaf to its next write. Bounds a leaf whose division keeps
    /// declining, or whose tree has gone, from re-requesting forever. Not while rows may
    /// have moved (issue #7047).
    /// </summary>
    internal const int MaxDivisionWatchdogRequests = 12;

    /// <summary>A division is requested of the shard root and not yet found complete.</summary>
    private bool _divisionRequested;

    /// <summary>
    /// The shard root had no room for the outstanding request when the watchdog last
    /// made it, so nothing is driving the division until the next re-request.
    /// </summary>
    private bool _divisionRefused;

    /// <summary>The watchdog that re-requests an outstanding division.</summary>
    private IGrainTimer? _divisionWatchdog;

    /// <summary>Watchdog re-requests since the division was last found complete.</summary>
    private int _divisionWatchdogRequests;

    /// <summary>The last division this activation tried could not begin yet (<see cref="PutDivisionOff"/>).</summary>
    private bool _divisionWaits;

    /// <summary>
    /// A write or a merge asked for a division, and it waits for the leaf before this one
    /// (<see cref="IsDonorStillDividingAsync"/>) or for prepares (<see cref="DivisionAwaitsPrepares"/>). It is owed
    /// until it begins, or the watchdog leaves the leaf to its next write.
    /// </summary>
    private bool _divisionOwed;

    /// <summary>
    /// The shard root predates root-driven division (a rolling upgrade), so this
    /// activation divides inline.
    /// </summary>
    private bool _rootDivisionUnsupported;

    /// <summary>Whether a division is requested of the shard root and outstanding.</summary>
    internal bool DivisionRequestedForTest => _divisionRequested;

    /// <summary>
    /// The over-capacity tail of a point write, or of a batch write that may offer: when
    /// <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> is on and the leaf is
    /// short of twice its capacity, offers the division to the shard root;
    /// otherwise, or when the shard root declines, divides inline as before.
    /// </summary>
    /// <remarks>
    /// Inline beside a division the shard root is driving is safe: the split gate
    /// admits one, and the other returns at once or finds the leaf already divided.
    /// </remarks>
    private async Task<SplitResult?> SplitOrRequestCompletionAsync(ResolvedLatticeOptions options)
    {
        if (options.AsyncLeafSplitCompletion
            && !IsLeafAtTwiceCapacity(options.MaxLeafKeys, options.MaxLeafBytes)
            && await TryRequestDivisionAsync())
        {
            return null;
        }

        return await SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 1);
    }

    /// <summary>
    /// The over-capacity tail of a batch write: as a point write's when
    /// <see cref="LatticeOptions.AsyncBatchLeafSplitCompletion"/> is on. Otherwise the
    /// batch divides the leaf itself, also while a point write's request is outstanding.
    /// </summary>
    private Task<SplitResult?> SplitOrRequestBatchCompletionAsync(ResolvedLatticeOptions options)
        => options.AsyncBatchLeafSplitCompletion
            ? SplitOrRequestCompletionAsync(options)
            : SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 1);

    /// <summary>
    /// Whether the leaf holds at least twice either bound
    /// <see cref="IsLeafOverCapacity"/> checks. Halved rather than doubled, so a
    /// very large configured bound cannot overflow.
    /// </summary>
    private bool IsLeafAtTwiceCapacity(int maxLeafKeys, long maxLeafBytes)
        => Cache.Count / 2 >= maxLeafKeys
            || (maxLeafBytes > 0 && Cache.Count > 1 && Cache.StateBytes / 2 >= maxLeafBytes);

    /// <summary>
    /// The split recovery a write runs before it applies (issues #3523 and
    /// #3583), less re-surfacing a completed but unlinked division while the shard
    /// root is driving this leaf's division: it links it, and a write handing it
    /// back would put the link on that write's latency. An interrupted division is
    /// still completed here, exactly as before, and so is a link the shard root has
    /// refused for want of room: nothing else would deliver it until a re-request is
    /// taken.
    /// </summary>
    private Task<SplitResult?> RecoverSplitForWriteAsync()
        => !HasInterruptedSplit && _divisionRequested && !_divisionRefused
            ? Task.FromResult<SplitResult?>(null)
            : CompleteRecoverySplitUnderGateAsync();

    private async Task<bool> TryRequestDivisionAsync()
    {
        if (_divisionRequested)
        {
            // The shard root is already driving this leaf's division.
            return true;
        }

        if (_rootDivisionUnsupported || state.State.TreeId is null)
        {
            return false;
        }

        // Arming the watchdog first proves a grain runtime is present; without one
        // (a unit harness) nothing could drive the division, so it runs inline.
        if (!TryArmDivisionWatchdog(DivisionWatchdogInitialDelay))
        {
            return false;
        }

        _divisionRequested = true;
        bool taken;
        try
        {
            taken = await DivisionShardRoot().RequestLeafDivisionAsync(context.GrainId, requestedByWrite: true);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            _rootDivisionUnsupported = true;
            taken = false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The write divides inline, as it would have without the request.
            LogDivisionRequestFault(ex);
            taken = false;
        }

        if (!taken)
        {
            ClearDivisionRequest();
        }

        return taken;
    }

    /// <inheritdoc />
    public async Task<SplitResult?> CompleteRequestedDivisionAsync()
    {
        await AwaitReplayBarrierAsync();
        EnsureInternalOrigin(LatticeOperation.Write);
        var options = await GetOptionsAsync();

        SplitResult? division;
        if (HasInterruptedSplit)
        {
            division = await CompleteRecoverySplitUnderGateAsync();
        }
        else if (HasUnlinkedSplit)
        {
            division = UnlinkedSplitResult();
        }
        else if (IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes))
        {
            // Not inside a mutation of this leaf, so no scope of its own to discount.
            division = await SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 0);
        }
        else
        {
            division = null;
        }

        if (division is null && !HasDivisionWork(options))
        {
            ClearDivisionRequest();
        }

        return division;
    }

    /// <summary>
    /// Arms the watchdog for a division this activation found unfinished or
    /// unlinked (issue #5847), and for rows above its range (issue #7040): no write is
    /// relied on to re-surface either. The
    /// watchdog checks the option, so a tree that divides inline is left to its
    /// writes.
    /// </summary>
    private void RequestDivisionOnActivation()
    {
        if ((NeedsSplitRecovery || RangeIsEmpty || HoldsRowsAboveRange) && _divisionWatchdog is null)
        {
            TryArmDivisionWatchdog(TimeSpan.Zero);
        }
    }

    /// <summary>
    /// Has a leaf that a large merge left over its limit divide on once it has opened (issue #6997): the shard
    /// root that divides such leaves may have ended before it came to this one. No other leaf divides because it
    /// opens over its limit. Has it also drop rows above its range (issue #7040): only now does the leaf have
    /// the rows it opens with.
    /// </summary>
    private void RequestDivisionOnceRead()
    {
        if (_divisionWatchdog is not null)
        {
            return;
        }

        if (HoldsRowsAboveRange)
        {
            TryArmDivisionWatchdog(TimeSpan.Zero);
        }
        else if (_options is { } options)
        {
            KeepDividingWhileOverLimit(options);
            if (state.State.DividesOnAfterMerge && _divisionPlace is null or { IsOver: true })
                _ = DivideWhenItsTurnComesAsync(options);
        }
    }

    /// <summary>
    /// The place of this leaf among those of its silo that opened with divisions owed, until it has divided.
    /// </summary>
    private OpenedLeafDivisionQueue.Place? _divisionPlace;

    /// <summary>
    /// Nobody waits for this division, so it takes its turn with those of the other leaves the silo has
    /// opened. No timer runs meanwhile, and the leaf may close: it asks again when it next opens. A write
    /// can still have the leaf divide at once.
    /// </summary>
    private async Task DivideWhenItsTurnComesAsync(ResolvedLatticeOptions options)
    {
        if (context.ActivationServices?.GetService<OpenedLeafDivisionQueue>() is not { } queue)
        {
            TryArmDivisionWatchdog(TimeSpan.Zero);
            return;
        }

        var place = _divisionPlace = queue.Enter();
        if (await place.Turn
            && (_divisionWatchdog is not null || !WantsDivision(options) || !TryArmDivisionWatchdog(TimeSpan.Zero)))
        {
            place.Dispose();
        }
    }

    /// <summary>
    /// Forgets the large merge once the leaf is within its limit, or with
    /// <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> off. The row says so with its next write.
    /// </summary>
    private void KeepDividingWhileOverLimit(ResolvedLatticeOptions options) =>
        state.State.DividesOnAfterMerge &= options.AsyncLeafSplitCompletion && IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes);

    /// <summary>
    /// A division leaves this leaf over its limit, or it is the new half and has been given more rows than
    /// it may hold, because a large merge brought them (issue #6997). The shard root divides both halves
    /// further, but it knows of them only in memory. If it stops, a leaf that stays open would keep its
    /// rows until its next write. One that closes has it in its row
    /// (<see cref="State.LeafNodeState.DividesOnAfterMerge"/>). If the shard root was faster, the timer is gone or
    /// finds nothing to do.
    /// Not after a batch write: scans, counts and topology changes wait for the divisions a leaf asks for,
    /// and a load of large batches would need thousands (issue #7133).
    /// </summary>
    private void RequestNextDivision(ResolvedLatticeOptions options)
    {
        KeepDividingWhileOverLimit(options);
        if (state.State.DividesOnAfterMerge && _divisionWatchdog is null)
        {
            TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
        }
    }

    /// <summary>
    /// The division cannot begin yet: this leaf has to read a part of the log first (issue #7042), or
    /// writes admitted before it are still under way (issue #5706). Has the watchdog ask again, with a
    /// growing pause, for as long as the division is put off: the write that made it due may have been
    /// the leaf's last, as in the first leaf of a new shard. The call that would have divided the leaf
    /// is over, so this holds with <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> off as well.
    /// </summary>
    private void PutDivisionOff()
    {
        RecordSplitAttempt(LatticeMetrics.LeafSplitCommitsInFlight);
        _divisionWaits = true;
        if (_divisionWatchdog is null)
            TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
    }

    /// <summary>
    /// A batch write has failed. Arms the watchdog if a division completed meanwhile and is not
    /// linked: its report travels in a write's result and is lost with it, and a repeated batch
    /// write does not make it again (issue #7072). Not for any other division: the shard root
    /// counts what the watchdog requests, so serial reads would wait for a merely slow link.
    /// </summary>
    /// <param name="unlinkedBefore">The new leaf that was not linked when the write began, if any.</param>
    private void WatchUnreportedDivision(GrainId? unlinkedBefore)
    {
        if (HasUnlinkedSplit && state.State.UnlinkedSplitSiblingId != unlinkedBefore && _divisionWatchdog is null)
        {
            TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
        }
    }

    /// <summary>
    /// A division has begun and is not over by the stored row, and until then this leaf keeps its part of the log
    /// (issue #7047). Has it go on if nothing else does: whoever wants a snapshot or the log calls this. The watchdog then
    /// asks without an end, with a growing pause, also with <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> off.
    /// </summary>
    private void HaveDivisionGoOn()
    {
        if (_divisionWatchdog is null)
            TryArmDivisionWatchdog(TimeSpan.Zero);
    }

    private bool HasDivisionWork(ResolvedLatticeOptions options)
        => NeedsSplitRecovery || IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes);

    /// <summary>
    /// Whether the watchdog has to see to a division: one that has begun, or that somebody asked for and that had to wait.
    /// It also runs for other reasons, and a leaf that is merely over its limit waits for its next write.
    /// </summary>
    private bool WantsDivision(ResolvedLatticeOptions options)
        => NeedsSplitRecovery || ((_divisionRequested || _divisionWaits || _divisionOwed || state.State.DividesOnAfterMerge) && HasDivisionWork(options));

    private IShardRootGrain DivisionShardRoot()
        => grainFactory.GetGrain<IShardRootGrain>($"{state.State.TreeId}/{state.State.ShardIndex ?? 0}");

    private bool TryArmDivisionWatchdog(TimeSpan dueTime)
    {
        try
        {
            // The turn cannot start before this assignment: it is queued on the
            // activation and the current turn does not yield before it returns.
            var armed = this.RegisterGrainTimer(
                _ => RunDivisionWatchdogAsync(),
                new GrainTimerCreationOptions(dueTime, Timeout.InfiniteTimeSpan) { Interleave = true });
            System.Threading.Interlocked.Exchange(ref _divisionWatchdog, armed)?.Dispose();
            return true;
        }
        catch
        {
            // No grain runtime (a unit harness) or a deactivating activation.
            return false;
        }
    }

    private async Task RunDivisionWatchdogAsync()
    {
        var rearm = false;
        try
        {
            await AwaitReplayBarrierAsync();
            if (HasHandOnToStore || OwesSnapshotAfterWait)
            {
                await TryCaptureSnapshotForAdvisoryAsync();
            }

            await TryDropRowsAboveRangeAsync();
            if (HasHandOnToStore)
            {
                // Without an end: opened from its old snapshot, the leaf would hand the rows on again (issue #7085).
                _divisionWatchdogRequests = Math.Min(_divisionWatchdogRequests + 1, WatchdogRequestsWhileWaiting);
                rearm = true;
                return;
            }

            if (HoldsRowsAboveRange && _divisionWatchdogRequests < MaxDivisionWatchdogRequests
                && (RangeIsEmpty || !WantsDivision(await GetOptionsAsync())))
            {
                // The leaf that owns these rows did not take them, or nobody said whether they may go. Later again,
                // each time after a longer wait. A division drops them itself before it begins.
                _divisionWatchdogRequests++;
                rearm = true;
                return;
            }

            if (_rowsMayBeAway && !NeedsSplitRecovery && state.State.TreeId is not null)
            {
                // In memory the division is over, but that has not been stored.
                _divisionWatchdogRequests++;
                rearm = true;
                await PersistAsync();
                rearm = false;
            }

            var options = await GetOptionsAsync();
            if (!WantsDivision(options)
                || state.State.TreeId is null
                || (!_divisionWaits && !_rowsMayBeAway
                    && (!options.AsyncLeafSplitCompletion || _divisionWatchdogRequests >= MaxDivisionWatchdogRequests)))
            {
                // Done, or left to the next write, which requests it afresh.
                ClearDivisionRequest();
                return;
            }

            if (!_divisionRequested && _splitGate.CurrentCount == 0)
            {
                // A write is dividing the leaf and reports the division itself. The shard root
                // counts a request, so serial turns there would wait for it as well.
                rearm = true;
                return;
            }

            _divisionWatchdogRequests++;
            _divisionRequested = true;
            rearm = true;
            try
            {
                _divisionRefused = !await DivisionShardRoot().RequestLeafDivisionAsync(context.GrainId, requestedByWrite: false);
            }
            catch (Exception ex) when (HasUnlinkedSplit && _splitGate.CurrentCount > 0 && WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
            {
                // The shard root is still on v10.6.0 and knows no such request, but it links a division it is told of.
                _divisionRefused = true;
                await LinkCaptureSplitAsync(UnlinkedSplitResult());
            }

            if (_divisionRefused)
            {
                // The shard root holds as many divisions as it will: "not now". A busy
                // shard root is not a division that keeps failing, so the request stands
                // and the attempt does not count towards giving up on it.
                _divisionWatchdogRequests = Math.Max(0, _divisionWatchdogRequests - 1);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogDivisionRequestFault(ex);
        }
        finally
        {
            if (rearm)
            {
                var exponent = Math.Min(_divisionWatchdogRequests, 16);
                var delay = TimeSpan.FromTicks(Math.Min(
                    DivisionWatchdogInitialDelay.Ticks << exponent,
                    DivisionWatchdogMaxDelay.Ticks));
                TryArmDivisionWatchdog(delay);
            }
        }
    }

    private void ClearDivisionRequest()
    {
        _divisionRequested = false;
        _divisionRefused = false;
        _divisionOwed = false;
        if (_options is { } options)
            KeepDividingWhileOverLimit(options);
        _divisionWatchdogRequests = 0;
        System.Threading.Interlocked.Exchange(ref _divisionWatchdog, null)?.Dispose();
        if (_divisionPlace is { IsTurn: true } place)
            place.Dispose();
        if (HasHandOnToStore)
            TryArmDivisionWatchdog(DivisionWatchdogInitialDelay);
    }

    private void LogDivisionRequestFault(Exception ex)
    {
        var logger = ResolveLogger();
        if (logger is not null && logger.IsEnabled(LogLevel.Debug))
        {
            logger.LogDebug(
                ex,
                "Leaf '{LeafId}' of tree '{TreeId}' could not request its division of the shard root.",
                context.GrainId,
                state.State.TreeId);
        }
    }
}
