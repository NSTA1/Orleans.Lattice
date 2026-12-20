using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Asynchronous leaf-split completion, leaf side (issue #5847): under concurrent
/// load a point write that leaves the leaf over capacity registers the division
/// with its shard root and is acknowledged; the shard root drives it (see
/// <c>ShardRootGrain.LeafDivision.cs</c>). A lone writer divides inline, and so
/// does every batch or merge write.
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
/// returns. When it declines - no other write in flight, a serial turn active, a
/// deactivation pending - the write divides inline exactly as before.
/// </para>
/// <para>
/// <b>Why a batch write carries its division.</b> A point write's latency is the
/// one a division lifts: the issue's insert p99. A batch write already pays for
/// its whole fan-out. And a batch write never held the shard root's serial turns
/// off - only point writes do - whereas a deferred division must hold them off
/// until it links, or a serial operation issued after the write is acknowledged
/// can see it half-done. Deferring batch divisions would therefore add a wait
/// that batch workloads never had: on the local two-silo rig under an
/// insert-heavy batch load, the shard roots' serial turns waited 24 s at the
/// median, and up to 105 s, behind deferred batch divisions.
/// </para>
/// <para>
/// One request is outstanding per activation: an over-capacity write while one is
/// outstanding returns at once. A watchdog armed with the request re-requests it
/// after a back-off while the leaf still has work - the division declined to start,
/// the shard root lost it, or its link did not land - so a division completes with
/// no further write. An activation that finds an unfinished or unlinked division
/// arms the watchdog too. This is the <c>SplitCompletesWithoutWrite</c> property
/// of <c>spec/bplustree/SplitLink.tla</c>.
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
    /// declining, or whose tree has gone, from re-requesting forever.
    /// </summary>
    internal const int MaxDivisionWatchdogRequests = 12;

    /// <summary>A division is requested of the shard root and not yet found complete.</summary>
    private bool _divisionRequested;

    /// <summary>The watchdog that re-requests an outstanding division.</summary>
    private IGrainTimer? _divisionWatchdog;

    /// <summary>Watchdog re-requests since the division was last found complete.</summary>
    private int _divisionWatchdogRequests;

    /// <summary>
    /// The shard root predates root-driven division (a rolling upgrade), so this
    /// activation divides inline.
    /// </summary>
    private bool _rootDivisionUnsupported;

    /// <summary>Whether a division is requested of the shard root and outstanding.</summary>
    internal bool DivisionRequestedForTest => _divisionRequested;

    /// <summary>
    /// The over-capacity tail of a point write: when
    /// <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> is on, offers the
    /// division to the shard root, which takes it under concurrent load; otherwise,
    /// or when the shard root declines, divides inline as before.
    /// </summary>
    private async Task<SplitResult?> SplitOrRequestCompletionAsync(ResolvedLatticeOptions options)
    {
        if (options.AsyncLeafSplitCompletion && await TryRequestDivisionAsync())
        {
            return null;
        }

        return await SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 1);
    }

    /// <summary>
    /// The split recovery a write runs before it applies (issues #3523 and
    /// #3583), less re-surfacing a completed but unlinked division while the shard
    /// root is driving this leaf's division: it links it, and a write handing it
    /// back would put the link on that write's latency. An interrupted division is
    /// still completed here, exactly as before.
    /// </summary>
    private Task<SplitResult?> RecoverSplitForWriteAsync()
        => !HasInterruptedSplit && _divisionRequested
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
    /// unlinked (issue #5847): no write is relied on to re-surface it. The
    /// watchdog checks the option, so a tree that divides inline is left to its
    /// writes.
    /// </summary>
    private void RequestDivisionOnActivation()
    {
        if (NeedsSplitRecovery && _divisionWatchdog is null)
        {
            TryArmDivisionWatchdog(TimeSpan.Zero);
        }
    }

    private bool HasDivisionWork(ResolvedLatticeOptions options)
        => NeedsSplitRecovery || IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes);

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
            var options = await GetOptionsAsync();
            if (!options.AsyncLeafSplitCompletion
                || !HasDivisionWork(options)
                || state.State.TreeId is null
                || _divisionWatchdogRequests >= MaxDivisionWatchdogRequests)
            {
                // Done, or left to the next write, which requests it afresh.
                ClearDivisionRequest();
                return;
            }

            _divisionWatchdogRequests++;
            _divisionRequested = true;
            rearm = true;
            await DivisionShardRoot().RequestLeafDivisionAsync(context.GrainId, requestedByWrite: false);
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
        _divisionWatchdogRequests = 0;
        System.Threading.Interlocked.Exchange(ref _divisionWatchdog, null)?.Dispose();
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
