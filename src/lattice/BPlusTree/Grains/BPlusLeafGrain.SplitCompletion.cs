using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Asynchronous leaf-split completion (issue #5847): a write that leaves the
/// leaf over capacity requests the division and is acknowledged at once; the
/// leaf completes and links the division on an interleaving turn of its own.
/// </summary>
/// <remarks>
/// <para>
/// The division itself is unchanged - <see cref="SplitIfNeededUnderGateAsync"/>
/// and <see cref="CompleteRecoverySplitUnderGateAsync"/> - and so is the link
/// obligation that keeps a completed division recoverable
/// (<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.UnlinkedSplitSiblingId"/>, issue #4795). What
/// moves is the driver. Inline, the triggering write paid the head capture, the
/// drain, the intent, the sibling's hand-off marker, the transfer, the close
/// and the shard root's link; here none of them is on a write's latency.
/// </para>
/// <para>
/// One completion is in flight per activation: a request while one is armed or
/// running only re-requests it, and the running turn re-checks before it ends.
/// A pass that declines to start (the #5706 drain, or a contended split gate)
/// or a link the root refuses re-drives itself after a back-off, and an
/// activation that finds an unfinished division requests one, so a division
/// completes and links with no further write. This is the
/// <c>SplitCompletesWithoutWrite</c> property of <c>spec/bplustree/SplitLink.tla</c>.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>First re-drive delay after a pass declines or faults.</summary>
    internal static readonly TimeSpan SplitCompletionInitialBackoff = TimeSpan.FromMilliseconds(50);

    /// <summary>Ceiling on the re-drive delay; the delay doubles per consecutive decline up to this.</summary>
    internal static readonly TimeSpan SplitCompletionMaxBackoff = TimeSpan.FromSeconds(5);

    /// <summary>The armed or running completion turn; non-null is the single-flight latch.</summary>
    private IGrainTimer? _splitCompletion;

    /// <summary>A division was requested since the running pass last looked.</summary>
    private bool _splitCompletionRequested;

    /// <summary>Consecutive declined or faulted passes, which set the back-off.</summary>
    private int _splitCompletionDeclines;

    /// <summary>Whether a completion is armed or running on this activation.</summary>
    internal bool SplitCompletionPendingForTest => _splitCompletion is not null;

    private enum SplitCompletionPass
    {
        NothingToDo,
        Completed,
        Declined,
    }

    /// <summary>
    /// The over-capacity tail of a write: requests the division when
    /// <see cref="LatticeOptions.AsyncLeafSplitCompletion"/> is on and a turn
    /// can be scheduled, and otherwise divides inline as before.
    /// </summary>
    private Task<SplitResult?> SplitOrRequestCompletionAsync(ResolvedLatticeOptions options)
        => TryRequestSplitCompletion(options)
            ? Task.FromResult<SplitResult?>(null)
            : SplitIfNeededUnderGateAsync(options.MaxLeafKeys, options.MaxLeafBytes, ownMutationScopes: 1);

    /// <summary>
    /// The split recovery a write runs before it applies (issues #3523 and
    /// #3583), less re-surfacing a completed but unlinked division while this
    /// leaf's own completion owns its link. Re-surfaced, it would put the root's
    /// link back on the write's latency for a link already under way. An
    /// interrupted division is still completed here, exactly as before.
    /// </summary>
    private Task<SplitResult?> RecoverSplitForWriteAsync()
        => !HasInterruptedSplit && _splitCompletion is not null
            ? Task.FromResult<SplitResult?>(null)
            : CompleteRecoverySplitUnderGateAsync();

    private bool TryRequestSplitCompletion(LatticeOptions options)
    {
        if (!options.AsyncLeafSplitCompletion)
        {
            return false;
        }

        if (_splitCompletion is not null)
        {
            _splitCompletionRequested = true;
            return true;
        }

        if (!TryArmSplitCompletion(TimeSpan.Zero))
        {
            return false;
        }

        _splitCompletionRequested = true;
        return true;
    }

    /// <summary>
    /// Requests a completion for a division this activation found unfinished
    /// (issue #5847): no write is relied on to re-surface it. The pass checks
    /// the option, so a tree that divides inline is left to its writes.
    /// </summary>
    private void RequestSplitCompletionOnActivation()
    {
        if (NeedsSplitRecovery && _splitCompletion is null && TryArmSplitCompletion(TimeSpan.Zero))
        {
            _splitCompletionRequested = true;
        }
    }

    private bool TryArmSplitCompletion(TimeSpan dueTime)
    {
        try
        {
            // The turn cannot start before this assignment: it is queued on the
            // activation and the current turn does not yield before it returns.
            _splitCompletion = this.RegisterGrainTimer(
                _ => RunSplitCompletionAsync(),
                new GrainTimerCreationOptions(dueTime, Timeout.InfiniteTimeSpan) { Interleave = true });
            return true;
        }
        catch
        {
            // No grain runtime (a unit harness) or a deactivating activation: the
            // caller divides inline, or leaves the obligation to the next write.
            _splitCompletion = null;
            return false;
        }
    }

    private async Task RunSplitCompletionAsync()
    {
        TimeSpan? redriveAfter = null;
        try
        {
            while (_splitCompletionRequested)
            {
                _splitCompletionRequested = false;
                var pass = await CompleteSplitPassAsync();
                if (pass == SplitCompletionPass.Declined)
                {
                    redriveAfter = NextSplitCompletionBackoff();
                    break;
                }

                _splitCompletionDeclines = 0;
                if (pass == SplitCompletionPass.Completed)
                {
                    // Writes may have landed during the division, and one division
                    // only halves a leaf that is several multiples of the byte bound.
                    _splitCompletionRequested = true;
                }
            }
        }
        catch (Exception ex)
        {
            redriveAfter = NextSplitCompletionBackoff();
            var logger = ResolveLogger();
            if (logger is not null && logger.IsEnabled(LogLevel.Warning))
            {
                logger.LogWarning(
                    ex,
                    "Leaf '{LeafId}' of tree '{TreeId}' could not complete or link a requested split; "
                    + "re-driving in {Delay} (attempt {Attempt}). The leaf stays correct while over capacity.",
                    context.GrainId,
                    state.State.TreeId,
                    redriveAfter,
                    _splitCompletionDeclines);
            }
        }
        finally
        {
            System.Threading.Interlocked.Exchange(ref _splitCompletion, null)?.Dispose();
            if (redriveAfter is { } delay && TryArmSplitCompletion(delay))
            {
                _splitCompletionRequested = true;
            }
        }
    }

    private TimeSpan NextSplitCompletionBackoff()
    {
        var exponent = Math.Min(_splitCompletionDeclines++, 16);
        var ticks = Math.Min(
            SplitCompletionInitialBackoff.Ticks << exponent,
            SplitCompletionMaxBackoff.Ticks);
        return TimeSpan.FromTicks(ticks);
    }

    /// <summary>
    /// One completion pass: resume an interrupted division, hand back an unlinked
    /// one, or divide an over-capacity leaf, then link the result through the
    /// shard root and retire the link obligation.
    /// </summary>
    private async Task<SplitCompletionPass> CompleteSplitPassAsync()
    {
        await AwaitReplayBarrierAsync();
        var options = await GetOptionsAsync();
        if (!options.AsyncLeafSplitCompletion)
        {
            return SplitCompletionPass.NothingToDo;
        }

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
            return SplitCompletionPass.NothingToDo;
        }

        if (division is null)
        {
            // The drain declined, the gate was contended, or a concurrent turn
            // finished the work. Only the last is done.
            return NeedsSplitRecovery || IsLeafOverCapacity(options.MaxLeafKeys, options.MaxLeafBytes)
                ? SplitCompletionPass.Declined
                : SplitCompletionPass.NothingToDo;
        }

        await LinkDivisionFromDonorAsync(division);

        // A retained obligation (the acknowledgement was deferred behind a busy
        // gate, or the sibling's marker did not close) is retried after a back-off
        // rather than re-linked at once.
        return state.State.UnlinkedSplitSiblingId == division.NewSiblingId
            ? SplitCompletionPass.Declined
            : SplitCompletionPass.Completed;
    }

    private async Task LinkDivisionFromDonorAsync(SplitResult division)
    {
        var treeId = state.State.TreeId
            ?? throw new InvalidOperationException("A split cannot be linked before the leaf has a tree id.");
        var shardRoot = grainFactory.GetGrain<IShardRootGrain>($"{treeId}/{state.State.ShardIndex ?? 0}");
        try
        {
            await shardRoot.LinkLeafSplitFromDonorAsync(division);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            // A shard root on a silo that predates #5847 links through the capture
            // route, which defers to its next operation when its link gate is busy.
            await shardRoot.LinkLeafSplitFromCaptureAsync(division);
        }

        if (division.Donor == context.GrainId)
        {
            await AcknowledgeSplitLinkRecordedAsync(division.NewSiblingId);
        }
    }
}
