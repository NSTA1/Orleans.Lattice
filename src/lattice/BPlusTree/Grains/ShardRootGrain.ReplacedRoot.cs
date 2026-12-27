using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What a bulk load has left to move from the root it replaced (issue #7149).
/// <para>
/// A batch write beside a load can store rows on the root that the load is about to replace. The load moves them once its
/// own root is stored. When it broke off in between, nothing did so again: until a leaf of the loaded tree had read them
/// from the log, a delete found nothing to delete, and a create-only write replaced the value. So the write that
/// stores the new root notes the old one, and the next call that reads or decides moves the rows first. Merging them by
/// their stamps can be repeated.
/// </para>
/// <para>
/// <b>An old root that does not answer does not close the shard.</b> Reads and plain writes go on without those rows, as
/// they did before. A call that decides by a missing key is refused, but no longer than <see cref="ReplacedRootLimit"/>:
/// by then the loaded leaves have read the rows from the log themselves, unless their start position lies above them.
/// The note stays, and the move is tried again.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>How long one call waits for the move.</summary>
    private static readonly TimeSpan ReplacedRootWait = TimeSpan.FromSeconds(5);

    /// <summary>How long calls that decide by a missing key are refused, from when this activation first tried in vain.</summary>
    private static TimeSpan ReplacedRootLimit => ReplacedRootLimitForTest ?? TimeSpan.FromMinutes(10);

    internal static TimeSpan? ReplacedRootLimitForTest { get; set; }

    private static readonly TimeSpan LongestReplacedRootPause = TimeSpan.FromMinutes(1);

    /// <summary>The move under way. The load that replaced the root runs the first one.</summary>
    private Task<long[]?>? _replacedRootMove;

    /// <summary>No batch write that was let in before the new root was shown can still store a row on the old one.</summary>
    private bool _replacedRootIsQuiet = true;

    private bool _replacedRootWaitSpent;
    private int _replacedRootFailures;
    private long _replacedRootTryFrom;
    private long _replacedRootRefusesUntil;

    /// <summary>
    /// Notes the root that is being replaced, in the step that shows the new one: the shard's own, or the empty one that the
    /// load has made itself.
    /// </summary>
    private void NoteReplacedRoot(GrainId? seededRoot, GrainId newRoot)
    {
        _replacedRootMove = null;
        if ((state.State.RootNodeId ?? seededRoot) is not { } old || old == newRoot)
            return;
        state.State.ReplacedRoot = new() { RootId = old, WasLeaf = state.State.RootNodeId is null || state.State.RootIsLeaf };
        (_replacedRootIsQuiet, _replacedRootFailures, _replacedRootTryFrom, _replacedRootRefusesUntil) = (false, 0, 0, 0);
    }

    /// <summary>Whether a call that reads has to wait for the move, or to begin it.</summary>
    private bool AwaitsReplacedRoot =>
        state.State.ReplacedRoot is not null
        && (_replacedRootMove is { IsCompleted: false } ? !_replacedRootWaitSpent : Environment.TickCount64 >= _replacedRootTryFrom);

    /// <summary>Moves the rows if any are noted, or waits for the one that does. Never throws, and waits no longer than <see cref="ReplacedRootWait"/>.</summary>
    private async Task TryMoveReplacedRootAsync()
    {
        if (!AwaitsReplacedRoot)
            return;

        try
        {
            await MoveReplacedRootAsync().WaitAsync(ReplacedRootWait).ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext);
        }
        catch (Exception ex)
        {
            _replacedRootWaitSpent |= ex is TimeoutException;
        }
    }

    /// <summary>
    /// Call before anything decides by a key that the shard does not hold: a delete, a create-only or conditional write.
    /// One that would leave the rows behind for good, such as another load or a split, is refused
    /// <paramref name="forAsLongAsItTakes"/>.
    /// </summary>
    /// <exception cref="LatticeSaturatedException">The rows of the replaced root are not here yet. Nothing was applied.</exception>
    private async ValueTask EnsureNoRowIsOnReplacedRootAsync(bool forAsLongAsItTakes = false)
    {
        if (state.State.ReplacedRoot is null)
            return;
        await TryMoveReplacedRootAsync();
        if (state.State.ReplacedRoot is { } owed
            && (forAsLongAsItTakes || _replacedRootMove is { IsCompleted: false } || Environment.TickCount64 < _replacedRootRefusesUntil))
            throw CreateReplacedRootRefusal(owed);
    }

    /// <summary>
    /// <see cref="BeginBatchWrite"/> for a batch that decides by what its keys hold. The move waits for every batch that has a
    /// slot, so this one waits for the move without one, and gives its slot back if a load has shown its root since it took it.
    /// </summary>
    private async Task<int> BeginDecidingBatchWriteAsync()
    {
        while (true)
        {
            if (state.State.ReplacedRoot is not null)
            {
                await PrepareForWriteAsync();
                await EnsureNoRowIsOnReplacedRootAsync();
            }

            // Still there only when the rows have been missing for longer than the limit.
            var goesOnWithout = state.State.ReplacedRoot;
            ThrowIfBatchWriteLimitReached();
            var slot = BeginBatchWrite();
            var isReady = false;
            try
            {
                await PrepareForWriteAsync();
                await EnsureRoutingGenerationAsync();
                isReady = state.State.ReplacedRoot is not { } owed || owed == goesOnWithout;
            }
            finally
            {
                if (!isReady)
                    EndBatchWrite(slot);
            }

            if (isReady)
                return slot;
        }
    }

    private LatticeSaturatedException CreateReplacedRootRefusal(ReplacedRoot owed) => new(
        $"Shard {MyShardIndex} of tree '{TreeId}' has not moved the rows yet that a batch write stored on root {owed.RootId} before a bulk load replaced it. "
        + "Refusing the request before it applied anything, because it could miss one of them. Retry with backoff.",
        TreeId,
        LatticeSaturationSource.ReplayPermitAdmission);

    /// <summary>The move under way, or a new one. The load gets its result also if another call has moved the rows already.</summary>
    private Task<long[]?> MoveReplacedRootAsync()
    {
        if (state.State.ReplacedRoot is null && _replacedRootMove is { IsCompletedSuccessfully: true })
            return _replacedRootMove;
        if (_replacedRootMove is not { IsCompleted: false })
        {
            _replacedRootWaitSpent = false;
            _replacedRootMove = RunAsync();
        }

        return _replacedRootMove;

        async Task<long[]?> RunAsync()
        {
            // Not under what the caller has set for its own writes, such as the batch it prepares.
            RequestContext.Clear();
            using var system = LatticeAccessGateContext.EnterSystemOrigin();
            BeginRoutingMutation();
            try
            {
                var frontier = await RetireReplacedRootAsync();
                _replacedRootFailures = 0;
                return frontier;
            }
            catch (Exception ex)
            {
                if (_replacedRootFailures++ == 0)
                    _replacedRootRefusesUntil = Environment.TickCount64 + (long)ReplacedRootLimit.TotalMilliseconds;

                // At once the first time: often one call of the load has failed, and the old root is fine.
                var pause = _replacedRootFailures == 1
                    ? TimeSpan.Zero
                    : TimeSpan.FromSeconds(Math.Min(1 << Math.Min(_replacedRootFailures - 1, 6), LongestReplacedRootPause.TotalSeconds));
                _replacedRootTryFrom = Environment.TickCount64 + (long)pause.TotalMilliseconds;
                ArmBulkIdleClose();
                logger.LogWarning(
                    ex,
                    "Shard {ShardIndex} of tree '{TreeId}' could not move the rows that a batch write stored on root {RootId} before a bulk load replaced it. Such rows can be missing in reads until then, and deletes and create-only writes are refused for up to {Limit}. It tries again in {Pause} (issue #7149).",
                    MyShardIndex, TreeId, state.State.ReplacedRoot?.RootId, ReplacedRootLimit, pause);
                throw;
            }
            finally
            {
                EndRoutingMutation();
            }
        }
    }
}