using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Manages tree resizing by taking an online snapshot to a new physical tree,
/// swapping the tree alias, and soft-deleting the old physical tree.
/// <para>
/// The resize flow is:
/// <list type="number">
/// <item><description><see cref="ResizePhase.Snapshot"/> - online snapshot of the logical
/// tree to a new physical tree with the desired sizing. The source tree remains
/// fully available for reads and writes; every accepted mutation, including a
/// typed CRDT delta apply and a bulk append, is shadow-forwarded to the
/// destination (see <c>ShardRootGrain.ResizeMirror.cs</c>, issue #4618).
/// The snapshot's routing-map-driven shard copy is described on
/// <see cref="TreeSnapshotGrain"/>.</description></item>
/// <item><description><see cref="ResizePhase.Swap"/> - fence every old physical shard the
/// snapshot shadow-forwarded into the Rejecting phase, then set alias so the
/// logical tree ID points to the new physical tree, carrying over the routing
/// map the copy followed. Fencing first means no router whose cached alias
/// predates the swap can read the old copy once the new one has taken a write;
/// it gets <see cref="StaleTreeRoutingException"/> and retries until the alias
/// moves.</description></item>
/// <item><description><see cref="ResizePhase.Reject"/> - confirm every shard of the
/// old physical tree the snapshot shadow-forwarded - the pinned range and every
/// shard the routing map names, including one an adaptive split allocated above
/// the pinned count - is in the Rejecting phase (idempotent; the swap already
/// moved them there) so any lingering client request
/// that reaches one of them throws <see cref="StaleTreeRoutingException"/> and
/// retries against the new alias target.</description></item>
/// <item><description><see cref="ResizePhase.Cleanup"/> - soft-delete the old physical
/// tree to reclaim storage.</description></item>
/// </list>
/// During the <see cref="LatticeOptions.SoftDeleteDuration"/> window, the resize
/// can be undone with <see cref="UndoResizeAsync"/>. Undo is also available
/// before the alias swap (during the drain) - in that case the destination
/// tree is deleted and shadow-forward cleared without touching the source.
/// </para>
/// <para>
/// The public undo path goes through <see cref="RequestUndoAsync"/>, which is
/// interleaved: it persists the undo intent in a slot separate from the phase
/// state and returns, and the phase loop runs the unwind at its next tick or
/// snapshot slice boundary. A non-reentrant undo would queue behind the very
/// phase it exists to stop (issue 3923).
/// </para>
/// Key format: <c>{treeId}</c>.
/// </summary>
internal sealed class TreeResizeGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILogger<TreeResizeGrain> logger,
    ITagIndexReconcileTrigger tagIndexReconcileTrigger,
    [PersistentState("tree-resize", LatticeOptions.StorageProviderName)]
    IPersistentState<TreeResizeState> state,
    [PersistentState("tree-resize-undo", LatticeOptions.StorageProviderName)]
    IPersistentState<TreeResizeUndoState> undoIntent,
    ILatticeReplicationContext? replicationContext = null)
    : CoordinatorGrain<TreeResizeGrain>(context, reminderRegistry, logger), ITreeResizeGrain
{
    private string TreeId => Context.GrainId.Key.ToString()!;
    private LatticeOptions Options => optionsMonitor.Get(TreeId);

    /// <summary>
    /// Serialises every write to the <c>undoIntent</c> slot. The interleaved
    /// <see cref="RequestUndoAsync"/> can run concurrently with itself and with a
    /// phase turn that records an unwind's outcome, and two in-flight writes to one
    /// storage row would race each other's ETag.
    /// </summary>
    private readonly SemaphoreSlim _undoIntentGate = new(1, 1);

    /// <summary>
    /// How long a before-swap unwind waits for the destination's discard before
    /// it resets the resize regardless. The discard persists its own discarded
    /// mark first and keeps running on the deletion grain after the wait ends;
    /// awaiting it in full let a slow WAL trim outlast the caller's response
    /// timeout, so the bootstrap coordinator's abort failed every tick and the
    /// superseded copy was never released (issue #5569).
    /// </summary>
    internal TimeSpan BeforeSwapDiscardWait { get; set; } = TimeSpan.FromSeconds(10);

    private Task? _inFlightDiscard;
    private string? _inFlightDiscardTreeId;

    /// <summary>
    /// Starts the discard of <paramref name="destinationTreeId"/>, or adopts the
    /// one an earlier attempt left running. A retried unwind relaunching the
    /// discard on every tick stacked unbounded deletion work on the destination
    /// while each earlier call was still in flight (issue #6467); the discard is
    /// idempotent, so the running call is the one to wait on.
    /// </summary>
    private Task StartOrAdoptDiscard(string destinationTreeId)
    {
        // A discard that finished successfully since the last attempt is adopted too,
        // so the retry that observes it does not launch a second one; only a faulted
        // or cancelled discard is relaunched.
        if (_inFlightDiscard is { } running
            && (!running.IsCompleted || running.IsCompletedSuccessfully)
            && string.Equals(_inFlightDiscardTreeId, destinationTreeId, StringComparison.Ordinal))
        {
            return running;
        }

        var discard = grainFactory.GetGrain<ITreeDeletionGrain>(destinationTreeId).DiscardDerivedPhysicalTreeAsync();
        _inFlightDiscard = discard;
        _inFlightDiscardTreeId = destinationTreeId;
        return discard;
    }

    /// <summary>
    /// Waits up to <see cref="BeforeSwapDiscardWait"/> for an after-swap undo's
    /// discard of the resized copy. Past the wait the attempt fails and the undo
    /// is retried on the next tick, adopting the same discard rather than
    /// launching another (issue #6467); the steps before it are idempotent on a
    /// resumed undo.
    /// </summary>
    private async Task AwaitAfterSwapDiscardAsync(string destinationTreeId)
    {
        var discard = StartOrAdoptDiscard(destinationTreeId);
        if (await Task.WhenAny(discard, Task.Delay(BeforeSwapDiscardWait)).ConfigureAwait(true) == discard)
        {
            await discard.ConfigureAwait(true);
            return;
        }

        throw new TimeoutException(
            $"Discard of resize destination '{destinationTreeId}' for tree '{TreeId}' did not finish within {BeforeSwapDiscardWait}; the undo is retried.");
    }

    private async Task AwaitBeforeSwapDiscardAsync(Task discard, string destinationTreeId)
    {
        if (await Task.WhenAny(discard, Task.Delay(BeforeSwapDiscardWait)).ConfigureAwait(true) == discard)
        {
            await discard.ConfigureAwait(true);
            return;
        }

        _ = discard.ContinueWith(
            static (t, s) =>
            {
                var (log, tree) = ((ILogger, string))s!;
                log.LogWarning(t.Exception, "Background discard of resize destination {Tree} failed", tree);
            },
            ((ILogger)Logger, destinationTreeId),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        Logger.LogInformation(
            "Discard of resize destination {Tree} still running after {Wait}; resetting the resize without waiting",
            destinationTreeId, BeforeSwapDiscardWait);
    }

    /// <summary>
    /// How long one before-swap unwind waits for the in-flight snapshot's abort.
    /// The unwind runs on a phase turn, so an abort that never returns would hold
    /// the turn indefinitely (issue #6444); past this wait the attempt fails and
    /// the still-pending undo is retried on the next tick.
    /// </summary>
    internal TimeSpan SnapshotAbortWait { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How many consecutive <see cref="SnapshotAbortWait"/> timeouts an unwind
    /// tolerates before it stops waiting for the abort and completes the
    /// compensation without it. Withdrawing the undo instead left the resize
    /// in progress with its alias reservation held, refusing every later
    /// bootstrap copy of the tree (issue #6485). Completing is safe: clearing
    /// shadow-forward makes every further snapshot step fail, and the queued
    /// abort is idempotent and operation-guarded when it finally runs.
    /// </summary>
    internal int SnapshotAbortMaxAttempts { get; set; } = 5;

    private int _snapshotAbortTimeouts;

    private async Task AwaitSnapshotAbortAsync(Task abort, string operationId)
    {
        if (await Task.WhenAny(abort, Task.Delay(SnapshotAbortWait)).ConfigureAwait(true) == abort)
        {
            await abort.ConfigureAwait(true);
            _snapshotAbortTimeouts = 0;
            return;
        }

        _ = abort.ContinueWith(
            static (t, s) =>
            {
                var (log, op) = ((ILogger, string))s!;
                log.LogWarning(t.Exception, "Background snapshot abort for resize {OperationId} failed", op);
            },
            ((ILogger)Logger, operationId),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        if (++_snapshotAbortTimeouts >= SnapshotAbortMaxAttempts)
        {
            _snapshotAbortTimeouts = 0;
            Logger.LogWarning(
                "The snapshot for resize {OperationId} of tree {TreeId} did not abort within {Attempts} attempts of {Wait}; "
                + "completing the undo without it",
                operationId, TreeId, SnapshotAbortMaxAttempts, SnapshotAbortWait);
            return;
        }

        throw new TimeoutException(
            $"The snapshot for resize '{operationId}' of tree '{TreeId}' did not abort within {SnapshotAbortWait}; the undo is retried.");
    }

    /// <summary>
    /// The resize fields the interleaved reads report, as last persisted.
    /// </summary>
    private readonly record struct DurableResize(
        bool InProgress, bool Complete, string? OperationId, string? OldPhysicalTreeId, string? SnapshotTreeId,
        ResizePhase Phase, int CopyShardCount, string? AliasReservationId, bool HoldForBootstrap,
        string? LastBootstrapCopyTreeId)
    {
        public bool HasUndoTargets => OldPhysicalTreeId is not null && SnapshotTreeId is not null;
    }

    /// <summary>
    /// The undo-intent fields the interleaved reads report, as last persisted.
    /// </summary>
    private readonly record struct DurableIntent(
        string? RequestedOperationId, string? FailedOperationId, string? FailureMessage,
        string? UndoneOperationId, DateTime? UndoneAtUtc);

    // What the interleaved reads (RequestUndoAsync, GetUndoProgressAsync,
    // IsIdleAsync) answer from. Every phase transition mutates the in-memory state
    // first, then awaits WriteStateAsync, and reverts the mutation if that write
    // fails - so an interleaved read of the live state can land inside that window
    // and report a transition (a completion, say) that is then rolled back,
    // breaking the documented monotonic completion guarantee. These copies move
    // only when a write has succeeded, and are captured at activation once the
    // persisted state has been read. Phase turns keep reading the live state.
    private DurableResize? _durableResize;
    private DurableIntent? _durableIntent;

    private DurableResize DurableResizeState => _durableResize ??= CaptureResize();

    private DurableIntent DurableIntentState => _durableIntent ??= CaptureIntent();

    private DurableResize CaptureResize() => new(
        state.State.InProgress, state.State.Complete, state.State.OperationId,
        state.State.OldPhysicalTreeId, state.State.SnapshotTreeId,
        state.State.Phase, state.State.ShardIndices?.Length ?? state.State.ShardCount,
        state.State.AliasReservationId, state.State.HoldForBootstrap, state.State.LastBootstrapCopyTreeId);

    private DurableIntent CaptureIntent() => new(
        undoIntent.State.RequestedOperationId, undoIntent.State.FailedOperationId,
        undoIntent.State.FailureMessage, undoIntent.State.UndoneOperationId, undoIntent.State.UndoneAtUtc);

    /// <inheritdoc />
    protected override Task OnActivateCoreAsync(CancellationToken cancellationToken)
    {
        _durableResize = CaptureResize();
        _durableIntent = CaptureIntent();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Persists <see cref="TreeResizeState"/> and, only once the write has
    /// succeeded, publishes what was written to the interleaved reads.
    /// </summary>
    private async Task WriteResizeStateAsync()
    {
        var written = CaptureResize();
        await state.WriteStateAsync();
        _durableResize = written;
    }

    /// <summary>
    /// Persists the undo-intent slot and, only once the write has succeeded,
    /// publishes what was written to the interleaved reads.
    /// </summary>
    private async Task WriteUndoIntentAsync()
    {
        var written = CaptureIntent();
        await undoIntent.WriteStateAsync();
        _durableIntent = written;
    }

    /// <inheritdoc />
    protected override string KeepaliveReminderName => "resize-keepalive";

    /// <inheritdoc />
    /// <remarks>
    /// A completed resize whose undo has been accepted still has work outstanding,
    /// so the keepalive keeps the phase loop armed until the unwind lands. So does
    /// a completed resize that still holds the tree's alias reservation, which a
    /// completion interrupted before its release leaves behind: the next phase
    /// tick releases it (issue #4527).
    /// </remarks>
    protected override bool InProgress =>
        state.State.InProgress || UndoPending || HoldsReservationAfterCompletion;

    /// <summary>
    /// <see langword="true"/> when no resize is running or unwinding but the
    /// persisted state still holds the tree's alias reservation - left by a
    /// completion interrupted between persisting itself and releasing it.
    /// </summary>
    private bool HoldsReservationAfterCompletion =>
        !state.State.InProgress && state.State.AliasReservationId is not null && _undoRunning == 0;

    /// <summary>
    /// <see langword="true"/> while an accepted undo still names the current
    /// resize and that resize can still be undone. It turns false by itself once
    /// the unwind resets the resize state, or once a new resize replaces the
    /// operation id, so the intent slot never needs clearing to stop being pending.
    /// </summary>
    private bool UndoPending =>
        undoIntent.State.RequestedOperationId is { } requested
        && (state.State.InProgress || state.State.Complete)
        && string.Equals(requested, state.State.OperationId, StringComparison.Ordinal);

    /// <summary>
    /// <see cref="UndoPending"/> as last persisted, for the interleaved reads.
    /// </summary>
    private bool DurableUndoPending
    {
        get
        {
            var resize = DurableResizeState;
            return DurableIntentState.RequestedOperationId is { } requested
                && (resize.InProgress || resize.Complete)
                && string.Equals(requested, resize.OperationId, StringComparison.Ordinal);
        }
    }

    /// <inheritdoc />
    protected override string LogContext => $"tree {TreeId}";

    /// <summary>
    /// The old physical tree's shards this resize shadow-forwards, rejects, and
    /// releases (see <see cref="TreeResizeState.ShardIndices"/>).
    /// </summary>
    private int[] OldShardIndices =>
        RoutedShardIndices.OrContiguous(state.State.ShardIndices, state.State.ShardCount);

    /// <summary>
    /// The destination tree id a resize or bootstrap copy of
    /// <paramref name="treeId"/> under <paramref name="operationId"/> writes to.
    /// Deterministic per operation, so a caller whose begin call timed out after
    /// the copy was recorded can still name the copy it must discard.
    /// </summary>
    internal static string ResizedTreeId(string treeId, string operationId) =>
        $"{treeId}/resized/{operationId}";

    /// <inheritdoc />
    public async Task<string> BeginBootstrapCopyAsync(string operationId)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);

        // An accepted abort has not finished unwinding (issue #6444): handing the
        // held copy back, or starting a new one over it, would race the unwind.
        if (UndoPending)
            throw new InvalidOperationException(
                $"An undo of the resize of tree '{TreeId}' (operation '{state.State.OperationId}') is still unwinding.");

        if (state.State.InProgress)
        {
            if (state.State.HoldForBootstrap
                && string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal))
            {
                return state.State.SnapshotTreeId!;
            }

            throw new InvalidOperationException(
                $"A resize or bootstrap copy is already in progress for tree '{TreeId}'.");
        }

        if (state.State.Complete
            && string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal)
            && state.State.SnapshotTreeId is { } completedTreeId)
        {
            return completedTreeId;
        }

        // No alias reservation is taken here (#5832): the copy reserves the alias
        // only at cutover, in CompleteBootstrapCopyAsync.
        try
        {
            var resolved = await optionsResolver.ResolveAsync(TreeId);
            await InitiateResizeStateAsync(
                resolved.MaxLeafKeys,
                resolved.MaxInternalChildren,
                state.State.Complete,
                holdForBootstrap: true,
                operationIdOverride: operationId);
            try
            {
                await StartCoordinatorAsync();
            }
            catch (Exception startException)
            {
                try
                {
                    await UndoResizeCoreAsync();
                }
                catch (Exception unwindException)
                {
                    Logger.LogError(unwindException,
                        "Failed to discard bootstrap copy '{OperationId}' after its coordinator could not start",
                        operationId);
                    throw new AggregateException(
                        $"Could not start or discard bootstrap copy '{operationId}' for tree '{TreeId}'.",
                        startException,
                        unwindException);
                }

                throw;
            }
            return state.State.SnapshotTreeId!;
        }
        finally
        {
            if (!state.State.InProgress) await ReleaseAliasAsync();
        }
    }

    /// <inheritdoc />
    public Task<bool> IsBootstrapCopyReadyAsync(string operationId)
    {
        // A copy the phase loop found superseded will never become cut-over-able,
        // so it is refused here rather than reported as not-yet-ready, which the
        // coordinator would wait on indefinitely (issue #5569).
        if (_supersededBootstrapOperationId is { } superseded
            && string.Equals(superseded, operationId, StringComparison.Ordinal)
            && string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal))
        {
            return Task.FromException<bool>(new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' for tree '{TreeId}' was superseded by another "
                + "alias change while it drained. " + BootstrapCopySupersession.RefusalMarker));
        }

        var durable = DurableResizeState;

        // A copy whose resize failed terminally - its snapshot slices faulted
        // until the retry cap unwound it (issue #6599) - will never become ready
        // either; report the recorded diagnosis instead of polling false forever.
        if ((!durable.InProgress || !string.Equals(durable.OperationId, operationId, StringComparison.Ordinal))
            && DurableIntentState is { FailedOperationId: { } failed, FailureMessage: { } failure }
            && string.Equals(failed, operationId, StringComparison.Ordinal))
        {
            return Task.FromException<bool>(new InvalidOperationException(failure));
        }

        return Task.FromResult(
            durable.InProgress
            && durable.HoldForBootstrap
            && durable.Phase == ResizePhase.BootstrapHold
            && string.Equals(durable.OperationId, operationId, StringComparison.Ordinal));
    }

    // The latest snapshot-entry count the bootstrap coordinator reported for the
    // copy named by _bootstrapProgressOperationId (issue #6577). Activation-local:
    // the coordinator re-reports on its next persisted batch.
    private string? _bootstrapProgressOperationId;
    private long _bootstrapEntriesApplied;

    /// <inheritdoc />
    public Task ReportBootstrapProgressAsync(string operationId, long entriesApplied)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        var durable = DurableResizeState;
        if (!durable.InProgress
            || !durable.HoldForBootstrap
            || !string.Equals(durable.OperationId, operationId, StringComparison.Ordinal))
        {
            return Task.CompletedTask;
        }

        if (!string.Equals(_bootstrapProgressOperationId, operationId, StringComparison.Ordinal))
        {
            _bootstrapProgressOperationId = operationId;
            _bootstrapEntriesApplied = 0;
        }

        // A re-driven drain restarts its count; any change is progress, so the
        // latest report wins rather than the maximum.
        _bootstrapEntriesApplied = Math.Max(0, entriesApplied);
        return Task.CompletedTask;
    }

    private long BootstrapEntriesAppliedFor(DurableResize resize) =>
        resize.HoldForBootstrap
        && string.Equals(_bootstrapProgressOperationId, resize.OperationId, StringComparison.Ordinal)
            ? _bootstrapEntriesApplied
            : 0;

    /// <inheritdoc />
    public Task<string?> GetBootstrapCopyTreeIdAsync()
    {
        var durable = DurableResizeState;
        return Task.FromResult(
            durable.InProgress
                && durable.HoldForBootstrap
                && durable.Phase == ResizePhase.BootstrapHold
                ? durable.SnapshotTreeId
                : null);
    }

    /// <inheritdoc />
    public Task<string?> GetHeldBootstrapCopyOperationIdAsync()
    {
        var durable = DurableResizeState;
        return Task.FromResult(
            durable.InProgress && durable.HoldForBootstrap ? durable.OperationId : null);
    }

    /// <inheritdoc />
    public Task<bool> IsBootstrapCopyCutoverTreeAsync(string physicalTreeId)
    {
        ArgumentException.ThrowIfNullOrEmpty(physicalTreeId);
        return Task.FromResult(
            string.Equals(DurableResizeState.LastBootstrapCopyTreeId, physicalTreeId, StringComparison.Ordinal));
    }

    /// <inheritdoc />
    public async Task CompleteBootstrapCopyAsync(string operationId)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);

        if (!string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' does not match the current resize operation for tree '{TreeId}'.");

        if (UndoPending)
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' for tree '{TreeId}' is being aborted and cannot be cut over.");

        if (!state.State.InProgress)
        {
            if (state.State.Complete)
            {
                await ReleaseAliasAsync();
                await CompleteCoordinatorAsync();
                return;
            }
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' is no longer in progress for tree '{TreeId}'.");
        }

        if (state.State.HoldForBootstrap && state.State.Phase != ResizePhase.BootstrapHold)
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' is not ready for alias cutover on tree '{TreeId}'.");

        if (state.State.HoldForBootstrap)
        {
            // The copy held no alias reservation while it was filled and held
            // (#5832), so it takes it now, before the cutover is persisted. A
            // refusal (LatticeAliasOperationInProgressException) leaves the copy
            // in BootstrapHold for the caller to retry once the holder finishes.
            await ReserveBootstrapCutoverAliasAsync(operationId);

            var prevHold = state.State.HoldForBootstrap;
            var prevPhase = state.State.Phase;
            var prevBootstrapCopyCutover = state.State.BootstrapCopyCutover;
            var prevLastBootstrapCopyTreeId = state.State.LastBootstrapCopyTreeId;
            state.State.HoldForBootstrap = false;
            state.State.Phase = ResizePhase.Swap;
            state.State.BootstrapCopyCutover = true;
            state.State.LastBootstrapCopyTreeId = state.State.SnapshotTreeId;
            try
            {
                await WriteResizeStateAsync();
            }
            catch
            {
                state.State.HoldForBootstrap = prevHold;
                state.State.Phase = prevPhase;
                state.State.BootstrapCopyCutover = prevBootstrapCopyCutover;
                state.State.LastBootstrapCopyTreeId = prevLastBootstrapCopyTreeId;
                throw;
            }
        }

        // The swap, reject and cleanup run on the phase loop, one bounded phase per
        // tick, rather than in this caller's turn (issue #6467): run in-turn they
        // outlasted the bootstrap coordinator's response timeout while it held its
        // own turn, starving every reseed and keepalive queued behind it. The
        // cutover is persisted above, so the caller polls the alias for completion.
        await StartCoordinatorAsync();
    }

    /// <inheritdoc />
    public Task AbortBootstrapCopyAsync(string operationId) =>
        RequestBootstrapCopyAbortAsync(operationId);

    /// <inheritdoc />
    public async Task<bool> RequestBootstrapCopyAbortAsync(string operationId)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);

        if (!string.Equals(state.State.OperationId, operationId, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' does not match the current resize operation for tree '{TreeId}'.");

        if (!state.State.InProgress)
        {
            if (!state.State.Complete && state.State.SnapshotTreeId is null) return true;
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' has already been cut over or completed for tree '{TreeId}'.");
        }

        if (!UndoPending
            && string.Equals(undoIntent.State.FailedOperationId, operationId, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Abort of bootstrap copy operation '{operationId}' for tree '{TreeId}' failed: {undoIntent.State.FailureMessage}");

        var registry = grainFactory.GetLatticeRegistry();
        var snapshotTreeId = state.State.SnapshotTreeId
            ?? throw new InvalidOperationException($"Bootstrap copy state for tree '{TreeId}' is incomplete.");
        if (string.Equals(await registry.ResolveAsync(TreeId), snapshotTreeId, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' has already become authoritative and cannot be discarded.");

        // The unwind waits on the snapshot grain's abort, which can outlast the
        // caller's response timeout and, run on this turn, starved every Begin and
        // Complete queued behind it (issue #6444). Record the intent instead and
        // let the phase loop carry the unwind out; the caller polls until the
        // copy reports discarded.
        bool accepted;
        await _undoIntentGate.WaitAsync().ConfigureAwait(true);
        try
        {
            accepted = !string.Equals(
                undoIntent.State.RequestedOperationId, operationId, StringComparison.Ordinal);
            if (accepted)
            {
                var prevRequested = undoIntent.State.RequestedOperationId;
                var prevRequestedAt = undoIntent.State.RequestedAtUtc;
                var prevFailed = undoIntent.State.FailedOperationId;
                var prevFailure = undoIntent.State.FailureMessage;
                undoIntent.State.RequestedOperationId = operationId;
                undoIntent.State.RequestedAtUtc = DateTime.UtcNow;
                undoIntent.State.FailedOperationId = null;
                undoIntent.State.FailureMessage = null;
                try
                {
                    await WriteUndoIntentAsync();
                }
                catch
                {
                    undoIntent.State.RequestedOperationId = prevRequested;
                    undoIntent.State.RequestedAtUtc = prevRequestedAt;
                    undoIntent.State.FailedOperationId = prevFailed;
                    undoIntent.State.FailureMessage = prevFailure;
                    throw;
                }
            }
        }
        finally
        {
            _undoIntentGate.Release();
        }

        if (accepted) await StartCoordinatorAsync();
        else StartPhaseTimer();

        Logger.LogInformation(
            "Abort of bootstrap copy {OperationId} for tree {TreeId} {Outcome}; the phase loop unwinds it at its next boundary.",
            operationId, TreeId, accepted ? "accepted" : "already pending");
        return false;
    }

    public async Task ResizeAsync(int newMaxLeafKeys, int newMaxInternalChildren)
    {
        if (newMaxLeafKeys <= 1)
            throw new ArgumentOutOfRangeException(nameof(newMaxLeafKeys), "Must be greater than 1.");
        if (newMaxInternalChildren <= 2)
            throw new ArgumentOutOfRangeException(nameof(newMaxInternalChildren), "Must be greater than 2.");
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);
        await ReserveAliasAsync();
        try
        {
            await ResizeCoreAsync(newMaxLeafKeys, newMaxInternalChildren);
        }
        finally
        {
            if (!state.State.InProgress) await ReleaseAliasAsync();
        }
    }

    private async Task ResizeCoreAsync(int newMaxLeafKeys, int newMaxInternalChildren)
    {
        if (newMaxLeafKeys <= 1)
            throw new ArgumentOutOfRangeException(nameof(newMaxLeafKeys), "Must be greater than 1.");
        if (newMaxInternalChildren <= 2)
            throw new ArgumentOutOfRangeException(nameof(newMaxInternalChildren), "Must be greater than 2.");

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);

        // An accepted undo has not finished unwinding: starting (or re-affirming)
        // a resize now would either be undone the moment the phase loop runs, or
        // - for a completed resize in its soft-delete window - replace the
        // operation id the undo names and silently drop an undo the caller was
        // told had been accepted.
        if (UndoPending)
            throw new InvalidOperationException(
                $"An undo of the resize of tree '{TreeId}' (operation '{state.State.OperationId}') is still " +
                "unwinding; start a new resize once tree_resize_status no longer reports undoRequested.");

        if (state.State.InProgress)
        {
            // Idempotent if same parameters.
            if (state.State.NewMaxLeafKeys == newMaxLeafKeys &&
                state.State.NewMaxInternalChildren == newMaxInternalChildren)
                return;

            throw new InvalidOperationException(
                $"A resize is already in progress for tree '{TreeId}' with different parameters " +
                $"(MaxLeafKeys={state.State.NewMaxLeafKeys}, MaxInternalChildren={state.State.NewMaxInternalChildren}).");
        }

        // Interlock: refuse to start a resize while a reshard is in flight.
        var reshard = grainFactory.GetGrain<ITreeReshardGrain>(TreeId);
        if (!await reshard.IsIdleAsync())
            throw new InvalidOperationException(
                $"A reshard is already in progress for tree '{TreeId}'; resize refused until reshard completes.");

        var priorComplete = state.State.Complete;
        if (priorComplete)
        {
            state.State.Complete = false;
        }

        // Empty-tree fast-path: if the tree has no live entries, repin
        // the structural leaf/internal sizes atomically on the registry and
        // short-circuit the coordinator machinery. No snapshot, no shadow-
        // forward, no alias swap.
        //
        // Probed via TreeEmptinessProbe rather than ILattice.CountAsync: the
        // fast path needs only a boolean, and a strongly-consistent count
        // reconciles against a moving shard map (retrying until
        // MaxScanRetries is spent), which can outlast the caller's response
        // budget on a tree being written concurrently. See TreeEmptinessProbe
        // for why an existence question needs no such reconciliation.
        var registryForProbe = grainFactory.GetLatticeRegistry();
        var (probeEntry, resolvedOptions) = await RegistryEntryOptions.ReadAsync(
            registryForProbe, optionsResolver, TreeId);
        var probeMap = probeEntry?.ShardMap
            ?? ShardMap.GetOrCreateDefaultShared(
                LatticeConstants.DefaultVirtualShardCount, resolvedOptions.ShardCount);

        if (await TreeEmptinessProbe.IsObservablyEmptyAsync(
                grainFactory,
                probeEntry?.PhysicalTreeId ?? TreeId,
                probeMap.GetPhysicalShardIndices(),
                resolvedOptions.EmptyTreeProbeBudget))
        {
            await ApplyEmptyTreeResizeAsync(newMaxLeafKeys, newMaxInternalChildren);
            return;
        }

        await InitiateResizeStateAsync(newMaxLeafKeys, newMaxInternalChildren, priorComplete);
        await StartCoordinatorAsync();
    }

    /// <summary>
    /// Empty-tree fast-path: repins <c>MaxLeafKeys</c> /
    /// <c>MaxInternalChildren</c> in the registry without running the online
    /// resize pipeline. Fails closed on a tree with no registry row rather than
    /// creating one (issue #4230): the resize's options resolve registers a
    /// never-created tree, so a missing row here means it was purged.
    /// </summary>
    private async Task ApplyEmptyTreeResizeAsync(int newMaxLeafKeys, int newMaxInternalChildren)
    {
        var registry = grainFactory.GetLatticeRegistry();
        var existing = await registry.GetEntryAsync(TreeId)
            ?? throw new LatticeTreeNotRegisteredException(TreeId, nameof(ResizeAsync));
        var updated = existing with
        {
            MaxLeafKeys = newMaxLeafKeys,
            MaxInternalChildren = newMaxInternalChildren,
        };
        await registry.UpdateAsync(TreeId, updated);

        // Snapshot before mutating so a transient WriteStateAsync failure
        // does not leave the in-memory Complete / NewMax* flags ahead of disk.
        var prevComplete = state.State.Complete;
        var prevNewMaxLeafKeys = state.State.NewMaxLeafKeys;
        var prevNewMaxInternalChildren = state.State.NewMaxInternalChildren;

        state.State.Complete = true;
        state.State.NewMaxLeafKeys = newMaxLeafKeys;
        state.State.NewMaxInternalChildren = newMaxInternalChildren;
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.Complete = prevComplete;
            state.State.NewMaxLeafKeys = prevNewMaxLeafKeys;
            state.State.NewMaxInternalChildren = prevNewMaxInternalChildren;
            throw;
        }
    }

    /// <summary>
    /// Persists the resize intent with <see cref="ResizePhase.Snapshot"/> phase,
    /// then kicks off the offline snapshot to the new physical tree. Refuses,
    /// restoring the state it replaced, when a shard migration is in flight on
    /// the tree (issue #4452); <paramref name="priorComplete"/> is whether that
    /// state recorded a completed resize the caller already cleared in memory.
    /// Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task InitiateResizeStateAsync(
        int newMaxLeafKeys,
        int newMaxInternalChildren,
        bool priorComplete = false,
        bool holdForBootstrap = false,
        string? operationIdOverride = null)
    {
        var operationId = operationIdOverride ?? Guid.NewGuid().ToString("N");
        ArgumentException.ThrowIfNullOrEmpty(operationId);

        // Resolve the current physical tree ID (may already be aliased from a
        // prior resize) and capture the old registry entry so UndoResizeAsync
        // can restore it. ResolveAsync is a projection of the entry, so one
        // registry read serves both.
        var registry = grainFactory.GetLatticeRegistry();
        var (oldEntry, resolved) = await RegistryEntryOptions.ReadAsync(registry, optionsResolver, TreeId);
        var currentPhysical = oldEntry?.PhysicalTreeId ?? TreeId;
        var snapshotTreeId = ResizedTreeId(TreeId, operationId);

        // The old physical shards the snapshot will shadow-forward, and so the
        // set this resize rejects and, on undo, releases. Computed exactly as
        // the snapshot computes it - the old physical tree's pinned count and
        // the logical tree's routing map - so the two coordinators address the
        // same shards, including any an adaptive split allocated above the pin.
        var physicalShardCount = string.Equals(currentPhysical, TreeId, StringComparison.Ordinal)
            ? resolved.ShardCount
            : (await optionsResolver.ResolveAsync(currentPhysical)).ShardCount;
        var shardIndices = RoutedShardIndices.Resolve(physicalShardCount, oldEntry?.ShardMap);

        // Snapshot every field this method writes so a transient
        // WriteStateAsync failure cannot leak in-memory mutations past the
        // ResizeAsync InProgress idempotency guard.
        var prevInProgress = state.State.InProgress;
        var prevPhase = state.State.Phase;
        var prevNewMaxLeafKeys = state.State.NewMaxLeafKeys;
        var prevNewMaxInternalChildren = state.State.NewMaxInternalChildren;
        var prevOperationId = state.State.OperationId;
        var prevShardCount = state.State.ShardCount;
        var prevComplete = state.State.Complete;
        var prevSnapshotTreeId = state.State.SnapshotTreeId;
        var prevOldPhysicalTreeId = state.State.OldPhysicalTreeId;
        var prevOldRegistryEntry = state.State.OldRegistryEntry;
        var prevShardIndices = state.State.ShardIndices;
        var prevHoldForBootstrap = state.State.HoldForBootstrap;
        var prevBootstrapCopyCutover = state.State.BootstrapCopyCutover;

        // Persist intent BEFORE any external side effects.
        _inFlightDiscard = null;
        _inFlightDiscardTreeId = null;
        state.State.InProgress = true;
        state.State.Phase = ResizePhase.Snapshot;
        state.State.NewMaxLeafKeys = newMaxLeafKeys;
        state.State.NewMaxInternalChildren = newMaxInternalChildren;
        state.State.OperationId = operationId;
        state.State.ShardCount = resolved.ShardCount;
        state.State.Complete = false;
        state.State.SnapshotTreeId = snapshotTreeId;
        state.State.OldPhysicalTreeId = currentPhysical;
        state.State.OldRegistryEntry = oldEntry;
        state.State.ShardIndices = shardIndices;
        state.State.HoldForBootstrap = holdForBootstrap;
        state.State.BootstrapCopyCutover = false;
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Phase = prevPhase;
            state.State.NewMaxLeafKeys = prevNewMaxLeafKeys;
            state.State.NewMaxInternalChildren = prevNewMaxInternalChildren;
            state.State.OperationId = prevOperationId;
            state.State.ShardCount = prevShardCount;
            state.State.Complete = prevComplete;
            state.State.SnapshotTreeId = prevSnapshotTreeId;
            state.State.OldPhysicalTreeId = prevOldPhysicalTreeId;
            state.State.OldRegistryEntry = prevOldRegistryEntry;
            state.State.ShardIndices = prevShardIndices;
            state.State.HoldForBootstrap = prevHoldForBootstrap;
            state.State.BootstrapCopyCutover = prevBootstrapCopyCutover;
            throw;
        }

        // Interlock with adaptive splits and online consolidations (issue
        // #4452): the shard set and map above are fixed for the whole resize,
        // so a migration in flight now would commit a map the resize never
        // carries. The intent is persisted first, so a migration that opens its
        // record after this read sees the resize and backs out itself (see
        // ShardMigrationResizeInterlock). A receiver snapshot bootstrap's read
        // fence is read the same way, after the intent is durable (issue #4526):
        // the copy this resize builds would serve the bootstrap's partial import
        // unfenced, and a bootstrap that arms its fence after this read sees the
        // resize in flight and waits.
        string? refusal;
        int? migratingShard = null;
        try
        {
            migratingShard = await ShardMigrationResizeInterlock.FindMigratingShardAsync(
                grainFactory, currentPhysical, AllocatedShardIndices(shardIndices, oldEntry?.NextShardIndex));
            refusal = migratingShard is { } migrating
                ? $"{ShardMigrationResizeInterlock.MigrationInProgressRefusalPrefix} on shard {migrating} of tree '{TreeId}'; resize refused until it completes."
                : await TreeBootstrapReadFence.FindFencedShardAsync(grainFactory, currentPhysical, shardIndices) is { } fenced
                    ? $"A snapshot bootstrap is draining into tree '{TreeId}' (shard {fenced} is read-fenced); resize refused until the bootstrap completes."
                    : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Fail closed, restoring the state this call replaced: a resize that
            // cannot establish the shards are free of migrations and bootstrap
            // fences must not start.
            refusal = $"Could not establish that no shard migration or snapshot bootstrap is in progress on tree '{TreeId}' ({ex.GetType().Name}); resize refused.";
        }

        if (refusal is not null)
        {
            state.State.InProgress = prevInProgress;
            state.State.Phase = prevPhase;
            state.State.NewMaxLeafKeys = prevNewMaxLeafKeys;
            state.State.NewMaxInternalChildren = prevNewMaxInternalChildren;
            state.State.OperationId = prevOperationId;
            state.State.ShardCount = prevShardCount;
            state.State.Complete = prevComplete || priorComplete;
            state.State.SnapshotTreeId = prevSnapshotTreeId;
            state.State.OldPhysicalTreeId = prevOldPhysicalTreeId;
            state.State.OldRegistryEntry = prevOldRegistryEntry;
            state.State.ShardIndices = prevShardIndices;
            state.State.HoldForBootstrap = prevHoldForBootstrap;
            state.State.BootstrapCopyCutover = prevBootstrapCopyCutover;

            // Restoring a completed predecessor keeps it undoable for the rest of
            // its soft-delete window.
            await WriteResizeStateAsync();

            // Only once this resize no longer holds splits, or the restarted
            // split would back out for it.
            if (migratingShard is { } stalled)
                ShardMigrationResizeInterlock.EnsureMigrationDriven(grainFactory, TreeId, stalled);
            throw new InvalidOperationException(refusal);
        }

        // Initiate the online snapshot from current physical tree to new tree.
        // Online mode keeps the source tree available for reads and writes
        // throughout the resize via the shadow-forwarding primitive. The
        // resize's operationId is threaded into the snapshot so both
        // coordinators stamp the same id onto the source shards' shadow-
        // forward state - the resize can then later call
        // EnterRejectingAsync / ClearShadowForwardAsync with this same id.
        var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(currentPhysical);
        await snapshot.SnapshotWithOperationIdAsync(snapshotTreeId, SnapshotMode.Online,
            newMaxLeafKeys, newMaxInternalChildren, operationId, TreeId);
    }

    public async Task RunResizePassAsync()
    {
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);
        if (!state.State.InProgress)
        {
            await ReleaseAliasAsync();
            return;
        }
        if (!AwaitingBootstrapCutover) await SyncAliasReservationWithPhaseAsync();

        if (UndoPending)
        {
            await RunPendingUndoAsync();
            return;
        }

        if (state.State.Phase == ResizePhase.Snapshot)
        {
            // The manual run-everything path: drive the snapshot to completion
            // in one call rather than one slice, as this method always has.
            var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(state.State.OldPhysicalTreeId!);
            await snapshot.RunSnapshotPassAsync();
            if (UndoPending)
            {
                await RunPendingUndoAsync();
                return;
            }

            await AdvanceToSwapAsync();
        }

        if (state.State.Phase == ResizePhase.BootstrapHold)
        {
            return;
        }

        if (state.State.Phase == ResizePhase.Swap)
        {
            await SwapAliasAsync();
        }

        if (state.State.Phase == ResizePhase.Reject)
        {
            await RejectOldShardsAsync();
        }

        if (state.State.Phase == ResizePhase.Cleanup)
        {
            await CleanupOldTreeAsync();
        }

        await CompleteResizeAsync();
    }

    public async Task UndoResizeAsync()
    {
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);
        if (state.State.HoldForBootstrap)
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{state.State.OperationId}' for tree '{TreeId}' must be aborted by its bootstrap coordinator.");
        var operationId = state.State.OperationId;
        await ExecuteUndoAsync();
        await RecordUndoneAsync(operationId);
    }

    /// <inheritdoc />
    public async Task<string> RequestUndoAsync()
    {
        // Interleaved with whatever turn currently holds the coordinator, so this
        // body reads the resize state and writes nothing but the separate intent
        // slot: the phase that holds the turn may be part-way through mutating
        // TreeResizeState, and a write of that row from here could persist the
        // half-applied transition or lose to its ETag (issue 3923). For the same
        // reason it validates against the resize state as last persisted, not
        // against a transition a phase has applied in memory and may yet revert.
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            Context.ActivationServices, TreeId, LatticeOperation.Admin);
        var resize = DurableResizeState;
        if (resize.HoldForBootstrap)
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{resize.OperationId}' for tree '{TreeId}' must be aborted by its bootstrap coordinator.");
        if (!resize.InProgress && !resize.Complete)
            throw new InvalidOperationException(NoResizeToUndoMessage());

        if (!resize.HasUndoTargets || resize.OperationId is not { } operationId)
            throw new InvalidOperationException(
                $"Resize state for tree '{TreeId}' is incomplete; cannot undo.");

        bool accepted;
        await _undoIntentGate.WaitAsync().ConfigureAwait(true);
        try
        {
            accepted = !string.Equals(
                undoIntent.State.RequestedOperationId, operationId, StringComparison.Ordinal);
            if (accepted)
            {
                var prevRequested = undoIntent.State.RequestedOperationId;
                var prevRequestedAt = undoIntent.State.RequestedAtUtc;
                var prevFailed = undoIntent.State.FailedOperationId;
                var prevFailure = undoIntent.State.FailureMessage;
                undoIntent.State.RequestedOperationId = operationId;
                undoIntent.State.RequestedAtUtc = DateTime.UtcNow;
                undoIntent.State.FailedOperationId = null;
                undoIntent.State.FailureMessage = null;
                try
                {
                    await WriteUndoIntentAsync();
                }
                catch
                {
                    undoIntent.State.RequestedOperationId = prevRequested;
                    undoIntent.State.RequestedAtUtc = prevRequestedAt;
                    undoIntent.State.FailedOperationId = prevFailed;
                    undoIntent.State.FailureMessage = prevFailure;
                    throw;
                }
            }
        }
        finally
        {
            _undoIntentGate.Release();
        }

        // Arm the phase loop that will carry the unwind out. A completed resize
        // has retired its keepalive and timer, so a newly accepted undo registers
        // them again; an in-flight resize normally has both already, and the
        // timer start is idempotent. Neither touches TreeResizeState.
        if (accepted) await StartCoordinatorAsync();
        else StartPhaseTimer();

        Logger.LogInformation(
            "Undo of resize {OperationId} for tree {TreeId} {Outcome}; the phase loop unwinds it at its next boundary.",
            operationId, TreeId, accepted ? "accepted" : "already pending");
        return operationId;
    }

    /// <summary>
    /// The first shard of the copy the tree currently routes to whose receiver
    /// snapshot bootstrap read fence is armed (issue #4526), or
    /// <see langword="null"/> when none is.
    /// </summary>
    private async Task<int?> FindBootstrapFencedShardAsync()
    {
        var registry = grainFactory.GetLatticeRegistry();
        var entry = await registry.GetEntryAsync(TreeId);
        var physical = entry?.PhysicalTreeId ?? TreeId;
        // An aliased copy owns its own pins; only reuse the logical row when
        // it is also the physical owner and has no lazy-seeding work left.
        var resolved = physical == TreeId
            && entry?.MaxLeafKeys is not null
            && entry.MaxInternalChildren is not null
            && entry.ShardCount is not null
                ? optionsResolver.Resolve(TreeId, entry)
                : await optionsResolver.ResolveAsync(physical);
        var shardCount = resolved.ShardCount;
        var shardIndices = RoutedShardIndices.Resolve(shardCount, entry?.ShardMap);
        return await TreeBootstrapReadFence.FindFencedShardAsync(grainFactory, physical, shardIndices);
    }

    /// <inheritdoc />
    public Task<ResizeUndoProgress> GetUndoProgressAsync()
    {
        var intent = DurableIntentState;
        return Task.FromResult(new ResizeUndoProgress(
            DurableUndoPending, intent.FailedOperationId, intent.FailureMessage));
    }

    /// <summary>
    /// Runs the phase-aware unwind for an accepted undo from inside a phase turn,
    /// then records its outcome in the intent slot. A failure the unwind cannot
    /// recover from on a retry - an unmarked <see cref="InvalidOperationException"/>,
    /// such as an old tree whose data has already been purged - withdraws
    /// the intent and records the reason, so the loop does not retry an
    /// impossible unwind forever and the caller polling
    /// <see cref="GetUndoProgressAsync"/> is told why; any other failure leaves the
    /// intent pending and is retried on the next tick. Exposed as
    /// <c>internal</c> for unit testing.
    /// </summary>
    internal async Task RunPendingUndoAsync()
    {
        var operationId = state.State.OperationId;
        try
        {
            await ExecuteUndoAsync();
        }
        catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)
        {
            Logger.LogError(ex,
                "Undo of resize {OperationId} for tree {TreeId} could not be applied and was withdrawn.",
                operationId, TreeId);
            await WithdrawUndoAsync(operationId, ex.Message);
            if (!state.State.InProgress) await CompleteCoordinatorAsync();
            throw;
        }

        await RecordUndoneAsync(operationId);

        // The drain-window branch retires the coordinator itself; the after-swap
        // branch does not, and a loop left ticking over reset state only spins.
        await CompleteCoordinatorAsync();
    }

    /// <summary>
    /// Refuses the after-swap unwind of a replicated tree whose alias names the
    /// resized copy, and otherwise records, before anything is armed, that this
    /// operation's unwind has been cleared. A replicated tree cannot be moved back
    /// once the resized copy has served it: the shipper has been tailing that
    /// copy's log, so writes it took may already be on a peer, and cross-cluster
    /// shipping is last-writer-wins and never retracts them, so the undo would
    /// discard them here and leave them there (issue #4518). The refusal is an
    /// <see cref="InvalidOperationException"/> raised before any compensation, so
    /// the intent is withdrawn with the reason and the alias still names the
    /// resized copy. The decision is taken once per operation and persisted: a
    /// retried unwind that may already have armed the resized copy must finish
    /// whatever the tree's replication says by then, or routed traffic would be
    /// refused by a copy the alias still names. A swap the alias has not taken,
    /// or one an earlier attempt already moved back, needs no decision.
    /// </summary>
    private async Task ClearUnwindForReplicationAsync(string operationId, TreeRegistryEntry logicalBefore, string snapshotTreeId)
    {
        if (!string.Equals(logicalBefore.PhysicalTreeId, snapshotTreeId, StringComparison.Ordinal)
            || string.Equals(undoIntent.State.UnwindClearedOperationId, operationId, StringComparison.Ordinal))
        {
            return;
        }

        if (replicationContext?.ResolveMergeMode(TreeId) is not null)
        {
            throw new InvalidOperationException(
                $"Cannot undo the resize of replicated tree '{TreeId}' after its alias swap: writes the resized copy "
                + "took may already have been shipped to a peer, and the undo cannot retract them there. "
                + $"Resize the tree again, back to its previous sizing (MaxLeafKeys {state.State.OldRegistryEntry?.MaxLeafKeys}, "
                + $"MaxInternalChildren {state.State.OldRegistryEntry?.MaxInternalChildren}), instead.");
        }

        await _undoIntentGate.WaitAsync().ConfigureAwait(true);
        try
        {
            var previous = undoIntent.State.UnwindClearedOperationId;
            undoIntent.State.UnwindClearedOperationId = operationId;
            try
            {
                await WriteUndoIntentAsync();
            }
            catch
            {
                undoIntent.State.UnwindClearedOperationId = previous;
                throw;
            }
        }
        finally
        {
            _undoIntentGate.Release();
        }
    }

    private async Task ExecuteUndoAsync()
    {
        _undoRunning++;
        try
        {
            // A bootstrap copy that has not taken the alias is aborted only by its
            // bootstrap coordinator, which may itself hold the receiver read
            // fence, and before cutover holds no alias reservation (#5832).
            // Discard it directly, as the synchronous abort did, releasing any
            // reservation a cutover took (issue #6444).
            if (state.State.HoldForBootstrap
                || (state.State.BootstrapCopyCutover
                    && state.State.SnapshotTreeId is { } copy
                    && !string.Equals(
                        await grainFactory.GetLatticeRegistry().ResolveAsync(TreeId), copy, StringComparison.Ordinal)))
            {
                try
                {
                    await UndoResizeCoreAsync();
                }
                finally
                {
                    if (!state.State.InProgress) await ReleaseAliasAsync();
                }
                return;
            }

            // A receiver snapshot bootstrap draining into the copy the tree routes
            // to has fenced its reads (issue #4526). An undo would route readers
            // back to the previous copy, which the fence does not cover, while the
            // drain's remaining entries land there too. The running-undo marker is
            // published above before the fence is read, so a bootstrap that arms
            // after this read sees the undo and waits; one that armed before it is
            // seen here. Fails closed: a fence that cannot be read refuses the undo.
            // Only a fence confirmed armed is unrecoverable (withdrawn below). A
            // read that fails - a timeout behind a busy shard root, a transport
            // fault - is transient and propagates unwrapped, so an accepted undo
            // stays pending for the next tick rather than being withdrawn on one
            // slow probe (issue #6727); an unreadable fence never permits it.
            int? fenced = await FindBootstrapFencedShardAsync();

            if (fenced is { } shard)
                throw new InvalidOperationException(
                    $"A snapshot bootstrap is draining into tree '{TreeId}' (shard {shard} is read-fenced); the resize cannot be undone until the bootstrap completes.");

            await ReserveAliasAsync();
            try
            {
                await UndoResizeCoreAsync();
            }
            finally
            {
                if (!state.State.InProgress) await ReleaseAliasAsync();
            }
        }
        finally
        {
            _undoRunning--;
        }
    }

    private async Task RecordUndoneAsync(string? operationId)
    {
        await _undoIntentGate.WaitAsync().ConfigureAwait(true);
        try
        {
            var prevRequested = undoIntent.State.RequestedOperationId;
            var prevUndone = undoIntent.State.UndoneOperationId;
            var prevUndoneAt = undoIntent.State.UndoneAtUtc;
            undoIntent.State.RequestedOperationId = null;
            undoIntent.State.UndoneOperationId = operationId;
            undoIntent.State.UndoneAtUtc = DateTime.UtcNow;
            try
            {
                await WriteUndoIntentAsync();
            }
            catch (Exception ex)
            {
                // The unwind itself is durable in TreeResizeState and the intent is
                // already inert, because it names a resize that no longer exists;
                // only the "already undone" breadcrumb for a later retry is lost.
                undoIntent.State.RequestedOperationId = prevRequested;
                undoIntent.State.UndoneOperationId = prevUndone;
                undoIntent.State.UndoneAtUtc = prevUndoneAt;
                Logger.LogWarning(ex,
                    "Resize {OperationId} for tree {TreeId} was undone, but recording the outcome failed.",
                    operationId, TreeId);
            }
        }
        finally
        {
            _undoIntentGate.Release();
        }
    }

    private async Task WithdrawUndoAsync(string? operationId, string reason)
    {
        await _undoIntentGate.WaitAsync().ConfigureAwait(true);
        try
        {
            var prevRequested = undoIntent.State.RequestedOperationId;
            var prevFailed = undoIntent.State.FailedOperationId;
            var prevFailure = undoIntent.State.FailureMessage;
            undoIntent.State.RequestedOperationId = null;
            undoIntent.State.FailedOperationId = operationId;
            undoIntent.State.FailureMessage = reason;
            try
            {
                await WriteUndoIntentAsync();
            }
            catch
            {
                undoIntent.State.RequestedOperationId = prevRequested;
                undoIntent.State.FailedOperationId = prevFailed;
                undoIntent.State.FailureMessage = prevFailure;
                throw;
            }
        }
        finally
        {
            _undoIntentGate.Release();
        }
    }

    private string NoResizeToUndoMessage() =>
        DurableIntentState is { UndoneOperationId: { } undone } intent
            ? $"No resize exists for tree '{TreeId}' that can be undone. The most recent resize " +
              $"(operation '{undone}') was already undone at {intent.UndoneAtUtc:O}, so a " +
              "retried undo has nothing further to unwind."
            : $"No resize exists for tree '{TreeId}' that can be undone.";

    private async Task UndoResizeCoreAsync()
    {
        // No internal-origin assertion here: the public entry points assert it,
        // and the phase loop that runs an accepted undo is a timer turn with no
        // request context to carry the marker.

        // Undo is available in two windows:
        //   1. Before swap - while the online snapshot is draining and the
        //      alias has not yet been updated. Shadow-forwarding is active
        //      but discardable: clearing it and deleting the draft
        //      destination tree leaves the source fully intact. This window
        //      corresponds strictly to Phase == Snapshot; once Swap begins
        //      the alias has been flipped and the destination is live.
        //   2. After swap - during the SoftDeleteDuration window, or mid
        //      Swap/Reject/Cleanup. Recover the old physical tree if the
        //      Cleanup phase already soft-deleted it, move the alias and the
        //      shard map back onto it in one registry write, restore the
        //      registry entry, and delete the destination tree.
        //      Shadow-forward state on the old-tree shards must also
        //      be cleared so the tree becomes writable again.
        if (!state.State.InProgress && !state.State.Complete)
            throw new InvalidOperationException(NoResizeToUndoMessage());

        if (state.State.OldPhysicalTreeId is null || state.State.SnapshotTreeId is null)
            throw new InvalidOperationException(
                $"Resize state for tree '{TreeId}' is incomplete; cannot undo.");

        var oldPhysical = state.State.OldPhysicalTreeId;
        var snapshotTreeId = state.State.SnapshotTreeId;
        var opId = state.State.OperationId!;
        var shardIndices = OldShardIndices;

        // The phase write can lag an alias swap that committed before its
        // acknowledgement failed, so the registry's alias is authoritative.
        // BootstrapHold is also a pre-swap phase and uses the same safe unwind.
        var registry = grainFactory.GetLatticeRegistry();
        var currentPhysical = state.State.BootstrapCopyCutover
            ? await registry.ResolveAsync(TreeId)
            : null;
        var isBeforeSwap = state.State.InProgress
            && (state.State.BootstrapCopyCutover
                ? currentPhysical is not null
                    && !string.Equals(currentPhysical, snapshotTreeId, StringComparison.Ordinal)
                : state.State.Phase is ResizePhase.Snapshot or ResizePhase.BootstrapHold);
        if (isBeforeSwap)
        {
            // ---- Undo during drain (before swap). ----
            // Cancel the in-flight snapshot by telling its coordinator to
            // tear itself down, then clear shadow-forward on every old-tree
            // shard and delete the destination tree. No alias was ever set
            // so no recovery or alias removal needed.
            //
            // Race note: a ClearShadowForwardAsync that lands between a
            // shard's TryGetShadowTarget resolving and its forward task
            // running may still result in a write landing on the destination
            // tree just before DeleteTreeAsync is processed. This is safe -
            // the destination is being torn down, so the leaked write is
            // discarded, and forward writes are LWW-idempotent so no
            // source-tree state is corrupted even if that write is later
            // retried against a recovered destination.
            var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(oldPhysical);
            await AwaitSnapshotAbortAsync(snapshot.AbortAsync(opId), opId);

            // No alias was ever set so no recovery or alias removal needed.
            var clearTasks = new Task[shardIndices.Length];
            for (int i = 0; i < shardIndices.Length; i++)
            {
                var shard = grainFactory.GetGrain<IShardRootGrain>($"{oldPhysical}/{shardIndices[i]}");
                clearTasks[i] = shard.ClearShadowForwardAsync(opId);
            }
            await Task.WhenAll(clearTasks);

            // Discarded, not merely deleted: the destination is never
            // recovered, so its WAL retention is released now rather than
            // held for the soft-delete window (issue #3930).
            await AwaitBeforeSwapDiscardAsync(StartOrAdoptDiscard(snapshotTreeId), snapshotTreeId);

            // Snapshot every field ResetResizeState clears so a transient
            // WriteStateAsync failure does not leave in-memory state below
            // the UndoResizeAsync top guard (!InProgress && !Complete),
            // which would refuse every subsequent undo retry.
            var prevInProgress1 = state.State.InProgress;
            var prevComplete1 = state.State.Complete;
            var prevHoldForBootstrap1 = state.State.HoldForBootstrap;
            var prevSnapshotTreeId1 = state.State.SnapshotTreeId;
            var prevOldPhysicalTreeId1 = state.State.OldPhysicalTreeId;
            var prevOldRegistryEntry1 = state.State.OldRegistryEntry;
            var prevBootstrapCopyCutover1 = state.State.BootstrapCopyCutover;

            ResetResizeState();
            try
            {
                await WriteResizeStateAsync();
            }
            catch
            {
                state.State.InProgress = prevInProgress1;
                state.State.Complete = prevComplete1;
                state.State.HoldForBootstrap = prevHoldForBootstrap1;
                state.State.SnapshotTreeId = prevSnapshotTreeId1;
                state.State.OldPhysicalTreeId = prevOldPhysicalTreeId1;
                state.State.OldRegistryEntry = prevOldRegistryEntry1;
                state.State.BootstrapCopyCutover = prevBootstrapCopyCutover1;
                throw;
            }

            await CompleteCoordinatorAsync();
            return;
        }

        // ---- Undo after swap. ----
        // Step 5 rewrites the logical tree's registry row, and UpdateAsync is an
        // unconditional upsert. A missing row here means the tree was purged or
        // something has already gone wrong, so refuse before any compensation
        // runs rather than recreate it as a bare row with no structural pins
        // (issue #4270).
        var logicalBefore = await registry.GetEntryAsync(TreeId)
            ?? throw new LatticeTreeNotRegisteredException(TreeId, nameof(UndoResizeAsync));

        var servingPhysical = logicalBefore.PhysicalTreeId ?? TreeId;
        if (!string.Equals(servingPhysical, snapshotTreeId, StringComparison.Ordinal)
            && !string.Equals(servingPhysical, oldPhysical, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Resize '{opId}' of tree '{TreeId}' cannot be undone after a later alias cutover to '{servingPhysical}'.");
        }

        await ClearUnwindForReplicationAsync(opId, logicalBefore, snapshotTreeId);

        // Defensively abort any snapshot activation that may have been
        // resurrected by crash recovery - a no-op when the snapshot has
        // already completed or when the opId no longer matches.
        var postSwapSnapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(oldPhysical);
        await postSwapSnapshot.AbortAsync(opId);

        // 1. Recover the old physical tree from soft-delete - but only when it
        //    was actually soft-deleted. CleanupOldTreeAsync is the sole caller
        //    of DeleteTreeAsync on the old tree, and it runs at the very end of
        //    the pipeline, so the old tree is still live for most of the
        //    after-swap window: throughout Swap and Reject, and in Cleanup
        //    itself until CleanupOldTreeAsync has run (RejectOldShardsAsync
        //    advances the phase to Cleanup before the soft delete happens).
        //    Calling RecoverAsync unconditionally made undo throw
        //    "Cannot recover a tree that has not been deleted." on step 1 and
        //    abandon every remaining compensation step, leaving the tree wedged
        //    mid-resize with an undo that failed identically on every retry.
        //    The probe is deliberately at the call site rather than softening
        //    RecoverAsync into a no-op: on the public tree-recover path,
        //    "not deleted" genuinely is a caller error and must keep throwing.
        var oldDeletion = grainFactory.GetGrain<ITreeDeletionGrain>(oldPhysical);
        if (await oldDeletion.IsPhysicalDeletedAsync())
        {
            await oldDeletion.RecoverPhysicalAsync();
        }

        // Steps 2 to 4 mirror the forward swap's fence-before-flip order (#4362)
        // so that no instant has both copies serving the logical tree (#4453):
        // the copy the alias names is the only one that answers routed traffic,
        // and the other refuses it with a stale-routing signal the routing tier
        // retries on. Clearing the old copy's fence before the swap let a router
        // that cached the old copy serve it while fresh routers used the resized
        // copy; arming the resized copy after the swap let a router that cached
        // the resized copy keep writing to a copy this undo discards.

        // 2. Arm the resized copy's shards to redirect logical-alias traffic onto
        //    the old tree before the alias moves back, exactly as a restore revert
        //    arms the shadow it leaves (issue #4336). Until the swap lands, routed
        //    callers retry against a copy that refuses them; the old copy is still
        //    fenced, so neither copy serves them. Skipped on a resumed undo whose
        //    swap had already landed: the copy was armed before it.
        var undoRedirect = $"{opId}:undo";
        if (string.Equals(logicalBefore.PhysicalTreeId, snapshotTreeId, StringComparison.Ordinal))
        {
            await AliasCutoverShardMaps.ArmRedirectsAsync(
                grainFactory,
                snapshotTreeId,
                AliasCutoverShardMaps.EffectiveMap(logicalBefore),
                oldPhysical,
                TreeId,
                undoRedirect,
                CancellationToken.None);
        }

        // 3. Move the logical tree back onto the old physical tree together with
        //    the map that addresses its shards, in one registry write (#4336).
        //    Removing the alias first and restoring the old row in a later step
        //    left a window in which the old tree was routed by the resized copy's
        //    map - and, after a second resize, the logical id's own retired shards
        //    were routed at all.
        var oldRow = state.State.OldRegistryEntry;
        var oldMap = oldRow?.ShardMap ?? ShardMap.GetOrCreateDefaultShared(
            LatticeConstants.DefaultVirtualShardCount,
            (oldRow?.ShardCount ?? state.State.ShardCount) is > 0 and var pinned ? pinned : LatticeConstants.DefaultShardCount);
        TreeRegistryEntry? swappedFrom;
        try
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                swappedFrom = await registry.SwapAliasAsync(TreeId, oldPhysical, oldMap, oldRow?.NextShardIndex,
                    expectedPhysicalTreeId: logicalBefore.PhysicalTreeId ?? TreeId);
            }
        }
        catch
        {
            await ReleaseUndoRedirectUnlessSwappedAsync(registry, oldPhysical, snapshotTreeId, logicalBefore, undoRedirect);
            throw;
        }

        // The swap's own read of the row is authoritative: a split that committed
        // onto the resized copy after the read above allocated a shard the arm
        // did not reach. Re-arming is idempotent for every shard already armed.
        if (string.Equals(swappedFrom?.PhysicalTreeId, snapshotTreeId, StringComparison.Ordinal))
        {
            await AliasCutoverShardMaps.ArmRedirectsAsync(
                grainFactory,
                snapshotTreeId,
                AliasCutoverShardMaps.EffectiveMap(swappedFrom),
                oldPhysical,
                TreeId,
                undoRedirect,
                CancellationToken.None);
        }

        // 4. Only now clear shadow-forward on every old-tree shard so the tree
        //    becomes writable again (lifts the Rejecting phase). Between the swap
        //    and this step routed callers retry until the fence lifts.
        var undoTasks = new Task[shardIndices.Length];
        for (int i = 0; i < shardIndices.Length; i++)
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{oldPhysical}/{shardIndices[i]}");
            undoTasks[i] = shard.ClearShadowForwardAsync(opId);
        }
        await Task.WhenAll(undoTasks);

        // 5. Discard the snapshot tree, releasing its WAL retention now
        //    (issue #3930); see the drain-window branch above.
        await AwaitAfterSwapDiscardAsync(snapshotTreeId);

        // 6. Restore the original registry entry (or clear overrides if none
        //    existed). The routing fields keep what step 3 wrote: the same alias
        //    and slots, under a map version that never runs backwards for a
        //    router or scan that compares it.
        var swapped = await registry.GetEntryAsync(TreeId);
        await registry.UpdateAsync(TreeId, (oldRow ?? new TreeRegistryEntry()) with
        {
            PhysicalTreeId = swapped?.PhysicalTreeId,
            ShardMap = swapped?.ShardMap ?? oldRow?.ShardMap,
            NextShardIndex = swapped is null ? oldRow?.NextShardIndex : swapped.NextShardIndex,
        });

        // 7. Clear resize state.
        // Snapshot every field ResetResizeState clears so a transient
        // WriteStateAsync failure does not leave in-memory state below
        // the UndoResizeAsync top guard (!InProgress && !Complete),
        // which would refuse every subsequent undo retry.
        var prevInProgress2 = state.State.InProgress;
        var prevComplete2 = state.State.Complete;
        var prevHoldForBootstrap2 = state.State.HoldForBootstrap;
        var prevSnapshotTreeId2 = state.State.SnapshotTreeId;
        var prevOldPhysicalTreeId2 = state.State.OldPhysicalTreeId;
        var prevOldRegistryEntry2 = state.State.OldRegistryEntry;
        var prevBootstrapCopyCutover2 = state.State.BootstrapCopyCutover;

        ResetResizeState();
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress2;
            state.State.Complete = prevComplete2;
            state.State.HoldForBootstrap = prevHoldForBootstrap2;
            state.State.SnapshotTreeId = prevSnapshotTreeId2;
            state.State.OldPhysicalTreeId = prevOldPhysicalTreeId2;
            state.State.OldRegistryEntry = prevOldRegistryEntry2;
            state.State.BootstrapCopyCutover = prevBootstrapCopyCutover2;
            throw;
        }
    }

    private void ResetResizeState()
    {
        state.State.InProgress = false;
        state.State.Complete = false;
        state.State.HoldForBootstrap = false;
        state.State.BootstrapCopyCutover = false;
        state.State.SnapshotTreeId = null;
        state.State.OldPhysicalTreeId = null;
        state.State.OldRegistryEntry = null;
    }

    /// <summary>
    /// Processes the next phase of the resize. Exposed as <c>internal</c> via
    /// <c>protected</c> override for unit testing.
    /// </summary>
    protected internal override async Task ProcessNextPhaseAsync()
    {
        if (!state.State.InProgress && !UndoPending)
        {
            // A completion interrupted before it released the tree's alias
            // reservation (issue #4527): release it, then retire the loop.
            if (HoldsReservationAfterCompletion)
            {
                await ReleaseAliasAsync();
                await CompleteCoordinatorAsync();
            }

            return;
        }

        try
        {
            // An accepted undo is observed before any forward work, so a phase is
            // never started on a resize an operator has asked to stop.
            if (UndoPending)
            {
                await RunPendingUndoAsync();
                return;
            }

            if (!AwaitingBootstrapCutover) await SyncAliasReservationWithPhaseAsync();
            else if (state.State.Phase == ResizePhase.Snapshot && await IsBootstrapCopySupersededAsync())
            {
                // Slicing a copy that can never be cut over only contends with the
                // live tree and queues the coordinator's abort behind a 30-second
                // slice (issue #5569). Stop draining and let the coordinator's
                // readiness poll observe the supersession and discard the copy.
                if (_supersededBootstrapOperationId is null)
                {
                    Logger.LogWarning(
                        "Bootstrap copy operation {OperationId} for tree {TreeId} was superseded by another alias change; draining stopped until it is discarded",
                        state.State.OperationId, TreeId);
                }
                _supersededBootstrapOperationId = state.State.OperationId;
                return;
            }

            switch (state.State.Phase)
            {
                case ResizePhase.Snapshot:
                    await WaitForSnapshotAsync();
                    break;

                case ResizePhase.BootstrapHold:
                    break;

                case ResizePhase.Swap:
                    await SwapAliasAsync();
                    break;

                case ResizePhase.Reject:
                    await RejectOldShardsAsync();
                    break;

                case ResizePhase.Cleanup:
                    await CleanupOldTreeAsync();
                    await CompleteResizeAsync();
                    break;
            }

            // ...and again at the end of the step. An undo requested while the
            // phase held the turn - most often mid snapshot slice - was admitted by
            // the interleaved RequestUndoAsync and has been waiting on exactly
            // this boundary, which a wall-clock-bounded slice reaches within
            // seconds.
            if (UndoPending) await RunPendingUndoAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex, "Resize phase {Phase} failed for tree {TreeId}",
                state.State.Phase, TreeId);
        }
    }

    /// <summary>
    /// Advances the online snapshot by one wall-clock-bounded slice and moves the
    /// resize on to <see cref="ResizePhase.Swap"/> only once the snapshot reports
    /// that it has finished. Called from the phase timer, so it must return well
    /// inside the response timeout: the run-to-completion
    /// <see cref="ITreeSnapshotGrain.RunSnapshotPassAsync"/> held the snapshot's
    /// turn for the whole copy, timed out every pass on a large or contended tree,
    /// and starved the snapshot's keepalive reminder (issue 3904). Exposed as
    /// <c>internal</c> for unit testing.
    /// </summary>
    /// <remarks>
    /// The slice is started and observed rather than awaited inside the phase
    /// turn (issue #6466). Under WAL saturation one slice can overrun its budget
    /// past the 30-second response timeout; awaiting it held this grain's turn for
    /// that long, which starved the bootstrap coordinator's non-interleaved
    /// <c>Begin</c>/<c>Complete</c>/<c>Abort</c> calls, and every later tick queued
    /// another slice behind the still-running one on the non-reentrant snapshot
    /// grain. Now at most one slice is ever outstanding, a tick that finds it still
    /// running waits at most <see cref="SliceObservationWindow"/> before returning,
    /// and a faulted slice backs off before the next.
    /// </remarks>
    internal async Task WaitForSnapshotAsync()
    {
        var sliceKey = (state.State.OldPhysicalTreeId!, state.State.OperationId);
        if (_inFlightSlice is { } pending && pending.Key != sliceKey)
        {
            _inFlightSlice = null;
        }

        // Failures counted against another copy or operation say nothing about
        // this one.
        if (_sliceFailureKey is { } failedKey && failedKey != sliceKey)
        {
            ResetSliceFailureTracking();
        }

        // A terminal failure whose unwind faulted is retried before any further
        // slice is started (issue #6599).
        if (_inFlightSlice is null && _terminalSliceFault is { } terminal)
        {
            await FailResizeFromSnapshotAsync(terminal, firstAttempt: false);
            return;
        }

        // A slice carried over from an earlier tick that has since completed is
        // observed first; when it left work remaining, this same tick starts the
        // next slice, so a fast copy keeps the one-slice-per-tick cadence the
        // inline await had rather than paying a second tick per slice.
        if (_inFlightSlice is { Slice.IsCompleted: true })
        {
            if (await ObserveCompletedSliceAsync()) return;
        }

        if (_inFlightSlice is null)
        {
            if (_sliceBackoffTicksRemaining > 0)
            {
                _sliceBackoffTicksRemaining--;
                return;
            }

            var snapshot = grainFactory.GetGrain<ITreeSnapshotGrain>(sliceKey.Item1);
            var started = snapshot.RunSnapshotSliceAsync();
            ObserveFault(started);
            _inFlightSlice = (sliceKey, started);
        }

        var slice = _inFlightSlice.Value.Slice;
        if (!slice.IsCompleted && SliceObservationWindow > TimeSpan.Zero)
        {
            // Bounded: the turn is held for at most the window, never for the
            // slice's own (possibly 30-second) budget, so the coordinator's
            // non-interleaved calls queue behind at most this much.
            using var cts = new CancellationTokenSource();
            var winner = await Task.WhenAny(slice, Task.Delay(SliceObservationWindow, cts.Token));
            if (winner == slice) cts.Cancel();
        }

        if (!slice.IsCompleted) return;
        await ObserveCompletedSliceAsync();
    }

    /// <summary>
    /// Consumes the completed in-flight slice. Returns <see langword="true"/> when
    /// the tick must stop (the copy finished, or an undo is pending); returns
    /// <see langword="false"/> when work remains and the caller may start the next
    /// slice. A faulted slice arms the backoff and rethrows.
    /// </summary>
    private async Task<bool> ObserveCompletedSliceAsync()
    {
        var (sliceKey, slice) = _inFlightSlice!.Value;
        _inFlightSlice = null;

        bool finished;
        try
        {
            finished = await slice;
            ResetSliceFailureTracking();
        }
        catch (Exception ex)
        {
            _sliceFailureKey = sliceKey;
            await CountSliceFailureAsync(sliceKey.Source);
            if (_consecutiveSliceFailures >= MaxConsecutiveSliceFailures && !UndoPending)
            {
                // Retrying a slice that keeps faulting holds the tree's alias
                // reservation forever and stalls every alias operation queued
                // behind it (issue #6599). Fail the resize terminally instead.
                // An undo already requested performs the same unwind, so it is
                // left to run at the end of this tick.
                _terminalSliceFault = ex;
                await FailResizeFromSnapshotAsync(ex, firstAttempt: true);
                return true;
            }

            _sliceBackoffTicksRemaining = SliceBackoffTicks(_consecutiveSliceFailures);
            throw;
        }

        if (!finished) return false;

        // Do not swap the alias onto a copy the operator asked to discard while
        // this slice ran; the caller unwinds from the Snapshot phase instead,
        // which is the cheapest undo there is.
        if (UndoPending) return true;

        await AdvanceToSwapAsync();
        return true;
    }

    private async Task AdvanceToSwapAsync()
    {
        var prevPhase = state.State.Phase;
        state.State.Phase = state.State.HoldForBootstrap
            ? ResizePhase.BootstrapHold
            : ResizePhase.Swap;
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.Phase = prevPhase;
            throw;
        }
    }

    /// <summary>
    /// Swaps the alias so the logical tree ID now points to the snapshot tree.
    /// Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task SwapAliasAsync()
    {
        var registry = grainFactory.GetLatticeRegistry();

        // Update registry entry with new structural sizing. Preserve the
        // previously-pinned ShardCount so the registry resolver does not
        // see a null pin on the logical tree after the swap.
        //
        // Build the entry from the logical tree's current registry row rather
        // than from scratch, so registry-persisted overrides - PublishEvents,
        // projection digest maintenance and its latch, history retention, and
        // the cache and WAL retention ceilings - survive the resize. Host-level
        // named options do not move with the alias: shard roots, leaves and WAL
        // partitions of the resized physical copy resolve those under the copy's
        // own id. Only the retired physical tree's WAL layout is dropped, since
        // the resized copy carries its own. The
        // current alias is kept too, so a second resize never briefly routes the
        // logical tree back to its long-retired first physical copy between
        // this write and the alias flip below.
        //
        // The routing map and split allocation high-water mark are taken from
        // the resized copy's own entry, which the snapshot registered with the
        // map its index-for-index copy followed. Dropping them - as this swap
        // once did, for a destination registered without a map - would route
        // every slot an adaptive split had moved above the pinned count back to
        // a shard the copy never populated (issue 3880). The map is re-stamped
        // above the logical tree's current version so every cached router sees
        // the topology change.
        //
        // The logical row must already exist: UpdateAsync is an unconditional
        // upsert, so building the entry from the captured one or from an empty
        // default would recreate a purged tree's row and hide whatever removed
        // it (issue #4270).
        var oldEntry = state.State.OldRegistryEntry;
        var snapshotTreeId = state.State.SnapshotTreeId!;
        var (logicalRow, resized) = await AliasCutoverShardMaps.GetEntryPairAsync(registry, TreeId, snapshotTreeId);
        var current = logicalRow
            ?? throw new LatticeTreeNotRegisteredException(TreeId, "the resize alias swap");
        var entry = current with
        {
            MaxLeafKeys = state.State.NewMaxLeafKeys,
            MaxInternalChildren = state.State.NewMaxInternalChildren,
            ShardCount = oldEntry?.ShardCount ?? state.State.ShardCount,
            WalPartitions = null,
            WalPlacement = null,
        };
        await registry.UpdateAsync(TreeId, entry);

        // Fence the old physical copy BEFORE the alias moves. Once the alias
        // names the resized copy, writers with fresh routing write there and
        // nothing mirrors those writes back, so an old shard still serving
        // would hand a router whose cached alias predates the swap the rounds
        // it held at the flip - a committed batch read back at its
        // predecessor until the old shards rejected. That gap used to be a
        // whole phase tick wide (the reject ran on the next tick), and far
        // wider when a silo restart stalled the tick. Rejecting first leaves
        // no instant at which the old copy answers after the resized copy has
        // taken a write: a stale-routed caller gets StaleTreeRoutingException
        // and retries until the alias moves. Every write the old copy accepted
        // before rejecting was mirrored to the resized copy, which therefore
        // holds everything when it does. The cost is availability, not
        // correctness: between the fence and the flip the tree's callers
        // retry, so the entry rewrite above is ordered ahead of the fence and
        // the flip is the only step left between them. A swap that fails
        // after fencing lifts the fence again unless the alias did move (see
        // LiftFenceUnlessSwappedAsync), so a refused or failed flip - an
        // ownership guard that refuses it until an operator intervenes, say -
        // leaves the tree serving from the old copy rather than retrying
        // against it; the next phase tick fences and flips again.
        try
        {
            await EnterRejectingOnOldShardsAsync();

            // Set alias to redirect to the new physical tree, carrying the resized
            // copy's map and split mark onto the logical entry in the same registry
            // write (#4336): written separately, a reader resolving between the two
            // paired the old tree with the resized copy's map. A swap resumed after it
            // committed is skipped, so splits on the resized copy since are kept.
            // System origin, as backup's shadow cutover does: the swap is library
            // maintenance already authorized when the resize was accepted, and the
            // phase timer that usually drives it carries no request context, so the
            // registry's access gate would otherwise judge it as an anonymous
            // user-origin alias change and refuse it on every tick (issue 4128). The
            // ownership guard still runs: it binds system origin too.
            if (!string.Equals(current.PhysicalTreeId, snapshotTreeId, StringComparison.Ordinal))
            {
                var resizedMap = resized?.ShardMap ?? ShardMap.GetOrCreateDefaultShared(
                    LatticeConstants.DefaultVirtualShardCount,
                    entry.ShardCount is > 0 and var pinned ? pinned : LatticeConstants.DefaultShardCount);
                using (LatticeAccessGateContext.EnterSystemOrigin())
                {
                    using var bootstrapCutover = state.State.BootstrapCopyCutover
                        ? LatticeBootstrapShadowCutoverContext.BeginScope()
                        : default;
                    await registry.SwapAliasAsync(
                        TreeId,
                        snapshotTreeId,
                        resizedMap,
                        resized?.NextShardIndex,
                        expectedPhysicalTreeId: current.PhysicalTreeId ?? TreeId);
                }
            }
        }
        catch
        {
            await LiftFenceUnlessSwappedAsync(registry);
            throw;
        }

        var prevPhase = state.State.Phase;
        state.State.Phase = ResizePhase.Reject;
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.Phase = prevPhase;
            throw;
        }

        // The swap is durable, so the alias is no longer this resize's to guard.
        await ReleasePostSwapAliasAsync();

        // The logical tree now resolves to the copy: its replication shippers rebind
        // and register on the copy's log, which ends the hold the build kept on it
        // (#5471), within its grace at the latest.
        await WalCopyLogHold.PublishAsync(grainFactory, snapshotTreeId, Logger);

        // The logical tree now resolves to the new physical tree. Converge any tag
        // index covering this tree onto the resized structure promptly rather than
        // at the next scheduled reconcile sweep. Best-effort: the trigger swallows
        // its own failures, and the scheduled sweep remains the backstop.
        await tagIndexReconcileTrigger.TriggerForTreeAsync(TreeId);
    }

    /// <summary>
    /// Transitions every old physical shard the resize's snapshot
    /// shadow-forwarded (see <see cref="TreeResizeState.ShardIndices"/>,
    /// including any shard an adaptive split allocated above the pinned count)
    /// to <c>ShadowForwardPhase.Rejecting</c>. Any lingering
    /// client request that reaches one of those shards after this point throws
    /// <see cref="StaleTreeRoutingException"/>, which the stateless
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain"/> routing tier handles by refreshing its
    /// alias and retrying against the new physical tree. Exposed as
    /// <c>internal</c> for unit testing.
    /// </summary>
    internal async Task RejectOldShardsAsync()
    {
        await EnterRejectingOnOldShardsAsync();

        var prevPhase = state.State.Phase;
        state.State.Phase = ResizePhase.Cleanup;
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.Phase = prevPhase;
            throw;
        }
    }

    /// <summary>
    /// Returns the old physical shards to <c>ShadowForwardPhase.Drained</c>
    /// after a swap that fenced them failed, unless the registry shows the
    /// alias already moved - then the fence is exactly what must stay. A flip
    /// that failed in transport may still have landed; the registry read
    /// settles which. Best-effort: it never masks the swap's own failure, and
    /// a shard it cannot reach stays fenced until the next tick's swap.
    /// </summary>
    private async Task LiftFenceUnlessSwappedAsync(ILatticeRegistry registry)
    {
        try
        {
            var resolved = await registry.ResolveAsync(TreeId);
            if (!ResizeFence.LiftsFenceAfterFailedFlip(resolved, state.State.SnapshotTreeId))
                return;

            var oldPhysical = state.State.OldPhysicalTreeId!;
            var opId = state.State.OperationId!;
            var shardIndices = OldShardIndices;
            var tasks = new Task[shardIndices.Length];
            for (int i = 0; i < shardIndices.Length; i++)
            {
                var shard = grainFactory.GetGrain<IShardRootGrain>($"{oldPhysical}/{shardIndices[i]}");
                tasks[i] = shard.ExitRejectingAsync(opId);
            }
            await Task.WhenAll(tasks);
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Resize of tree {TreeId} could not lift the old copy's fence after a failed alias swap; it stays fenced until the swap is retried.",
                TreeId);
        }
    }

    /// <summary>
    /// Releases the redirect an after-swap undo armed on the resized copy when
    /// the swap back onto the old copy then failed, unless the registry shows the
    /// alias did move - then the redirect is exactly what must stay. Without it a
    /// refused swap would leave the tree unavailable: the alias would still name
    /// a copy that refuses routed traffic, and the old copy is still fenced.
    /// Best-effort, like <see cref="LiftFenceUnlessSwappedAsync"/>: it never masks
    /// the swap's own failure, and a retried undo arms the copy again.
    /// </summary>
    private async Task ReleaseUndoRedirectUnlessSwappedAsync(
        ILatticeRegistry registry,
        string oldPhysical,
        string snapshotTreeId,
        TreeRegistryEntry armedFrom,
        string undoRedirect)
    {
        if (!string.Equals(armedFrom.PhysicalTreeId, snapshotTreeId, StringComparison.Ordinal)) return;

        try
        {
            var resolved = await registry.ResolveAsync(TreeId);
            if (string.Equals(resolved, oldPhysical, StringComparison.Ordinal)) return;

            using var systemOrigin = LatticeAccessGateContext.EnterSystemOrigin();
            var indices = AliasCutoverShardMaps.EffectiveMap(armedFrom).GetPhysicalShardIndices();
            var tasks = new Task[indices.Count];
            for (var i = 0; i < indices.Count; i++)
            {
                tasks[i] = grainFactory.GetGrain<IShardRootGrain>($"{snapshotTreeId}/{indices[i]}")
                    .ClearRetainedRedirectAsync(undoRedirect);
            }
            await Task.WhenAll(tasks);
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Undo of the resize of tree {TreeId} could not release the resized copy's redirect after a failed alias swap; it stays armed until the undo is retried.",
                TreeId);
        }
    }

    /// <summary>
    /// Moves every old physical shard this resize shadow-forwards (see
    /// <see cref="TreeResizeState.ShardIndices"/>) into
    /// <c>ShadowForwardPhase.Rejecting</c>. Idempotent per shard.
    /// </summary>
    private async Task EnterRejectingOnOldShardsAsync()
    {
        var oldPhysical = state.State.OldPhysicalTreeId!;
        var opId = state.State.OperationId!;
        var shardIndices = OldShardIndices;
        var tasks = new Task[shardIndices.Length];
        for (int i = 0; i < shardIndices.Length; i++)
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{oldPhysical}/{shardIndices[i]}");
            tasks[i] = shard.EnterRejectingAsync(opId);
        }
        await Task.WhenAll(tasks);
    }

    /// <summary>
    /// Soft-deletes the old physical tree. Exposed as <c>internal</c> for unit testing.
    /// </summary>
    internal async Task CleanupOldTreeAsync()
    {
        var oldPhysical = state.State.OldPhysicalTreeId!;

        // The alias now repoints the logical tree to SnapshotTreeId, so the
        // old physical tree receives no further public traffic - soft-delete
        // it to reclaim storage. The SoftDeleteDuration window keeps the
        // data intact so UndoResizeAsync can still restore it.
        //
        // On a tree's first resize the old physical tree's id IS the logical
        // tree id, whose registry entry now carries the alias to the resized
        // copy and whose compaction schedule now serves it. An ordinary delete
        // would unregister that entry when the purge completes, making the
        // live tree unreachable, so the copy is retired instead: its shards
        // are purged and the logical tree's entry is left alone.
        var deletion = grainFactory.GetGrain<ITreeDeletionGrain>(oldPhysical);
        if (string.Equals(oldPhysical, TreeId, StringComparison.Ordinal))
        {
            await deletion.DeleteRetiredPhysicalTreeAsync();
        }
        else
        {
            await AdoptRetiredRoutingAsync(oldPhysical);
            await deletion.DeleteDerivedPhysicalTreeAsync();
        }
    }

    /// <summary>
    /// Records on a derived old physical tree's own registry entry the routing
    /// map and split allocation high-water mark the logical tree carried when
    /// this resize started. Adaptive splits write those to the logical entry,
    /// never to the physical copy an alias points at, so the copy's entry still
    /// describes the topology from when it was created; the deletion walk reads
    /// it, and would otherwise leave a shard a later split allocated (and the
    /// keys it held) out of the delete, the purge, and an undo's recovery.
    /// Idempotent.
    /// </summary>
    private async Task AdoptRetiredRoutingAsync(string oldPhysical)
    {
        var routing = state.State.OldRegistryEntry;
        if (routing?.ShardMap is null && routing?.NextShardIndex is null) return;

        var registry = grainFactory.GetLatticeRegistry();
        var physicalEntry = await registry.GetEntryAsync(oldPhysical);
        if (physicalEntry is null) return;

        await registry.UpdateAsync(oldPhysical, physicalEntry with
        {
            ShardMap = routing!.ShardMap,
            NextShardIndex = routing.NextShardIndex,
        });
    }

    internal async Task CompleteResizeAsync()
    {
        var prevInProgress = state.State.InProgress;
        var prevComplete = state.State.Complete;
        state.State.InProgress = false;
        state.State.Complete = true;
        try
        {
            await WriteResizeStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.Complete = prevComplete;
            throw;
        }

        LatticeMetrics.CoordinatorCompleted.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId)),
            new KeyValuePair<string, object?>(LatticeMetrics.TagKind, "resize"),
            LatticeTenantLabel.ForTree(TreeId));

        await PublishResizeCompletedAsync();

        // Release the alias reservation before retiring the coordinator, so the
        // keepalive reminder that CompleteCoordinatorAsync unregisters is still
        // armed if the release is interrupted: InProgress stays true while a
        // completed resize holds the reservation, and the next phase tick
        // releases it (issue #4527). Normally already released right after the
        // swap (issue #6515), which makes this a no-op backstop.
        await ReleaseAliasAsync();
        await CompleteCoordinatorAsync();
    }

    /// <summary>
    /// Whether this is a receiver bootstrap copy that has not yet been cut over:
    /// it is being filled (<see cref="ResizePhase.Snapshot"/>) or held for the
    /// bootstrap's drain (<see cref="ResizePhase.BootstrapHold"/>). Such a copy
    /// does not hold the tree's alias reservation (#5832): the drain can take
    /// minutes, and holding the reservation for all of it refused every schema
    /// remediation, set-alias, and restore on the tree for that long. The
    /// reservation is taken at cutover instead
    /// (<see cref="ReserveBootstrapCutoverAliasAsync"/>).
    /// </summary>
    private bool AwaitingBootstrapCutover =>
        state.State.InProgress
        && state.State.HoldForBootstrap
        && state.State.Phase is ResizePhase.Snapshot or ResizePhase.BootstrapHold;

    /// <summary>
    /// Takes the alias reservation for a bootstrap copy's cutover and confirms that
    /// no alias change superseded the copy while it held no reservation: the logical
    /// tree must still resolve to the physical tree the copy was taken from. A
    /// refused reservation is released (a no-op on the deletion grain) and rethrown,
    /// so the copy stays held and retryable. A superseded copy cannot be cut over,
    /// because writes made through the newer alias never reached it, so that is
    /// refused with <see cref="InvalidOperationException"/> and the caller discards
    /// the copy.
    /// </summary>
    private async Task ReserveBootstrapCutoverAliasAsync(string operationId)
    {
        try
        {
            await ReserveAliasAsync();
        }
        catch
        {
            await ReleaseAliasAsync();
            throw;
        }

        var (superseded, current) = await ResolveBootstrapSupersessionAsync();
        if (superseded)
        {
            await ReleaseAliasAsync();
            throw new InvalidOperationException(
                $"Bootstrap copy operation '{operationId}' for tree '{TreeId}' was taken from physical tree "
                + $"'{state.State.OldPhysicalTreeId}', but the tree now resolves to '{current}'; another alias change superseded the copy. "
                + BootstrapCopySupersession.RefusalMarker);
        }
    }

    /// <summary>
    /// Operation id of a held-for-bootstrap copy the phase loop found superseded,
    /// or <see langword="null"/>. Activation-local on purpose: a fresh activation
    /// re-derives it on its first tick from the registry.
    /// </summary>
    private string? _supersededBootstrapOperationId;

    /// <summary>
    /// The snapshot slice this activation has started and not yet observed, keyed
    /// by the source physical tree and operation it was started for (issue #6466).
    /// Activation-local: a fresh activation simply starts a new slice.
    /// </summary>
    private ((string Source, string? OperationId) Key, Task<bool> Slice)? _inFlightSlice;

    private int _consecutiveSliceFailures;
    private int _sliceBackoffTicksRemaining;

    // The copy and operation _consecutiveSliceFailures counts against, and the
    // fault that tipped it over MaxConsecutiveSliceFailures while the terminal
    // unwind has not yet succeeded (issue #6599). Activation-local, like the
    // count: a fresh activation starts counting again.
    private (string Source, string? OperationId)? _sliceFailureKey;
    private Exception? _terminalSliceFault;

    /// <summary>
    /// Consecutive faulted snapshot slices after which the resize stops retrying
    /// and fails terminally (issue #6599). With the
    /// <see cref="SliceBackoffTicks"/> backoff between them the cap is reached a
    /// few minutes after the first fault. A snapshot that cannot make progress
    /// for that long holds the tree's alias reservation and stalls every alias
    /// operation queued behind it, so it is unwound - its copy discarded and the
    /// reservation released - and the diagnosis is recorded where
    /// <see cref="GetUndoProgressAsync"/> and a bootstrap coordinator's readiness
    /// poll report it.
    /// </summary>
    internal const int MaxConsecutiveSliceFailures = 5;

    // The snapshot's durable progress as read at the last counted slice fault.
    // A faulted slice still banks every shard it finished before the fault, so
    // a fault after the copy has advanced past this mark starts a new run of
    // no-progress faults rather than extending the old one.
    private (SnapshotPhase Phase, int Copied)? _sliceFailureProgressMark;

    private void ResetSliceFailureTracking()
    {
        _consecutiveSliceFailures = 0;
        _sliceBackoffTicksRemaining = 0;
        _sliceFailureKey = null;
        _terminalSliceFault = null;
        _sliceFailureProgressMark = null;
    }

    /// <summary>
    /// Counts a faulted slice towards <see cref="MaxConsecutiveSliceFailures"/>
    /// only when the copy has not advanced since the previous counted fault. Under
    /// load a slice can bank several shards and still fault on a single timed-out
    /// RPC; treating those as "cannot make progress" unwound a copy that was
    /// converging and restarted it from shard zero, indefinitely. The progress
    /// read is the snapshot's always-interleaved durable progress; when it cannot
    /// be read, no advance is assumed, so the cap still applies.
    /// </summary>
    private async Task CountSliceFailureAsync(string sourcePhysicalTreeId)
    {
        (SnapshotPhase Phase, int Copied)? observed;
        try
        {
            var progress = await grainFactory.GetGrain<ITreeSnapshotGrain>(sourcePhysicalTreeId).GetProgressAsync();
            observed = (progress.Phase, progress.CopiedShardCount);
        }
        catch (Exception)
        {
            observed = null;
        }

        var advanced = observed is { } now
            && _sliceFailureProgressMark is { } mark
            && (now.Phase != mark.Phase || now.Copied > mark.Copied);
        _consecutiveSliceFailures = advanced ? 1 : _consecutiveSliceFailures + 1;
        if (observed is not null)
        {
            _sliceFailureProgressMark = observed;
        }
    }

    /// <summary>
    /// Unwinds a resize whose snapshot slices have faulted
    /// <see cref="MaxConsecutiveSliceFailures"/> times in a row and records the
    /// diagnosis as the operation's failure (issue #6599). If the unwind itself
    /// fails the fault is kept, and the next phase tick retries the unwind
    /// rather than starting another slice.
    /// </summary>
    private async Task FailResizeFromSnapshotAsync(Exception fault, bool firstAttempt)
    {
        var operationId = state.State.OperationId;
        var diagnosis = DescribeSnapshotFailure(fault);
        if (firstAttempt)
        {
            Logger.LogError(fault, "{Diagnosis}", diagnosis);
        }

        await ExecuteUndoAsync();
        await WithdrawUndoAsync(operationId, diagnosis);
        ResetSliceFailureTracking();
        await CompleteCoordinatorAsync();
    }

    private string DescribeSnapshotFailure(Exception fault)
    {
        var activation = FindShardActivationTimeout(fault);
        var cause = activation is not null
            ? $"shard {activation.ShardIndex} of physical tree '{(string.IsNullOrEmpty(activation.TreeId) ? state.State.OldPhysicalTreeId : activation.TreeId)}' "
              + $"did not complete its activation seed within {activation.TimeoutSeconds:0.###}s "
              + $"({nameof(ShardActivationTimeoutException)})"
            : $"{fault.GetType().Name}: {fault.Message}";
        return $"Resize operation '{state.State.OperationId}' for tree '{TreeId}' failed in its {ResizePhase.Snapshot} phase: "
            + $"{_consecutiveSliceFailures} consecutive snapshot slices of source physical tree '{state.State.OldPhysicalTreeId}' "
            + $"faulted, the last because {cause}. The copy was discarded and the tree's alias reservation released; "
            + "the tree still serves its previous copy and the resize can be retried.";
    }

    private static ShardActivationTimeoutException? FindShardActivationTimeout(Exception fault)
    {
        for (var current = fault; current is not null; current = current.InnerException)
        {
            if (current is ShardActivationTimeoutException timeout) return timeout;
            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    if (FindShardActivationTimeout(inner) is { } found) return found;
                }

                return null;
            }
        }

        return null;
    }

    /// <summary>
    /// How long one phase tick waits inline for a running slice before returning
    /// (issue #6466). A slice that finishes inside the window is observed on the
    /// same tick, so a fast copy advances without paying a second phase tick; a
    /// slow one is left running and re-checked on the next tick. Phase ticks never
    /// overlap and at most one slice is outstanding, so the turn is held for at
    /// most this window plus the phase write - far below the 30-second response
    /// timeout the coordinator's calls queue against. Settable for tests.
    /// </summary>
    internal TimeSpan SliceObservationWindow { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Upper bound on the phase ticks skipped after consecutive slice faults.</summary>
    internal const int MaxSliceBackoffTicks = 16;

    /// <summary>
    /// Phase ticks to skip before the next slice after <paramref name="failures"/>
    /// consecutive faulted slices: 1, 2, 4, ... capped at
    /// <see cref="MaxSliceBackoffTicks"/>.
    /// </summary>
    internal static int SliceBackoffTicks(int failures) =>
        failures <= 0 ? 0 : Math.Min(MaxSliceBackoffTicks, 1 << Math.Min(failures - 1, 30));

    // Attached when the slice starts, so a fault is observed even when this
    // activation abandons the slice (operation change, deactivation) and never
    // awaits it. Awaiting a slice that is still referenced rethrows as usual.
    private static void ObserveFault(Task<bool> slice) =>
        _ = slice.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    private async Task<bool> IsBootstrapCopySupersededAsync() =>
        (await ResolveBootstrapSupersessionAsync()).Superseded;

    /// <summary>
    /// A bootstrap copy is superseded when the logical tree resolves to neither the
    /// physical tree the copy was taken from nor the copy itself: writes made
    /// through the newer alias never reached the copy.
    /// </summary>
    private async Task<(bool Superseded, string? Current)> ResolveBootstrapSupersessionAsync()
    {
        var source = state.State.OldPhysicalTreeId;
        var current = await grainFactory.GetLatticeRegistry().ResolveAsync(TreeId);
        var superseded = source is not null
            && !string.Equals(current, source, StringComparison.Ordinal)
            && !string.Equals(current, state.State.SnapshotTreeId, StringComparison.Ordinal);
        return (superseded, current);
    }

    // The reservation id this activation has already had accepted by the tree's deletion grain.
    // BeginAliasChangeAsync is idempotent for the holder, and a held reservation is cleared only by
    // a matching EndAliasChangeAsync, so re-issuing it on every tick is a redundant grain call.
    // Null on activation, so a reactivated grain always re-confirms its reservation once.
    private string? _confirmedAliasReservationId;

    private async Task ReserveAliasAsync()
    {
        if (!state.State.InProgress) await ReleaseAliasAsync();
        if (state.State.AliasReservationId is null)
        {
            state.State.AliasReservationId = $"resize:{Guid.NewGuid():N}";
            try { await WriteResizeStateAsync(); }
            catch { state.State.AliasReservationId = null; throw; }
        }
        var reservationId = state.State.AliasReservationId;
        if (string.Equals(_confirmedAliasReservationId, reservationId, StringComparison.Ordinal)) return;
        await grainFactory.GetGrain<ITreeDeletionGrain>(TreeId)
            .BeginAliasChangeAsync(reservationId);
        _confirmedAliasReservationId = reservationId;
    }

    /// <summary>
    /// Holds the tree's alias reservation only while the resize can still change
    /// the alias: before and during the swap. Once the swap is persisted the
    /// reject and cleanup phases only retire the old physical tree, which can take
    /// minutes under load; holding the reservation through them refused every
    /// other alias change - a schema re-migration's cutover among them - for that
    /// whole time (issue #6515). A post-swap undo re-takes the reservation itself.
    /// </summary>
    private Task SyncAliasReservationWithPhaseAsync() =>
        state.State.Phase is ResizePhase.Reject or ResizePhase.Cleanup
            ? ReleasePostSwapAliasAsync()
            : ReserveAliasAsync();

    /// <summary>
    /// Releases the alias reservation after a persisted swap. Best-effort: a failed
    /// release must not stall retiring the old tree, and the next phase tick or
    /// the completion retries it.
    /// </summary>
    private async Task ReleasePostSwapAliasAsync()
    {
        try
        {
            await ReleaseAliasAsync();
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Could not release the alias reservation of resize {OperationId} for tree {TreeId} after its swap; retrying on the next phase",
                state.State.OperationId, TreeId);
        }
    }

    private async Task ReleaseAliasAsync()
    {
        if (state.State.AliasReservationId is not { } id) return;
        await grainFactory.GetGrain<ITreeDeletionGrain>(TreeId).EndAliasChangeAsync(id);
        _confirmedAliasReservationId = null;
        state.State.AliasReservationId = null;
        try { await WriteResizeStateAsync(); }
        catch { state.State.AliasReservationId = id; throw; }
    }

    private async Task PublishResizeCompletedAsync()
    {
        var opts = Options;
        if (!await _eventsGate.IsEnabledAsync(grainFactory, TreeId, opts)) return;
        var evt = LatticeEventPublisher.CreateEvent(LatticeTreeEventKind.ResizeCompleted, TreeId);
        await LatticeEventPublisher.PublishAsync(Context.ActivationServices, opts, evt, Logger);
    }

    private readonly PublishEventsGate _eventsGate = new();

    /// <inheritdoc />
    /// <remarks>
    /// Answers from the resize state as last persisted: this read is interleaved,
    /// and a completion a phase has applied in memory but not yet durably written
    /// may still be reverted, which would make completion non-monotonic. A
    /// completed resize is not idle while its persisted state still holds the
    /// tree's alias reservation (issue #4527): completion is persisted before the
    /// reservation is released, and reporting idle in between let a caller's
    /// delete or alias change be refused as "alias operation in progress" by a
    /// resize that had already reported itself complete. The reservation is
    /// persisted before it is taken and cleared only after it is released, so
    /// once this answers idle the completion's reservation is gone. The
    /// reservation an undo of a completed resize takes is not counted, so such an
    /// undo leaves the resize reading complete, as documented.
    /// </remarks>
    public Task<bool> IsIdleAsync() => Task.FromResult(IsIdle());

    private bool IsIdle()
    {
        var durable = DurableResizeState;
        var completionHoldsReservation = durable is { Complete: true, AliasReservationId: not null }
            && !DurableUndoPending
            && _undoRunning == 0;
        return !durable.InProgress && !completionHoldsReservation;
    }

    /// <inheritdoc />
    /// <remarks>
    /// The idle flag and the undo flag are read synchronously before the progress
    /// read can await, in the order a caller making the three separate calls
    /// would observe them.
    /// </remarks>
    public async Task<ResizeStatusSnapshot> GetStatusAsync()
    {
        var idle = IsIdle();
        var undoPending = DurableUndoPending;
        var progress = await GetProgressAsync();
        return new ResizeStatusSnapshot(idle, undoPending, progress);
    }

    /// <summary>
    /// Every shard index of the tree up to the highest one ever allocated. A fold's donor has
    /// left the map once the fold has flipped it, but still owes the survivor its last drain,
    /// which fails for good once the resize redirects the tree.
    /// </summary>
    private static int[] AllocatedShardIndices(int[] routed, int? highestAllocated) =>
        [.. Enumerable.Range(0, Math.Max(routed.DefaultIfEmpty(-1).Max(), highestAllocated ?? -1) + 1)];

    /// <summary>
    /// How long <see cref="HoldsShardMigrationsAsync"/> waits for the old copy's
    /// shards to say whether they still mirror before counting them as mirroring.
    /// </summary>
    internal TimeSpan MirrorProbeTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long <see cref="HoldsShardMigrationsAsync"/> goes on answering that the replaced copy
    /// still mirrors before it asks the shards again (issue #7083). Every leaf of the resized copy
    /// asks regularly, until the replaced copy is purged. A kept answer is on the safe side: it can
    /// only hold a migration a little longer.
    /// </summary>
    internal TimeSpan MirrorAnswerLifetime { get; set; } = TimeSpan.FromSeconds(5);

    private (string Replaced, string Resized) _mirrorAnswerFor;
    private long _mirrorAnswerUntil = long.MinValue;
    private Task<bool>? _mirrorQuestion;
    private readonly Dictionary<string, Task<string?>> _mirrorProbes = new(StringComparer.Ordinal);

    // Turns that are running an undo. The undo moves the alias, clears the old
    // copy's fence and rewrites the logical registry row before it resets the
    // resize state, so the persisted state alone cannot show it is under way.
    private int _undoRunning;

    /// <summary>
    /// Whether a resize is in flight, an undo is pending or running, or the
    /// running turn holds resize state it has not yet persisted - every state in
    /// which <see cref="HoldsShardMigrationsAsync"/> and
    /// <see cref="HoldsShardSplitsAsync"/> hold without probing anything. A
    /// resize turn sets the in-memory state before it persists it, so a turn
    /// that has started, completed or begun to unwind a resize shows as a
    /// difference between the two until it has settled.
    /// </summary>
    private bool ResizeUnsettled()
    {
        var durable = DurableResizeState;
        var live = state.State;
        if (durable.InProgress || live.InProgress || UndoPending || DurableUndoPending || _undoRunning > 0)
        {
            return true;
        }

        return durable.Complete != live.Complete
            || !string.Equals(durable.OperationId, live.OperationId, StringComparison.Ordinal)
            || !string.Equals(durable.OldPhysicalTreeId, live.OldPhysicalTreeId, StringComparison.Ordinal)
            || !string.Equals(durable.SnapshotTreeId, live.SnapshotTreeId, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    /// <remarks>
    /// Interleaving is safe for the reason given on
    /// <see cref="HoldsShardMigrationsAsync"/>: only a resize whose persisted and
    /// in-memory state agree, with no undo pending or running, is answered
    /// <see langword="false"/>.
    /// </remarks>
    public Task<bool> HoldsShardSplitsAsync() => Task.FromResult(ResizeUnsettled());

    /// <inheritdoc />
    /// <remarks>
    /// Interleaving is safe because every answer that is not established from
    /// state already persisted, and consistent with the state the running turn
    /// holds, is <see langword="true"/>: a resize turn sets the in-memory state
    /// before it persists it, so a turn that has started a resize, completed one
    /// or begun to unwind one shows as a difference between the two (or as a
    /// running undo) and is answered <see langword="true"/> until it has settled.
    /// Only a completed resize whose persisted and in-memory state agree, with no
    /// undo pending or running, reaches the shard probes, and only shards that
    /// all report they mirror nowhere - or elsewhere - can make it
    /// <see langword="false"/>.
    /// </remarks>
    public async Task<bool> HoldsShardMigrationsAsync()
    {
        if (ResizeUnsettled()) return true;

        var durable = DurableResizeState;
        if (!durable.Complete) return false;

        // A completed resize that names no copies never mirrored. Shadow-
        // forwarding starts only in the snapshot InitiateResizeStateAsync launches
        // after it persisted both ids in the same write as InProgress, and both
        // are cleared together only by ResetResizeState, after an undo has
        // cleared the mirror. The state is reached by the empty-tree fast path,
        // which re-pins the registry in place and records Complete with no copy;
        // holding there would block every split of a tree sized that way for good.
        if (!durable.HasUndoTargets) return false;

        var copies = (durable.OldPhysicalTreeId!, durable.SnapshotTreeId!);
        if (_mirrorAnswerFor != copies)
        {
            // Another resize: what is known, or being asked, is about other copies.
            (_mirrorAnswerFor, _mirrorAnswerUntil, _mirrorQuestion) = (copies, long.MinValue, null);
            _mirrorProbes.Clear();
        }

        if (Environment.TickCount64 < _mirrorAnswerUntil) return true;

        var question = _mirrorQuestion ??= StillMirrorsAsync(copies.Item1, copies.Item2, OldShardIndices);
        var mirrors = await question;
        if (ReferenceEquals(_mirrorQuestion, question))
        {
            _mirrorQuestion = null;
            if (mirrors) _mirrorAnswerUntil = Environment.TickCount64 + (long)MirrorAnswerLifetime.TotalMilliseconds;
        }

        return mirrors;
    }

    /// <summary>
    /// Whether a shard of <paramref name="replaced"/> still mirrors into <paramref name="resized"/>, or
    /// that could not be established within <see cref="MirrorProbeTimeout"/>, however many shards there
    /// are. Asks the first shard alone, which is enough until the purge, and the others only if it says no.
    /// </summary>
    private async Task<bool> StillMirrorsAsync(string replaced, string resized, int[] shardIndices)
    {
        try
        {
            using var limit = new CancellationTokenSource(MirrorProbeTimeout);
            foreach (var shards in new[] { shardIndices.Take(1), shardIndices.Skip(1) })
            {
                var answers = await Task.WhenAll(shards.Select(index => AskMirrorDestination($"{replaced}/{index}"))).WaitAsync(limit.Token);
                if (answers.Contains(resized, StringComparer.Ordinal)) return true;
            }

            return false;
        }
        catch (Exception ex)
        {
            Logger.LogDebug(ex,
                "Could not establish whether the copy tree {TreeId}'s resize replaced still mirrors into {Resized}; shard migrations stay held.",
                TreeId, resized);
            return true;
        }
    }

    /// <summary>
    /// Asks one shard. A call that nobody waits for any more is still in the shard's queue, so the next
    /// question about that shard takes up the same call.
    /// </summary>
    private Task<string?> AskMirrorDestination(string shard)
    {
        if (_mirrorProbes.TryGetValue(shard, out var waiting) && !waiting.IsCompleted) return waiting;

        var answer = grainFactory.GetGrain<IShardRootGrain>(shard).GetMirrorDestinationAsync();
        answer.Ignore();
        return _mirrorProbes[shard] = answer;
    }

    /// <inheritdoc />
    /// <remarks>
    /// Answers from the resize state as last persisted, and in the snapshot phase
    /// from the snapshot coordinator's own persisted progress, counted only when
    /// that snapshot is the one this resize started.
    /// </remarks>
    public async Task<ResizeProgress> GetProgressAsync()
    {
        var resize = DurableResizeState;
        if (!resize.InProgress)
        {
            return new ResizeProgress(false, resize.Phase, 0, 0);
        }

        var copyShards = resize.CopyShardCount;
        var total = copyShards > 0 ? copyShards + ResizeProgress.StepsAfterCopy : 0;
        var completed = resize.Phase switch
        {
            ResizePhase.Swap => copyShards,
            ResizePhase.Reject => copyShards + 1,
            ResizePhase.Cleanup => copyShards + 2,
            _ => await CopiedShardsAsync(resize, copyShards),
        };

        return new ResizeProgress(
            true,
            resize.Phase,
            total == 0 ? 0 : Math.Min(completed, total),
            total,
            BootstrapEntriesAppliedFor(resize));
    }

    private async Task<int> CopiedShardsAsync(DurableResize resize, int copyShards)
    {
        if (resize.OldPhysicalTreeId is not { } oldPhysical || resize.OperationId is not { } operationId)
        {
            return 0;
        }

        var snapshot = await grainFactory.GetGrain<ITreeSnapshotGrain>(oldPhysical).GetProgressAsync();
        if (!string.Equals(snapshot.OperationId, operationId, StringComparison.Ordinal))
        {
            return 0;
        }

        return snapshot.InProgress
            ? Math.Min(snapshot.CopiedShardCount, copyShards)
            : snapshot.Complete ? copyShards : 0;
    }

    /// <inheritdoc />
    /// <remarks>
    /// Answers from the resize state as last persisted, like every interleaved
    /// read on this coordinator. That is also the safe direction for the WAL GC
    /// that calls it: an undo's reset clears these ids in memory before its write,
    /// and a live read inside that window would release a copy the resize still
    /// names if the write then failed and reverted.
    /// </remarks>
    public Task<bool> ReferencesPhysicalTreeAsync(string physicalTreeId)
    {
        ArgumentNullException.ThrowIfNull(physicalTreeId);
        var resize = DurableResizeState;
        return Task.FromResult(
            string.Equals(resize.OldPhysicalTreeId, physicalTreeId, StringComparison.Ordinal)
            || string.Equals(resize.SnapshotTreeId, physicalTreeId, StringComparison.Ordinal));
    }
}
