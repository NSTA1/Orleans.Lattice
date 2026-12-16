using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Deferred snapshot open (issue #6446). Capturing a tree-wide snapshot
/// coordinate freezes a baseline on every shard, so its cost grows with the
/// shard count and with load, and a single call that both captures and
/// opens can outlast the caller's response timeout. The cursor grain
/// therefore captures its own coordinate in the background: the open call
/// waits a bounded time and returns, and a page read waits a bounded time for
/// the capture and, if it is still running, returns an empty page with
/// <c>HasMore</c> set so every existing drain loop simply asks again. Every call stays bounded by its own wait plus one
/// page, whatever the capture costs.
/// </summary>
internal sealed partial class LatticeCursorGrain
{
    /// <summary>Default bound on how long <see cref="BeginSnapshotOpenAsync"/> waits for the capture.</summary>
    internal static readonly TimeSpan DefaultPendingOpenBeginWait = TimeSpan.FromSeconds(10);

    /// <summary>Default bound on how long a read waits for an in-flight capture before returning an empty page.</summary>
    internal static readonly TimeSpan DefaultPendingOpenReadWait = TimeSpan.FromSeconds(10);

    private Task? _pendingOpen;
    private CancellationTokenSource? _pendingOpenCts;
    private string? _pendingTreeId;
    private LatticeCursorSpec _pendingSpec;

    /// <summary>Bound on the open call's wait for the capture. Settable by tests.</summary>
    internal TimeSpan PendingOpenBeginWait { get; set; } = DefaultPendingOpenBeginWait;

    /// <summary>Bound on a read's wait for the capture. Settable by tests.</summary>
    internal TimeSpan PendingOpenReadWait { get; set; } = DefaultPendingOpenReadWait;

    /// <summary>Test seam replacing the runtime's deactivation delay.</summary>
    internal Action<TimeSpan>? DelayDeactivationForTest { get; set; }

    /// <inheritdoc />
    public async Task BeginSnapshotOpenAsync(string treeId, LatticeCursorSpec spec, Guid? gateToken)
    {
        ValidateSnapshotSpec(treeId, spec);

        if (state.State.Phase != LatticeCursorPhase.NotStarted)
        {
            if (state.State.Phase == LatticeCursorPhase.Open
                && state.State.TreeId == treeId
                && state.State.Spec.Equals(spec)
                && state.State.SnapshotCoordinate is not null)
            {
                await SlideTtlAsync();
                return;
            }

            throw new InvalidOperationException(
                $"Snapshot cursor '{CursorKey}' is already open with a different specification.");
        }

        if (_pendingOpen is null)
        {
            _pendingTreeId = treeId;
            _pendingSpec = spec;
            _pendingOpenCts = new CancellationTokenSource();
            DelayDeactivation(TimeSpan.Parse(ISystemLattice.SnapshotPrepareResponseTimeout, System.Globalization.CultureInfo.InvariantCulture));
            _pendingOpen = RunPendingOpenAsync(treeId, spec, gateToken, _pendingOpenCts.Token);
        }
        else if (_pendingTreeId != treeId || !_pendingSpec.Equals(spec))
        {
            throw new InvalidOperationException(
                $"Snapshot cursor '{CursorKey}' is already capturing a coordinate for a different specification.");
        }

        await AwaitPendingOpenCoreAsync(PendingOpenBeginWait);
    }

    /// <summary>
    /// Waits up to <see cref="PendingOpenReadWait"/> for an in-flight capture.
    /// Returns <see langword="false"/> immediately when none is in flight,
    /// rethrows a capture fault, and returns <see langword="true"/> when the
    /// capture is still running at the bound.
    /// </summary>
    private Task<bool> AwaitPendingOpenAsync() =>
        _pendingOpen is null
            ? Task.FromResult(false)
            : AwaitPendingOpenCoreAsync(PendingOpenReadWait);

    private async Task<bool> AwaitPendingOpenCoreAsync(TimeSpan wait)
    {
        var pending = _pendingOpen;
        if (pending is null)
        {
            return false;
        }

        if (!pending.IsCompleted)
        {
            await Task.WhenAny(pending, Task.Delay(wait));
        }

        if (!pending.IsCompleted)
        {
            return true;
        }

        if (ReferenceEquals(_pendingOpen, pending))
        {
            ClearPendingOpen();
        }

        // Observes the capture's outcome: a fault reaches the caller once and
        // the cursor stays not-started, so a fresh open can try again.
        await pending;
        return false;
    }

    private async Task RunPendingOpenAsync(
        string treeId, LatticeCursorSpec spec, Guid? gateToken, CancellationToken cancellationToken)
    {
        // Yield first so the capture runs as a continuation, not inline on the
        // caller's turn ahead of the bounded wait.
        await Task.Yield();

        var coordinate = await grainFactory.GetGrain<ISystemLattice>(treeId)
            .PrepareSnapshotCoordinateAsync(gateToken, cancellationToken);

        // A capture abandoned by close must never apply, even when a later open
        // has started a capture of its own: only the current run's token matches.
        if (cancellationToken.IsCancellationRequested
            || _pendingOpenCts is null
            || _pendingOpenCts.Token != cancellationToken)
        {
            Logger.LogDebug(
                "Snapshot cursor {CursorKey}: coordinate captured after close; discarding it.",
                CursorKey);
            return;
        }

        await ApplySnapshotOpenAsync(treeId, spec, coordinate);
    }

    /// <summary>
    /// Abandons an in-flight capture on close: the capture is cancelled and,
    /// if it still lands, its coordinate is discarded rather than applied.
    /// </summary>
    private void AbandonPendingOpen()
    {
        if (_pendingOpen is null)
        {
            return;
        }

        try
        {
            _pendingOpenCts?.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        // Observe the abandoned task so a late fault is not unobserved.
        _pendingOpen.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        ClearPendingOpen();
    }

    private void ClearPendingOpen()
    {
        _pendingOpen = null;
        _pendingOpenCts?.Dispose();
        _pendingOpenCts = null;
        _pendingTreeId = null;
        _pendingSpec = default;
    }

    private void DelayDeactivation(TimeSpan span)
    {
        if (DelayDeactivationForTest is { } seam)
        {
            seam(span);
            return;
        }

        GrainContext.ActivationServices.GetService<IGrainRuntime>()?.DelayDeactivation(GrainContext, span);
    }
}
