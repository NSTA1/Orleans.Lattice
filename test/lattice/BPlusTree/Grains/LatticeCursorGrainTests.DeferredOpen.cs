using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Unit tests for the deferred snapshot open (issue #6446): the cursor grain
/// captures its own snapshot coordinate in the background, so the open call
/// and every read stay bounded by their own wait however slow the capture is.
/// </summary>
public partial class LatticeCursorGrainTests
{
    private static readonly TimeSpan ShortPendingWait = TimeSpan.FromMilliseconds(50);

    private static LatticeCursorSpec SnapshotKeysSpec() =>
        new() { Kind = LatticeCursorKind.Keys, ZeroObservableWrites = true };

    private static LatticeSnapshotCoordinate EmptyCoordinate(long treeMapVersion = 1) =>
        MakeCoordinate(treeMapVersion, Array.Empty<(int, long)>());

    private static (LatticeCursorGrain grain, FakePersistentState<LatticeCursorState> state, ISystemLattice system)
        CreateDeferredGrain()
    {
        var (grain, state, grainFactory) = CreateGrainWithFactory();
        var system = Substitute.For<ISystemLattice>();
        grainFactory.GetGrain<ISystemLattice>(TreeId).Returns(system);
        grain.PendingOpenBeginWait = ShortPendingWait;
        grain.PendingOpenReadWait = ShortPendingWait;
        grain.DelayDeactivationForTest = _ => { };
        return (grain, state, system);
    }

    private static TaskCompletionSource<LatticeSnapshotCoordinate> WirePrepare(ISystemLattice system)
    {
        var tcs = new TaskCompletionSource<LatticeSnapshotCoordinate>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        system.PrepareSnapshotCoordinateAsync(Arg.Any<Guid?>(), Arg.Any<CancellationToken>())
            .Returns(tcs.Task);
        return tcs;
    }

    [Test]
    public async Task BeginSnapshotOpenAsync_returns_within_its_bound_while_the_capture_is_slow()
    {
        var (grain, state, system) = CreateDeferredGrain();
        var prepare = WirePrepare(system);

        var begin = grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        Assert.That(await Task.WhenAny(begin, Task.Delay(TimeSpan.FromSeconds(10))), Is.SameAs(begin),
            "The open must return at its bounded wait, not when the capture completes.");
        await begin;
        Assert.That(prepare.Task.IsCompleted, Is.False);
        Assert.That(state.State.Phase, Is.EqualTo(LatticeCursorPhase.NotStarted));
        prepare.SetResult(EmptyCoordinate());
    }

    [Test]
    public async Task NextKeysAsync_returns_an_empty_page_with_HasMore_while_the_capture_is_pending()
    {
        var (grain, state, system) = CreateDeferredGrain();
        var prepare = WirePrepare(system);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        var pending = await grain.NextKeysAsync(10);

        Assert.That(pending.Keys, Is.Empty);
        Assert.That(pending.HasMore, Is.True,
            "A pending capture must read as 'call again', never as an exhausted cursor.");

        prepare.SetResult(EmptyCoordinate(treeMapVersion: 3));
        var drained = await NextKeysUntilSettledAsync(grain);

        Assert.That(drained.HasMore, Is.False);
        Assert.That(state.State.SnapshotCoordinate!.Value.TreeMapVersion, Is.EqualTo(3));
    }

    [Test]
    public async Task Snapshot_coordinate_getters_report_a_pending_capture()
    {
        var (grain, _, system) = CreateDeferredGrain();
        var prepare = WirePrepare(system);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        Assert.That(await grain.TryGetSnapshotCoordinateAsync(), Is.Null);
        Assert.ThrowsAsync<InvalidOperationException>(() => grain.GetSnapshotCoordinateAsync());

        prepare.SetResult(EmptyCoordinate(treeMapVersion: 5));
        grain.PendingOpenReadWait = TimeSpan.FromSeconds(10);

        var coordinate = await grain.TryGetSnapshotCoordinateAsync();
        Assert.That(coordinate, Is.Not.Null);
        Assert.That(coordinate!.Value.TreeMapVersion, Is.EqualTo(5));
        Assert.That((await grain.GetSnapshotCoordinateAsync()).TreeMapVersion, Is.EqualTo(5));
    }

    [Test]
    public async Task A_capture_fault_is_reported_once_and_a_fresh_open_succeeds()
    {
        var (grain, state, system) = CreateDeferredGrain();
        var failing = WirePrepare(system);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        failing.SetException(new TimeoutException("capture failed"));
        grain.PendingOpenReadWait = TimeSpan.FromSeconds(10);

        Assert.ThrowsAsync<TimeoutException>(() => grain.NextKeysAsync(10));
        Assert.That(state.State.Phase, Is.EqualTo(LatticeCursorPhase.NotStarted),
            "A failed capture must leave the cursor not started.");

        var retry = WirePrepare(system);
        retry.SetResult(EmptyCoordinate(treeMapVersion: 9));
        grain.PendingOpenBeginWait = TimeSpan.FromSeconds(10);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        Assert.That(state.State.Phase, Is.EqualTo(LatticeCursorPhase.Open));
        Assert.That(state.State.SnapshotCoordinate!.Value.TreeMapVersion, Is.EqualTo(9));
    }

    [Test]
    public async Task BeginSnapshotOpenAsync_joins_a_pending_capture_for_the_same_spec()
    {
        var (grain, _, system) = CreateDeferredGrain();
        var prepare = WirePrepare(system);

        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        await system.Received(1).PrepareSnapshotCoordinateAsync(Arg.Any<Guid?>(), Arg.Any<CancellationToken>());
        prepare.SetResult(EmptyCoordinate());
    }

    [Test]
    public async Task BeginSnapshotOpenAsync_rejects_a_different_spec_while_a_capture_is_pending()
    {
        var (grain, _, system) = CreateDeferredGrain();
        var prepare = WirePrepare(system);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        Assert.ThrowsAsync<InvalidOperationException>(() => grain.BeginSnapshotOpenAsync(
            TreeId,
            new LatticeCursorSpec { Kind = LatticeCursorKind.Entries, ZeroObservableWrites = true },
            gateToken: null));
        prepare.SetResult(EmptyCoordinate());
    }

    [Test]
    public async Task BeginSnapshotOpenAsync_passes_the_gate_token_to_the_capture()
    {
        var (grain, _, system) = CreateDeferredGrain();
        var prepare = WirePrepare(system);
        var gate = Guid.NewGuid();

        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gate);

        await system.Received(1).PrepareSnapshotCoordinateAsync(gate, Arg.Any<CancellationToken>());
        prepare.SetResult(EmptyCoordinate());
    }

    [Test]
    public async Task CloseAsync_cancels_a_pending_capture()
    {
        var (grain, state, system) = CreateDeferredGrain();
        CancellationToken captured = default;
        var prepare = new TaskCompletionSource<LatticeSnapshotCoordinate>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        system.PrepareSnapshotCoordinateAsync(Arg.Any<Guid?>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                captured = call.ArgAt<CancellationToken>(1);
                return prepare.Task;
            });
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        await grain.CloseAsync();

        Assert.That(captured.IsCancellationRequested, Is.True,
            "Closing must cancel the in-flight capture.");
        prepare.SetResult(EmptyCoordinate());
        Assert.That(state.State.SnapshotCoordinate, Is.Null);
    }

    [Test]
    public async Task A_capture_abandoned_by_close_never_applies_over_a_newer_open()
    {
        var (grain, state, system) = CreateDeferredGrain();
        var stale = WirePrepare(system);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);
        await grain.CloseAsync();

        var fresh = WirePrepare(system);
        await grain.BeginSnapshotOpenAsync(TreeId, SnapshotKeysSpec(), gateToken: null);

        // The abandoned capture lands first; it must be discarded rather than
        // opening the cursor on the stale coordinate.
        stale.SetResult(EmptyCoordinate(treeMapVersion: 1));
        await Task.Delay(100);
        fresh.SetResult(EmptyCoordinate(treeMapVersion: 2));
        grain.PendingOpenReadWait = TimeSpan.FromSeconds(10);

        var coordinate = await grain.TryGetSnapshotCoordinateAsync();
        Assert.That(coordinate!.Value.TreeMapVersion, Is.EqualTo(2));
        Assert.That(state.State.SnapshotCoordinate!.Value.TreeMapVersion, Is.EqualTo(2));
    }

    private static async Task<LatticeCursorKeysPage> NextKeysUntilSettledAsync(LatticeCursorGrain grain)
    {
        grain.PendingOpenReadWait = TimeSpan.FromSeconds(10);
        return await grain.NextKeysAsync(10);
    }

}
