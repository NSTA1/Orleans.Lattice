using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Unit tests for <see cref="LatticeBackupCaptureService.AwaitSnapshotCoordinateAsync"/>,
/// the capture's wait on a deferred snapshot open (#6446). The wait must be
/// bounded and must not hot-spin on a cursor that answers "pending" immediately.
/// </summary>
[TestFixture]
public sealed class LatticeBackupSnapshotCoordinateWaitTests
{
    private static readonly LatticeSnapshotCoordinate Coordinate =
        new(1, new Dictionary<int, long> { [0] = 0 }, HybridLogicalClock.Zero);

    [Test]
    public void A_coordinate_that_is_never_captured_fails_closed_without_spinning()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.TryGetSnapshotCoordinateAsync().Returns(Task.FromResult<LatticeSnapshotCoordinate?>(null));

        Assert.That(
            async () => await LatticeBackupCaptureService.AwaitSnapshotCoordinateAsync(
                cursor,
                "c1",
                CancellationToken.None,
                ceiling: TimeSpan.FromMilliseconds(300),
                minimumPollInterval: TimeSpan.FromMilliseconds(50)),
            Throws.TypeOf<TimeoutException>());

        // 300 ms at >= 50 ms spacing admits at most ~7 polls; a hot spin would make thousands.
        var polls = cursor.ReceivedCalls().Count();
        Assert.That(polls, Is.InRange(2, 10));
    }

    [Test]
    public async Task A_coordinate_captured_after_pending_polls_is_returned()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.TryGetSnapshotCoordinateAsync().Returns(
            Task.FromResult<LatticeSnapshotCoordinate?>(null),
            Task.FromResult<LatticeSnapshotCoordinate?>(null),
            Task.FromResult<LatticeSnapshotCoordinate?>(Coordinate));

        var result = await LatticeBackupCaptureService.AwaitSnapshotCoordinateAsync(
            cursor,
            "c1",
            CancellationToken.None,
            ceiling: TimeSpan.FromSeconds(30),
            minimumPollInterval: TimeSpan.FromMilliseconds(1));

        Assert.That(result.TreeMapVersion, Is.EqualTo(1));
        await cursor.Received(3).TryGetSnapshotCoordinateAsync();
    }

    [Test]
    public void Cancellation_stops_the_wait()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.TryGetSnapshotCoordinateAsync().Returns(Task.FromResult<LatticeSnapshotCoordinate?>(null));
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

        Assert.That(
            async () => await LatticeBackupCaptureService.AwaitSnapshotCoordinateAsync(
                cursor,
                "c1",
                cts.Token,
                ceiling: TimeSpan.FromSeconds(30),
                minimumPollInterval: TimeSpan.FromMilliseconds(20)),
            Throws.InstanceOf<OperationCanceledException>());
    }
}
