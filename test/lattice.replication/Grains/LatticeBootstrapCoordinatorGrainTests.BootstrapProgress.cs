using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Issue #6577: while a re-seed applies its snapshot into a held copy, the copy's
/// resize progress used to stay at its last shard-copy count for the whole drain,
/// so a progress watchdog read a healthy apply as a stall. The drain now reports
/// its applied-entry count to the held copy at each cursor persist.
/// </summary>
public partial class LatticeBootstrapCoordinatorGrainTests
{
    private static SnapshotEntry[] Entries(int count) =>
        Enumerable.Range(1, count)
            .Select(i => new SnapshotEntry { Key = $"k{i:D4}", Value = new byte[] { 1 }, Timestamp = Hlc(i) })
            .ToArray();

    [Test]
    public async Task Drain_into_a_held_copy_reports_its_applied_entries_at_each_cursor_persist()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.ApplyingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = $"{Tree}/shadow";
        var (grain, _, factory, provider, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        provider.ExportAsync(Tree, SourceCluster, HybridLogicalClock.Zero, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(MakeStream(Hlc(1000), new VersionVector(), Stream(Entries(250)))));

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(async () =>
        {
            await resize.Received(1).ReportBootstrapProgressAsync("test-op", 100);
            await resize.Received(1).ReportBootstrapProgressAsync("test-op", 200);
        });
    }

    [Test]
    public async Task Drain_without_a_held_copy_reports_no_bootstrap_progress()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.ApplyingSnapshot);
        var (grain, _, factory, provider, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        provider.ExportAsync(Tree, SourceCluster, HybridLogicalClock.Zero, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(MakeStream(Hlc(1000), new VersionVector(), Stream(Entries(250)))));

        await grain.ProcessNextPhaseAsync();

        await resize.DidNotReceive().ReportBootstrapProgressAsync(Arg.Any<string>(), Arg.Any<long>());
    }

    [Test]
    public async Task A_failing_progress_report_does_not_fail_the_drain()
    {
        var fake = new FakePersistentState<BootstrapCoordinatorState>();
        Seed(fake, LatticeBootstrapState.ApplyingSnapshot);
        fake.State.UseShadowCopy = true;
        fake.State.ShadowCopyTreeId = $"{Tree}/shadow";
        var (grain, _, factory, provider, _, _, _, _) = Create(fake);
        var resize = factory.GetGrain<ITreeResizeGrain>(Tree);
        resize.ReportBootstrapProgressAsync(Arg.Any<string>(), Arg.Any<long>())
            .Returns(Task.FromException(new TimeoutException("report timed out")));
        provider.ExportAsync(Tree, SourceCluster, HybridLogicalClock.Zero, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(MakeStream(Hlc(1000), new VersionVector(), Stream(Entries(150)))));

        await grain.ProcessNextPhaseAsync();

        Assert.Multiple(() =>
        {
            Assert.That(fake.State.InProgress, Is.True);
            Assert.That(fake.State.Phase, Is.EqualTo(LatticeBootstrapState.IncrementalHandoff));
            Assert.That(fake.State.EntriesApplied, Is.EqualTo(150));
        });
    }
}
