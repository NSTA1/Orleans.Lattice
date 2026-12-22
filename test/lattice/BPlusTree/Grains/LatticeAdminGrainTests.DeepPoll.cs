using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The admin grain's background deep poll (epic #6907, item #6915): it reads
/// each tree through the deferrable poll read, and the operator's roll-ups
/// never do, so only the poll defers under estate load shedding.
/// </summary>
public sealed partial class LatticeAdminGrainTests
{
    [Test]
    public async Task PollDeepUsageAsync_reads_each_tree_through_the_deferrable_poll_read()
    {
        var (factory, _, storage) = SetUpDeepFactoryWithOneTree("alpha", wal: 10, snap: 20, leaf: 30);
        storage.GetPolledReportAsync(Arg.Any<CancellationToken>())
            .Returns(new TreeStorageUsageReport { TreeId = "alpha", SampledAt = DateTimeOffset.UtcNow });
        ILatticeAdminPollingGrain grain = CreateGrain(factory, BuildRegistry("alpha"));

        await grain.PollDeepUsageAsync(CancellationToken.None);

        await storage.Received(1).GetPolledReportAsync(Arg.Any<CancellationToken>());
        await storage.DidNotReceiveWithAnyArgs().GetReportAsync(default, default);
    }

    [Test]
    public async Task Operator_rollups_never_take_the_deferrable_poll_read()
    {
        var (factory, _, storage) = SetUpDeepFactoryWithOneTree("alpha", wal: 10, snap: 20, leaf: 30);
        var grain = CreateGrain(factory, BuildRegistry("alpha"));

        await grain.GetTotalStorageUsageAsync(CancellationToken.None);
        await grain.RefreshStorageUsageAsync(CancellationToken.None);

        await storage.Received(1).GetReportAsync(forceRefresh: false, Arg.Any<CancellationToken>());
        await storage.Received(1).GetReportAsync(forceRefresh: true, Arg.Any<CancellationToken>());
        await storage.DidNotReceiveWithAnyArgs().GetPolledReportAsync(default);
    }
}
