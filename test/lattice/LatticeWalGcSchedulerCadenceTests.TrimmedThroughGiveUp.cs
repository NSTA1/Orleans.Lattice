using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Issue #6877: the give-up warning for a blocked leaf names a trimmed-through
/// partition, where the leaf has nothing left to replay, instead of sending the
/// operator after a snapshot capture that does complete.
/// </summary>
public sealed partial class LatticeWalGcSchedulerCadenceTests
{
    private const string GiveUpWarning = "WAL GC gave up reactivating consumer";

    private async Task<RecordingLoggerFactory> GiveUpWithPartitionAsync(long lowestRetained, long head)
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(BlockedReportNaming(BlockedConsumerId())));
        var time = new VirtualTimeProvider();
        var (factory, leaf) = FactoryWithBlockedLeaf(StrandedTree);

        var shard = Substitute.For<IWalShardGrain>();
        shard.GetLowestRetainedSequenceAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(lowestRetained));
        shard.GetNextSequenceAsync(Arg.Any<CancellationToken>()).Returns(new ValueTask<long>(head));
        factory.GetGrain<IWalShardGrain>($"{StrandedTree}/0").Returns(shard);

        var (scheduler, logs) = SchedulerWithLogs(factory, gc, time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await AdvanceAtLeastAsync(time, TimeSpan.FromMinutes(60));
        await scheduler.StopAsync(CancellationToken.None);

        await leaf.Received(3).DriveStarvedCheckpointAsync();
        return logs;
    }

    [Test]
    public async Task ExecuteAsync_give_up_names_a_trimmed_through_partition()
    {
        var logs = await GiveUpWithPartitionAsync(lowestRetained: -1, head: 7);

        var warning = SingleMatching(logs, GiveUpWarning);
        Assert.Multiple(() =>
        {
            Assert.That(warning.Level, Is.EqualTo(LogLevel.Warning));
            Assert.That(warning.Message, Does.Contain("WAL partition 0 is trimmed through (head 7, no entries retained)"));
            Assert.That(warning.Message, Does.Not.Contain("Investigate why the leaf's snapshot capture does not complete"),
                "the capture completes on a trimmed-through partition; the old remedy misdirects.");
        });
    }

    [Test]
    public async Task ExecuteAsync_give_up_keeps_the_capture_remedy_when_the_partition_retains_entries()
    {
        var logs = await GiveUpWithPartitionAsync(lowestRetained: 3, head: 7);

        var warning = SingleMatching(logs, GiveUpWarning);
        Assert.Multiple(() =>
        {
            Assert.That(warning.Message, Does.Contain("Investigate why the leaf's snapshot capture does not complete"));
            Assert.That(warning.Message, Does.Not.Contain("trimmed through"));
        });
    }
}
