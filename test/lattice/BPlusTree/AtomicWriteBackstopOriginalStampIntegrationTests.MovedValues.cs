using System.Text;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{
    /// <summary>
    /// Issue #6991. A shard has lost the prepares of a decided batch, as a leaf that restarted during
    /// an earlier move has. Before the commit reaches that shard it is merged away, start to end. The
    /// batch must not be acknowledged without the values.
    /// </summary>
    [Test]
    public async Task A_commit_that_reaches_a_shard_after_it_was_merged_away_still_delivers_its_values()
    {
        var (tree, router, _) = await CreateTreeAsync("backstop-retired", shardCount: 2);
        const int Survivor = 0, Donor = 1;
        var map = (await router.GetRoutingAsync(forceRefresh: true)).Map;
        var onDonor = Enumerable.Range(0, KeyCount).Select(Key).Where(k => map.Resolve(k) == Donor).ToArray();
        var onSurvivor = Enumerable.Range(0, KeyCount).Select(Key).First(k => map.Resolve(k) == Survivor);
        var (written, deleted) = (onDonor[0], onDonor[1]);
        await router.SetAsync(deleted, Encoding.UTF8.GetBytes("old"));

        CoordinatorHold.Arm();
        var write = router.SetManyAtomicAsync(
            [new(written, Encoding.UTF8.GetBytes("saga")), new(onSurvivor, Encoding.UTF8.GetBytes("saga"))], [deleted], Guid.NewGuid().ToString("N"));
        try
        {
            Assert.That(await Task.WhenAny(CoordinatorHold.Reached, write, Task.Delay(TimeSpan.FromSeconds(30))), Is.SameAs(CoordinatorHold.Reached),
                "PRECONDITION: the batch decided and its commit is held");
            var donor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{tree}/{Donor}");
            var transaction = (await PendingAsync(donor)).Select(p => p.TransactionId).Distinct().Single();
            await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>((await donor.GetLeftmostLeafIdAsync())!.Value)
                .ApplyTxTerminalAsync(transaction, committed: false);
            Assert.That(await PendingAsync(donor), Is.Empty, "PRECONDITION: the prepares are lost");

            var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{tree}/{Donor}");
            await fold.StartAsync(Survivor);
            for (var i = 0; i < 64 && !await fold.IsIdleAsync(); i++) await fold.RunConsolidationPassAsync();
            Assert.That(await donor.IsRetiredAsync(), Is.True, "PRECONDITION: the merge finished");
        }
        finally
        {
            CoordinatorHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));

        Assert.That(await ReadAsync(router, written), Is.EqualTo("saga"));
        Assert.That(await ReadAsync(router, onSurvivor), Is.EqualTo("saga"));
        await AssertDeletedAsync(router, deleted, "after the batch");
    }
}
