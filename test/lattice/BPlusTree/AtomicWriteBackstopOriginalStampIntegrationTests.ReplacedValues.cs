using System.Text;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{
    /// <summary>
    /// Issue #7002. A key of a batch is deleted, or written again, before the batch's commit arrives, and then its
    /// shard starts to merge into another one. The merge has not copied the newer row yet. The other shard must not be
    /// given the batch's value, because a scan visits both and would show it.
    /// </summary>
    /// <param name="opensBeforeDecision">
    /// Whether the merge has begun when the batch works out where its values go. If not, the shard has to say it.
    /// </param>
    /// <param name="deletes">Whether the newer row is a delete.</param>
    [Test]
    public async Task A_scan_during_a_merge_does_not_show_a_batchs_value_that_was_replaced_before_it(
        [Values] bool opensBeforeDecision, [Values] bool deletes)
    {
        const int Survivor = 0, Donor = 1;
        var (tree, router, _) = await CreateTreeAsync(SlowFoldPrefix, maxLeafKeys: 4, shardCount: 2);
        for (var i = 0; i < 160; i++)
            await router.SetAsync($"k-{i:D3}", Encoding.UTF8.GetBytes("old"));
        var map = (await router.GetRoutingAsync(forceRefresh: true)).Map;
        var donated = Enumerable.Range(0, 160).Select(i => $"k-{i:D3}").Where(k => map.Resolve(k) == Donor).ToArray();
        var (replaced, kept) = (donated[^1], donated[^2]);
        var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{tree}/{Donor}");
        var survivor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{tree}/{Survivor}");

        async Task ReplaceAndMergeAsync()
        {
            if (deletes)
                await router.DeleteAsync(replaced);
            else
                await router.SetAsync(replaced, Encoding.UTF8.GetBytes("later"));
            await fold.StartAsync(Survivor).WaitAsync(TimeSpan.FromSeconds(60));
        }

        var write = await StartHeldAsync(
            () => router.SetManyAtomicAsync(
                [new(replaced, Encoding.UTF8.GetBytes("saga")), new(kept, Encoding.UTF8.GetBytes("saga"))], Guid.NewGuid().ToString("N")),
            opensBeforeDecision ? ReplaceAndMergeAsync : null);
        try
        {
            if (!opensBeforeDecision)
                await ReplaceAndMergeAsync();
        }
        finally
        {
            CoordinatorHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));

        var onSurvivor = await survivor.GetAsync(replaced);
        var scan = await ScanAsync(router);
        Assert.That(await fold.IsIdleAsync(), Is.False, "PRECONDITION: the merge was still running");
        Assert.That(onSurvivor is null ? null : Encoding.UTF8.GetString(onSurvivor), Is.Not.EqualTo("saga"), "on the shard that receives the key");
        Assert.That((scan.GetValueOrDefault(replaced), scan.GetValueOrDefault(kept)), Is.EqualTo((deletes ? null : "later", "saga")), "in a scan");

        for (var pass = 0; pass < 300 && !await fold.IsIdleAsync(); pass++)
            await fold.RunConsolidationPassAsync();
        Assert.That((await router.GetRoutingAsync(forceRefresh: true)).Map.Resolve(replaced), Is.EqualTo(Survivor), "PRECONDITION: the merge finished");
        Assert.That((await ReadAsync(router, replaced), await ReadAsync(router, kept)), Is.EqualTo((deletes ? null : "later", "saga")), "after the merge");
    }
}
