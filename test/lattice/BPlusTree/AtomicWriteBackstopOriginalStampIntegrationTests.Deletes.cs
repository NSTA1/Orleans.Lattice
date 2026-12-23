using System.Text;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{
    /// <summary>
    /// A shard that once gave slots away still names their new owner to every later saga. A batch
    /// that touches none of that shard's keys must leave nothing on it.
    /// </summary>
    [Test]
    public async Task An_atomic_batch_on_a_split_source_leaves_no_row_on_the_shard_it_split_off()
    {
        var (tree, router, _) = await CreateTreeAsync("backstop-foreign");
        for (var i = 0; i < KeyCount; i++)
            await router.SetAsync(Key(i), Encoding.UTF8.GetBytes("old"));
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{tree}/0");
        await split.SplitAsync(0).WaitAsync(TimeSpan.FromSeconds(60));
        await split.RunSplitPassAsync().WaitAsync(TimeSpan.FromSeconds(60));
        var routing = await router.GetRoutingAsync(forceRefresh: true);
        var stayed = Enumerable.Range(0, KeyCount).Select(Key).Where(k => routing.Map.Resolve(k) == 0).ToArray();
        Assert.That(stayed, Has.Length.InRange(2, KeyCount - 1), "PRECONDITION: the split moved some keys and left some");
        var (written, deleted) = (stayed[0], stayed[1]);

        await router.SetManyAtomicAsync([new(written, Encoding.UTF8.GetBytes("saga"))], [deleted], Guid.NewGuid().ToString("N"))
            .WaitAsync(TimeSpan.FromSeconds(60));

        var afterBatch = await ScanAsync(router);
        var getDeleted = await ReadAsync(router, deleted);
        await router.DeleteAsync(written);
        var afterDelete = await ScanAsync(router);
        TestContext.Out.WriteLine($"get deleted: {getDeleted ?? "<null>"}; scan after batch: {Show(afterBatch, deleted)}; scan after later delete: {Show(afterDelete, written)}");
        Assert.Multiple(() =>
        {
            Assert.That(getDeleted, Is.Null, "the deleted key, read by key");
            Assert.That(afterBatch.Keys, Does.Not.Contain(deleted), "the key the batch deleted, in a scan");
            Assert.That(afterDelete.Keys, Does.Not.Contain(written), "the key the batch wrote, in a scan after a later delete");
        });
    }

    /// <summary>
    /// The leaf that holds a prepared delete divides before the commit, so the key belongs to a
    /// leaf that holds no prepare.
    /// </summary>
    [Test]
    public async Task An_atomic_delete_survives_a_division_of_its_leaf_before_the_commit()
    {
        var (_, router, shard) = await CreateTreeAsync("backstop-delete-division", maxLeafKeys: 4);
        await router.SetAsync("m", Encoding.UTF8.GetBytes("old"));
        await router.SetAsync("z", Encoding.UTF8.GetBytes("old"));
        CoordinatorHold.Arm();
        var write = router.SetManyAtomicAsync([new("z", Encoding.UTF8.GetBytes("saga"))], ["m"], Guid.NewGuid().ToString("N"));
        try
        {
            var reached = await Task.WhenAny(CoordinatorHold.Reached, write, Task.Delay(TimeSpan.FromSeconds(30)));
            Assert.That(reached, Is.SameAs(CoordinatorHold.Reached), "PRECONDITION: the saga decided and reached its broadcast");
            var donor = (await shard.GetLeafIdForKeyAsync("m"))!.Value;
            for (var i = 0; i < 12; i++)
                await router.SetAsync($"a-{i:D2}", Encoding.UTF8.GetBytes("filler")).WaitAsync(TimeSpan.FromSeconds(30));
            Assert.That((await shard.GetLeafIdForKeyAsync("m"))!.Value, Is.Not.EqualTo(donor), "PRECONDITION: the division moved the key");
        }
        finally
        {
            CoordinatorHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));

        var read = await router.GetAsync("m");
        var scan = await ScanAsync(router);
        TestContext.Out.WriteLine($"get: {(read is null ? "<null>" : $"'{Encoding.UTF8.GetString(read)}'")}; scan: {Show(scan, "m")}");
        Assert.Multiple(() =>
        {
            Assert.That(read, Is.Null, "read by key");
            Assert.That(scan.Keys, Does.Not.Contain("m"), "in a scan");
            Assert.That(scan.GetValueOrDefault("z"), Is.EqualTo("saga"));
        });
    }

    private static string Show(Dictionary<string, string> scan, string key) =>
        scan.TryGetValue(key, out var value) ? $"PRESENT '{value}'" : "absent";

    private static async Task<Dictionary<string, string>> ScanAsync(ILattice router)
    {
        var rows = new Dictionary<string, string>();
        await foreach (var entry in router.ScanEntriesAsync())
            rows[entry.Key] = Encoding.UTF8.GetString(entry.Value);
        return rows;
    }
}
