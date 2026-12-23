using System.Text;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{
    /// <summary>
    /// Issue #6991. A shard that once gave slots away names their new owner to every later saga.
    /// A batch with no key in those slots leaves nothing on that owner, where nothing would
    /// remove it and a scan would return it.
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
        var map = (await router.GetRoutingAsync(forceRefresh: true)).Map;
        var stayed = Enumerable.Range(0, KeyCount).Select(Key).Where(k => map.Resolve(k) == 0).ToArray();
        Assert.That(stayed, Has.Length.InRange(2, KeyCount - 1), "PRECONDITION: the split moved some keys and left some");
        var (written, deleted) = (stayed[0], stayed[1]);

        await router.SetManyAtomicAsync([new(written, Encoding.UTF8.GetBytes("saga"))], [deleted], Guid.NewGuid().ToString("N"))
            .WaitAsync(TimeSpan.FromSeconds(60));

        var splitOff = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{tree}/{map.GetPhysicalShardIndices().Single(i => i != 0)}");
        var (foreignWritten, foreignDeleted) = (await splitOff.GetRawEntryAsync(written), await splitOff.GetRawEntryAsync(deleted));
        Assert.Multiple(() =>
        {
            Assert.That(foreignWritten, Is.Null, "the key the batch wrote, on the shard that does not own it");
            Assert.That(foreignDeleted, Is.Null, "the key the batch deleted, on the shard that does not own it");
        });
        await AssertDeletedAsync(router, deleted, "after the batch");
        Assert.That(await ReadAsync(router, written), Is.EqualTo("saga"));
        await router.DeleteAsync(written);
        await AssertDeletedAsync(router, written, "after a later delete");
    }
}
