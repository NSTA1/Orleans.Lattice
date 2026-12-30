using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf divides, and the change of a batch ends on the new one. While its end is on the way to the log, the key is increased directly. The row that the
    /// end logs is a copy that says that nothing had been deleted under it. A backup that reads the log from its start has the increase then, and
    /// must not take the copy's word for a delete of it (issue #7131).
    /// </summary>
    [Test]
    public Task A_change_that_names_no_delete_removes_nothing_that_was_read_before_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('q', partition);
        await shard.Root.SetAsync("z20", [1]);
        var batch = new StoryBatch(1);
        batch.Values[key] = await PlainAsync(mode, 1);
        batch.Changes[key] = (ChangeBy(mode, 1), mode);
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        for (var i = 0; shard.Leaves.Count == 1; i++)
            await shard.Root.SetAsync($"a{i:D2}", [1]);

        var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        var onItsWay = leaf.Writer!.HoldAppends = new();
        await shard.DecideAsync(batch, committed: true);
        var ending = shard.EndAsync(batch, logs: true);
        leaf.Writer.HoldAppends = null;
        await shard.Root.ApplyCrdtDeltaAsync(key, mode, ChangeBy(mode, 8));
        onItsWay.SetResult();
        await ending;
        Assert.That(Decode(await shard.Root.GetAsync(key)), Is.EqualTo(9));

        Assert.That(Decode(FoldOf(shard.Wal, key, clusterId: null)), Is.EqualTo(9), "in a backup");

        int Decode(byte[]? row) => CounterLeaf(mode, undeclared: false).Decode(row!);
    });
}
