using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A resize has taken the tree over, and a caller has written the key in the new one. Batches that were open then end in both trees, and at each end the old tree sends its row once more, which never had the
/// caller's write. That is no reason to take it in place of the one here.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The batches are open over a plain write (4) of the old tree. The key's leaf in the new one got its row from a division, which marks it as copied, with the caller's 32 in it.</summary>
    [Test]
    public Task What_a_caller_wrote_in_the_new_tree_stays_when_batches_end_in_the_old_one_too([Values] bool undeclared, [Values] bool isSecondFirst, [Values] bool opensBetween) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared);
        await it.OpenAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var written = Later(at, 3);
        (Guid Id, int Amount)[] batches = [(Guid.NewGuid(), 2), (Guid.NewGuid(), 8)];
        await PassChangeOnAsync(it, batches[0].Id, 2, Later(at, 1));
        await PassChangeOnAsync(it, batches[1].Id, 8, Later(at, 2));
        await it.Leaf.Grain.MergeEntriesAsync(new() { [it.Key] = LwwValue<byte[]>.Create(GCounterState(("t", 4), ("i", 32)), Later(at, 20)) });
        var (first, second) = isSecondFirst ? (batches[1], batches[0]) : (batches[0], batches[1]);

        await it.CommitAsync(first.Id);
        await SendOldRowAsync(it, LwwValue<byte[]>.Create(GCounterState(("t", 4), ($"r{first.Amount}", first.Amount)), written with { Counter = 1 }), written, [second.Id]);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(36 + first.Amount), "after the first end");
        if (opensBetween)
            await OpenOnceMoreAsync(it);
        await it.CommitAsync(second.Id);
        await SendOldRowAsync(it, LwwValue<byte[]>.Create(GCounterState(("t", 4), ("r2", 2), ("r8", 8)), written with { Counter = 2 }), written, []);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(46), "after the second end");
        await OpenOnceMoreAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(46), "after an opening");
    });

    /// <summary>The batch is open over a delete in the old tree. That comes once more, when another batch ends there, and changes nothing in the newer row: it is not that copy all the same.</summary>
    [Test]
    public Task What_a_caller_wrote_in_the_new_tree_stays_beside_a_delete_that_comes_late([Values] bool undeclared) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared);
        await it.OpenAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var (batch, deleted) = (Guid.NewGuid(), Later(at, 3));
        await PassChangeOnAsync(it, batch, 2, Later(at, 1));
        await it.WriteAsync(it.Key, 32);

        await SendOldRowAsync(it, LwwValue<byte[]>.Tombstone(deleted), deletedUpTo: null, [batch]);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(32), "after the delete");
        await it.CommitAsync(batch);
        await SendOldRowAsync(it, LwwValue<byte[]>.Create(GCounterState(("r2", 2)), deleted with { Counter = 1 }), deleted, []);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(34), "after the end");
        await OpenOnceMoreAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(34), "after an opening");
    });

    private static async Task PassChangeOnAsync(DeletedBatchLeaf it, Guid batch, int amount, HybridLogicalClock stamp)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = stamp });
        using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{amount}", amount));
        using var kind = LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter);
        await PrepareAsync(it.Leaf.Grain, batch, GCounterState(($"r{amount}", amount)), it.Key);
    }

    /// <summary>A row of a tree that is resized, as its leaf passes it on, with what it was made on and the batches that are open there.</summary>
    private static async Task SendOldRowAsync(DeletedBatchLeaf it, LwwValue<byte[]> row, HybridLogicalClock? deletedUpTo, Guid[] open)
    {
        using var join = LatticeCrdtJoinMergeContext.BeginScope();
        await CopyBatch.SendAsync(new LwwEntry(it.Key, row, row.IsTombstone ? null : LatticeMergeMode.GCounter) { DeletedUpTo = deletedUpTo, OpenChanges = open }, rows => it.Leaf.Grain.MergeManyAsync(rows));
    }
}
