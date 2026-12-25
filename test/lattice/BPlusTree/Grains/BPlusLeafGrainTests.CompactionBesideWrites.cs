using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7112: compaction picks its rows, then removes one after the other and waits for the log before each. The leaf
/// takes writes in meanwhile, and what they wrote must not go with the row that was picked.
/// </summary>
public partial class BPlusLeafGrainTests
{
    public enum Picked { Delete, ExpiredRow, DeletedCounter }

    [Test]
    public async Task Row_written_again_while_compaction_waits_for_the_log_stays(
        [Values] Picked picked, [Values] bool laterInTheList)
    {
        var leaf = await LeafWithTwoRowsToCompactAsync(picked);
        var (written, removed) = laterInTheList ? ("b", "a") : ("a", "b");

        var compaction = CompactUpToItsFirstLogWrite(leaf, out var firstWrite);
        if (picked == Picked.DeletedCounter)
            await leaf.Grain.ApplyCrdtDeltaAsync(written, LatticeMergeMode.GCounter, GCounterDeltaBytes("r", 7));
        else
            await leaf.Grain.SetAsync(written, [7]);
        var expected = await leaf.Grain.GetAsync(written);
        firstWrite.SetResult();
        var result = await compaction;

        Assert.That(expected, Is.Not.Null, "precondition: the write is there");
        Assert.That(await leaf.Grain.GetAsync(written), Is.EqualTo(expected));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey(removed), Is.False, "the other one is removed as ever");
        Assert.That(result, Is.EqualTo(LeafCompactionResult.Complete(1)), "only what was removed counts");

        await leaf.RestartAsync(cleanly: true);
        Assert.That(await leaf.Grain.GetAsync(written), Is.EqualTo(expected), "after the leaf opened again");
    }

    /// <summary>The leaf's version covers the late delete, so it must not be what the leaf is marked as done up to.</summary>
    [Test]
    public async Task Key_deleted_while_compaction_waits_for_the_log_is_left_to_the_next_pass()
    {
        var leaf = await LeafWithTwoRowsToCompactAsync(Picked.Delete);
        await leaf.Grain.SetAsync("c", [1]);

        var compaction = CompactUpToItsFirstLogWrite(leaf, out var firstWrite);
        await leaf.Grain.DeleteAsync("c");
        firstWrite.SetResult();

        Assert.That(await compaction, Is.EqualTo(LeafCompactionResult.Complete(2)));
        Assert.That(await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero), Is.EqualTo(LeafCompactionResult.Complete(1)));
    }

    /// <summary>
    /// The new leaf may hold the live row that the delete here is meant for, so the division must still find it
    /// (issue #7109). The leaf's own part is compacted meanwhile, and nothing waits for the division.
    /// </summary>
    [TestCase(Picked.Delete)]
    [TestCase(Picked.ExpiredRow)]
    public async Task Compaction_leaves_what_an_interrupted_division_hands_over(Picked picked)
    {
        var leaf = await LeafWithTwoRowsToCompactAsync(picked);
        var row = leaf.State.State;
        (row.SplitKey, row.OldNextSibling, row.SplitInFlight) = ("b", row.NextSibling, true);
        row.SplitSiblingId = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));

        Assert.That(await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero), Is.EqualTo(LeafCompactionResult.Truncated(1)));
        Assert.That(await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero), Is.EqualTo(LeafCompactionResult.Truncated(0)));
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("a"), Is.False);
        Assert.That(leaf.Grain.CacheForTest.ContainsKey("b"), Is.True);

        row.SplitInFlight = false;
        Assert.That(await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero), Is.EqualTo(LeafCompactionResult.Complete(1)));
    }

    private static Task<LeafCompactionResult> CompactUpToItsFirstLogWrite(DeferredWorkLeaf leaf, out TaskCompletionSource firstWrite)
    {
        firstWrite = leaf.Writer!.HoldAppends = new TaskCompletionSource();
        var compaction = leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        leaf.Writer.HoldAppends = null;
        Assert.That(compaction.IsCompleted, Is.False, "precondition: it waits for the log");
        return compaction;
    }

    private static async Task<DeferredWorkLeaf> LeafWithTwoRowsToCompactAsync(Picked picked)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, CrdtShape.ForGCounter());
        var leaf = picked == Picked.DeletedCounter
            ? new DeferredWorkLeaf { WritesLog = true, MergeMode = LatticeMergeMode.GCounter, Shapes = shapes }
            : new DeferredWorkLeaf { WritesLog = true };
        await leaf.ActivateAsync();
        foreach (var key in new[] { "a", "b" })
        {
            if (picked == Picked.ExpiredRow)
            {
                await leaf.Grain.SetAsync(key, [1], DateTimeOffset.UtcNow.AddSeconds(-1).Ticks);
                continue;
            }

            if (picked == Picked.DeletedCounter)
                await leaf.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r", 1));
            else
                await leaf.Grain.SetAsync(key, [1]);
            await leaf.Grain.DeleteAsync(key);
        }

        return leaf;
    }
}