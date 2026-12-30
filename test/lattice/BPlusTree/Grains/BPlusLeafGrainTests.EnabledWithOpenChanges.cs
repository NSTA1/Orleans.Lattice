using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A tree that declares nothing is enabled for replication as last-writer-wins while batches with CRDT changes are kept in its log, or are open
/// (issues #7131 and #7192). In such a tree a batch's change counts as the whole value it brings, as in every other cluster and in v10.6.0. What was
/// confirmed before keeps what it had.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Changes_confirmed_before_the_tree_is_enabled_keep_their_sum(
        [Values("opens from the log", "opens from a snapshot")] string how, [Values] bool opensBeforeTheSiloKnows)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { CanBeEnabled = true };
        await it.OpenAsync();
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());
        await StageWithWholeAsync(it, first, 2, whole: 2);
        await StageWithWholeAsync(it, second, 1, whole: 1);
        await it.CommitAsync(first);
        await it.CommitAsync(second);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3));

        if (opensBeforeTheSiloKnows)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3), "opened before the silo has read the settings");
        Enable(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(3));
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(3));
        Assert.That(await ReadAfterAsync(it, "online snapshot", it.Key), Is.EqualTo(3));
    }

    // h the key holds 1; b and c are batches with a change, 2 and 8; w a plain write of 100, d a delete; a capital is the batch's end.
    [TestCase("bwB", 100)]
    [TestCase("hbdB", null)]
    [TestCase("bdB", 2, Description = "there was nothing to delete")]
    [TestCase("bcBC", 8)]
    [TestCase("bcCB", 8)]
    [TestCase("bB", 2)]
    [TestCase("hbB", 3)]
    public async Task A_change_that_is_open_when_the_tree_is_enabled_counts_as_the_value_it_brings(string order, int? expected)
    {
        var had = order[0] == 'h' ? 1 : 0;
        int? early = null;
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { CanBeEnabled = true };
        await it.OpenAsync();
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());
        foreach (var step in order)
        {
            if (step == 'B')
            {
                Enable(it);
                it.Decide(first);
                early = await it.ReadAsync(it.Key);
            }

            switch (step)
            {
                case 'h': await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("h", 1))); break;
                case 'b': await StageWithWholeAsync(it, first, 2, whole: had + 2); break;
                case 'c': await StageWithWholeAsync(it, second, 8, whole: had + 8); break;
                case 'B': await it.CommitAsync(first); break;
                case 'C':
                    Enable(it);
                    it.Decide(second);
                    early = await it.ReadAsync(it.Key);
                    await it.CommitAsync(second);
                    break;
                case 'w': await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("w", 100))); break;
                case 'd': await it.Leaf.Grain.DeleteAsync(it.Key); break;
            }
        }

        var live = await it.ReadAsync(it.Key);
        if (order[^1] is 'B' or 'C')
            Assert.That(early, Is.EqualTo(live), "a read between the decision and the end shows what the end leaves");
        var folded = await ReadAfterAsync(it, "online snapshot", it.Key);
        var fromLog = await ReadAfterAsync(it, "opens from the log", it.Key);
        var fromSnapshot = await ReadAfterAsync(it, "opens from a snapshot", it.Key);
        Assert.That((live, folded, fromLog, fromSnapshot), Is.EqualTo((expected, expected, expected, expected)));
    }

    /// <summary>
    /// The silo stops after the batch's end was logged, and before the leaf has heard of it. The shard has written into the end what the tree declared then, and
    /// the leaf that opens goes by that. An end from before the tree was enabled says nothing, and its change is added.
    /// </summary>
    [Test]
    public async Task An_end_that_only_the_log_has_says_whether_the_changes_count_as_whole_values([Values] bool isEnabledAtTheEnd, [Values("opens from the log", "online snapshot")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { CanBeEnabled = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await StageWithWholeAsync(it, batch, 2, whole: 2);
        await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("w", 100)));
        it.Decide(batch);
        it.Leaf.Wal[0].GrowTo(Math.Max(1, it.Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { TakesWholeValues = isEnabledAtTheEnd });
        Enable(it);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(isEnabledAtTheEnd ? 100 : 102));
    }

    /// <summary>The other cluster has the tree enabled when the batch ends there, and may have got the key on a leaf without the prepare.</summary>
    [Test]
    public async Task Another_clusters_change_counts_as_the_value_it_brings_once_the_tree_is_enabled([Values] bool hasPrepare)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { CanBeEnabled = true };
        await it.OpenAsync();
        Enable(it);
        var batch = Guid.NewGuid();
        var preparedAt = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        using (LatticeOriginContext.With("west"))
        using (LatticeHlcOverrideContext.With(preparedAt))
        {
            if (hasPrepare)
                await StageWithWholeAsync(it, batch, 2, whole: 2);
        }

        await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("w", 100)));
        it.LogCommit(batch);
        using (LatticeOriginContext.With("west"))
        using (LatticeTerminalChangeContext.With(new() { [it.Key] = (GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter) }))
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = preparedAt }))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = GCounterState(("r2", 2)) });

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(100));
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(100));
    }

    private static void Enable(DeletedBatchLeaf it) => (it.Leaf.ClusterId, it.Leaf.MergeMode) = ("east", LatticeMergeMode.LwwRegister);

    /// <summary>As a caller stages it: the change, and the whole value that he has made of it.</summary>
    private static async Task StageWithWholeAsync(DeletedBatchLeaf it, Guid batch, int added, int whole)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{added}", added));
        using var kind = LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter);
        await PrepareAsync(it.Leaf.Grain, batch, GCounterState(($"r{added}", whole)), it.Key);
    }

    private sealed class ChangingMergeModeResolver(Func<LatticeMergeMode?> now) : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => now();
    }
}
