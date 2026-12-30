using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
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

    /// <summary>A leaf that opens reads the end of a batch whose key a division has moved since, and hands prepare and end on. The mark's meaning goes along.</summary>
    [Test]
    public async Task A_division_that_hands_a_batch_on_with_its_end_says_too_whether_the_changes_count_as_whole_values([Values] bool isEnabledAtTheEnd, [Values] bool newLeafRestarts)
    {
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(call => pair.Born.Grain.ApplyPreparedReplayCommitAsync(call.ArgAt<Guid>(0), call.ArgAt<List<PendingMutationSnapshot>>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3)));
        var batch = Guid.NewGuid();
        await StageWithWholeAsync(pair.Donor.Grain, KeyHandedOn, batch, 2, whole: 2);
        await pair.Donor.Grain.SetAsync(KeyHandedOn, GCounterState(("w", 100)));
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(KeyHandedOn, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");

        decided.Add(batch);
        pair.Donor.Wal[0].GrowTo(Math.Max(1, pair.Donor.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { TakesWholeValues = isEnabledAtTheEnd });
        pair.Donor.Crash();
        await pair.Donor.ActivateAsync();
        await pair.Donor.Sibling.Received(1).ApplyPreparedReplayCommitAsync(batch, Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>());
        if (newLeafRestarts)
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(isEnabledAtTheEnd ? 100 : 102));
    }

    /// <summary>
    /// The change is older than a write or a delete made since, so its end leaves the row alone, whichever cluster it is from. The leaf that a division gave the key to was only told of the batch, and its
    /// snapshot is from before the end. It must not wait for the batch any more after it has opened again.
    /// </summary>
    // b a batch with a change of 2 on the 8 before, t a write of 4, d a delete, D the leaf divides, S snapshots, | all leaves stop and open again, B the batch ends.
    [Test]
    public Task A_key_can_be_read_after_a_batch_that_left_its_newer_row_alone(
        [Values("btDS|B", "bdDS|B", "bDS|tB", "bDS|dB", "bDtS|B", "bDdS|B", "bDS|Bt", "bDtB", "btDB", "bD|tB", "btD|B")] string order, [Values] bool isTheirs) =>
        ReadsAfterAsync(order, isTheirs, order.Contains('t') ? GCounterState(("t", 4)) : null);

    /// <summary>
    /// The key is deleted, and then a batch brings a change whose caller had read 8 before that: it counts as the 10 he made of it. The new leaf reads the prepare in the log
    /// itself, and the old one hands the whole value on. The end may be known from another shard's record of it only.
    /// </summary>
    [Test]
    public Task A_change_counts_as_a_whole_value_on_the_leaf_that_a_division_gave_its_key_to(
        [Values("dbDo|B", "dbD|oB", "dbDoB", "dbo|DB", "dbDS|oB", "dbDB|", "dbD|B", "dbc|", "dbDc|", "dbc|D|")] string order, [Values] bool isTheirs) =>
        ReadsAfterAsync(order, isTheirs, GCounterState(("h", 8), ("r2", 2)));

    // o the batch's other shard logs its end where this leaf reads it, c the batch is committed and its coordinator stops, so no end is logged.
    private static Task ReadsAfterAsync(string order, bool isTheirs, byte[]? expected) => OneTurnAtATimeAsync(async () =>
    {
        const string key = "q50";
        var isKept = false;
        using var none = LatticeOriginContext.With(null);
        var shard = new StoryShard(maxLeafKeys: 6, LatticeMergeMode.LwwRegister) { RowInterval = static () => TimeSpan.Zero, OnSave = () => isKept ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined };
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("a10", [1]);
        await shard.Root.SetAsync("z20", [1]);
        await shard.Root.SetAsync(key, GCounterState(("h", 8)));
        var batch = new StoryBatch(2) { Values = { [key] = GCounterState(("h", 8), ("r2", 2)) }, Changes = { [key] = (GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter) } };
        foreach (var step in order)
        {
            switch (step)
            {
                case 'b':
                    using (LatticeOriginContext.With(isTheirs ? "west" : null))
                    using (isTheirs ? LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await ClockAsync())) : null)
                        Assert.That(await shard.PrepareAsync(batch), Is.True);
                    break;
                case 't': await shard.Root.SetAsync(key, GCounterState(("t", 4))); break;
                case 'd': await shard.Root.DeleteAsync(key); break;
                case '|': await OpenAsync(); break;
                case 'D':
                    for (var filler = 0; shard.Leaves.Count == 1; filler++)
                        await shard.Root.SetAsync($"a{filler:D2}", [1]);
                    break;
                case 'S':
                    isKept = true;
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                        await leaf.Grain.CaptureSnapshotAsync();
                    isKept = false;
                    break;
                case 'c': await shard.DecideAsync(batch, committed: true); break;
                case 'o':
                    await shard.DecideAsync(batch, committed: true);
                    shard.Wal[1].GrowTo(Math.Max(1, shard.Wal[1].NewestOffset + 1), _ => BuildTerminal(batch.Id, committed: true) with { ShardIndex = 1, Key = "1", Timestamp = HybridLogicalClock.Tick(default), TakesWholeValues = true });
                    break;
                case 'B':
                    await shard.DecideAsync(batch, committed: true);
                    if (!isTheirs)
                    {
                        await shard.EndAsync(batch, logs: true);
                        break;
                    }

                    using (LatticeOriginContext.With("west"))
                    using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await ClockAsync())))
                        await shard.Root.AppendTxTerminalAsync(batch.Id, committed: true, committedValues: null, CancellationToken.None);
                    break;
            }
        }

        for (var opened = 0; opened < 3; opened++)
        {
            Assert.That(await shard.Root.GetAsync(key), Is.EqualTo(expected), $"opened {opened} times since");
            await OpenAsync();
        }

        async Task<HybridLogicalClock> ClockAsync() => await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetClockAsync();

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values.ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }
    });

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
    private static Task StageWithWholeAsync(DeletedBatchLeaf it, Guid batch, int added, int whole) => StageWithWholeAsync(it.Leaf.Grain, it.Key, batch, added, whole);

    private static async Task StageWithWholeAsync(BPlusLeafGrain leaf, string key, Guid batch, int added, int whole)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{added}", added));
        using var kind = LatticeStagedKindContext.With(key, LatticeMergeMode.GCounter);
        await PrepareAsync(leaf, batch, GCounterState(($"r{added}", whole)), key);
    }

    private sealed class ChangingMergeModeResolver(Func<LatticeMergeMode?> now) : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => now();
    }
}
