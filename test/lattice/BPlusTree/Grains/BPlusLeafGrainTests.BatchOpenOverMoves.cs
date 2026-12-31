using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A slot that moves while a batch is open that writes a plain value (issue #7131). A move does not pass the prepare on once a newer row lies over it, so the new owner
/// knows the batch by its name, and by the prepare that the former owner has logged.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A snapshot names the batch as open, and the row here is newer than what the batch wrote. When it ends, nothing changes here and nothing is logged. A leaf that opens
    /// from the snapshot must not wait for the batch for good.
    /// <para>
    /// "an increase" shows no more than that the key can be read, and that nothing changes it. Known, and so in v10.6.0: 36 would be right, the batch's 4 under the increase,
    /// since the copied sum does not say what of it is older than the value. Whoever repairs that has to keep the prepare over such a row, which is dropped here as settled.
    /// </para>
    /// </summary>
    [Test]
    public Task A_key_can_be_read_after_a_batch_has_ended_whose_value_was_replaced_before_it_came(
        [Values("a value", "a delete", "an increase")] string newer, [Values("commits", "commits, told twice", "aborts")] string end, [Values] bool says) => OneTurnAtATimeAsync(async () =>
    {
        var (it, batch, at) = await LeafThatWasGivenASlotAsync();
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await CopyHereAsync(it, newer, Later(at, 5), says);
        await StoreSnapshotAsync(it);
        await OpenOnceMoreAsync(it);

        if (end == "aborts")
        {
            it.Leaf.Registry.GetStatusAsync(batch).Returns(TxStatus.Aborted);
            await it.AbortAsync(batch);
        }
        else
        {
            it.LogCommit(batch);
            // The end can come in parts, and the first need not have the key.
            if (end == "commits, told twice")
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]>());
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = HeldAs(it, 4) });
        }

        await ShowsInEveryWayAsync(it, newer switch { "a value" => 16, "a delete" => null, _ => 32 });
    });

    /// <summary>
    /// The batch had ended before the slot came here, so the copy is its value, in a tree that declares a counter. Only a silo of v10.6.0 takes such a batch there. The copy says
    /// that it replaced all that is older, which must not take the value itself away: the key was gone after an opening, or lost what was in it to what was added since.
    /// If a plain value from before the tree was declared lay under it, the copy does not say so, and the old value was added to the new one.
    /// </summary>
    [Test]
    public Task A_batchs_plain_value_that_was_copied_into_a_declared_counter_is_there_after_an_opening(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.LwwRegister)] LatticeMergeMode declares, [Values("nothing", "an increase", "a plain value")] string before,
        [Values] bool thenChanges, [Values] bool copiedTwice, [Values] bool saysThatItIsPlain) => OneTurnAtATimeAsync(async () =>
    {
        var isPlain = declares == LatticeMergeMode.LwwRegister;
        if (isPlain && before == "an increase")
            Assert.Ignore("such a tree has none");
        var it = new DeletedBatchLeaf(declares, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        // The value replaces it, although a joined copy has it at the very stamp of the value.
        var older = BuildCommittedSet(it.Key, HeldAs(it, 8)) with { Timestamp = Later(at, -5), ShardIndex = 1 };
        if (before != "nothing")
            Log(it.Leaf, 1, before == "a plain value" ? older : older with { Value = null, Delta = GCounterDeltaBytes("r8", 8), Mode = LatticeMergeMode.GCounter });
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        it.Decide(batch);
        // The shard in between has had it too.
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 4)) with
        {
            Timestamp = at, ShardIndex = 2, IsMerge = true, IsMigrated = true, JoinedAs = isPlain ? null : LatticeMergeMode.GCounter, KnowsDeletes = !isPlain, BuildsOnDelete = isPlain || !saysThatItIsPlain ? null : at,
        });
        for (var i = copiedTwice ? 2 : 1; i > 0; i--)
        {
            var entry = new LwwEntry(it.Key, LwwValue<byte[]>.Create(HeldAs(it, 4), at), declares) { DeletedUpTo = saysThatItIsPlain ? at : default(HybridLogicalClock), OpenChanges = [] };
            await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        }

        if (thenChanges)
            await it.WriteAsync(it.Key, 32);

        await ShowsInEveryWayAsync(it, !thenChanges ? 4 : isPlain ? 32 : 36);
    });

    /// <summary>The shard 1 has logged the prepare of a batch that writes 4 and is open, and the slot is here now.</summary>
    private static async Task<(DeletedBatchLeaf It, Guid Batch, HybridLogicalClock PreparedAt)> LeafThatWasGivenASlotAsync()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        return (it, batch, at);
    }

    /// <param name="it">The leaf.</param>
    /// <param name="what">What the row is.</param>
    /// <param name="at">Its stamp.</param>
    /// <param name="says">Whether the row says what was deleted under it, as this build sends it, or nothing, as v10.6.0.</param>
    private static Task CopyHereAsync(DeletedBatchLeaf it, string what, HybridLogicalClock at, bool says)
    {
        var row = what == "a delete" ? LwwValue<byte[]>.Tombstone(at) : LwwValue<byte[]>.Create(HeldAs(it, what == "a value" ? 16 : 32), at);
        if (!says)
            return it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        var entry = new LwwEntry(it.Key, row, what == "an increase" ? LatticeMergeMode.GCounter : null) { DeletedUpTo = what == "an increase" ? default(HybridLogicalClock) : at, OpenChanges = [] };
        return CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
    }

    private static async Task OpenOnceMoreAsync(DeletedBatchLeaf it)
    {
        it.Leaf.Crash();
        it.Leaf.Map = ShardMap.CreateDefault(1, 1);
        await it.Leaf.ActivateAsync();
    }

    private static async Task ShowsInEveryWayAsync(DeletedBatchLeaf it, int? expected)
    {
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the leaf that was open");
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 3; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }
    }
}
