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

    /// <summary>
    /// The batch's value that was put in place for its copy is still a copy: one more page of the move is taken over it, and so is a newer record that the former owner logs
    /// late, as over any copied row. Of a counter such a late record says nothing, but a delete does.
    /// </summary>
    [Test]
    public Task A_batchs_value_that_was_copied_stays_a_copy([Values] bool isDeclared, [Values] bool saysThatItIsPlain, [Values] bool isPreparedInLog, [Values] bool opensFromASnapshot,
        [Values("a late value", "a late delete", "a page with a value", "a page with a delete")] string then) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        if (isPreparedInLog)
        {
            Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
            it.Decide(batch);
        }

        await PageAsync(LwwValue<byte[]>.Create(HeldAs(it, 4), at));
        if (opensFromASnapshot)
        {
            await OpenOnceMoreAsync(it);
            await StoreSnapshotAsync(it);
        }

        await OpenOnceMoreAsync(it);
        var newer = Later(at, 5);
        if (then == "a page with a value")
            await PageAsync(LwwValue<byte[]>.Create(HeldAs(it, 16), newer));
        else if (then == "a page with a delete")
            await PageAsync(LwwValue<byte[]>.Tombstone(newer));
        else if (then == "a late value")
            Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 16)) with
            {
                Timestamp = newer, ShardIndex = 1, IsMerge = true, IsMigrated = true, KnowsDeletes = true, JoinedAs = isDeclared ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister,
            });
        else
            Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = newer, ShardIndex = 1, IsMerge = true, IsMigrated = true });

        int? expected = then.EndsWith("delete", StringComparison.Ordinal) ? null
            : !isDeclared ? 16
            : then == "a late value" ? 4
            // A page of a counter that does not say what it replaced is added.
            : saysThatItIsPlain ? 16 : 20;
        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }

        Task PageAsync(LwwValue<byte[]> row) => CopyBatch.SendAsync(new LwwEntry(it.Key, row, isDeclared ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister)
        {
            DeletedUpTo = saysThatItIsPlain || row.IsTombstone ? row.Timestamp : default(HybridLogicalClock), OpenChanges = [],
        }, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
    });

    /// <summary>
    /// The same where this shard has the slot again: such a copy of a counter is logged here without the mark, and it is one only because the row that it meets is. That
    /// row was joined with what is older in the shard in between, so it is taken away for the batch's value, and must leave its mark. A newer delete of the former owner,
    /// logged late, counts over a copy, and would be passed over as if this shard had written the value itself.
    /// </summary>
    [Test]
    public Task A_batchs_value_stays_a_copy_if_the_slot_comes_back_without_the_mark([Values] bool isMarked, [Values] bool opensInBetween) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        // This too is a copy, from the first owner. The shard 1 has it from there.
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 8)) with { Timestamp = Later(at, -5), ShardIndex = 1, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true });
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        it.Decide(batch);
        var copy = BuildCommittedSet(it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 2, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true };
        Log(it.Leaf, 1, copy);
        Log(it.Leaf, 1, copy with { ShardIndex = 0, IsMigrated = isMarked });
        if (opensInBetween)
            await OpenOnceMoreAsync(it);
        Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = Later(at, 5), ShardIndex = 1, IsMerge = true, IsMigrated = true });
        await it.PadAsync();

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null), Is.Null, "a backup");
        await OpenOnceMoreAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.Null, "after an opening");
    });

    /// <summary>
    /// The batch had ended before the slot came here, and its change or value is in the copy, which was sent twice as moves do. This shard then adds to it itself. A late delete of
    /// the former owner says nothing over that, and must not take the row away along with what the batch had prepared there. A confirmed key was gone after an opening.
    /// </summary>
    [Test]
    public Task A_late_delete_does_not_take_this_shards_row_away_with_a_batch_that_is_in_its_copy([Values] bool isChange, [Values] bool isRange, [Values] bool isDeclared) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        var prepare = BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true };
        Log(it.Leaf, 1, isChange ? prepare with { Delta = GCounterDeltaBytes("r4", 4), Mode = LatticeMergeMode.GCounter } : prepare);
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        it.Decide(batch);
        var shape = CrdtShape.ForGCounter();
        var sum = shape.DeserializeState(HeldAs(it, 4));
        shape.MergeStates(sum, shape.DeserializeState(HeldAs(it, 32)));
        for (var i = 0; i < 2; i++)
        {
            var entry = new LwwEntry(it.Key, LwwValue<byte[]>.Create(shape.SerializeState(sum), Later(at, 1)), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] };
            await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        }

        await it.WriteAsync(it.Key, 64);
        var late = Later(at, 600);
        if (isRange)
            Log(it.Leaf, 1, BuildDeleteRange(it.Key, it.Key + "\0", hlcPhysical: 1, treeId: MaterialiserTreeId) with { Timestamp = late, ShardIndex = 1, DeleteScope = DeleteScope.NoneOpen });
        else
            Log(it.Leaf, 1, BuildDelete(it.Key, treeId: MaterialiserTreeId) with { Timestamp = late, ShardIndex = 1, IsMerge = true, IsMigrated = true, DeleteScope = DeleteScope.NoneOpen });

        await ShowsInEveryWayAsync(it, 100);
    });

    /// <summary>
    /// The same in a tree that declares a counter, where only a silo of v10.6.0 takes such a value. It counts once the batch ends: joined with the sum, and not lost to its newer stamp.
    /// Also if the end has not come here yet and is known from the former owner's log alone, which a leaf reads when it opens, and if the copy came from v10.6.0 and does not say its kind.
    /// </summary>
    [Test]
    public Task A_batchs_value_under_a_newer_sum_counts_at_its_end_in_a_tree_that_declares_a_counter(
        [Values] bool opensFromASnapshot, [Values] bool says, [Values] bool isEndTold) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await CopyHereAsync(it, "an increase", Later(at, 5), says);
        if (opensFromASnapshot)
            await StoreSnapshotAsync(it);
        await OpenOnceMoreAsync(it);

        if (isEndTold)
        {
            it.LogCommit(batch);
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = HeldAs(it, 4) });
        }
        else
        {
            it.Decide(batch);
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
            await OpenOnceMoreAsync(it);
        }

        await ShowsInEveryWayAsync(it, 36);
    });

    /// <summary>The value is in the sum already, since the batch had ended in the former owner before it read the row, or the end is told twice: it adds nothing.</summary>
    [Test]
    public Task A_batchs_value_that_is_in_the_sum_already_adds_nothing(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet, LatticeMergeMode.OrMap)] LatticeMergeMode kind, [Values] bool isInCopy, [Values] bool isToldTwice, [Values] bool opensBefore) => OneTurnAtATimeAsync(async () =>
    {
        var shape = kind switch
        {
            LatticeMergeMode.GCounter => CrdtShape.ForGCounter(),
            LatticeMergeMode.OrSet => CrdtShape.ForOrSet(),
            _ => CrdtShape.ForOrMap<string, PnCounter>(),
        };
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, shape);
        var it = new DeletedBatchLeaf(kind, range: true, 0, 0) { Shapes = shapes };
        it.Leaf.MergeMode = kind;
        var batch = Guid.NewGuid();
        it.Leaf.Registry.GetStatusAsync(batch).Returns(TxStatus.Committed);
        it.Leaf.Registry.GetStatusForSettlementAsync(batch).Returns(TxStatus.Committed);
        it.Leaf.EditRow(row => row.ShardIndex = 0);
        await it.Leaf.ActivateAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, Holding(1)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        var entry = new LwwEntry(it.Key, LwwValue<byte[]>.Create(isInCopy ? Holding(1, 2) : Holding(2), Later(at, 5)), kind) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] };
        await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        if (opensBefore)
            await OpenOnceMoreAsync(it);

        it.LogCommit(batch);
        for (var i = isToldTwice ? 2 : 1; i > 0; i--)
        {
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = Holding(1) });
        }

        AssertHoldsBoth(await it.Leaf.Grain.GetAsync(it.Key), "the leaf that was open");
        AssertHoldsBoth(FoldOf(it.Leaf.Wal, it.Key, clusterId: null, declared: kind, shapes: shapes), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            AssertHoldsBoth(await it.Leaf.Grain.GetAsync(it.Key), $"after opening {i}");
        }

        byte[] Holding(params int[] parts)
        {
            var state = shape.CreateEmpty();
            foreach (var part in parts)
            {
                shape.MergeDelta(state, shape.DeserializeDelta(kind switch
                {
                    LatticeMergeMode.GCounter => GCounterDeltaBytes($"r{part}", part),
                    LatticeMergeMode.OrSet => SingleAddOrSetDelta($"{part}", $"r{part}"),
                    _ => ReplayDeltaBytes(LatticeMergeMode.OrMap, part),
                }));
            }

            return shape.SerializeState(state);
        }

        // Neither has anything that the other has not.
        void AssertHoldsBoth(byte[]? held, string where)
        {
            Assert.That(held, Is.Not.Null, where);
            var both = Holding(1, 2);
            foreach (var (one, other) in new[] { (held!, both), (both, held!) })
            {
                var state = shape.DeserializeState(one);
                var before = shape.SerializeState(state);
                shape.MergeStates(state, shape.DeserializeState(other));
                Assert.That(shape.SerializeState(state), Is.EqualTo(before), where);
            }
        }
    });

    /// <summary>
    /// A delete or a value has replaced the batch's value before it ends, also if an increase lies on top of the delete. It does not come back at the end. Known: this is so for a
    /// leaf that has read the prepare. One that gets the value with the end alone cannot tell it from the change of a counter, which v10.6.0 sends in the same form, and joins it.
    /// </summary>
    [Test]
    public Task A_batchs_value_that_was_replaced_before_its_end_does_not_come_back_in_a_tree_that_declares_a_counter(
        [Values("a delete", "a value", "an increase on a delete")] string then, [Values] bool isEndTold) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        if (then == "an increase on a delete")
        {
            var entry = new LwwEntry(it.Key, LwwValue<byte[]>.Create(HeldAs(it, 32), Later(at, 5)), LatticeMergeMode.GCounter) { DeletedUpTo = Later(at, 2), OpenChanges = [] };
            await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        }
        else
        {
            await CopyHereAsync(it, then, Later(at, 5), says: true);
        }

        await StoreSnapshotAsync(it);
        await OpenOnceMoreAsync(it);
        if (isEndTold)
        {
            it.LogCommit(batch);
            using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = HeldAs(it, 4) });
        }
        else
        {
            it.Decide(batch);
            Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
            await OpenOnceMoreAsync(it);
        }

        await ShowsInEveryWayAsync(it, then switch { "a delete" => null, "a value" => 16, _ => 32 });
    });

    /// <summary>
    /// The same if this shard has taken a batch's plain value itself since: that has replaced all that is older. The leaf opens from a snapshot that has it and reads the former
    /// owner's prepare again, and the first value of all, 8, was added to the 16.
    /// </summary>
    [Test]
    public Task A_former_owners_batch_adds_nothing_to_a_batchs_value_that_was_written_here_since([Values] bool says, [Values] bool opensFromASnapshot, [Values] bool thenChanges) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0);
        await it.OpenAsync();
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(first, it.Key, HeldAs(it, 8)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        Log(it.Leaf, 0, BuildTerminal(first, committed: true) with { ShardIndex = 1 });
        it.Decide(first);
        await CopyHereAsync(it, "an increase", Later(at, 5), says);
        Log(it.Leaf, 1, BuildPreparedSet(second, it.Key, HeldAs(it, 16)) with { Timestamp = Later(at, 10), ShardIndex = 0, PrepareStampOriginal = true });
        Log(it.Leaf, 0, BuildTerminal(second, committed: true) with { ShardIndex = 0 });
        it.Decide(second);
        await OpenOnceMoreAsync(it);
        if (opensFromASnapshot)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        if (thenChanges)
            await it.WriteAsync(it.Key, 64);

        await ShowsInEveryWayAsync(it, thenChanges ? 80 : 16);
    });

    /// <summary>
    /// The first owner has added 8, a batch has written 4 over it, and the second owner's copy says that 4 is all. Then a batch's 2 is on top in the copy that came here. The
    /// 8, known only from the first owner, was joined with the 4 when the leaf opened, and stayed.
    /// </summary>
    [Test]
    public Task A_former_owners_copy_that_says_it_is_a_plain_value_replaces_what_is_older([Values] bool isDeclared, [Values] bool isJoinedHere) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 8)) with
        {
            Timestamp = Later(at, -5), ShardIndex = 1, Value = null, Delta = GCounterDeltaBytes("r8", 8), Mode = LatticeMergeMode.GCounter,
        });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 4)) with
        {
            Timestamp = at, ShardIndex = 2, IsMerge = true, IsMigrated = true, KnowsDeletes = true, JoinedAs = isDeclared ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister, BuildsOnDelete = at,
        });
        if (isJoinedHere)
        {
            var shape = CrdtShape.ForGCounter();
            var sum = shape.DeserializeState(HeldAs(it, 4));
            shape.MergeDelta(sum, shape.DeserializeDelta(GCounterDeltaBytes("r2", 2)));
            var entry = new LwwEntry(it.Key, LwwValue<byte[]>.Create(shape.SerializeState(sum), Later(at, 2)), LatticeMergeMode.GCounter) { DeletedUpTo = at, OpenChanges = [] };
            await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        }

        await it.PadAsync();
        var expected = isJoinedHere ? 6 : 4;
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }
    });

    /// <summary>
    /// A copy that a silo of v10.6.0 sent says nothing about itself. What this shard adds to it is on top of it, and the batch's value under that was missing in the backup alone:
    /// it had been put in place as if this shard had written it.
    /// </summary>
    [Test]
    public Task A_batchs_value_that_was_copied_without_a_word_is_in_a_backup_under_a_change([Values] bool isDeclared, [Values] bool copiedTwice) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true });
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 1 });
        it.Decide(batch);
        for (var i = copiedTwice ? 2 : 1; i > 0; i--)
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = LwwValue<byte[]>.Create(HeldAs(it, 4), at) }, isCrossShardMigration: true);
        await it.WriteAsync(it.Key, 32);

        await ShowsInEveryWayAsync(it, 36);
    });

    /// <summary>
    /// A coordinator of v10.6.0 passes a prepare on only from the shard that took it. After a second move the batch is known here by its name, and the copy does not say that the
    /// change is not in it. The leaf reads the first owner's prepare when it opens, and took the change for done in the copy: a confirmed increase was lost, 32 for 36.
    /// </summary>
    [Test]
    public Task A_change_that_is_open_here_by_name_counts_over_a_copy_that_says_nothing([Values] bool isDeclared, [Values("an increase", "a value")] string copied, [Values] bool opensFromASnapshot) => OneTurnAtATimeAsync(async () =>
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = !isDeclared };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -60);
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with
        {
            Timestamp = at, ShardIndex = 1, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r4", 4), Mode = LatticeMergeMode.GCounter,
        });
        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
        await CopyHereAsync(it, copied, Later(at, 5), says: false);
        if (opensFromASnapshot)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        it.LogCommit(batch);
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
        using (LatticeTerminalChangeContext.With(new() { [it.Key] = (GCounterDeltaBytes("r4", 4), LatticeMergeMode.GCounter) }))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = HeldAs(it, 4) });

        await ShowsInEveryWayAsync(it, copied == "a value" ? 20 : 36);
    });

    /// <summary>
    /// An older batch changes the key and is passed on; a newer one writes a plain value and is under a newer row, so it is not. Its end takes the older change out, as on one shard.
    /// The leaf dropped the newer batch with the copy when it opened, and with it that the older change had gone: 6 for 4.
    /// </summary>
    [Test]
    public Task A_batchs_value_under_a_copy_still_ends_an_older_batchs_change(
        [Values("a value", "its very value")] string copied, [Values] bool says, [Values] bool valueEndsFirst, [Values] bool opensFromASnapshot) => OneTurnAtATimeAsync(async () =>
    {
        var (it, batch, at) = await LeafThatWasGivenASlotAsync();
        var older = Guid.NewGuid();
        var prepare = BuildPreparedSet(older, it.Key, HeldAs(it, 2)) with
        {
            Timestamp = Later(at, -5), PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter,
        };
        Log(it.Leaf, 1, prepare with { ShardIndex = 1 });
        Log(it.Leaf, 1, prepare with { IsMigrated = true });
        await OpenOnceMoreAsync(it);
        var row = LwwValue<byte[]>.Create(HeldAs(it, copied == "a value" ? 16 : 4), copied == "a value" ? Later(at, 5) : at);
        if (says)
        {
            var entry = new LwwEntry(it.Key, row, null)
            {
                DeletedUpTo = row.Timestamp, OpenChanges = [older], OpenChangesPreparedAt = [prepare.Timestamp],
                OpenReplacements = copied == "a value" ? [new(it.Key, batch, null, ReplacesAt: at, Under: row, OnRow: row.Timestamp)] : null,
            };
            await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        }
        else
        {
            await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        }

        if (opensFromASnapshot)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        // Only in the log: a leaf that is told of an end logs what it leaves, and an opening reads that.
        foreach (var ends in valueEndsFirst ? new[] { batch, older } : [older, batch])
            it.LogCommit(ends);
        await it.PadAsync();

        var expected = copied == "a value" ? 16 : 4;
        Assert.That(it.Decode(FoldOf(it.Leaf.Wal, it.Key, clusterId: null)!), Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }
    });

    /// <summary>
    /// A former owner's plain value was open while the row was copied, and the copy says so with what the batch leaves of the row. The move did not pass the prepare on, since the row is newer.
    /// The end counts here as on the former owner: what was there before the batch goes, and what came after it stays.
    /// </summary>
    [Test]
    public Task A_former_owners_value_that_a_copy_says_is_open_ends_here_as_there(
        [Values("an increase", "a value")] string over, [Values] bool isCommitted, [Values] bool opensFromASnapshot, [Values] bool isIncreasedHere) => OneTurnAtATimeAsync(async () =>
    {
        var (it, batch, at) = await LeafThatWasGivenASlotAsync();
        var shape = CrdtShape.ForGCounter();
        var sum = shape.DeserializeState(HeldAs(it, 8));
        shape.MergeStates(sum, shape.DeserializeState(HeldAs(it, 32)));
        var row = LwwValue<byte[]>.Create(over == "a value" ? HeldAs(it, 16) : shape.SerializeState(sum), Later(at, 5));
        var entry = new LwwEntry(it.Key, row, over == "a value" ? null : LatticeMergeMode.GCounter)
        {
            DeletedUpTo = over == "a value" ? row.Timestamp : default(HybridLogicalClock), OpenChanges = [],
            OpenReplacements = [over == "a value" ? new(it.Key, batch, null, ReplacesAt: at, Under: row, OnRow: row.Timestamp)
                : new(it.Key, batch, null, ReplacesAt: at, OnRow: row.Timestamp, Added: new() { Value = HeldAs(it, 32) }, HoldsOlder: true)],
        };
        await CopyBatch.SendAsync(entry, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        if (isIncreasedHere)
            await it.WriteAsync(it.Key, 64);
        if (opensFromASnapshot)
        {
            await StoreSnapshotAsync(it);
            await OpenOnceMoreAsync(it);
        }

        it.LogEnd(batch, isCommitted);
        await it.PadAsync();
        var expected = (over == "a value" ? 16 : isCommitted ? 36 : 40) + (isIncreasedHere ? 64 : 0);
        Assert.That(it.Decode(FoldOf(it.Leaf.Wal, it.Key, clusterId: null)!), Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 2; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }
    });

    /// <summary>
    /// This shard held 8, a batch wrote 4 there, the slot went away, was increased by 32 and came back. A leaf that opens reads the increase of the other shard before its own copy, and can read the
    /// batch's end later still, from another partition. It put the increase on the 8, and the copy with the same stamp was added to that: 44 for 36. The copy is the whole row.
    /// </summary>
    [Test]
    public async Task A_copy_that_came_back_is_the_whole_row([Values] bool isTheEndInAnotherPartition, [Values] bool isTheCopySentOnceMore, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the records are only in the log here");
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: true, 0, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        var start = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var shape = CrdtShape.ForGCounter();
        var sum = shape.DeserializeState(HeldAs(it, 4));
        shape.MergeDelta(sum, shape.DeserializeDelta(GCounterDeltaBytes("r32", 32)));
        var copy = BuildCommittedSet(it.Key, HeldAs(it, 4)) with { IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.LwwRegister };
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, HeldAs(it, 8)) with { Timestamp = start, ShardIndex = 0 });
        Log(it.Leaf, 1, BuildPreparedSet(batch, it.Key, HeldAs(it, 4)) with { Timestamp = Later(start, 1), ShardIndex = 0, PrepareStampOriginal = true });
        Log(it.Leaf, isTheEndInAnotherPartition ? 0 : 1, BuildTerminal(batch, committed: true) with { ShardIndex = 0, Timestamp = Later(start, 2) });
        it.Decide(batch);
        Log(it.Leaf, 1, copy with { Timestamp = Later(start, 1), ShardIndex = 1, KnowsDeletes = true });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, []) with
        {
            Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter, KnowsDeletes = true, Timestamp = Later(start, 3), ShardIndex = 1,
        });
        for (var i = isTheCopySentOnceMore ? 2 : 1; i > 0; i--)
            Log(it.Leaf, 1, copy with { Value = shape.SerializeState(sum), Timestamp = Later(start, 3), ShardIndex = 0 });
        await it.PadAsync();

        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(36), "a backup");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(36), "the leaf");
    }

    /// <summary>
    /// This shard joins an end that it was told of with the row it knows from the former owner, and that sum can get the very stamp that the former owner has given to what the same batch
    /// left. Passed over, the old amount stayed: 46 for 38. An older one is still passed over.
    /// </summary>
    [Test]
    public void What_a_batchs_end_has_left_counts_over_another_row_with_the_same_stamp()
    {
        var at = new HybridLogicalClock { WallClockTicks = 100, Counter = 1 };
        var left = BuildSet("k", [1]) with { KnowsDeletes = true, Timestamp = at };

        Assert.Multiple(() =>
        {
            Assert.That(OtherShardsCopies.IsPassedOver(left, true, isStillACopy: false, isCrdt: true, LwwValue<byte[]>.Create([2], at)), Is.False, "the same stamp");
            Assert.That(OtherShardsCopies.IsPassedOver(left, true, isStillACopy: false, isCrdt: true, LwwValue<byte[]>.Create([2], Later(at, 1))), Is.True, "a newer row");
        });
    }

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
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null, declared: it.Leaf.MergeMode) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup");
        for (var i = 1; i <= 3; i++)
        {
            await OpenOnceMoreAsync(it);
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"after opening {i}");
        }
    }
}
