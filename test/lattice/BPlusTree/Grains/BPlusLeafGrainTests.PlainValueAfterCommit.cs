using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch adds to a counter and is decided. Before its end reaches the leaf, another batch prepares a plain value for the
/// key: its caller may have seen the first one confirmed, so the value replaces that (issue #7094).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int HeldBefore = 1;

    private static async Task<(DeletedBatchLeaf It, Guid Adds)> CounterWithADecidedChangeAsync(int readLast = 0, bool replicates = false, bool isDecided = true, bool goesByEnds = false)
    {
        var it = replicates
            ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ReplicatedIn = "here" }
            : goesByEnds ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ClusterId = string.Empty }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, HeldBefore);
        var adds = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, adds, StagedAmount, it.Key);
        if (isDecided)
            it.Decide(adds);
        return (it, adds);
    }

    private static async Task StageManyWholeCountersAsync(DeletedBatchLeaf it, Guid batch, params string[] keys)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        LatticeTransactionContext.Set(batch);
        try
        {
            using (LatticePreparedContext.BeginScope())
                await it.Leaf.Grain.SetManyAsync([.. keys.Select(static key => new KeyValuePair<string, byte[]>(key, GCounterState(($"r{PlainAfterwards}", PlainAfterwards))))]);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private static WalRecord[] RowsLoggedFor(DeletedBatchLeaf it, Guid batch) =>
        [.. it.Leaf.Writer!.Appended.Where(record => record.TransactionId == batch && record.IsBackstop)];

    [Test]
    public async Task A_batchs_plain_value_replaces_a_change_whose_batch_was_decided_before_it_was_prepared(
        [Values] bool isRolledBack, [Values] bool endsBeforeTheFirst, [Values("", "end comes twice", "registry has forgotten it")] string then,
        [Values] bool inOneCall, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "online snapshot")] string how)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync(readLast);
        var replaces = Guid.NewGuid();
        if (inOneCall)
            await StageManyWholeCountersAsync(it, replaces, it.Key, DeferredWorkKey(1, 30));
        else
            await StageWholeCounterAsync(it, replaces, PlainAfterwards);

        if (!endsBeforeTheFirst)
            await it.CommitAsync(adds);
        if (isRolledBack)
            await it.AbortAsync(replaces);
        else
            await it.CommitAsync(replaces);
        if (endsBeforeTheFirst)
            await it.CommitAsync(adds);
        if (then == "end comes twice")
            await it.CommitAsync(adds);
        else if (then != "")
            it.Leaf.Registry.GetStatusForSettlementAsync(adds).Returns(TxStatus.Indeterminate);

        var expected = isRolledBack ? HeldBefore + StagedAmount : PlainAfterwards;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "at once");
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>It was not decided yet when the value was prepared, and it ends last. It was prepared before the value, so that has removed it. v10.6.0 reads the same.</summary>
    [Test]
    public async Task A_change_that_was_still_open_does_not_count_on_top_of_another_batchs_later_plain_value(
        [Values("open", "opens from the log", "online snapshot")] string how)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync(isDecided: false);
        var replaces = Guid.NewGuid();
        await StageWholeCounterAsync(it, replaces, PlainAfterwards);
        await it.CommitAsync(replaces);
        await it.CommitAsync(adds);

        Assert.That(RowsLoggedFor(it, adds), Is.Empty);
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(PlainAfterwards));
    }

    /// <summary>Another call has applied the first batch before its end came, so it is not open any more when the value is prepared.</summary>
    [Test]
    public async Task A_batchs_plain_value_replaces_a_change_that_another_call_has_applied_ahead_of_its_end(
        [Values("a refused conditional write", "only if absent", "a change")] string call, [Values("open", "opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync();
        if (call == "a change")
            await it.WriteAsync(it.Key, 16);
        else if (call == "only if absent")
            Assert.That((await it.Leaf.Grain.GetOrSetAsync(it.Key, [1])).ExistingValue, Is.Not.Null);
        else
            Assert.That((await it.Leaf.Grain.SetIfVersionAsync(it.Key, [1], default)).Success, Is.False);
        var replaces = Guid.NewGuid();
        await StageWholeCounterAsync(it, replaces, PlainAfterwards);
        await it.CommitAsync(replaces);
        await it.CommitAsync(adds);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(PlainAfterwards), "at once");
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(PlainAfterwards));
    }

    /// <summary>Where a value goes by the ends. Elsewhere it removes the changes by their prepares: nobody is asked, and nothing is logged.</summary>
    [Test]
    public async Task A_prepare_of_several_plain_values_asks_once_and_logs_only_the_rows_with_a_change([Values] bool goesByEnds)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync(goesByEnds: goesByEnds);
        string[] others = [DeferredWorkKey(1, 30), DeferredWorkKey(1, 31)];
        await StageOnAsync(it.Leaf.Grain, adds, StagedAmount, others[0]);
        it.Leaf.Registry.ClearReceivedCalls();

        await StageManyWholeCountersAsync(it, Guid.NewGuid(), it.Key, others[0], others[1]);

        var rows = RowsLoggedFor(it, adds);
        Assert.Multiple(() =>
        {
            Assert.That(it.Leaf.Registry.ReceivedCalls().Count(call => Equals(call.GetArguments()[0], adds)), Is.EqualTo(goesByEnds ? 1 : 0));
            Assert.That(rows.Select(static row => row.Key), Is.EquivalentTo(goesByEnds ? new[] { it.Key, others[0] } : []));
            Assert.That(rows.Select(static row => row.IsRowLeftByCommit), Is.All.True, "it is not sent to other clusters");
        });
    }

    /// <summary>The other clusters could not do the same, and would hold another value.</summary>
    [Test]
    public async Task A_batchs_plain_value_changes_nothing_that_came_before_it_where_the_cluster_replicates()
    {
        var (it, adds) = await CounterWithADecidedChangeAsync(replicates: true);
        it.Leaf.Registry.ClearReceivedCalls();

        await StageWholeCounterAsync(it, Guid.NewGuid(), PlainAfterwards);

        Assert.That(it.Leaf.Registry.ReceivedCalls(), Is.Empty);
        Assert.That(RowsLoggedFor(it, adds), Is.Empty);
    }

    /// <summary>The row cannot be logged. Nothing is prepared then, and the first batch's change stays. Sent again, it is.</summary>
    [Test]
    public async Task A_batchs_plain_value_is_not_prepared_unless_the_row_it_replaces_is_logged(
        [Values] bool isSentAgain, [Values("open", "opens from the log", "online snapshot")] string how)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync();
        var replaces = Guid.NewGuid();
        it.Leaf.Writer!.HoldAppends = new();
        it.Leaf.Writer.HoldAppends.SetException(new TimeoutException("not appended"));
        Assert.That(() => StageWholeCounterAsync(it, replaces, PlainAfterwards), Throws.InstanceOf<TimeoutException>());
        it.Leaf.Writer.HoldAppends = null;
        Assert.That(it.Leaf.Writer.Appended.Any(record => record.TransactionId == replaces), Is.False);

        if (isSentAgain)
            await StageWholeCounterAsync(it, replaces, PlainAfterwards);
        await it.CommitAsync(replaces);
        await it.CommitAsync(adds);

        var expected = isSentAgain ? PlainAfterwards : HeldBefore + StagedAmount;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "at once");
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>An increment stands in the log and is not in the row yet when that is logged. The row must not take its place. It is logged only where a value goes by the ends.</summary>
    [Test]
    public async Task An_increment_that_is_being_logged_is_not_lost_when_the_row_is_logged_behind_it(
        [Values] bool hasLanded, [Values] bool isRolledBack, [Values("opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how, [Values] bool goesByEnds)
    {
        const int beside = 16;
        var (it, adds) = await CounterWithADecidedChangeAsync(goesByEnds: goesByEnds);
        var held = new TaskCompletionSource();
        (it.Leaf.Writer!.HoldReplies, it.Leaf.Writer.HoldAppends) = (hasLanded ? held : null, hasLanded ? null : held);
        var increment = it.WriteAsync(it.Key, beside);
        (it.Leaf.Writer.HoldReplies, it.Leaf.Writer.HoldAppends) = (null, null);
        var replaces = Guid.NewGuid();
        await StageWholeCounterAsync(it, replaces, PlainAfterwards);
        Assert.That(RowsLoggedFor(it, adds), Has.Length.EqualTo(goesByEnds ? 1 : 0), "precondition");
        held.SetResult();
        await increment;
        if (isRolledBack)
            await it.AbortAsync(replaces);
        else
            await it.CommitAsync(replaces);
        await it.CommitAsync(adds);

        var open = await it.ReadAsync(it.Key);
        if (isRolledBack)
            Assert.That(open, Is.EqualTo(HeldBefore + StagedAmount + beside), "at once");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open));
    }

    private static async Task ApplyAheadOfItsEndAsync(DeletedBatchLeaf it) =>
        Assert.That((await it.Leaf.Grain.SetIfVersionAsync(it.Key, [1], default)).Success, Is.False, "precondition: refused, but the leaf has applied what is decided");

    /// <summary>What the leaf knows of the change it has applied early is gone when it opens, before the other batch comes.</summary>
    [Test]
    public async Task A_batchs_plain_value_replaces_a_change_that_was_applied_ahead_of_its_end_before_the_leaf_opened(
        [Values] bool isApplied, [Values] bool snapshotBetween, [Values] bool stopsOnceMore, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync(readLast);
        if (isApplied)
            await ApplyAheadOfItsEndAsync(it);
        if (snapshotBetween)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        var replaces = Guid.NewGuid();
        await StageWholeCounterAsync(it, replaces, PlainAfterwards);
        await it.CommitAsync(replaces);
        if (stopsOnceMore)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await it.CommitAsync(adds);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(PlainAfterwards), "at once");
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(PlainAfterwards));
    }

    /// <summary>Once the end has come it stands in the log, before what is prepared later. Nothing has to be said then.</summary>
    [Test]
    public async Task A_leaf_forgets_a_change_it_has_applied_ahead_of_its_end_when_that_comes([Values(1, 2)] int ends)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync();
        await ApplyAheadOfItsEndAsync(it);
        for (var i = 0; i < ends; i++)
            await it.CommitAsync(adds);

        await StageWholeCounterAsync(it, Guid.NewGuid(), PlainAfterwards);

        Assert.That(RowsLoggedFor(it, adds), Is.Empty);
    }

    /// <summary>In a tree where a batch's value goes by the ends. Where it goes by the prepares no row has to be logged for that.</summary>
    [Test]
    public async Task A_leaf_keeps_no_more_changes_ahead_of_their_ends_than_it_may()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = string.Empty };
        await it.OpenAsync();
        for (var i = 0; i <= BPlusLeafGrain.MaxBatchesAheadOfTheirEnd; i++)
        {
            var adds = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, adds, StagedAmount, it.Key);
            it.Decide(adds);
            await ApplyAheadOfItsEndAsync(it);
        }

        it.Leaf.Writer!.Appended.Clear();
        await StageWholeCounterAsync(it, Guid.NewGuid(), PlainAfterwards);

        Assert.That(it.Leaf.Writer.Appended.Count(static record => record.IsBackstop), Is.EqualTo(1));
    }

    /// <summary>The leaf divides once it has applied the change early, and the other batch prepares its value on the new half.</summary>
    [Test]
    public Task A_batchs_plain_value_replaces_a_change_that_was_applied_ahead_of_its_end_before_the_key_moved(
        [Values] bool endsBeforeTheFirst, [Values] bool opens) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6);
        await shard.OpenRootAsync();
        foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10" })
            await shard.Root.SetAsync(key, [1]);
        var delta = GCounterDeltaBytes("b1", StagedAmount);
        var (adds, replaces) = (new StoryBatch(1), new StoryBatch(2));
        (adds.Changes[KeyThatMoves], adds.Values[KeyThatMoves]) = ((delta, LatticeMergeMode.GCounter), GCounterState(("b1", StagedAmount)));
        replaces.Values[KeyThatMoves] = GCounterState(("b2", PlainAfterwards));
        Assert.That(await shard.PrepareAsync(adds), Is.True);
        await shard.DecideAsync(adds, committed: true);
        Assert.That(await shard.Root.SetIfVersionAsync(KeyThatMoves, [1], default), Is.False, "precondition: refused, but applied");
        var before = shard.Leaves.Count;
        for (var i = 0; i < 8 && shard.Leaves.Count == before; i++)
            await shard.Root.SetAsync($"b{i:D3}", [1]);
        Assert.That(shard.Leaves, Has.Count.GreaterThan(before), "precondition: the leaf has divided");

        Assert.That(await shard.PrepareAsync(replaces), Is.True);
        await shard.DecideAsync(replaces, committed: true);
        foreach (var batch in endsBeforeTheFirst ? new[] { replaces, adds } : [adds, replaces])
            await shard.EndAsync(batch, logs: true);
        if (opens)
        {
            foreach (var leaf in shard.Leaves.Values.Where(static leaf => !leaf.IsGone))
                leaf.Crash();
        }

        Assert.That(Held(await shard.Root.GetAsync(KeyThatMoves), "known counter"), Is.EqualTo($"{PlainAfterwards}"));
    });

    /// <summary>The leaf stops between the row's record and the prepare.</summary>
    [Test]
    public async Task A_leaf_that_stops_once_the_row_is_logged_has_the_change_once([Values] bool snapshotBetween, [Values(0, 1)] int readLast)
    {
        var (it, adds) = await CounterWithADecidedChangeAsync(readLast);
        await StageWholeCounterAsync(it, Guid.NewGuid(), PlainAfterwards);
        if (snapshotBetween)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(HeldBefore + StagedAmount), "the second batch is open");
        await it.CommitAsync(adds);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(HeldBefore + StagedAmount));
    }
}
