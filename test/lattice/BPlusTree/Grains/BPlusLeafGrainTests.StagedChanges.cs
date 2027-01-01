using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A counter that atomic batches and plain increases change, in a tree that declares no kind of value (issue #7094).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>What <see cref="GCounterAccessor.StageIncrementAsync"/> hands to a batch: the change, and the value as it is with it then.</summary>
    private static async Task<(byte[] Value, byte[] Delta)> StageAsync(DeletedBatchLeaf it, int amount)
    {
        var shape = CrdtShape.ForGCounter();
        var delta = GCounterDeltaBytes($"r{amount}", amount);
        var state = await it.Leaf.Grain.GetAsync(it.Key) is { } held ? shape.DeserializeState(held) : shape.CreateEmpty();
        shape.MergeDelta(state, shape.DeserializeDelta(delta));
        return (shape.SerializeState(state), delta);
    }

    private static async Task PrepareAsync(DeletedBatchLeaf it, Guid batch, (byte[] Value, byte[] Delta) staged, bool saysItsKind = true)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var delta = LatticeDeltaContext.With(staged.Delta);
        using var kind = LatticeStagedKindContext.With(it.Key, saysItsKind ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister);
        await PrepareAsync(it.Leaf.Grain, batch, staged.Value, it.Key);
    }

    [Test]
    public async Task A_counter_that_batches_and_increases_change_counts_everything_once(
        [Values("batch, increased", "increased, batch", "increased, batch, increased", "batch, batch", "both staged, both committed",
            "increased, both staged, both committed", "staged, increased, committed", "increased, staged, increased, committed")] string story,
        [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = undeclared };
        await it.OpenAsync();
        var (one, two) = (Guid.NewGuid(), Guid.NewGuid());
        var expected = 0;
        async Task IncreaseAsync(int amount) { await it.WriteAsync(it.Key, amount); expected += amount; }
        async Task CommitAsync(Guid batch, int amount) { await it.CommitAsync(batch); expected += amount; }
        async Task BatchAsync(Guid batch, int amount) { await PrepareAsync(it, batch, await StageAsync(it, amount)); await CommitAsync(batch, amount); }

        if (story.StartsWith("increased, "))
            await IncreaseAsync(1);
        switch (story.StartsWith("increased, ") ? story["increased, ".Length..] : story)
        {
            case "batch":
                await BatchAsync(one, 2);
                break;
            case "batch, increased":
                await BatchAsync(one, 2);
                await IncreaseAsync(4);
                break;
            case "batch, batch":
                await BatchAsync(one, 2);
                await BatchAsync(two, 4);
                break;
            case "both staged, both committed":
                var (first, second) = (await StageAsync(it, 2), await StageAsync(it, 4));
                await PrepareAsync(it, one, first);
                await PrepareAsync(it, two, second);
                await CommitAsync(one, 2);
                await CommitAsync(two, 4);
                break;
            default:
                var staged = await StageAsync(it, 2);
                await IncreaseAsync(4);
                await PrepareAsync(it, one, staged);
                await CommitAsync(one, 2);
                break;
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
    }

    [Test]
    public async Task A_plain_value_written_while_the_batch_was_open_stays([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await PrepareAsync(it, batch, await StageAsync(it, 2));
        await it.Leaf.Grain.SetAsync(it.Key, "plain"u8.ToArray());
        await it.CommitAsync(batch);
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo("plain"u8.ToArray()), "the open leaf");

        await it.PadAsync();
        Assert.That(await ReadBytesAfterAsync(it, how, it.Key), Is.EqualTo("plain"u8.ToArray()), how);
    }

    /// <summary>The log has the counter's changes, and the leaf reads them again (issue #7146).</summary>
    [Test]
    public async Task A_plain_value_that_replaced_a_counter_stays([Values] bool deletedBetween, [Values] bool twice, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        if (deletedBetween)
            await it.DeleteAsync();
        await it.Leaf.Grain.SetAsync(it.Key, "plain"u8.ToArray());
        if (twice)
            await it.Leaf.Grain.SetAsync(it.Key, "newer"u8.ToArray());

        await it.PadAsync();
        Assert.That(await ReadBytesAfterAsync(it, how, it.Key), Is.EqualTo(twice ? "newer"u8.ToArray() : "plain"u8.ToArray()));
        if (how != "reads on")
            return;
        Assert.That(await ReadBytesAfterAsync(it, how, it.Key), Is.EqualTo(twice ? "newer"u8.ToArray() : "plain"u8.ToArray()), "once more");
    }

    /// <summary>A coordinator of v10.6.0 has stored the batch: it sends the change beside the value, and does not say the kind.</summary>
    private static async Task PrepareAsStoredByAnOldSiloAsync(DeletedBatchLeaf it, Guid batch, byte[] value, byte[]? change, bool withAnotherKey)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        var changes = change is null ? null : new Dictionary<string, byte[]> { [it.Key] = change };
        using var entries = LatticeAtomicBatchContext.With((withAnotherKey ? 2 : 1, 0), new Dictionary<string, int> { [it.Key] = 0, [it.Neighbour] = 1 }, changes, null);
        LatticeTransactionContext.Set(batch);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            if (withAnotherKey)
                await it.Leaf.Grain.SetManyAsync([new(it.Key, value), new(it.Neighbour, [1])]);
            else
                await it.Leaf.Grain.SetAsync(it.Key, value);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private static (byte[] Value, byte[] Change) Staged(CrdtShape shape, byte[]? held, byte[] change)
    {
        var state = held is null ? shape.CreateEmpty() : shape.DeserializeState(held);
        shape.MergeDelta(state, shape.DeserializeDelta(change));
        return (shape.SerializeState(state), change);
    }

    /// <summary>
    /// The caller was told that the batch failed, and went on. It is carried out all the same once a silo of this build takes
    /// its coordinator over (issue #7131).
    /// </summary>
    [Test]
    public async Task A_batch_that_an_old_silo_stored_takes_nothing_away_when_it_is_carried_out_late(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode kind, [Values] bool withAnotherKey, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(kind, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (value, change) = Staged(kind == LatticeMergeMode.GCounter ? CrdtShape.ForGCounter() : CrdtShape.ForOrSet(), await it.Leaf.Grain.GetAsync(it.Key), it.Change(2));
        await it.WriteAsync(it.Key, 4);
        var batch = Guid.NewGuid();
        await PrepareAsStoredByAnOldSiloAsync(it, batch, value, change, withAnotherKey);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(14), "the open leaf");

        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(14), how);
    }

    /// <summary>What is no change of the row's own kind stays the plain value that it was for v10.6.0.</summary>
    [Test]
    public async Task A_batch_of_an_old_silo_is_a_plain_value_if_the_row_does_not_say_otherwise(
        [Values("no change", "a change of another kind", "a change that is not in the value", "a row without a kind", "a deleted row")] string story,
        [Values] bool withAnotherKey, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (value, change) = Staged(CrdtShape.ForGCounter(), await it.Leaf.Grain.GetAsync(it.Key), it.Change(2));
        switch (story)
        {
            case "a row without a kind":
                await it.Leaf.Grain.SetAsync(it.Key, value);
                break;
            case "a deleted row":
                await it.DeleteAsync();
                break;
            default:
                await it.WriteAsync(it.Key, 4);
                break;
        }

        var batch = Guid.NewGuid();
        await PrepareAsStoredByAnOldSiloAsync(it, batch, value, story switch
        {
            "no change" => null,
            "a change of another kind" => SingleAddOrSetDelta("2"),
            "a change that is not in the value" => it.Change(16),
            _ => change,
        }, withAnotherKey);
        await it.CommitAsync(batch);
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo(value), "the open leaf");

        await it.PadAsync();
        Assert.That(await ReadBytesAfterAsync(it, how, it.Key), Is.EqualTo(value), how);
    }

    [Test]
    public async Task A_plain_value_written_after_an_old_silos_batch_was_staged_stays([Values] bool beforeThePrepare, [Values] bool saysItsKind, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (value, change) = Staged(CrdtShape.ForGCounter(), await it.Leaf.Grain.GetAsync(it.Key), it.Change(2));
        var batch = Guid.NewGuid();
        if (beforeThePrepare)
            await it.Leaf.Grain.SetAsync(it.Key, "plain"u8.ToArray());
        using (LatticeStagedKindContext.With(it.Key, saysItsKind ? LatticeMergeMode.GCounter : LatticeMergeMode.LwwRegister))
            await PrepareAsStoredByAnOldSiloAsync(it, batch, value, change, withAnotherKey: false);
        if (!beforeThePrepare)
            await it.Leaf.Grain.SetAsync(it.Key, "plain"u8.ToArray());
        await it.CommitAsync(batch);
        // The newer of two plain values stays, as for a batch that says its kind: its prepare is newer in the first case.
        var expected = beforeThePrepare ? value : "plain"u8.ToArray();
        Assert.That(await it.Leaf.Grain.GetAsync(it.Key), Is.EqualTo(expected), "the open leaf");

        await it.PadAsync();
        Assert.That(await ReadBytesAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
    }

    [Test]
    public async Task A_change_of_a_coordinator_that_does_not_say_its_kind_is_stored_as_the_value_it_brings([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, range: false, 1, 1) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await PrepareAsync(it, batch, await StageAsync(it, 2), saysItsKind: false);
        await it.CommitAsync(batch);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "the open leaf");

        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(10), how);
    }
}
