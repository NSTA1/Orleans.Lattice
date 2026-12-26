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
