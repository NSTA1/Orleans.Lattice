using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch adds to a counter and is decided, but its end has not reached the leaf yet. A plain value that is written now
/// replaces what is confirmed (issue #7094).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int StagedAmount = 2, PlainAfterwards = 4;

    private static readonly string[] WaysToWriteAPlainValue = ["set", "set with expiry", "set many", "set many with a guard"];

    private static async Task WritePlainValueAsync(DeletedBatchLeaf it, string way)
    {
        var value = GCounterState(($"r{PlainAfterwards}", PlainAfterwards));
        switch (way)
        {
            case "set":
                await it.Leaf.Grain.SetAsync(it.Key, value);
                break;
            case "set with expiry":
                await it.Leaf.Grain.SetAsync(it.Key, value, DateTimeOffset.UtcNow.AddDays(1).UtcTicks);
                break;
            case "set many":
                await it.Leaf.Grain.SetManyAsync([new(it.Key, value), new(DeferredWorkKey(1, 30), value)]);
                break;
            case "set many with a guard":
                var isAnything = LatticePredicateNode.Bool(LatticeBooleanOperator.Not, LatticePredicateNode.TypeOf(null, LatticeValueKind.String));
                Assert.That((await it.Leaf.Grain.SetManyWherePredicateAsync([new(it.Key, value)], isAnything)).WrittenKeys, Is.EqualTo(new[] { it.Key }), "precondition");
                break;
        }
    }

    [Test]
    public async Task A_plain_value_replaces_a_change_whose_batch_was_decided_before_it_and_not_one_that_was_still_open(
        [ValueSource(nameof(WaysToWriteAPlainValue))] string way, [Values] bool decidedBefore, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot", "opens from a snapshot that claims less", "online snapshot")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var adds = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, adds, StagedAmount, it.Key);
        if (decidedBefore)
            it.Decide(adds);

        await WritePlainValueAsync(it, way);
        await it.CommitAsync(adds);

        var expected = decidedBefore ? PlainAfterwards : PlainAfterwards + StagedAmount;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "at once");
        await it.PadAsync();
        Assert.That(how == "open" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected));
    }

    /// <summary>Only a write of a key that an open batch changes asks, and it asks once for each batch.</summary>
    [Test]
    public async Task A_plain_write_asks_the_registry_once_for_all_the_batches_that_change_its_keys()
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        string[] keys = [.. Enumerable.Range(30, 4).Select(static n => DeferredWorkKey(1, n))];
        var (two, one, plain) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, two, 2, keys[0]);
        await StageOnAsync(it.Leaf.Grain, two, 2, keys[1]);
        await StageOnAsync(it.Leaf.Grain, one, 8, keys[1]);
        await StageWholeCounterAsync(it, plain, 16);
        it.Leaf.Registry.ClearReceivedCalls();

        await it.Leaf.Grain.SetAsync(keys[2], [1]);
        await it.Leaf.Grain.SetAsync(it.Key, [1]);
        await it.Leaf.Grain.SetManyAsync([new(keys[2], [1]), new(keys[3], [1])]);
        Assert.That(it.Leaf.Registry.ReceivedCalls(), Is.Empty);

        await it.Leaf.Grain.SetManyAsync([.. keys.Select(static key => new KeyValuePair<string, byte[]>(key, [1]))]);
        var asked = it.Leaf.Registry.ReceivedCalls().Where(static call => call.GetMethodInfo().Name == nameof(ITxRegistryGrain.GetStatusManyForSettlementAsync)).ToArray();
        Assert.That(asked, Has.Length.EqualTo(1));
        Assert.That(asked[0].GetArguments()[0], Is.EquivalentTo(new[] { two, one }));
    }

    /// <summary>A write that cannot learn what has become of the batch is not made, as a delete is not.</summary>
    [Test]
    public async Task A_plain_write_is_refused_while_nobody_says_whether_the_batch_is_decided([Values] bool many)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        var adds = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, adds, StagedAmount, it.Key);
        var answers = false;
        it.Leaf.Registry.GetStatusForSettlementAsync(adds).Returns(_ => answers ? TxStatus.Committed : throw new TimeoutException("no answer"));

        Assert.That(() => WritePlainValueAsync(it, many ? "set many" : "set"),
            Throws.TypeOf<LatticeTransactionOutcomeUnavailableException>().With.Message.Contains("stored nothing of this write").And.Message.Not.Contains(it.Key));

        answers = true;
        await it.CommitAsync(adds);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(1 + StagedAmount), "nothing was written");
    }

    /// <summary>
    /// The batch is decided after a conditional write has decided on what the key held. The caller's value was made without
    /// the change, so the change must still count.
    /// </summary>
    [Test]
    public async Task A_conditional_write_does_not_replace_a_change_that_is_decided_after_it_has_looked([Values("version", "absent", "guard")] string condition)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        if (condition != "absent")
            await it.WriteAsync(it.Key, 1);
        var version = (await it.Leaf.Grain.GetWithVersionAsync(it.Key)).Version;
        var adds = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, adds, StagedAmount, it.Key);
        var asked = 0;
        it.Leaf.Registry.GetStatusForSettlementAsync(adds).Returns(_ => asked++ == 0 ? TxStatus.InFlight : TxStatus.Committed);

        var value = GCounterState(($"r{PlainAfterwards}", PlainAfterwards));
        if (condition == "version")
            Assert.That((await it.Leaf.Grain.SetIfVersionAsync(it.Key, value, version)).Success, Is.True);
        else if (condition == "absent")
            Assert.That((await it.Leaf.Grain.GetOrSetAsync(it.Key, value)).ExistingValue, Is.Null);
        else
            await WritePlainValueAsync(it, "set many with a guard");
        Assert.That(asked, Is.EqualTo(1), "it looks once, before it decides");

        await it.CommitAsync(adds);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(PlainAfterwards + StagedAmount));
    }
}
