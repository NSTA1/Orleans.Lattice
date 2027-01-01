using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides while a batch is open. The batch is confirmed, and the new leaf gets a plain write of the key before the batch's
/// end has brought its value or change there (issue #7131). The write came later, so it alone is left.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string WrittenOverKey = "m06x";

    [Test]
    public async Task A_plain_write_on_a_new_leaf_replaces_what_a_confirmed_batch_still_brings(
        [Values("change", "plain value", "delete")] string brings, [Values("one", "many")] string write, [Values] bool hasRow,
        [Values("no", "before the end", "from a snapshot")] string opensAgain)
    {
        var (pair, a, decided) = await DividedWithBatchAsync(brings, hasRow);
        decided.Add(a);
        await WriteOverAsync(pair.Born.Grain, write);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "right after the write");
        if (opensAgain != "no")
        {
            if (opensAgain == "from a snapshot")
            {
                pair.Born.OnSave = null;
                await pair.Born.Grain.DriveStarvedCheckpointAsync();
                Assert.That(pair.Born.Stored, Is.Not.Null, "precondition: a snapshot is stored");
                pair.Born.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
            }

            await OpenBornAgainAsync(pair);
            Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "opened again");
        }

        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "the batch's end has come");
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "and the leaf has opened again");
    }

    /// <summary>
    /// The confirmed batch wrote a plain value, and another had prepared a change before that. The value replaced the change, so nothing of it is added to the write once that batch is confirmed.
    /// </summary>
    [Test]
    public async Task A_plain_write_on_a_new_leaf_names_no_change_that_the_confirmed_value_had_replaced([Values("one", "many")] string write, [Values] bool opensAgain)
    {
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, a, 2, WrittenOverKey);
        await StageWholeCounterAsync(pair.Donor.Grain, b);
        await pair.DivideAsync();
        decided.Add(b);
        await WriteOverAsync(pair.Born.Grain, write);
        if (opensAgain)
            await OpenBornAgainAsync(pair);
        decided.Add(a);
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        await pair.Donor.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4));
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "opened again");
    }

    /// <summary>A change that is confirmed only after the write is added to it, as on the leaf that has the prepare.</summary>
    [Test]
    public async Task A_plain_write_on_a_new_leaf_leaves_a_batch_alone_that_is_not_confirmed_yet([Values("one", "many")] string write)
    {
        var (pair, a, decided) = await DividedWithBatchAsync("change", hasRow: true);
        await WriteOverAsync(pair.Born.Grain, write);
        decided.Add(a);
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(6));
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(6), "opened again");
    }

    /// <summary>
    /// Such a change is missing in the row until the batch's end brings it, and the read asks again until then. It showed the write alone, and the change only after the leaf had opened again.
    /// </summary>
    [Test]
    public async Task A_read_on_a_new_leaf_waits_for_a_change_that_was_confirmed_after_a_plain_write([Values("one", "many", "version", "scan")] string read)
    {
        var (pair, a, decided) = await DividedWithBatchAsync("change", hasRow: true);
        await WriteOverAsync(pair.Born.Grain, "one");
        Assert.That(await ReadAsync(), Is.EqualTo(4), "the batch is not confirmed yet");
        decided.Add(a);
        await Assert.ThatAsync(ReadAsync, Throws.InstanceOf<StaleShardRoutingException>());
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadAsync(), Is.EqualTo(6));

        async Task<long?> ReadAsync()
        {
            using var asksAgain = LatticeMissingValueContext.BeginScope();
            var value = read switch
            {
                "one" => await pair.Born.Grain.GetAsync(WrittenOverKey),
                "many" => (await pair.Born.Grain.GetManyAsync([WrittenOverKey])).GetValueOrDefault(WrittenOverKey),
                "version" => (await pair.Born.Grain.GetWithVersionAsync(WrittenOverKey)).Value,
                _ => (await pair.Born.Grain.GetEntriesAsync(WrittenOverKey, "m06y")).FirstOrDefault(static row => row.Key == WrittenOverKey).Value,
            };
            return value is null ? null : ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value;
        }
    }

    /// <summary>The batch's end comes while the write is being logged. The batch was confirmed before the write was called.</summary>
    [Test]
    public async Task A_plain_write_on_a_new_leaf_replaces_a_confirmed_change_that_comes_at_the_same_time(
        [Values("one", "many")] string write, [Values] bool hasRow, [Values] bool isInTheLogAlready)
    {
        var (pair, a, decided) = await DividedWithBatchAsync("change", hasRow);
        decided.Add(a);
        var logged = new TaskCompletionSource();
        var writer = pair.Born.Writer!;
        (writer.HoldReplies, writer.HoldAppends) = isInTheLogAlready ? (logged, null) : ((TaskCompletionSource?)null, logged);
        var writes = WriteOverAsync(pair.Born.Grain, write);
        Assert.That(writes.IsCompleted, Is.False, "precondition: it is being logged");
        (writer.HoldReplies, writer.HoldAppends) = (null, null);
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        logged.SetResult();
        await writes;
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4));
        await OpenBornAgainAsync(pair);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(4), "opened again");
    }

    /// <summary>Whether a condition holds cannot be told without the value, so the write is refused, and the caller asks again.</summary>
    [Test]
    public async Task A_write_with_a_condition_waits_for_a_confirmed_value_that_is_still_on_its_way([Values("many", "version", "get or set")] string write)
    {
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var a = Guid.NewGuid();
        await StageValueAsync(pair.Donor.Grain, a, WrittenOverKey);
        await pair.DivideAsync();
        decided.Add(a);

        await Assert.ThatAsync(WriteAsync, Throws.InstanceOf<StaleShardRoutingException>());
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await WriteAsync(), Is.EqualTo(write == "many"), "the value was there, so only the write that asks for it is made");

        async Task<bool> WriteAsync() => write switch
        {
            "many" => (await pair.Born.Grain.SetManyWherePredicateAsync([new(WrittenOverKey, DeferredWorkValue("after"))], LatticePredicateNode.Compare(
                LatticeComparisonOperator.Equal, LatticePredicateNode.Member("Score"), LatticePredicateNode.Const(LatticeConstant.Integer(1))))).WrittenKeys.Count == 1,
            "version" => (await pair.Born.Grain.SetIfVersionAsync(WrittenOverKey, DeferredWorkValue("after"), HybridLogicalClock.Zero)).Success,
            _ => (await pair.Born.Grain.GetOrSetAsync(WrittenOverKey, DeferredWorkValue("after"))).ExistingValue is null,
        };
    }

    /// <summary>Only a write of a key that a batch is known for by its name asks for the batch, and only once for each of them.</summary>
    [Test]
    public async Task A_plain_write_asks_for_a_batch_only_if_the_leaf_knows_it_for_this_key([Values("one", "many")] string write)
    {
        var (pair, a, decided) = await DividedWithBatchAsync("change", hasRow: true);
        decided.Add(a);
        var before = Asked();
        await WriteOverAsync(pair.Born.Grain, write, "m06z");
        Assert.That(Asked() - before, Is.Zero, "another key of the same leaf");
        await WriteOverAsync(pair.Born.Grain, write);
        Assert.That(Asked() - before, Is.EqualTo(1), "the key of the batch");
        await WriteOverAsync(pair.Born.Grain, write);
        Assert.That(Asked() - before, Is.EqualTo(1), "the first write has settled it");

        int Asked() => pair.Born.Registry.ReceivedCalls().Count(static call => call.GetMethodInfo().Name.StartsWith("GetStatus", StringComparison.Ordinal));
    }

    /// <summary>As for a delete: a write that cannot learn what has become of the batch is not made, and changes nothing.</summary>
    [Test]
    public async Task A_plain_write_that_cannot_ask_for_the_batch_is_not_made([Values("one", "many")] string write)
    {
        var (pair, a, decided) = await DividedWithBatchAsync("change", hasRow: true);
        decided.Add(a);
        var answers = true;
        pair.Born.Registry.When(static registry => registry.GetStatusForSettlementAsync(Arg.Any<Guid>())).Do(_ => Refuse());
        pair.Born.Registry.When(static registry => registry.GetStatusAsync(Arg.Any<Guid>())).Do(_ => Refuse());
        answers = false;
        await Assert.ThatAsync(() => WriteOverAsync(pair.Born.Grain, write), Throws.InstanceOf<LatticeTransactionOutcomeUnavailableException>());
        await WriteOverAsync(pair.Born.Grain, write, "m06z");
        answers = true;
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, WrittenOverKey), Is.EqualTo(10), "the row and the change");

        void Refuse()
        {
            if (!answers)
                throw new TimeoutException("no answer");
        }
    }

    private static async Task<(DividingPair Pair, Guid Batch, HashSet<Guid> Decided)> DividedWithBatchAsync(string brings, bool hasRow)
    {
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        if (hasRow)
            await pair.Donor.Grain.ApplyCrdtDeltaAsync(WrittenOverKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var batch = Guid.NewGuid();
        if (brings == "plain value")
            await StageWholeCounterAsync(pair.Donor.Grain, batch);
        else
            await StageOnAsync(pair.Donor.Grain, batch, brings == "delete" ? null : 2, WrittenOverKey);

        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(WrittenOverKey, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key has moved");
        return (pair, batch, decided);
    }

    private static async Task StageWholeCounterAsync(BPlusLeafGrain leaf, Guid batch)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        await PrepareAsync(leaf, batch, GCounterState(("r9", 9)), WrittenOverKey);
    }

    private static Task WriteOverAsync(BPlusLeafGrain leaf, string write, string key = WrittenOverKey) =>
        write == "one" ? leaf.SetAsync(key, GCounterState(("r4", 4))) : leaf.SetManyAsync([new("m06y", DeferredWorkValue("beside")), new(key, GCounterState(("r4", 4)))]);

    private static async Task OpenBornAgainAsync(DividingPair pair)
    {
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
    }
}
