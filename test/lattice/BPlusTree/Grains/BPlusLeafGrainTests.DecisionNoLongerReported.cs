using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf that a division has made finds the prepare of a batch in the log that has ended, and the end never comes to it. The registry reports the decision for a minute and keeps it on record for longer. The key must read
/// the same before and after that minute. It read as "not there", and an increase that built on that was lost.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<(StoryShard Shard, StoryBatch Batch, DeferredWorkLeaf Owner, string? Before, string? Right, List<string> Asked)> NewLeafWithAnEndedBatchAsync(
        string what, bool committed, bool rowHasIt)
    {
        for (var calls = 0; ; calls++)
        {
            var asked = new List<string>();
            var shard = new StoryShard(maxLeafKeys: 6) { OnRegistryAsked = asked.Add };
            await shard.OpenRootAsync();
            foreach (var known in new[] { "a1", "a2", "x1", "x3" })
                await shard.Root.SetAsync(known, [1]);
            var (batch, right) = await StageBesideDivisionAsync(shard, what);
            var before = Held(await shard.Root.GetAsync(KeyThatMoves), what);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            var old = shard.Leaves.Values.Single();
            var struck = await DivideWithStopAsync(shard, old, "a3", calls);
            var owner = OwnerOfKeyThatMoves(shard);
            await owner.Grain.DriveStarvedCheckpointAsync();
            if (owner != old && HasPrepareOf(owner, batch))
            {
                await shard.DecideAsync(batch, committed);
                await shard.Registry.ForgetAsync(batch.Id);
                if (rowHasIt)
                {
                    // The old leaf had the end before it moved the row, so the row that comes has the batch's value already.
                    var stamp = new HybridLogicalClock { WallClockTicks = batch.Stamps![KeyThatMoves].WallClockTicks + 1 };
                    await owner.Grain.MergeEntriesAsync(new()
                    {
                        [KeyThatMoves] = batch.Deletes.Count > 0 ? LwwValue<byte[]>.Tombstone(stamp) : LwwValue<byte[]>.Create(batch.Values[KeyThatMoves], stamp),
                    });
                }

                Assert.That(HasPrepareOf(owner, batch), Is.True, "precondition: the new leaf has the prepare, and no end");
                return (shard, batch, owner, before, committed ? right : before, asked);
            }

            Assert.That(struck, Is.True, "precondition: a new leaf that has read the prepare itself");
        }
    }

    private static async Task<string> AnswersAsync(StoryShard shard, BPlusLeafGrain owner, string what)
    {
        var entries = await owner.GetEntriesAsync();
        var page = await shard.Root.GetSortedEntriesBatchAsync(null, null, 100);
        return string.Join("; ",
            $"get {Held(await owner.GetAsync(KeyThatMoves), what)}",
            $"version {Held((await owner.GetWithVersionAsync(KeyThatMoves)).Value, what)}",
            $"exists {await owner.ExistsAsync(KeyThatMoves)}",
            $"many {Held((await owner.GetManyAsync([KeyThatMoves, "x1"])).GetValueOrDefault(KeyThatMoves), what)}",
            $"raw {Held((await owner.GetVisibleRawEntriesAsync([KeyThatMoves]))[0] is { } raw && !raw.IsTombstone ? raw.Value : null, what)}",
            $"keys {(await owner.GetKeysAsync()).Contains(KeyThatMoves)}",
            $"entries {Held(entries.Find(static e => e.Key == KeyThatMoves).Value, what)}",
            $"count {await owner.CountAsync()}",
            $"tree {await HeldAsync(shard, what)}",
            $"scan of the tree {page.Entries.Count} {Held(page.Entries.Find(static e => e.Key == KeyThatMoves).Value, what)}",
            $"count of the tree {await shard.Root.CountAsync()}");
    }

    [Test]
    public Task Key_with_the_prepare_of_an_ended_batch_reads_the_same_once_the_decision_is_no_longer_reported(
        [Values("new value", "known value", "delete", "new counter", "known counter", "new set", "value over a counter")] string what,
        [Values("committed", "committed, and the row has it", "aborted")] string ended) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, batch, owner, _, right, asked) = await NewLeafWithAnEndedBatchAsync(what, committed: ended != "aborted", rowHasIt: ended.Contains("row", StringComparison.Ordinal));
        asked.Clear();
        var reported = await AnswersAsync(shard, owner.Grain, what);
        Assert.That(reported, Does.StartWith($"get {right}; version {right}; exists {right is not null}; many {right}; raw {right};"), "precondition: right while the decision is reported");
        Assert.That(asked.Where(static question => question.Contains("Recorded", StringComparison.Ordinal)), Is.Empty, "the record is not asked for while the decision is reported");

        shard.Clock.Advance(LatticeOptions.DefaultTxDecisionRetention + TimeSpan.FromSeconds(1));
        Assert.That(await shard.Registry.GetStatusAsync(batch.Id), Is.EqualTo(TxStatus.Indeterminate), "precondition: the decision is no longer reported");
        Assert.That(await AnswersAsync(shard, owner.Grain, what), Is.EqualTo(reported));
    });

    /// <summary>An increase reads the counter and sends the writer's new total. Built on "not there", it is less than what is there, and lost.</summary>
    [Test]
    public Task Increase_beside_the_prepare_of_an_ended_batch_counts_once_the_decision_is_no_longer_reported(
        [Values("new counter", "known counter")] string what, [Values] bool rowHasIt, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, _, owner, _, right, _) = await NewLeafWithAnEndedBatchAsync(what, committed: true, rowHasIt);
        shard.Clock.Advance(LatticeOptions.DefaultTxDecisionRetention + TimeSpan.FromSeconds(1));

        var shape = CrdtShape.ForGCounter();
        var counter = await shard.Root.GetAsync(KeyThatMoves) is { } held ? (GCounter)shape.DeserializeState(held) : new GCounter();
        counter.Increment("r2", 5);
        await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", counter.Increments["r2"]));
        if (opensAgain)
        {
            owner.Crash();
            await shard.ReopenAsync(owner);
        }

        Assert.That(await HeldAsync(shard, what), Is.EqualTo($"{int.Parse(right!) + 5}"));
    });

    /// <summary>All leaves that one read asks share a view of the decisions. It names such a batch as not reported, and each leaf must make the same of it.</summary>
    [Test]
    public Task Read_with_a_shared_view_of_the_decisions_finds_the_one_on_record([Values] bool committed) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, batch, owner, _, right, _) = await NewLeafWithAnEndedBatchAsync("known value", committed, rowHasIt: false);
        shard.Clock.Advance(LatticeOptions.DefaultTxDecisionRetention + TimeSpan.FromSeconds(1));
        using var view = LatticeRegistrySnapshotContext.BeginScope(new Dictionary<Guid, TxStatus> { [batch.Id] = TxStatus.Indeterminate });

        Assert.That(Held(await owner.Grain.GetAsync(KeyThatMoves), "known value"), Is.EqualTo(right));
        Assert.That(Held((await owner.Grain.GetManyAsync([KeyThatMoves]))[KeyThatMoves], "known value"), Is.EqualTo(right));
        Assert.That(await owner.Grain.GetKeysAsync(), Does.Contain(KeyThatMoves));
    });
}
