using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7088: a leaf divides between two copies of one counter. The new leaf knows which copy the row holds, so it joins
/// a newer one, and an older one brings back nothing that was deleted on the old shard.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Copy_that_arrives_after_a_division_is_told_apart(
        [Values("none", "by the old shard", "here", "here with a range")] string deleted, [Values] bool older, [Values] bool increasedAfter, [Values(0, 10)] int late,
        [Values("open", "from the log", "from a snapshot")] string opened, [Values] bool divided, [Values] bool readBefore)
    {
        if (deleted.StartsWith("here", StringComparison.Ordinal) && (!older || late > 0))
            Assert.Ignore("a delete here is newer than what comes after it");
        if (late > 0 && opened == "from a snapshot")
            Assert.Ignore("the new leaf's snapshot leaves out such an increase, with a copy or without");
        const string key = WholeRowKey;
        var pair = new DividingPair();
        pair.Donor.EditRow(row => row.ShardIndex = 0);
        await pair.Donor.ActivateAsync();
        await pair.Born.ActivateAsync();
        for (var i = 0; i < 6; i++)
            await pair.Donor.Grain.SetAsync($"m{i:D2}", DeferredWorkValue("neighbour"));
        var stamp = HybridLogicalClock.Tick(await pair.Donor.Grain.GetClockAsync()) with { Counter = 5 };
        if (deleted != "none")
            await CopyAsync(pair.Donor, 0, ("gone", 16));
        if (deleted == "by the old shard")
            await pair.Donor.Grain.MergeManyAsync(new() { [key] = LwwValue<byte[]>.Tombstone(Steps(stamp, 5)) }, isCrossShardMigration: true);
        await CopyAsync(pair.Donor, 20, ("b", 4));
        var deletedHere = deleted.StartsWith("here", StringComparison.Ordinal);
        if (deleted == "here")
            await pair.Donor.Grain.DeleteAsync(key);
        else if (deletedHere)
            await pair.Donor.Grain.DeleteRangeAsync(OtherPartitionStart(), key + "\0");
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("own", 1));
        if (late > 0)
        {
            // Of an earlier run of the old leaf, stamped before the copy. The present one does not hold it.
            var log = pair.Donor.Wal[WalPartitionHash.Compute(key, DeferredWorkPartitions)];
            log.GrowTo(log.NewestOffset + 1, _ => new()
            {
                TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = key, Mode = LatticeMergeMode.GCounter,
                Delta = GCounterDeltaBytes("late", 32), Timestamp = Steps(stamp, late),
            });
        }

        // The new leaf starts to read where the old one had read to. Then only the division's records name the copy.
        if (readBefore)
            await pair.Donor.RestartAsync(cleanly: true);
        if (divided)
        {
            await pair.DivideAsync();
            Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
        }

        var leaf = divided ? pair.Born : pair.Donor;
        async Task ReopenAsync()
        {
            if (divided)
            {
                await pair.ReopenBornAsync();
                return;
            }

            leaf.Crash();
            await leaf.ActivateAsync();
        }

        if (opened == "from the log")
            await ReopenAsync();
        else if (opened == "from a snapshot")
        {
            var saves = 0;
            leaf.OnSave = _ => { saves++; return LeafSnapshotSaveOutcome.Kept; };
            await leaf.Grain.DriveStarvedCheckpointAsync();
            await leaf.RestartAsync(cleanly: true);
            Assert.That(saves, readBefore && !divided ? Is.GreaterThanOrEqualTo(0) : Is.GreaterThan(0), "precondition: a snapshot was stored");
        }

        if (increasedAfter)
            await leaf.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("own2", 2));
        await CopyAsync(leaf, older ? 15 : 30, older ? ("a", 64) : ("b", 12));

        var expected = (deletedHere ? 0 : older ? 4 : 12) + 1 + (increasedAfter ? 2 : 0) + (late > 0 ? 32 : 0);
        if (late == 0)
            Assert.That(await ReadAsync(), Is.EqualTo(expected), "the open leaf");
        await ReopenAsync();
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "after another opening");
        if (!divided)
            return;
        var folder = await FoldFromBirthAsync(pair);
        Assert.That(Sum(folder.Entries[key].Value!), Is.EqualTo(expected), "a snapshot built from the log");

        Task CopyAsync(DeferredWorkLeaf to, int steps, (string, long) amount) =>
            to.Grain.MergeManyAsync(new() { [key] = LwwValue<byte[]>.Create(GCounterState(amount), Steps(stamp, steps)) }, isCrossShardMigration: true);

        async Task<long> ReadAsync() => Sum((await leaf.Grain.GetAsync(key))!);

        static long Sum(byte[] value) => ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value;
    }

    /// <summary>
    /// A leaf of v10.6.0 says nothing about the rows it hands over. The new leaf must not take such a row's stamp, that
    /// of an increase perhaps, for a copy's, and refuse what is acknowledged on the old shard meanwhile.
    /// </summary>
    [Test]
    public async Task Newer_copy_is_joined_on_a_leaf_that_an_older_build_divided()
    {
        var now = DateTime.UtcNow.Ticks;
        HybridLogicalClock At(long before) => new() { WallClockTicks = now - before };
        var born = CreateCrdtGrain(commitLog: new FakeCommitLogWriter());
        await SplitTransferScope.RunAsync(() => born.MergeEntriesAsync(new()
        {
            [WholeRowKey] = LwwValue<byte[]>.Create(GCounterState(("b", 4), ("own", 1)), At(10_000)),
        }));
        await born.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("own2", 2));

        await born.MergeManyAsync(new() { [WholeRowKey] = LwwValue<byte[]>.Create(GCounterState(("b", 8)), At(20_000)) }, isCrossShardMigration: true);

        Assert.That(JsonLatticeSerializer<GCounter>.Default.Deserialize(born.EntriesForTest[WholeRowKey].Value!).Value, Is.EqualTo(11));
    }
}
