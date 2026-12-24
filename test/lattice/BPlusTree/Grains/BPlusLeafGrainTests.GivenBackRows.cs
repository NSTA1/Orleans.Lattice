using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The second way: a counter that a shard merge gives back. The surviving shard's leaf holds a range delete of
    /// it, and has a snapshot that ends between two changes the other shard logged since.
    /// </summary>
    [Test]
    public async Task Counter_a_shard_merge_gives_back_keeps_its_amounts_when_the_leaf_reads_the_log(
        [Range(0, 3)] int stepsInSnapshot, [Values] bool readsOnBeforeItStops, [Values] bool drainedBeforeItStops)
    {
        var partition = WalPartitionHash.Compute(WholeRowKey, DeferredWorkPartitions);
        var (wrong, read, givenBack, startedBetween) = (new List<string>(), 0, 0, 0);
        var steps = WholeRowSteps.Where(s => s != LandsNewer && !s.StartsWith("a batch", StringComparison.Ordinal)).ToArray(); // for the newer one see IsStampedAboveALaterWrite
        for (var order = 0; order < steps.Length * steps.Length * steps.Length; order++)
        {
            string[] story = [.. new[] { 1, steps.Length, steps.Length * steps.Length }.Select(d => steps[order / d % steps.Length])];
            var donor = new DeferredWorkLeaf { WritesLog = true };
            var survivor = new DeferredWorkLeaf { WritesLog = true, Wal = donor.Wal, Map = ShardMap.CreateDefault(1, 1) };
            donor.EditRow(row => row.ShardIndex = 0);
            survivor.EditRow(row => row.ShardIndex = 1);
            await donor.ActivateAsync();
            await survivor.ActivateAsync();
            await donor.Grain.SetAsync("m05", DeferredWorkValue("neighbour"));
            await survivor.Grain.SetAsync("m05", DeferredWorkValue("neighbour"));
            await donor.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("o", 1000));
            await survivor.Grain.MergeManyAsync(new() { [WholeRowKey] = donor.Grain.EntriesForTest[WholeRowKey] }, isCrossShardMigration: true);
            var older = await donor.Grain.GetClockAsync();
            await DeleteRangeOnBothAsync();

            var amounts = new Dictionary<string, long>();
            long landedAfterDelete = 0, firstStep = donor.Wal[partition].NewestOffset + 1;
            for (var step = 0; step < 3; step++)
            {
                if (step == stepsInSnapshot)
                    await StoreSnapshotAsync();
                await TakeAsync(step, 1L << step);
            }

            if (stepsInSnapshot == 3)
                await StoreSnapshotAsync();
            // The donor opens once more, so that it holds an increase that landed late.
            await donor.RestartAsync(cleanly: true);
            if (!donor.Grain.EntriesForTest.TryGetValue(WholeRowKey, out var row)
                || !survivor.Grain.EntriesForTest.TryGetValue(WholeRowKey, out var deleted) || row.Timestamp <= deleted.Timestamp)
                continue;

            givenBack++;
            using (LatticeCrdtJoinMergeContext.BeginScope())
                await survivor.Grain.MergeManyAsync(new() { [WholeRowKey] = row with { IsMigrated = true } }, isCrossShardMigration: false);
            survivor.Map = new() { Slots = [1] };
            var claim = survivor.Stored?.SnapshotOffsetsByPartition?[partition] ?? -1;
            if (claim >= firstStep && claim < survivor.Wal[partition].NewestOffset - 1)
                startedBetween++;

            string[] want = [.. new[] { 0, landedAfterDelete }.Distinct()
                .Select(late => amounts.Values.Sum() - late).Select(sum => sum == 0 ? "none" : sum.ToString())];
            await NoteAsync("as it was given back");
            if (readsOnBeforeItStops)
            {
                await survivor.Grain.DriveStarvedCheckpointAsync();
                await NoteAsync("after reading on");
            }

            survivor.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
            if (drainedBeforeItStops)
                await DrainOnceMoreAsync();
            for (var opening = 1; opening <= 2; opening++)
            {
                survivor.Crash();
                await survivor.ActivateAsync();
                await NoteAsync($"after opening {opening}");
            }

            await DrainOnceMoreAsync();
            var (bytes, stamp) = (survivor.Grain.EntriesForTest[WholeRowKey].Value, survivor.Grain.EntriesForTest[WholeRowKey].Timestamp);
            survivor.Crash();
            await survivor.ActivateAsync();
            await NoteAsync("after the last drain and an opening");
            var opened = survivor.Grain.EntriesForTest[WholeRowKey];
            if (opened.Timestamp != stamp || !opened.Value.AsSpan().SequenceEqual(bytes))
                wrong.Add($"{string.Join(", ", story)}: the open leaf and its log differ after the last drain ({stamp} and {opened.Timestamp}), so their digests would");

            // The merge copies the whole slot once more when it ends, and the row is a copy like any other then.
            async Task DrainOnceMoreAsync()
            {
                await survivor.Grain.MergeManyAsync(new() { [WholeRowKey] = row with { IsMigrated = true } }, isCrossShardMigration: true);
                await NoteAsync("after the last drain");
            }
            async Task NoteAsync(string when)
            {
                read++;
                var value = await survivor.Grain.GetAsync(WholeRowKey);
                var shown = value is null ? "none" : ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value.ToString();
                if (!want.Contains(shown))
                    wrong.Add($"{string.Join(", ", story)}: {when} {shown}, not {string.Join(" or ", want)}");
            }

            // The first restart reads to the end of the log, and the second stores a snapshot of that.
            async Task StoreSnapshotAsync()
            {
                survivor.OnSave = null;
                await survivor.RestartAsync(cleanly: true);
                await survivor.RestartAsync(cleanly: true);
                survivor.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
            }

            async Task DeleteRangeOnBothAsync()
            {
                var (one, other) = (await donor.Grain.GetClockAsync(), await survivor.Grain.GetClockAsync());
                using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(one > other ? one : other)))
                {
                    await donor.Grain.DeleteRangeAsync(OtherPartitionStart(), WholeRowKey + "\0");
                    await survivor.Grain.DeleteRangeAsync(OtherPartitionStart(), WholeRowKey + "\0");
                }
            }

            // An increase that was being logged beside the delete, or is stamped above it, can outlive it.
            void ClearDeleted()
            {
                var kept = amounts.GetValueOrDefault("x");
                amounts.Clear();
                if (kept > 0)
                    amounts["x"] = kept;
                landedAfterDelete = kept;
            }

            async Task TakeAsync(int step, long amount)
            {
                switch (story[step])
                {
                    case LandsLate or LandsNewer:
                        amounts["x"] = amounts.GetValueOrDefault("x") + amount;
                        landedAfterDelete = amounts["x"]; // the first range delete came before every step
                        var total = amounts["x"];
                        donor.Wal[partition].GrowTo(donor.Wal[partition].NewestOffset + 1, _ => new()
                        {
                            TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = WholeRowKey, Mode = LatticeMergeMode.GCounter,
                            Delta = GCounterDeltaBytes("x", total), ShardIndex = 0,
                            Timestamp = story[step] == LandsLate ? older with { Counter = older.Counter + (int)amount }
                                : older with { WallClockTicks = older.WallClockTicks + TimeSpan.TicksPerMinute + amount },
                        });
                        break;
                    case "deleted":
                        await donor.Grain.DeleteAsync(WholeRowKey);
                        ClearDeleted();
                        break;
                    case "deleted with a range":
                        await DeleteRangeOnBothAsync();
                        ClearDeleted();
                        break;
                    default:
                        var writer = story[step][..1];
                        amounts[writer] = amounts.GetValueOrDefault(writer) + amount;
                        await donor.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes(writer, amounts[writer]));
                        break;
                }
            }
        }

        TestContext.Out.WriteLine($"{read} readings of {givenBack} counters given back, {startedBetween} snapshots ended between two steps, {wrong.Count} wrong");
        Assert.That(wrong, Is.Empty, string.Join('\n', wrong.Take(40)));
        Assert.That(givenBack, Is.GreaterThan(0), "nothing was given back, so nothing was tested");
        if (stepsInSnapshot is 1 or 2)
            Assert.That(startedBetween, Is.GreaterThan(0), "no snapshot ended between two steps, so nothing was tested");
    }
}
