using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch adds to a counter and ends (issue #7044). Then something replaces the counter or deletes it, or only adds to it. What was
    /// replaced must not come back, and what was not must stay, whoever reads the log again from before: the leaf that is open, one
    /// that opens from an older snapshot, or a new leaf.
    /// </summary>
    [Test]
    public Task A_batchs_change_that_was_replaced_does_not_come_back(
        [Values("batch value", "batch delete, then a batch value", "batch delete", "value", "delete", "range delete", "change", "batch change",
            "batch value, then a change", "batch value, then a batch change", "value, then a change", "value, then a batch change", "batch delete, then a batch change", "delete, then a batch change")] string later,
        [Values("open leaf", "open leaf after a snapshot", "open leaf after a refused snapshot", "older snapshot", "older snapshot, then a snapshot",
            "older snapshot, stored by an opening",
            "new leaf", "new leaf of one that has opened")] string reader,
        [Values] bool besideTheEnds,
        [Values(0, 70)] int batchesAfter,
        [Values] bool registryForgets) => OneTurnAtATimeAsync(async () =>
    {
        var partition = besideTheEnds ? EndsPartition : 1 - EndsPartition;
        var key = KeyIn('m', partition);
        var isOpenLeaf = reader.StartsWith("open leaf");
        var isOlderSnapshot = reader.StartsWith("older snapshot");
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var keeps = true;
            var shard = new StoryShard(maxLeafKeys: 6)
            {
                OnSave = () => keeps ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined,
                RowInterval = static () => TimeSpan.FromHours(1),
                Cap = isOlderSnapshot ? 0 : LatticeOptions.DefaultMaxDurableUnresolvedReplayWork,
            };
            await shard.OpenRootAsync();
            foreach (var other in new[] { "a10", "a20", "z10", "z20" })
                await shard.Root.SetAsync(other, Encoding.UTF8.GetBytes(other));
            var leaf = shard.Leaves.Values.Single();
            if (isOpenLeaf || isOlderSnapshot)
            {
                // An open leaf has these prepares in its row, and so begins at its stored position whenever it reads on. Without room for them
                // there they hold back the leaf's position in the key's partition, but not in the one of the ends.
                var open = new StoryBatch(9);
                (open.Values[KeyIn('a', partition)], open.Values[KeyIn('b', partition)]) = ([1], [1]);
                Assert.That(await shard.PrepareAsync(open), Is.True);
            }

            int? right = null;
            await DoAsync("batch change of 1");
            if (isOlderSnapshot)
            {
                if (reader.EndsWith("by an opening"))
                {
                    // Its stored position passes the batch's end, so that the opening hears from the registry how the batch ended.
                    keeps = false;
                    await leaf.Grain.CaptureSnapshotAsync();
                    await leaf.Grain.DriveStarvedCheckpointAsync();
                    keeps = true;
                    await OpenAsync(leaf);
                }
                else
                {
                    await leaf.Grain.DriveStarvedCheckpointAsync();
                    await leaf.Grain.CaptureSnapshotAsync();
                }

                Assert.That(leaf.Stored!.SettledChangesInRows?.Length ?? 0, Is.EqualTo(besideTheEnds ? 0 : 1), "named if the snapshot is past the end and not past the prepare");
                keeps = false;
            }

            if (isOpenLeaf)
            {
                await RunOthersAsync();
                keeps = false;
                await OpenAsync(leaf);
            }

            foreach (var step in later.Split(", then a "))
                await DoAsync(step);
            if (!isOpenLeaf)
                await RunOthersAsync();
            if (registryForgets)
                shard.Clock.Advance(new LatticeOptions().TxDecisionRetention + TimeSpan.FromMinutes(1));
            Assert.That(await HeldAsync(), Is.EqualTo(right), "before");

            struck = false;
            if (isOpenLeaf)
            {
                keeps = !reader.EndsWith("refused snapshot");
                if (reader != "open leaf")
                    await leaf.Grain.CaptureSnapshotAsync();
                await leaf.Grain.DriveStarvedCheckpointAsync();
            }
            else if (isOlderSnapshot)
            {
                await OpenAsync(leaf);
                if (reader.EndsWith("a snapshot"))
                {
                    Assert.That(await HeldAsync(), Is.EqualTo(right), "after the first opening");
                    keeps = true;
                    await leaf.Grain.CaptureSnapshotAsync();
                    await OpenAsync(leaf);
                }
            }
            else
            {
                if (reader.EndsWith("has opened"))
                {
                    keeps = false;
                    await OpenAsync(leaf);
                }

                shard.Cut(calls, leaf.Crash);
                await WriteUntilDividedAsync();
                struck = shard.WasCut;
                shard.Heal();
                await OpenAllAsync();
                await WriteUntilDividedAsync();
                await OpenAllAsync();
            }

            Assert.That(await HeldAsync(), Is.EqualTo(right), $"after {calls} calls");

            async Task DoAsync(string step)
            {
                switch (step)
                {
                    case "batch change of 1":
                        await RunBatchAsync(1, isChange: true);
                        right = 1;
                        break;
                    case "batch change":
                        await RunBatchAsync(4, isChange: true);
                        right = (right ?? 0) + 4;
                        break;
                    case "change":
                        await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", 4));
                        right += 4;
                        break;
                    case "batch value":
                        await RunBatchAsync(2, isChange: false);
                        right = 2;
                        break;
                    case "value":
                        await shard.Root.SetAsync(key, Joined(null, GCounterDeltaBytes("r2", 2)));
                        right = 2;
                        break;
                    case "batch delete":
                        await RunBatchAsync(0, isChange: false);
                        right = null;
                        break;
                    case "delete":
                        await shard.Root.DeleteAsync(key);
                        right = null;
                        break;
                    default:
                        await shard.DeleteRangeAsync("m", "n");
                        right = null;
                        break;
                }
            }

            async Task RunBatchAsync(int amount, bool isChange)
            {
                var batch = new StoryBatch(amount);
                var delta = GCounterDeltaBytes($"r{amount}", amount);
                if (amount == 0)
                    batch.Deletes.Add(key);
                if (isChange)
                    batch.Changes[key] = (delta, LatticeMergeMode.GCounter);
                batch.Values[key] = amount == 0 ? [] : Joined(isChange ? await shard.Root.GetAsync(key) : null, delta);
                await EndAsync(batch);
            }

            async Task RunOthersAsync()
            {
                for (var i = 0; i < batchesAfter; i++)
                {
                    var other = new StoryBatch(100 + i);
                    other.Values["a20"] = [(byte)i];
                    await EndAsync(other);
                }
            }

            async Task EndAsync(StoryBatch batch)
            {
                Assert.That(await shard.PrepareAsync(batch), Is.True);
                await shard.DecideAsync(batch, committed: true);
                await shard.EndAsync(batch, logs: true);
            }

            async Task OpenAsync(DeferredWorkLeaf stopped)
            {
                stopped.Crash();
                await shard.ReopenAsync(stopped);
            }

            async Task OpenAllAsync()
            {
                foreach (var each in shard.Leaves.Values.ToArray())
                    await OpenAsync(each);
            }

            async Task WriteUntilDividedAsync()
            {
                try
                {
                    for (var more = 0; more < 4 && (shard.Leaves.Count == 1 || leaf.Row.HighKeyExclusive is null); more++)
                        await shard.Root.SetAsync($"a0{more}", [5]);
                }
                catch (IOException)
                {
                }
            }

            async Task<int?> HeldAsync() => Held(await shard.Root.GetAsync(key), "new counter") is { } held ? int.Parse(held) : null;
        }
    });

    /// <summary>
    /// A snapshot names no more of them than its limit, whatever the leaf has settled between its two positions. The leaf opens from it, and so it
    /// does from one of a build that names none. What is not named can come back, as before, but nothing gets lost.
    /// </summary>
    [Test]
    public Task A_snapshot_names_no_more_settled_changes_than_its_limit([Values] bool fromAnOlderBuild, [Values] bool byAnOpening) => OneTurnAtATimeAsync(async () =>
    {
        const int changes = BPlusLeafGrain.MaxSettledChangesInSnapshot + 5;
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), Cap = 0 };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        var open = new StoryBatch(9);
        open.Values[KeyIn('a', 1 - EndsPartition)] = [1];
        await shard.Root.SetAsync("a10", [1]);
        Assert.That(await shard.PrepareAsync(open), Is.True);
        for (var i = 1; i <= changes; i++)
        {
            var batch = new StoryBatch(i);
            var delta = GCounterDeltaBytes("r", i);
            batch.Changes[key] = (delta, LatticeMergeMode.GCounter);
            batch.Values[key] = Joined(null, delta);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        var leaf = shard.Leaves.Values.Single();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        if (byAnOpening)
        {
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }

        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored!.SettledChangesInRows, Has.Length.EqualTo(BPlusLeafGrain.MaxSettledChangesInSnapshot));
        if (fromAnOlderBuild)
            leaf.Stored.SettledChangesInRows = null;
        leaf.Crash();
        await shard.ReopenAsync(leaf);
        Assert.That(Held(await shard.Root.GetAsync(key), "new counter"), Is.EqualTo($"{changes}"));
    });

    /// <summary>An opening that has read all of its log leaves nothing to be read again, so its snapshot names none.</summary>
    [Test]
    public Task The_snapshot_of_an_opening_names_no_settled_change_if_no_batch_is_open([Values] bool fromASnapshot) => OneTurnAtATimeAsync(async () =>
    {
        var keeps = fromASnapshot;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => keeps ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        var batch = new StoryBatch(1);
        var delta = GCounterDeltaBytes("r1", 1);
        (batch.Changes[key], batch.Values[key]) = ((delta, LatticeMergeMode.GCounter), Joined(null, delta));
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        var leaf = shard.Leaves.Values.Single();
        await leaf.Grain.CaptureSnapshotAsync();
        keeps = true;

        leaf.Crash();
        await shard.ReopenAsync(leaf);
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored!.SettledChangesInRows, Is.Null);
        Assert.That(Held(await shard.Root.GetAsync(key), "new counter"), Is.EqualTo("1"));
    });

    /// <summary>A leaf opens from a snapshot that names one of them twice, in whatever order, and goes by the newer stamp.</summary>
    [Test]
    public Task A_leaf_opens_from_a_snapshot_that_names_a_settled_change_twice([Values] bool olderFirst, [Values] bool isReplaced) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), Cap = 0 };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        await shard.Root.SetAsync("a10", [1]);
        var open = new StoryBatch(9);
        open.Values[KeyIn('a', 1 - EndsPartition)] = [1];
        Assert.That(await shard.PrepareAsync(open), Is.True);
        await RunAsync(1, isChange: true);
        var leaf = shard.Leaves.Values.Single();
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        var named = leaf.Stored!.SettledChangesInRows!.Single();
        var older = named with { HeldAt = new HybridLogicalClock { WallClockTicks = named.HeldAt.WallClockTicks - 1 } };
        leaf.Stored.SettledChangesInRows = olderFirst ? [older, named, named] : [named, named, older];
        leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
        if (isReplaced)
            await RunAsync(2, isChange: false);

        leaf.Crash();
        await shard.ReopenAsync(leaf);
        Assert.That(Held(await shard.Root.GetAsync(key), "new counter"), Is.EqualTo(isReplaced ? "2" : "1"));
        leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Kept;
        await leaf.Grain.CaptureSnapshotAsync();
        var after = leaf.Stored!.SettledChangesInRows ?? [];
        Assert.That(after, Has.Length.EqualTo(isReplaced ? 0 : 1), "named once");
        Assert.That(after, Has.All.Matches<SettledChangeInRow>(change => change.HeldAt >= named.HeldAt), "never with an older stamp");

        async Task RunAsync(int amount, bool isChange)
        {
            var batch = new StoryBatch(amount);
            var delta = GCounterDeltaBytes($"r{amount}", amount);
            batch.Values[key] = Joined(null, delta);
            if (isChange)
                batch.Changes[key] = (delta, LatticeMergeMode.GCounter);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }
    });

    /// <summary>Where shard 0 logs how its batches end.</summary>
    private const int EndsPartition = 0;

    private static string KeyIn(char first, int partition) =>
        Enumerable.Range(10, 90).Select(n => $"{first}{n}k").First(key => WalPartitionHash.Compute(key, 2) == partition);

    private static byte[] Joined(byte[]? held, byte[] delta)
    {
        var shape = CrdtShape.ForGCounter();
        var state = held is null ? shape.CreateEmpty() : shape.DeserializeState(held);
        shape.MergeDelta(state, shape.DeserializeDelta(delta));
        return shape.SerializeState(state);
    }
}
