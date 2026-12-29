using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Atomic batches write plain values over a counter or a set, and a division hands the row to a new leaf. That leaf reads the batches in the log
/// once more. In a tree that declares its kind it joins the row with what it finds there, so the row has to say that it replaced all of it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The key is x, and y another one that moves with it. a adds to x. P and Q write a plain value to x, R deletes it, A adds to it, all in a batch
    /// that ends at once. O opens a batch on y that stays open. o opens every leaf, s after the first has stored a snapshot, D divides the last leaf.
    /// </summary>
    [Test]
    public Task A_plain_value_that_moves_replaces_what_the_new_leaf_reads(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isDeclared, [Values(0, 1)] int partition, [Values(0, 1)] int openIn) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        foreach (var story in new[] { "APOoQoDo", "APOoQoaDo", "APOoQoDao", "APOoQoDDo", "APOoRoDo", "APOoAoDo", "APOoQsDo", "APoQoDo", "APOQoDo", "aPOoQoDo" })
        {
            if (await TellAsync(story) is { } fault)
                wrong.Add(fault);
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));

        async Task<string?> TellAsync(string story)
        {
            var shard = new StoryShard(maxLeafKeys: 6, isDeclared ? mode : null) { RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            var (x, y) = (KeyIn('q', partition), KeyIn('m', openIn));
            var (amount, filler) = (1, 0);
            int? want = null;
            await FillAsync("a10");
            await FillAsync("z20");
            foreach (var step in story)
            {
                switch (step)
                {
                    case 'a':
                        await shard.Root.ApplyCrdtDeltaAsync(x, mode, Change(amount));
                        want = (want ?? 0) + amount;
                        break;
                    case 'P' or 'Q' or 'R' or 'A' or 'O':
                        var batch = new StoryBatch(amount);
                        var key = step == 'O' ? y : x;
                        batch.Values[key] = step == 'R' ? [] : await PlainAsync(mode, amount);
                        if (step == 'R')
                            batch.Deletes.Add(key);
                        if (step == 'A')
                            batch.Changes[key] = (Change(amount), mode);
                        Assert.That(await shard.PrepareAsync(batch), Is.True);
                        if (step == 'O')
                            break;
                        await shard.DecideAsync(batch, committed: true);
                        await shard.EndAsync(batch, logs: true);
                        want = step switch { 'R' => null, 'A' => (want ?? 0) + amount, _ => amount };
                        break;
                    case 'D':
                        for (var leaves = shard.Leaves.Count; shard.Leaves.Count == leaves; filler++)
                            await FillAsync($"{(leaves == 1 ? 'a' : 'r')}{filler:D2}");
                        break;
                    default:
                        if (step == 's')
                        {
                            await shard.Leaves.Values.First().Grain.DriveStarvedCheckpointAsync();
                            await shard.Leaves.Values.First().Grain.CaptureSnapshotAsync();
                        }

                        foreach (var leaf in shard.Leaves.Values.ToArray())
                        {
                            leaf.Crash();
                            await shard.ReopenAsync(leaf);
                        }

                        break;
                }

                amount *= 2;
                var now = await shard.Root.GetAsync(x) is { } value ? Decode(value) : (int?)null;
                if (now != want)
                    return $"{story}: expected {want}, was {now} after {step}";
            }

            return null;

            // A tree that declares its kind takes no plain writes from callers.
            Task FillAsync(string other) => isDeclared ? shard.Root.ApplyCrdtDeltaAsync(other, mode, Change(1)) : shard.Root.SetAsync(other, [1]);
        }

        byte[] Change(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");

        int Decode(byte[] value) => CounterLeaf(mode, undeclared: false).Decode(value);
    });

    /// <summary>
    /// A row that goes to another copy of the tree, as a resize, a bootstrap or a shard split fills one, does not say that it replaced all that is older:
    /// that copy can hold amounts which the sender never had. It joins them.
    /// </summary>
    [Test]
    public Task A_copy_of_a_plain_value_is_joined_with_what_only_the_other_copy_holds(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode) => OneTurnAtATimeAsync(async () =>
    {
        var (sender, other) = (await OpenAsync(), await OpenAsync());
        await other.Root.ApplyCrdtDeltaAsync("m1", mode, ChangeBy(4));
        var batch = new StoryBatch(2);
        batch.Values["m1"] = await PlainAsync(mode, 2);
        Assert.That(await sender.PrepareAsync(batch), Is.True);
        await sender.DecideAsync(batch, committed: true);
        await sender.EndAsync(batch, logs: true);

        var row = (await sender.Leaves.Values.Single().Grain.GetRawEntryAsync("m1"))!.Value;
        using (LatticeCrdtJoinMergeContext.BeginScope())
            await CopyBatch.SendAsync(row, rows => other.Leaves.Values.Single().Grain.MergeManyAsync(rows));

        Assert.That(CounterLeaf(mode, undeclared: false).Decode((await other.Root.GetAsync("m1"))!), Is.EqualTo(6));

        async Task<StoryShard> OpenAsync()
        {
            var shard = new StoryShard(maxLeafKeys: 6, mode) { RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            return shard;
        }

        byte[] ChangeBy(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");
    });
}
