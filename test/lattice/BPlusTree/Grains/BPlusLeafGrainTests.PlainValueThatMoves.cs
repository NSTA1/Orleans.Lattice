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
    /// that ends at once. C is A over two shards, of which only the other one has logged the end. b opens such a change of x, v, w and u such a value, and x such a delete; B, V, W, U and X end them.
    /// O opens a batch on y that stays open. o opens every leaf, s after the first has stored a snapshot, D divides the last leaf, and E so that x moves again. In the end the whole log is
    /// read as a backup reads it, also if the moved rows name nothing and if all is as v10.6.0 logs it.
    /// </summary>
    [Test]
    public Task A_plain_value_that_moves_replaces_what_the_new_leaf_reads(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isDeclared, [Values(0, 1)] int partition, [Values(0, 1)] int openIn) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        foreach (var story in new[] { "APOoQoDo", "APOoQoaDo", "APOoQoDao", "APOoQoDDo", "APOoRoDo", "APOoAoDo", "APOoQsDo", "APoQoDo", "APOQoDo", "aPOoQoDo", "AQD", "aQD", "aAQD", "AQDa", "AQaD",
            "bBvVD", "bvVBD", "AbvVBD", "bvVDB", "CQD", "ACQD", "CQbDB",
            "bvwBVW", "bvwDBVW", "bvxDBVX", "bDvwBVW", "bDvxBVX", "bvDwBVW", "bvDxBVX", "bvwBVDW", "bvxBVDX", "bvwDBVWo", "bvxDBVXo", "bvwDBVoWo", "bvxDBoVXo", "bvwDoBVWo",
            "bvwDBVEWo", "bvxDBVEXo", "bvwDEBVWoo", "bvwDBEVWo", "AbvwDBVWo", "bvwuDBVWUo", "bvwDVBWo" })
        {
            // Where a tree declares its kind, the open leaf adds a change whose end only the other shard has logged on top until it opens again.
            if (isDeclared && story.IndexOfAny(['C', 'd', 'w', 'x']) >= 0)
                continue;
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
            Dictionary<char, StoryBatch> open = [];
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
                    case 'C' or 'b' or 'v' or 'w' or 'x' or 'u':
                        var later = open[step] = new StoryBatch(amount);
                        later.Values[x] = step == 'x' ? [] : await PlainAsync(mode, amount);
                        if (step == 'x')
                            later.Deletes.Add(x);
                        if (step is 'C' or 'b')
                            later.Changes[x] = (Change(amount), mode);
                        Assert.That(await shard.PrepareAsync(later), Is.True);
                        if (step != 'C')
                            break;
                        await shard.DecideAsync(later, committed: true);
                        await shard.Terminals.AppendAsync(new WalRecord
                        {
                            TreeId = MaterialiserTreeId, Op = MutationKind.TxCommit, Key = "1", ShardIndex = 1, TransactionId = later.Id, AtomicShardCount = 2,
                            Timestamp = HybridLogicalClock.Tick(await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(x))!.Value).Grain.GetClockAsync()),
                        });
                        want = (want ?? 0) + amount;
                        break;
                    case 'B' or 'V' or 'W' or 'X' or 'U':
                        var ends = open[char.ToLowerInvariant(step)];
                        await shard.DecideAsync(ends, committed: true);
                        await shard.EndAsync(ends, logs: true);
                        want = step switch { 'X' => null, 'B' => (want ?? 0) + Decode(ends.Values[x]), _ => Decode(ends.Values[x]) };
                        break;
                    case 'd':
                        await shard.Root.DeleteAsync(x);
                        want = null;
                        break;
                    case 'D' or 'E':
                        for (var leaves = shard.Leaves.Count; shard.Leaves.Count == leaves; filler++)
                            await FillAsync($"{(leaves == 1 ? 'a' : step == 'E' ? 'n' : 'r')}{filler:D2}");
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

            if (Backup() is var stored && stored != want)
                return $"{story}: expected {want}, was {stored} in a backup";
            // v10.6.0 leaves the row of a counter that a new leaf logs above a later value, too.
            if (story.IndexOfAny(['w', 'x']) >= 0)
                return null;
            foreach (var log in shard.Wal)
                log.Rewrite(static one => one is { IsMigrated: true, IsPrepared: false } ? one with { KnowsDeletes = false, BuildsOnDelete = null, DeleteScope = null, JoinedAs = null } : one);
            if (Backup() is var unnamed && unnamed != want)
                return $"{story}: expected {want}, was {unnamed} in a backup, of a row that names nothing";

            // v10.6.0 logs no row when a batch ends beside another. And a row has the stamp of the increase that made it, so the bytes decide which of the two stays.
            if (story.Contains('b') || story.LastIndexOf('a', story.LastIndexOf('D')) > story.LastIndexOf('Q'))
                return null;
            foreach (var log in shard.Wal)
                log.Rewrite(static one => one with { KnowsDeletes = false, BuildsOnDelete = null, DeleteScope = null, MatchedKeys = null, StagedAs = null });
            if (Backup() is var old && old != want)
                return $"{story}: expected {want}, was {old} in a backup, of a log as v10.6.0 writes it";
            return null;

            int? Backup() => FoldOf(shard.Wal, x, isDeclared ? "here" : null) is { } value ? Decode(value) : null;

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

    /// <summary>What a backup shows of <paramref name="key"/> that reads the log from its start, as <see cref="SnapshotLeafGrain"/> does it.</summary>
    private static byte[]? FoldOf(IReadOnlyList<GrowingWal> logs, string key, string? clusterId, IEnumerable<int>? order = null)
    {
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new(), localOriginClusterId: clusterId) { Shard = 0 };
        List<LatticeMutation> deferred = [];
        foreach (var partition in order ?? Enumerable.Range(0, logs.Count))
        {
            foreach (var entry in logs[partition].Entries)
            {
                if (SnapshotProjectionFolder.IsDeferredKind(entry.Mutation.Kind))
                    deferred.Add(entry.Mutation);
                else
                    folder.Apply(entry.Mutation, partition, entry.Offset);
            }
        }

        folder.CancelChangesBeforeDeletesOf(deferred);
        foreach (var record in folder.InApplyOrder(deferred))
            folder.Apply(record);
        return folder.Entries.TryGetValue(key, out var row) && row is { IsTombstone: false, Value: { } value } ? value : null;
    }
}
