using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch is decided, and the leaf stops before it is told. The next opening puts the batch's value or delete above a change that was prepared before it
/// or beside it, and the key is written on (issue #7182).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The key holds after every later opening, and after a rebuild from the log, what it would hold had the leaf never stopped. In a story a small letter
    /// is a prepare and a capital one an end: of the batch that replaces the key (v), of an older change (a) and of a later one (b). s is a single change, w a
    /// plain value, c one that is
    /// written only if nothing has changed the key since it was read, x a delete, r a snapshot that is stored, p so many other writes that the next opening stores one. The leaf stops at '|'; v is decided at the first.
    /// </summary>
    [Test]
    public async Task What_is_written_on_a_row_that_an_opening_has_raised_is_still_there_after_the_next(
        [Values("one cluster", "the cluster has an id", "the tree declares its kind")] string part,
        [Values("a value", "a delete")] string replaces,
        [Values("s", "bB", "b|B", "ss", "sbB", "w", "ws", "x", "xs", "B", "sB", "Bs", "s|B", "wB", "xBs", "c", "cs", "sc", "bcB", "cbB")] string writes)
    {
        List<string> wrong = [];
        foreach (var story in Stories())
        {
            var right = await TellAsync(InTime(story), isInTime: true);
            var what = await TellAsync(story, isInTime: false);
            if (what != right)
                wrong.Add($"{story}: {what}, instead of {right}");
        }

        Assert.That(wrong, Is.Empty);

        static string InTime(string story) =>
            story[..story.IndexOf('|')].TrimEnd('p') + 'V' + string.Concat(story[story.IndexOf('|')..].Where(static step => step is not ('|' or 'V' or 'r' or 'p')));

        IEnumerable<string> Stories() =>
            from before in writes.Contains('B') && !writes.Contains('b') ? new[] { "vabA|", "vaAb|", "bvaA|", "vbaA|", "avbA|", "bavA|" } : ["vaA|", "avA|", "aAv|", "va|A", "av|A"]
            // Where the cluster has an id, as it always has in a declared tree, a value does not go above a newer row, but an opening has only the stamps
            // (documented).
            where part == "one cluster" || replaces == "a delete" || before.IndexOf('v') < before.IndexOf('a')
            // An older change that ends after the opening comes back over a delete in these trees, with a raised row or not. That is not looked at here.
            where before != "bvaA|" || replaces == "a value" || part == "one cluster"
            from told in new[] { "", "before", "after", "last" }
            from stores in new[] { "", "before", "after", "as it opens" }
            select (stores == "as it opens" ? before.Replace("|", "p|") : before) + (told == "before" ? "V" : "") + (stores == "before" ? "r" : "") + writes + (told == "after" ? "V" : "") + (stores == "after" ? "r" : "") + "|" + (told == "last" ? "V" : "");

        async Task<string> TellAsync(string story, bool isInTime)
        {
            var it = LeafWith(part);
            await it.OpenAsync();
            await it.GoOnAsync(1);
            var batches = "ABV".ToDictionary(name => name, _ => Guid.NewGuid());
            foreach (var step in story)
            {
                switch (step)
                {
                    case 'a': await StageOnAsync(it.Leaf.Grain, batches['A'], 2, it.Key); break;
                    case 'b': await StageOnAsync(it.Leaf.Grain, batches['B'], 8, it.Key); break;
                    case 'v' when replaces == "a delete": await StageDeleteAsync(it, batches['V'], it.Key); break;
                    case 'v': await StageWholeCounterAsync(it, batches['V'], 4); break;
                    case 's': await it.WriteAsync(it.Key, 16); break;
                    case 'w': await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("w", 32))); break;
                    case 'c': await WriteIfUnchangedAsync(); break;
                    case 'x': await it.Leaf.Grain.DeleteAsync(it.Key); break;
                    case 'p': await it.PadAsync(); break;
                    case 'r': await it.Leaf.Grain.CaptureSnapshotAsync(); break;
                    case '|':
                        it.Decide(batches['V']);
                        await OpenAsync();
                        break;
                    default: await it.CommitAsync(batches[step]); break;
                }
            }

            var read = $"{await it.ReadAsync(it.Key)}";
            if (isInTime)
                return read;
            await OpenAsync();
            var again = $"{await it.ReadAsync(it.Key)}";
            await RebuildAsync(it);
            var rebuilt = $"{await it.ReadAsync(it.Key)}";
            return read == again && read == rebuilt ? read : $"{read}, then {again}, rebuilt {rebuilt}";

            async Task WriteIfUnchangedAsync()
            {
                var seen = await it.Leaf.Grain.GetWithVersionAsync(it.Key);
                if (seen.Value is { } value)
                    Assert.That((await it.Leaf.Grain.SetIfVersionAsync(it.Key, GCounterState(("c", it.Decode(value) + 64)), seen.Version)).Success, Is.True);
                else
                    Assert.That((await it.Leaf.Grain.GetOrSetAsync(it.Key, GCounterState(("c", 64)))).ExistingValue, Is.Null);
            }

            Task OpenAsync()
            {
                it.Leaf.Crash();
                return it.Leaf.ActivateAsync();
            }
        }
    }

    /// <summary>The key moves to a new leaf after the opening. That leaf has the raised row in its own part of the log, or logs it before the change.</summary>
    [Test]
    public Task What_is_written_on_a_raised_row_is_still_there_once_the_key_has_moved(
        [Values("before the change", "after it", "before and after it")] string moves,
        [Values("a value", "a delete")] string replaces, [Values] bool isInBatch, [Values] bool keepsSnapshots) => OneTurnAtATimeAsync(async () =>
    {
        Assert.That(await TellAsync(stops: true), Is.EqualTo(await TellAsync(stops: false)));

        async Task<string> TellAsync(bool stops)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => keepsSnapshots || !stops ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined };
            var key = await OpenWithRowAsync(shard, "none", before: true);
            var value = new StoryBatch(4);
            value.Values[key] = replaces == "a delete" ? [] : GCounterState(("v", 4));
            if (replaces == "a delete")
                value.Deletes.Add(key);
            Assert.That(await shard.PrepareAsync(value), Is.True);
            await ChangeAsync(shard, key, "a", 2, isInBatch: true);
            await shard.DecideAsync(value, committed: true);
            if (stops)
                await OpenAllAsync(shard);
            else
                await shard.EndAsync(value, logs: true);
            if (moves != "after it")
                await MoveAsync(shard, key, "a0");
            await ChangeAsync(shard, key, "s", 16, isInBatch);
            if (moves != "before the change")
                await MoveAsync(shard, key, "m0");
            for (var i = 0; stops && i < 2; i++)
                await OpenAllAsync(shard);
            return await ReadAsync(shard, key);
        }

        static async Task ChangeAsync(StoryShard shard, string key, string name, int amount, bool isInBatch)
        {
            if (!isInBatch)
            {
                await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes(name, amount));
                return;
            }

            var batch = new StoryBatch(amount);
            batch.Changes[key] = (GCounterDeltaBytes(name, amount), LatticeMergeMode.GCounter);
            batch.Values[key] = GCounterState((name, amount));
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }
    });

    /// <summary>The change comes in a list: alone, among others, or in one that makes the leaf divide.</summary>
    [Test]
    public Task A_list_of_changes_on_a_raised_row_is_still_there_after_the_next_opening(
        [Values("alone", "among others", "and the leaf divides")] string how, [Values("a value", "a delete")] string replaces) => OneTurnAtATimeAsync(async () =>
    {
        Assert.That(await TellAsync(stops: true), Is.EqualTo(await TellAsync(stops: false)));

        async Task<string> TellAsync(bool stops)
        {
            var shard = new StoryShard(maxLeafKeys: how == "and the leaf divides" ? 6 : 64) { OnSave = () => LeafSnapshotSaveOutcome.Declined };
            var key = await OpenWithRowAsync(shard, "none", before: true);
            var value = new StoryBatch(4);
            value.Values[key] = replaces == "a delete" ? [] : GCounterState(("v", 4));
            if (replaces == "a delete")
                value.Deletes.Add(key);
            Assert.That(await shard.PrepareAsync(value), Is.True);
            var change = new StoryBatch(2);
            change.Changes[key] = (GCounterDeltaBytes("a", 2), LatticeMergeMode.GCounter);
            change.Values[key] = GCounterState(("a", 2));
            Assert.That(await shard.PrepareAsync(change), Is.True);
            await shard.DecideAsync(change, committed: true);
            await shard.EndAsync(change, logs: true);
            await shard.DecideAsync(value, committed: true);
            if (stops)
                await OpenAllAsync(shard);
            else
                await shard.EndAsync(value, logs: true);
            List<KeyValuePair<string, byte[]>> list = [new(key, GCounterDeltaBytes("s", 16))];
            for (var i = 0; how != "alone" && i < 6; i++)
                list.Insert(i % 2 == 0 ? 0 : list.Count, new($"{key}-{i}", GCounterDeltaBytes("s", 1)));
            await shard.Root.ApplyCrdtDeltaManyAsync(list, LatticeMergeMode.GCounter);
            for (var i = 0; stops && i < 2; i++)
                await OpenAllAsync(shard);
            return await ReadAsync(shard, key);
        }
    });

    /// <summary>
    /// The append of the row, or that of the change after it, fails: before it is in the log, or with only its answer lost. The change is refused then, and
    /// nothing of the key is lost, whether it is made again or not.
    /// </summary>
    [Test]
    public async Task A_raised_row_whose_append_fails_loses_nothing([Values(1, 2)] int fails, [Values] bool isLogged, [Values] bool isMadeAgain)
    {
        var it = LeafWith("one cluster");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        var (value, change) = (Guid.NewGuid(), Guid.NewGuid());
        await StageWholeCounterAsync(it, value, 4);
        await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        await it.CommitAsync(change);
        it.Decide(value);
        await OpenAsync();
        var log = it.Leaf.Writer!;
        var failed = new TaskCompletionSource();
        failed.SetException(new IOException("the append failed"));
        var first = fails == 2 ? log.HoldReplies = new() : null;
        if (fails == 1)
            FailNext();
        var write = it.WriteAsync(it.Key, 16);
        if (fails == 2)
        {
            FailNext();
            first!.SetResult();
        }

        Assert.That(async () => await write, Throws.InstanceOf<IOException>());
        (log.HoldAppends, log.HoldReplies) = (null, null);
        var isIn = fails == 2 && isLogged;
        if (isMadeAgain && !isIn)
            await it.WriteAsync(it.Key, 16);
        for (var i = 0; i < 3; i++)
        {
            await OpenAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(isIn || isMadeAgain ? 22 : 6), $"opening {i + 1}");
            Assert.That(it.Leaf.Grain.CacheForTest.GetMergeMode(it.Key), Is.EqualTo(LatticeMergeMode.GCounter), "it is still a counter");
        }

        void FailNext() => (log.HoldAppends, log.HoldReplies) = (isLogged ? null : failed, isLogged ? failed : null);

        Task OpenAsync()
        {
            it.Leaf.Crash();
            return it.Leaf.ActivateAsync();
        }
    }

    /// <summary>A plain write or a delete replaces the raised row and names nothing. Neither that nor an opening logs the row, and only the first change does.</summary>
    [Test]
    public async Task A_raised_row_is_logged_once_and_only_before_a_change([Values("changes", "plain write", "delete", "nothing", "plain write, then changes")] string then)
    {
        var it = LeafWith("one cluster");
        await it.OpenAsync();
        await it.GoOnAsync(1);
        var (value, change) = (Guid.NewGuid(), Guid.NewGuid());
        await StageWholeCounterAsync(it, value, 4);
        await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        await it.CommitAsync(change);
        it.Decide(value);
        it.Leaf.Crash();
        var before = Rows();
        await it.Leaf.ActivateAsync();
        Assert.That(Rows() - before, Is.Zero, "the opening");
        for (var i = 0; i < 3; i++)
        {
            if (then == "changes" || (i > 0 && then.EndsWith("then changes")))
                await it.WriteAsync(it.Key, 16);
            else if (then.StartsWith("plain write"))
                await it.Leaf.Grain.SetAsync(it.Key, GCounterState(("w", 32)));
            else if (then == "delete")
                await it.Leaf.Grain.DeleteAsync(it.Key);
        }

        Assert.That(Rows() - before, Is.EqualTo(then == "changes" ? 1 : 0));

        int Rows() => it.Leaf.Wal.Sum(static log => log.Records.Count(static record => record.IsRowLeftByCommit && record.TransactionId != Guid.Empty));
    }
}
