using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf divides while a batch is open on keys that move, and a batch that had ended before added to a counter that was replaced since.
    /// The new leaf opens again and again. What the ended batch added does not come back, and what the open one changes is never lost:
    /// its end does not say what that was, so only the prepare in the log does.
    /// </summary>
    [Test]
    public Task A_new_leaf_passes_over_what_was_settled_before_its_birth_and_nothing_else(
        [Values("nothing", "a snapshot", "a snapshot of an older silo", "a row of an older silo", "a snapshot and a row of an older silo",
            "a snapshot after an opening", "a snapshot of an older silo after an opening",
            "the first call is lost", "the division is resumed", "a second division", "a second division after an opening", "a rebuild", "a donor of an older silo")] string between,
        [Values] bool endsAreTrimmed,
        [Values("older", "younger", "none")] string open,
        [Values] bool commits) => PassesOverWhatWasSettledAsync(between, endsAreTrimmed, open, commits, storeRefuses: false);

    /// <summary>The same if the store takes none of the new leaf's snapshots, so that it goes by its row each time, which is stored as it changes.</summary>
    [Test]
    public Task A_new_leaf_without_a_snapshot_passes_over_what_was_settled_before_its_birth_and_nothing_else(
        [Values("nothing", "the division is resumed", "a second division", "a second division after an opening")] string between,
        [Values] bool endsAreTrimmed, [Values("older", "younger", "none")] string open, [Values] bool commits) =>
        PassesOverWhatWasSettledAsync(between, endsAreTrimmed, open, commits, storeRefuses: true);

    private static Task PassesOverWhatWasSettledAsync(string between, bool endsAreTrimmed, string open, bool commits, bool storeRefuses) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6)
        {
            RowInterval = storeRefuses ? static () => TimeSpan.Zero : static () => TimeSpan.FromHours(1),
            EndsBringChanges = false,
            OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept,
        };
        await shard.OpenRootAsync();
        var (replaced, waiting) = (KeyIn('m', 1 - EndsPartition), KeyIn('n', 1 - EndsPartition));
        foreach (var other in new[] { "a10", "a20", "z10", "z20" })
            await shard.Root.SetAsync(other, Encoding.UTF8.GetBytes(other));
        var donor = shard.Leaves.Values.Single();
        var third = new StoryBatch(8);
        await ChangeAsync(third, waiting, 8);
        if (open == "older")
            Assert.That(await shard.PrepareAsync(third), Is.True);
        var old = new StoryBatch(1);
        await ChangeAsync(old, replaced, 1);
        await RunAsync(old);
        var value = new StoryBatch(2);
        value.Values[replaced] = Joined(null, GCounterDeltaBytes("r2", 2));
        await RunAsync(value);
        if (open == "younger")
        {
            await ChangeAsync(third, replaced, 16);
            Assert.That(await shard.PrepareAsync(third), Is.True);
        }

        if (between == "a donor of an older silo")
            donor.Row.LowKeyInclusive = "a";
        if (between is "the first call is lost" or "the division is resumed")
            shard.Cut(between == "the first call is lost" ? 0 : 1, null);
        await WriteUntilAsync(() => shard.Leaves.Count > 1);
        shard.Heal();
        await WriteUntilAsync(() => donor.Row.HighKeyExclusive is not null);
        refuses = storeRefuses;
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(replaced))!.Value);
        Assert.That(born, Is.Not.SameAs(donor));
        if (endsAreTrimmed)
            shard.Trim(EndsPartition);

        var isKnown = between is not ("the first call is lost" or "a donor of an older silo") && !between.Contains("of an older silo");
        if (between.StartsWith("a snapshot") && between.EndsWith("an opening"))
            await OpenAsync();
        switch (between)
        {
            case "a snapshot" or "a snapshot after an opening":
                await born.Grain.CaptureSnapshotAsync();
                break;
            case "a snapshot of an older silo" or "a snapshot of an older silo after an opening":
                await born.Grain.CaptureSnapshotAsync();
                ForgetInSnapshot();
                break;
            case "a row of an older silo":
                ForgetInRow();
                break;
            case "a snapshot and a row of an older silo":
                await born.Grain.CaptureSnapshotAsync();
                ForgetInSnapshot();
                ForgetInRow();
                break;
            case "a second division" or "a second division after an opening":
                if (between.EndsWith("opening"))
                    await OpenAsync();
                for (var i = 0; i < 8 && born.Row.HighKeyExclusive is null; i++)
                    await shard.Root.SetAsync($"l{i}", [1]);
                Assert.That(born.Row.HighKeyExclusive, Is.Not.Null, "it divided");
                break;
            case "a rebuild":
                await born.Grain.RebuildProjectionFromWalAsync();
                break;
        }

        for (var openings = 0; openings < 3; openings++)
        {
            await OpenAsync();
            await JudgeAsync($"after opening {openings}", isDone: false);
        }

        if (open == "none")
            return;
        await shard.DecideAsync(third, commits);
        await OpenAsync();
        // A snapshot from right after the birth claims the open prepare, which the donor still holds. Until the end comes a read is refused, or shows
        // what the key had before if the names are gone.
        if (!between.StartsWith("a snapshot") || between.EndsWith("an opening"))
        {
            try
            {
                await JudgeAsync("decided", commits);
            }
            catch (StaleShardRoutingException) when (storeRefuses)
            {
                // The leaf waits for the end, since its row stands behind the prepare.
            }
        }

        await shard.EndAsync(third, logs: true);
        await JudgeAsync("ended", commits);
        await OpenAsync();
        await JudgeAsync("opened after the end", commits);

        void ForgetInSnapshot() => (born.Stored!.SettledAtBirth, born.Stored.BatchesOpenElsewhere, born.Stored.StampsOfBatchesOpenElsewhere) = (null, null, null);

        void ForgetInRow() => (born.Row.SettledAtBirth, born.Row.BatchesOpenAtBirth, born.Row.LogEndsAtBirth, born.Row.BirthReadPositions) = (null, null, null, null);

        async Task JudgeAsync(string when, bool isDone)
        {
            var rest = isDone && open == "younger" ? 16 : 0;
            Assert.That(await HeldAsync(replaced), isKnown ? Is.EqualTo(2 + rest) : Is.EqualTo(2 + rest).Or.EqualTo(3 + rest), $"replaced, {when}");
            Assert.That(await HeldAsync(waiting), Is.EqualTo(isDone ? 8 : 0), $"waiting, {when}");
        }

        async Task<int> HeldAsync(string key) => await shard.Root.GetAsync(key) is { } held ? int.Parse(Held(held, "new counter")!) : 0;

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values.Where(leaf => leaf != donor).ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }

        async Task ChangeAsync(StoryBatch batch, string key, int amount)
        {
            var delta = GCounterDeltaBytes($"r{amount}", amount);
            batch.Changes[key] = (delta, LatticeMergeMode.GCounter);
            batch.Values[key] = Joined(await shard.Root.GetAsync(key), delta);
        }

        async Task RunAsync(StoryBatch batch)
        {
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        async Task WriteUntilAsync(Func<bool> isDone)
        {
            for (var i = 0; i < 12 && !isDone(); i++)
            {
                try
                {
                    await shard.Root.SetAsync($"a0{i}", [5]);
                }
                catch (IOException)
                {
                }
            }

            Assert.That(isDone(), Is.True, "divided");
        }
    });

    /// <summary>
    /// A batch is open on a key that moves. The new leaf reads its prepare again and applies the change when the batch ends, but the store
    /// takes no snapshot of it. The leaf's row says up to where all but the batches it names were settled at the birth. So this one has to
    /// stay in there although it is over, or the next opening passes its change over (issue #7131).
    /// </summary>
    [Test]
    public Task A_new_leaf_keeps_the_change_of_a_batch_from_before_its_birth_when_it_opens_after_the_end(
        [Values] bool commits, [Values] bool isPlainValue, [Values] bool readsAgain, [Values] bool snapshotAfterEnd, [Values("no more", "the key stays", "the key moves on")] string divides) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept };
        await shard.OpenRootAsync();
        foreach (var other in new[] { "a1", "a2", "a3", "z1", "z2" })
            await shard.Root.SetAsync(other, [1]);
        var donor = shard.Leaves.Values.Single();
        refuses = true;
        var before = await PrepareAsync(1, isPlainValue);
        for (var i = 0; shard.Leaves.Count == 1 && i < 9; i++)
            await shard.Root.SetAsync($"b{i}", [1]);
        var born = shard.Leaves.Values.Single(leaf => leaf != donor);
        var after = await PrepareAsync(2);
        for (var i = 0; readsAgain && i < 2; i++)
            await born.Grain.DriveStarvedCheckpointAsync();
        await EndAsync(before, commits);
        await EndAsync(after, committed: true);
        await born.Grain.DriveStarvedCheckpointAsync();
        Assert.That((born.Stored, born.Row.SettledAtBirth is not null), Is.EqualTo(((LeafSnapshotBlob?)null, true)), "precondition: it can only go by its row");
        if (snapshotAfterEnd)
        {
            refuses = false;
            await born.Grain.CaptureSnapshotAsync();
            Assert.That(born.Stored, Is.Not.Null, "precondition: the store took it");
            if (commits || readsAgain)
                Assert.That(born.Stored!.BatchesOpenElsewhere, Is.Null, "nobody waits for a batch that is over");
        }

        if (divides != "no more")
        {
            for (var i = 0; i < 9 && born.Row.HighKeyExclusive is null; i++)
                await shard.Root.SetAsync(divides == "the key stays" ? $"x{i}" : $"m1{i}", [1]);
            Assert.That(born.Row.HighKeyExclusive is { } end && string.CompareOrdinal(end, KeyThatMoves) <= 0, Is.EqualTo(divides == "the key moves on"), "precondition: it divided there");
            if (commits || readsAgain)
                Assert.That(shard.Leaves.Values.Last().Row.SettledAtBirth, Is.Not.Null, "a batch that is over does not keep it from telling what was settled");
        }

        for (var openings = 0; openings < 3; openings++)
        {
            Assert.That(Held(await shard.Root.GetAsync(KeyThatMoves), "known counter"), Is.EqualTo(commits ? "3" : "2"), $"after {openings} openings");
            foreach (var leaf in shard.Leaves.Values)
                leaf.Crash();
        }

        async Task<StoryBatch> PrepareAsync(int amount, bool isPlain = false)
        {
            var batch = new StoryBatch(amount);
            batch.Values[KeyThatMoves] = GCounterState(($"b{amount}", amount));
            if (!isPlain)
                batch.Changes[KeyThatMoves] = (GCounterDeltaBytes($"b{amount}", amount), LatticeMergeMode.GCounter);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            return batch;
        }

        async Task EndAsync(StoryBatch batch, bool committed)
        {
            await shard.DecideAsync(batch, committed);
            await shard.EndAsync(batch, logs: true);
        }
    });

    /// <summary>
    /// Two batches are open on a key that moves, and the later one needs the first one's prepare: it tells the leaf that the row which the donor has
    /// passed on for the first is older than what the later one writes. So the first has to be read again as long as that row is in the log,
    /// or the later one is lost although it is confirmed and all of it is in the log (issue #7131). The store takes no snapshot of the new leaf.
    /// </summary>
    [Test]
    public Task A_new_leaf_reads_a_prepare_from_before_its_birth_again_for_the_batch_that_came_after_it(
        [Values("a value", "a delete", "a change")] string later, [Values] bool landsFirst, [Values] bool sharesTheLog) => OneTurnAtATimeAsync(async () =>
    {
        var key = KeyIn('m', sharesTheLog ? EndsPartition : 1 - EndsPartition);
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept };
        await shard.OpenRootAsync();
        foreach (var other in new[] { "b10", "z20", "z21" })
            await shard.Root.SetAsync(other, [1]);
        refuses = true;
        var first = await PrepareAsync("first", 2, "a change");
        var second = await PrepareAsync("second", 4, later);
        for (var i = 0; i < 8; i++)
            await shard.Root.SetAsync($"a{i:D2}", [1]);
        Assert.That(shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Row.BatchesOpenAtBirth, Has.Length.EqualTo(2), "precondition: it is born beside both");

        await shard.DecideAsync(first, committed: true);
        var end = await shard.EndAsync(first, logs: false);
        var (log, place) = (shard.Wal[EndsPartition], shard.Wal[EndsPartition].NewestOffset + 1);
        log.HoldOpen(place);
        log.GrowTo(place);
        await shard.DecideAsync(second, committed: true);
        await shard.EndAsync(second, logs: true);
        await OpenAsync();
        if (landsFirst)
            await LandAsync();
        var third = await PrepareAsync("third", 1, "a change");
        await shard.DecideAsync(third, committed: true);
        await shard.EndAsync(third, logs: true);
        if (!landsFirst)
            await LandAsync();

        foreach (var leaf in shard.Leaves.Values)
            await leaf.Grain.ReadLogForADeleteForTestAsync();
        var right = later switch { "a value" => "5", "a delete" => "1", _ => "7" };
        for (var openings = 0; openings < 3; openings++)
        {
            Assert.That(Held(await shard.Root.GetAsync(key), "known counter"), Is.EqualTo(right), $"after {openings} openings");
            await OpenAsync();
        }

        async Task<StoryBatch> PrepareAsync(string name, int amount, string what)
        {
            var batch = new StoryBatch(amount);
            batch.Values[key] = what == "a delete" ? [] : GCounterState((name, amount));
            if (what == "a delete")
                batch.Deletes.Add(key);
            if (what == "a change")
                batch.Changes[key] = (GCounterDeltaBytes(name, amount), LatticeMergeMode.GCounter);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            return batch;
        }

        async Task LandAsync()
        {
            log.Land(place, WalRecordConverter.FromWalRecord(end!.Value));
            await shard.Registry.ForgetAsync(first.Id);
        }

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values)
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }
    });

    /// <summary>
    /// The name of a batch that is over stays in the row, and an opening without a snapshot takes it for open until it finds the end in the log. The end can be
    /// gone by then, and the registry has forgotten the batch. The key has to be there for every call all the same.
    /// </summary>
    [Test]
    public Task A_key_is_not_held_back_by_the_name_of_a_batch_that_is_over(
        [Values] bool commits, [Values] bool readsAgain, [Values("as far as the leaves allow", "past the end")] string trimmed, [Values("read", "scan", "change", "write", "delete", "batch")] string call) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        foreach (var other in new[] { KeyIn('a', 1 - EndsPartition), "a2", "a3", KeyIn('y', 1 - EndsPartition), KeyIn('z', 1 - EndsPartition) })
            await shard.Root.SetAsync(other, [1]);
        var donor = shard.Leaves.Values.Single();
        refuses = true;
        var batch = new StoryBatch(1);
        batch.Changes[key] = (GCounterDeltaBytes("b", 1), LatticeMergeMode.GCounter);
        batch.Values[key] = GCounterState(("b", 1));
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        for (var i = 0; shard.Leaves.Count == 1 && i < 9; i++)
            await shard.Root.SetAsync($"b{i}", [1]);
        var born = shard.Leaves.Values.Single(leaf => leaf != donor);
        for (var i = 0; readsAgain && i < 2; i++)
            await born.Grain.DriveStarvedCheckpointAsync();
        await shard.DecideAsync(batch, commits);
        await shard.EndAsync(batch, logs: true);
        await born.Grain.DriveStarvedCheckpointAsync();
        Assert.That((born.Stored, born.Row.BatchesOpenAtBirth?.Length), Is.EqualTo(((LeafSnapshotBlob?)null, (int?)1)), "precondition: it goes by its row, which has the name");
        refuses = false;
        await donor.Grain.CaptureSnapshotAsync();
        await donor.Grain.DriveStarvedCheckpointAsync();
        await donor.Grain.CaptureSnapshotAsync();
        refuses = true;
        shard.Trim();
        Assert.That(shard.Wal[1 - EndsPartition].TrimWatermark, Is.Not.Null, "precondition: the prepare is gone");
        if (trimmed == "past the end")
            shard.Wal[EndsPartition].TrimThrough(shard.Wal[EndsPartition].NewestOffset);
        shard.Clock.Advance(new LatticeOptions().TxDecisionRetention + TimeSpan.FromMinutes(1));
        born.Crash();

        var expected = commits ? 1 : 0;
        switch (call)
        {
            case "scan":
                var page = await shard.Root.GetSortedEntriesBatchAsync(null, null, 100, null);
                Assert.That(page.Entries.Select(static entry => entry.Key), commits ? Has.Member(key) : Has.No.Member(key));
                break;
            case "change":
                await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("c", 2));
                expected += 2;
                break;
            case "write":
                await shard.Root.SetAsync(key, GCounterState(("w", 4)));
                expected = 4;
                break;
            case "delete":
                await shard.Root.DeleteAsync(key);
                expected = 0;
                break;
            case "batch":
                var next = new StoryBatch(8);
                next.Changes[key] = (GCounterDeltaBytes("n", 8), LatticeMergeMode.GCounter);
                next.Values[key] = GCounterState(("n", 8));
                Assert.That(await shard.PrepareAsync(next), Is.True);
                await shard.DecideAsync(next, committed: true);
                await shard.EndAsync(next, logs: true);
                expected += 8;
                break;
        }

        for (var openings = 0; openings < 2; openings++)
        {
            Assert.That(Held(await shard.Root.GetAsync(key), "known counter") ?? "0", Is.EqualTo($"{expected}"), $"after {openings} openings more");
            born.Crash();
        }
    });

    /// <summary>
    /// A change and a batch that writes or deletes its key are open while the key moves, and it moves once more. The change ends in between (B), so
    /// no name tells the last leaf of it, and that leaf needs its prepare for the batch that is still open (V). E is the second division, S a
    /// snapshot of every leaf, and | an opening (issue #7131).
    /// </summary>
    [Test]
    public Task A_leaf_that_a_second_division_makes_reads_what_an_open_batch_needs(
        [Values("BEV", "|BEV", "B|EV", "BE|V", "BSEV", "SBSEV", "BS|EV", "BSE|V", "EBV")] string story, [Values] bool isDelete, [Values] bool commits) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        foreach (var other in new[] { "b10", "z20", "z21" })
            await shard.Root.SetAsync(other, [1]);
        refuses = true;
        var change = new StoryBatch(2);
        change.Changes[key] = (GCounterDeltaBytes("change", 2), LatticeMergeMode.GCounter);
        change.Values[key] = GCounterState(("change", 2));
        Assert.That(await shard.PrepareAsync(change), Is.True);
        var later = new StoryBatch(4);
        later.Values[key] = isDelete ? [] : GCounterState(("later", 4));
        if (isDelete)
            later.Deletes.Add(key);
        Assert.That(await shard.PrepareAsync(later), Is.True);
        await DivideAsync("a0");
        foreach (var step in story)
        {
            switch (step)
            {
                case 'B': await EndAsync(change, committed: true); break;
                case 'V': await EndAsync(later, commits); break;
                case 'E': await DivideAsync("m0"); break;
                case '|': await OpenAsync(); break;
                case 'S':
                    refuses = false;
                    foreach (var leaf in shard.Leaves.Values)
                        await leaf.Grain.CaptureSnapshotAsync();
                    refuses = true;
                    break;
            }
        }

        // What the open leaf shows can differ, since the key has moved between prepare and end (issue #7182). The log puts that right.
        for (var openings = 1; openings < 4; openings++)
        {
            await OpenAsync();
            Assert.That(Held(await shard.Root.GetAsync(key), "known counter"), Is.EqualTo(commits ? isDelete ? null : "4" : "2"), $"after {openings} openings");
        }

        async Task EndAsync(StoryBatch batch, bool committed)
        {
            await shard.DecideAsync(batch, committed);
            await shard.EndAsync(batch, logs: true);
        }

        async Task DivideAsync(string below)
        {
            var from = await shard.Root.GetLeafIdForKeyAsync(key);
            for (var i = 0; i < 9 && await shard.Root.GetLeafIdForKeyAsync(key) == from; i++)
                await shard.Root.SetAsync($"{below}{i}", [1]);
            Assert.That(await shard.Root.GetLeafIdForKeyAsync(key), Is.Not.EqualTo(from), "precondition: the key moved");
        }

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values)
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }
    });

    /// <summary>
    /// As before, but a plain write has replaced the change before the key moves again. Then the batch that is still open has no use for the
    /// prepare, and the change must not come back when that batch aborts (issue #7131).
    /// </summary>
    [Test]
    public Task A_replaced_change_does_not_come_back_for_a_batch_that_is_open(
        [Values] bool isDelete, [Values] bool commits, [Values] bool snapshotFirst, [Values] bool inBatch, [Values] bool trims) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        foreach (var other in new[] { "b10", "z20", "z21" })
            await shard.Root.SetAsync(other, [1]);
        var change = new StoryBatch(2);
        change.Changes[key] = (GCounterDeltaBytes("change", 2), LatticeMergeMode.GCounter);
        change.Values[key] = GCounterState(("change", 2));
        Assert.That(await shard.PrepareAsync(change), Is.True);
        var waits = new StoryBatch(4);
        waits.Values[key] = isDelete ? [] : GCounterState(("waits", 4));
        if (isDelete)
            waits.Deletes.Add(key);
        Assert.That(await shard.PrepareAsync(waits), Is.True);
        await DivideAsync("a0");
        await EndAsync(change, committed: true);
        if (inBatch)
        {
            var value = new StoryBatch(8);
            value.Values[key] = GCounterState(("written", 8));
            Assert.That(await shard.PrepareAsync(value), Is.True);
            await EndAsync(value, committed: true);
        }
        else
        {
            await shard.Root.SetAsync(key, GCounterState(("written", 8)));
        }

        if (snapshotFirst)
            await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.CaptureSnapshotAsync();
        await DivideAsync("m0");
        var newest = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That((newest.Row.BatchesOpenAtBirth ?? []).Where(static named => named.HasEnded), Is.Empty);
        if (trims)
            shard.Trim(EndsPartition);
        for (var openings = 0; openings < 4; openings++)
        {
            Assert.That(Held(await shard.Root.GetAsync(key), "known counter"), Is.EqualTo("8"), $"after {openings} openings");
            if (openings == 1)
                await EndAsync(waits, commits);
            foreach (var leaf in shard.Leaves.Values)
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }

        async Task EndAsync(StoryBatch batch, bool committed)
        {
            await shard.DecideAsync(batch, committed);
            await shard.EndAsync(batch, logs: true);
        }

        async Task DivideAsync(string below)
        {
            var from = await shard.Root.GetLeafIdForKeyAsync(key);
            for (var i = 0; i < 9 && await shard.Root.GetLeafIdForKeyAsync(key) == from; i++)
                await shard.Root.SetAsync($"{below}{i}", [1]);
            Assert.That(await shard.Root.GetLeafIdForKeyAsync(key), Is.Not.EqualTo(from), "precondition: the key moved");
        }
    });

    /// <summary>
    /// Changes that were prepared before a batch that is still open are confirmed first, more of them than the new leaf's row has room for. With one too many the birth names none
    /// of them, and says nothing of that partition of the log. A silo of v10.6.0 that writes the new leaf's row drops all of it. The batch's value counts
    /// in each case (issue #7131). The prepares have the stamps that a leaf of v10.6.0 gives them while its clock is ahead, one step apart. The changes end in
    /// the opposite order, so the second end brings the row above the open prepare. The change that ended first needs no name. With the stamps of this build none needs one,
    /// so the case of a plain value has none.
    /// </summary>
    [Test]
    public Task A_leaf_that_cannot_name_all_that_an_open_batch_needs_says_nothing_of_that_partition(
        [Values("they fit", "one too many", "they fit, and an older silo writes the row")] string names, [Values] bool isDelete, [Values] bool commits) => OneTurnAtATimeAsync(async () =>
    {
        var fits = names != "one too many";
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = Enumerable.Range(100, 100).Select(static i => $"m{i}{new string('x', 1_000)}")
            .First(static key => WalPartitionHash.Compute(key, 2) == 1 - EndsPartition);
        foreach (var other in new[] { "b10", "z20", "z21" })
            await shard.Root.SetAsync(other, [1]);
        await RunAsync(await PrepareAsync("first", 1), commits: true);
        var room = BPlusLeafGrain.MaxSettledChangeBytesAtBirth / (36 + (sizeof(char) * key.Length));
        List<StoryBatch> older = [];
        for (var i = 0; i < (fits ? room : room + 1) + 1; i++)
        {
            using (StampOfV1060Leaf(isDelete, i))
                older.Add(await PrepareAsync($"r{i}", 1));
        }

        var waits = new StoryBatch(99);
        waits.Values[key] = isDelete ? [] : GCounterState(("waits", 1_000));
        if (isDelete)
            waits.Deletes.Add(key);
        using (StampOfV1060Leaf(isDelete, older.Count))
            Assert.That(await shard.PrepareAsync(waits), Is.True);
        await DivideAsync("a0");
        foreach (var change in older.AsEnumerable().Reverse())
            await RunAsync(change, commits: true);
        await DivideAsync("m0");

        var newest = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(newest.Row.BatchesOpenAtBirth!.Count(static named => named.HasEnded), Is.EqualTo(isDelete && fits ? room : 0));
        Assert.That(newest.Row.SettledAtBirth![1 - EndsPartition], fits || !isDelete ? Is.GreaterThanOrEqualTo(0) : Is.EqualTo(-1));
        shard.Trim(EndsPartition);
        if (names.EndsWith("writes the row"))
            (newest.Row.BatchesOpenAtBirth, newest.Row.SettledAtBirth, newest.Row.SettledChangesAtBirth) = (null, null, null);
        await OpenAsync();
        await RunAsync(waits, commits);
        for (var openings = 0; openings < 3; openings++)
        {
            await OpenAsync();
            Assert.That(Held(await shard.Root.GetAsync(key), "known counter"), Is.EqualTo(!commits ? $"{older.Count + 1}" : isDelete ? null : "1000"), $"after {openings + 1} openings");
        }

        async Task<StoryBatch> PrepareAsync(string name, int amount)
        {
            var change = new StoryBatch(amount);
            change.Changes[key] = (GCounterDeltaBytes(name, amount), LatticeMergeMode.GCounter);
            change.Values[key] = GCounterState((name, amount));
            Assert.That(await shard.PrepareAsync(change), Is.True);
            return change;
        }

        async Task RunAsync(StoryBatch batch, bool commits)
        {
            await shard.DecideAsync(batch, commits);
            await shard.EndAsync(batch, logs: true);
        }

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values)
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }

        async Task DivideAsync(string below)
        {
            var from = await shard.Root.GetLeafIdForKeyAsync(key);
            for (var i = 0; i < 9 && await shard.Root.GetLeafIdForKeyAsync(key) == from; i++)
                await shard.Root.SetAsync($"{below}{i}", [1]);
            Assert.That(await shard.Root.GetLeafIdForKeyAsync(key), Is.Not.EqualTo(from), "precondition: the key moved");
        }
    });

    /// <summary>
    /// The same for a snapshot: it names as many changes that an open batch needs as its limit says, or none of them and that there are more. A leaf
    /// that has opened from it divides, and the next one takes in what it reads of that partition. The batch's value counts (issue #7131).
    /// </summary>
    [Test]
    public Task A_snapshot_that_cannot_name_all_that_an_open_batch_needs_says_so(
        [Values] bool fits, [Values] bool isDelete, [Values] bool commits, [Values] bool movesOn) => OneTurnAtATimeAsync(async () =>
    {
        var refuses = false;
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), OnSave = () => refuses ? LeafSnapshotSaveOutcome.Declined : LeafSnapshotSaveOutcome.Kept };
        await shard.OpenRootAsync();
        var key = KeyIn('m', 1 - EndsPartition);
        foreach (var other in new[] { "b10", "z20", "z21" })
            await shard.Root.SetAsync(other, [1]);
        await shard.Root.SetAsync(key, GCounterState(("first", 1)));
        await DivideAsync("a0");
        var count = BPlusLeafGrain.MaxSettledChangesInSnapshot + (fits ? 0 : 1) + 1;
        List<StoryBatch> older = [];
        for (var i = 1; i <= count; i++)
        {
            var change = new StoryBatch(i);
            change.Changes[key] = (GCounterDeltaBytes("older", i), LatticeMergeMode.GCounter);
            change.Values[key] = GCounterState(("older", i));
            using (StampOfV1060Leaf(isDelete, i))
                Assert.That(await shard.PrepareAsync(change), Is.True);
            older.Add(change);
        }

        var waits = new StoryBatch(9_999);
        waits.Values[key] = isDelete ? [] : GCounterState(("waits", 5_000));
        if (isDelete)
            waits.Deletes.Add(key);
        using (StampOfV1060Leaf(isDelete, count + 1))
            Assert.That(await shard.PrepareAsync(waits), Is.True);
        foreach (var change in older.AsEnumerable().Reverse())
            await EndAsync(change, committed: true);

        var born = await LeafAsync();
        await born.Grain.CaptureSnapshotAsync();
        refuses = true;
        Assert.That((born.Stored!.SettledChangesInRows ?? []).Count(named => named.Key == key), Is.EqualTo(!isDelete ? 0 : fits ? count - 1 : 1));
        Assert.That((born.Stored.SettledChangesInRows ?? []).Any(static named => named.Batch == Guid.Empty), Is.EqualTo(isDelete && !fits));
        // Then the leaf reads none of the prepares when it opens, and has the names alone.
        if (movesOn)
            await born.Grain.DriveStarvedCheckpointAsync();
        born.Crash();
        await shard.ReopenAsync(born);
        await DivideAsync("m0");
        // Not even as many as the snapshot can name fit into a birth.
        var newest = await LeafAsync();
        Assert.That(newest.Row.BatchesOpenAtBirth!.Count(static named => named.HasEnded), Is.Zero);
        Assert.That(newest.Row.SettledAtBirth?[1 - EndsPartition] ?? -1, isDelete ? Is.EqualTo(-1) : Is.GreaterThanOrEqualTo(0));
        shard.Trim(EndsPartition);
        newest.Crash();
        await shard.ReopenAsync(newest);
        await EndAsync(waits, commits);
        for (var openings = 0; openings < 2; openings++)
        {
            newest.Crash();
            await shard.ReopenAsync(newest);
            Assert.That(Held(await shard.Root.GetAsync(key), "known counter"), Is.EqualTo(!commits ? $"{count + 1}" : isDelete ? null : "5000"), $"after {openings + 1} openings");
        }

        async Task<DeferredWorkLeaf> LeafAsync() => shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);

        async Task EndAsync(StoryBatch batch, bool committed)
        {
            await shard.DecideAsync(batch, committed);
            await shard.EndAsync(batch, logs: true);
        }

        async Task DivideAsync(string below)
        {
            var from = await LeafAsync();
            for (var i = 0; i < 9 && await LeafAsync() == from; i++)
                await shard.Root.SetAsync($"{below}{i}", [1]);
            Assert.That(await LeafAsync(), Is.Not.SameAs(from), "precondition: the key moved");
        }
    });

    /// <summary>
    /// A counter is changed beside a batch that writes it as a plain value, and then the key moves. The new leaf's birth says what stays when the batch ends, up to a
    /// limit for all keys together. One that does not fit keeps what it has, and the value is lost as in v10.6.0, unless the leaf
    /// opens before that and finds all of it in the log (issue #7131).
    /// </summary>
    [Test]
    public Task A_new_leaf_is_told_what_stays_once_a_batch_ends_as_far_as_it_fits([Values(0, 1, 2)] int fitting, [Values] bool opens) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        foreach (var other in new[] { "b10", "z20", "z21" })
            await shard.Root.SetAsync(other, [1]);
        string[] keys = ["m1", "m2"];
        var padding = new string('x', BPlusLeafGrain.MaxSettledChangeBytesAtBirth / (fitting + 1));
        var batch = new StoryBatch(1);
        foreach (var key in keys)
            batch.Values[key] = GCounterState(("value", 4));
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        foreach (var key in keys)
            await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes($"beside{padding}", 2));
        for (var i = 0; i < 9 && shard.Leaves.Count == 1; i++)
            await shard.Root.SetAsync($"a{i}", [1]);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync("m1"))!.Value);
        Assert.That(born.Row.BatchesOpenAtBirth!.Count(static open => open.OnRow is not null), Is.EqualTo(fitting));

        if (opens)
        {
            born.Crash();
            await shard.ReopenAsync(born);
        }

        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        List<int?> read = [];
        foreach (var key in keys)
            read.Add((int?)((GCounter)CrdtShape.ForGCounter().DeserializeState((await shard.Root.GetAsync(key))!)).Value);
        var right = opens ? 2 : fitting;
        Assert.That(read, Is.EquivalentTo(Enumerable.Repeat<int?>(6, right).Concat(Enumerable.Repeat<int?>(2, 2 - right))));
    });

    /// <summary>
    /// Stamps one step apart, as a leaf of v10.6.0 gives them to prepares while its clock is ahead of the wall clock. Only a delete keeps its mark with a stamp from outside,
    /// so what a plain value waits for has the stamps of this build.
    /// </summary>
    private static IDisposable? StampOfV1060Leaf(bool isDelete, int number) => isDelete
        ? LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.UtcDateTime.Date.AddDays(1).Ticks, Counter = number }) : null;

    /// <summary>
    /// Which prepares a leaf passes over that knows up to where all batches but the named ones were settled at its birth: only a
    /// change its own shard has logged, no higher than that, by a batch that is not named for the key.
    /// </summary>
    [TestCase("an ended batch", true)]
    [TestCase("an ended batch of another cluster", true)]
    [TestCase("an ended batch, just at the position", true)]
    [TestCase("a batch above the position", false)]
    [TestCase("a batch of another shard", false)]
    [TestCase("a batch that is named", false)]
    [TestCase("a batch that is named for another key", true)]
    [TestCase("a batch that is marked later", false)]
    [TestCase("an ended batch, but the position is missing", false)]
    [TestCase("an ended batch, but the names came from elsewhere", false)]
    public async Task A_leaf_passes_over_only_what_its_birth_says_was_settled(string which, bool isPassedOver)
    {
        var key = KeyIn('m', 1 - EndsPartition);
        var batch = Guid.NewGuid();
        var prepare = BuildPreparedSet(batch, key, GCounterState(("r1", 1)), 100) with
        {
            PrepareStampOriginal = true,
            Delta = GCounterDeltaBytes("r1", 1),
            Mode = LatticeMergeMode.GCounter,
            ShardIndex = which == "a batch of another shard" ? 3 : 0,
            OriginClusterId = which.EndsWith("another cluster") ? "west" : string.Empty,
        };
        var at = which switch { "an ended batch, just at the position" => 5, "a batch above the position" => 6, _ => 2 };
        GrowingWal[] wal = [new(), new()];
        wal[1 - EndsPartition].GrowTo(8, offset => offset == at ? prepare : BuildCommittedSet($"z{offset}", [1], 50 + offset));
        var names = which switch
        {
            "a batch that is named" => new BatchOpenElsewhere[] { new(key, batch, null) },
            "a batch that is named for another key" => [new("other", batch, null)],
            _ => null,
        };
        var leaf = new DeferredWorkLeaf { Wal = wal };
        leaf.Row.TreeId = MaterialiserTreeId;
        leaf.Row.ShardIndex = 0;
        leaf.Row.LowKeyInclusive = "m";
        leaf.Row.BatchesOpenAtBirth = names;
        leaf.Row.SettledAtBirth = which.EndsWith("is missing") ? null : [5, 5];
        if (which.EndsWith("from elsewhere"))
            leaf.Stored = new LeafSnapshotBlob { SnapshotOffset = 0, SnapshotOffsetsByPartition = [0, 0], Rows = [new("z0", LwwValue<byte[]>.Create([1], new() { WallClockTicks = 1 }), null)], CapturedAtTicks = 1 };
        await leaf.ActivateAsync();
        if (which is "a batch that is marked later" or "a batch of another shard")
        {
            if (which.EndsWith("later"))
                await leaf.Grain.MarkSagaShadowAsync(batch, [key]);
            Assert.That(leaf.Grain.WasSettledBeforeBirthForTest(prepare, at), Is.False);
            return;
        }

        Assert.That(leaf.Grain.PendingTransactionCount, Is.EqualTo(isPassedOver ? 0 : 1));
    }

    /// <summary>
    /// A leaf that a division made divides again before it has read its log, and a batch that writes or deletes another key is open. The next leaf
    /// needs the prepares before that one, but only in the log partition of its key. In any other it knows what was settled, and passes over a change
    /// that a value has replaced (issue #7131).
    /// </summary>
    [Test]
    public Task A_batch_open_on_one_key_takes_nothing_from_what_the_next_leaf_knows_of_another(
        [Values] bool isDelete, [Values] bool snapshotFirst, [Values("commits", "aborts", "stays open")] string later, [Values] bool isDeclared, [Values] bool same) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6, isDeclared ? LatticeMergeMode.GCounter : null) { RowInterval = static () => TimeSpan.FromHours(1), EndsBringChanges = false };
        await shard.OpenRootAsync();
        var (replaced, waiting) = (KeyIn('p', 1 - EndsPartition), KeyIn('q', same ? 1 - EndsPartition : EndsPartition));
        foreach (var other in new[] { "a10", "z20" })
            await shard.Root.SetAsync(other, [1]);
        await shard.Root.SetAsync(waiting, GCounterState(("old", 8)));
        var open = new StoryBatch(9);
        open.Values[waiting] = isDelete ? [] : GCounterState(("old", 12));
        if (isDelete)
            open.Deletes.Add(waiting);
        Assert.That(await shard.PrepareAsync(open), Is.True);
        var change = new StoryBatch(1);
        change.Changes[replaced] = (GCounterDeltaBytes("change", 1), LatticeMergeMode.GCounter);
        change.Values[replaced] = GCounterState(("change", 1));
        await RunAsync(change);
        var value = new StoryBatch(2);
        value.Values[replaced] = GCounterState(("value", 2));
        await RunAsync(value);

        await DivideAsync("b0");
        if (snapshotFirst)
            await (await LeafAsync()).Grain.CaptureSnapshotAsync();
        shard.Trim(EndsPartition);
        await DivideAsync("o0");
        for (var openings = 0; openings < 3; openings++)
        {
            var newest = await LeafAsync();
            newest.Crash();
            await shard.ReopenAsync(newest);
            Assert.That(Held(await shard.Root.GetAsync(replaced), "known counter"), Is.EqualTo("2"), $"after opening {openings}");
            if (openings > 0 || later == "stays open")
                continue;
            await shard.DecideAsync(open, committed: later == "commits");
            await shard.EndAsync(open, logs: true);
            Assert.That(Held(await shard.Root.GetAsync(waiting), "known counter"), Is.EqualTo(later == "aborts" ? "8" : isDelete ? null : "12"));
        }

        async Task RunAsync(StoryBatch batch)
        {
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        async Task<DeferredWorkLeaf> LeafAsync() => shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(replaced))!.Value);

        async Task DivideAsync(string below)
        {
            var from = await LeafAsync();
            for (var i = 0; i < 9 && await LeafAsync() == from; i++)
                await shard.Root.SetAsync($"{below}{i}", [1]);
            Assert.That(await LeafAsync(), Is.Not.SameAs(from), "precondition: the key moved");
        }
    });
}
