using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A leaf takes a snapshot in the middle of its division or of an opening, or once they have ended (issue #7047). The snapshot hides nothing of what has moved or is newer.</summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf whose division has moved rows and cannot go on is asked for a snapshot. It could claim records whose rows it
    /// has given away. A leaf that opened from it would store what follows in the log as the whole value, and hide what
    /// the new leaf has. The batch is still open then, and its key changes on the new leaf before the old one opens.
    /// </summary>
    [Test]
    public Task A_snapshot_in_the_middle_of_a_division_hides_nothing_of_the_new_leaf(
        [Values("known counter", "new counter", "known value")] string what,
        [Values] bool onlyItsRow) => OneTurnAtATimeAsync(async () =>
    {
        var rowWasAway = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var (batch, _) = await StageAsync(shard, what);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            var leaf = shard.Leaves.Values.Single();

            // The leaf reads what the new one has logged just before it drops the rows, so a snapshot can claim that. Only a
            // read that a delete waits for is made beside a division.
            shard.OnHandedOver = leaf.Grain.ReadLogForADeleteForTestAsync;
            var failed = false;

            // The old leaf can store nothing from the cut on. In memory it gets to the end of its division then, unless no
            // other call goes through either.
            void Fail()
            {
                failed = leaf.FailRowWrites = true;
                if (!onlyItsRow)
                    shard.Cut(0, Fail);
            }

            shard.Cut(calls, Fail);
            try
            {
                for (var more = 0; more < 4 && leaf.Row.HighKeyExclusive is null; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
            }
            catch (IOException)
            {
            }

            struck = failed;
            shard.Heal();
            shard.OnHandedOver = null;
            leaf.FailRowWrites = false;
            var newLeaf = shard.Leaves.Values.FirstOrDefault(other => other != leaf);
            if (newLeaf is null || leaf.Row is not { SplitInFlight: true, NextSibling: not null })
                continue;
            rowWasAway |= !leaf.Grain.EntriesForTest.ContainsKey(KeyThatMoves) && newLeaf.Grain.EntriesForTest.ContainsKey(KeyThatMoves);
            await leaf.Grain.CaptureSnapshotAsync();
            if (what is "known value")
                await newLeaf.Grain.SetAsync(KeyThatMoves, [9]);
            else
                await newLeaf.Grain.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r3", 40));
            await shard.DecideAsync(batch, committed: true);
            leaf.Crash();
            await leaf.ActivateAsync();

            var right = what switch { "known counter" => "43", "new counter" => "42", _ => "9" };
            Assert.That(await HeldAsync(leaf.Grain, what), Is.EqualTo(right), $"cut after {calls} calls");
            await shard.EndAsync(batch, logs: true);
            for (var more = 4; more < 8; more++)
                await shard.Root.SetAsync($"a0{more}", [5]);
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"cut after {calls} calls, once divided");
        }

        Assert.That(rowWasAway, Is.EqualTo(what.StartsWith("known", StringComparison.Ordinal)), "the snapshot came once the row had moved, if there was one");
    });

    /// <summary>
    /// The leaf opens in the middle of its division and is broken off, with a snapshot of what it has read so far. That
    /// holds the batch's value as if it were the newest. The snapshot claims no more of the log than was read, so the next opening
    /// goes on from there and finds what the new leaf has stored before and since.
    /// </summary>
    [Test]
    public Task A_snapshot_in_the_middle_of_an_opening_hides_nothing_newer(
        [Values("known counter", "new counter", "known value", "new value")] string what) => OneTurnAtATimeAsync(async () =>
    {
        var stored = 0;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            for (var (reads, brokenOff) = (1, true); brokenOff; reads++)
            {
                var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
                await shard.OpenRootAsync();
                foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                    await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
                var (batch, _) = await StageAsync(shard, what);
                Assert.That(await shard.PrepareAsync(batch), Is.True);
                await shard.DecideAsync(batch, committed: true);
                await shard.EndAsync(batch, logs: true);
                var leaf = shard.Leaves.Values.Single();
                var stopped = false;
                void Stop()
                {
                    stopped = true;
                    leaf.Crash();
                    shard.Cut(0, Stop);
                }

                shard.Cut(calls, Stop);
                try
                {
                    for (var more = 0; more < 4 && leaf.Row.HighKeyExclusive is null; more++)
                        await shard.Root.SetAsync($"a0{more}", [5]);
                }
                catch (IOException)
                {
                }

                struck = stopped;
                shard.Heal();
                if (!leaf.IsGone || leaf.Row is not { SplitInFlight: true, NextSibling: not null })
                    break;
                var newLeaf = shard.Leaves.Values.First(other => other != leaf);
                await ChangeAsync("r3", 40, 8);

                var (left, before) = (reads, leaf.Stored);
                foreach (var wal in shard.Wal)
                {
                    wal.MaxRecordsPerSlice = 1;
                    wal.OnRead = async () =>
                    {
                        if (--left > 0)
                            return;
                        await leaf.Grain.CaptureSnapshotAsync();
                        leaf.Crash();
                        throw new IOException("the log cannot be read");
                    };
                }

                try
                {
                    await shard.ReopenAsync(leaf);
                }
                catch (IOException)
                {
                }

                brokenOff = left <= 0;
                stored += brokenOff && !ReferenceEquals(leaf.Stored, before) ? 1 : 0;
                foreach (var wal in shard.Wal)
                    wal.OnRead = null;
                leaf.Crash();
                await ChangeAsync("r4", 80, 9);
                await shard.ReopenAsync(leaf);

                var right = what switch { "known counter" => "123", "new counter" => "122", _ => "9" };
                Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls, and after {reads} reads");
                for (var more = 4; more < 8; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
                Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls, and after {reads} reads, once divided");

                Task ChangeAsync(string replica, long amount, byte value) => what.EndsWith("value", StringComparison.Ordinal)
                    ? newLeaf.Grain.SetAsync(KeyThatMoves, [value])
                    : newLeaf.Grain.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes(replica, amount));
            }
        }

        Assert.That(stored, Is.GreaterThan(0), "an opening stored a snapshot before it was broken off");
    });

    /// <summary>The log can be trimmed again once the division has ended, also if nobody writes to the leaf any more.</summary>
    [Test]
    public Task A_leaf_takes_a_snapshot_again_once_its_division_has_ended([Values] bool onlyItsRow) => OneTurnAtATimeAsync(async () =>
    {
        var wasRefused = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6);
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "m50", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var leaf = shard.Leaves.Values.Single();
            var failed = false;

            // The old leaf can store nothing from the cut on. In memory it gets to the end of its division then, unless no
            // other call goes through either.
            void Fail()
            {
                failed = leaf.FailRowWrites = true;
                if (!onlyItsRow)
                    shard.Cut(0, Fail);
            }

            shard.Cut(calls, Fail);
            try
            {
                for (var more = 0; more < 4 && leaf.Row.HighKeyExclusive is null; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
            }
            catch (IOException)
            {
            }

            struck = failed;
            shard.Heal();
            // Also when only the last write has failed, and the leaf in memory is through with it.
            if (leaf.Row is not { SplitInFlight: true, NextSibling: not null })
                continue;
            var stored = leaf.Stored;
            try
            {
                await leaf.Grain.CaptureSnapshotAsync();
            }
            catch (IOException)
            {
                // It has the division go on first, and that cannot be stored either.
            }

            wasRefused |= leaf.Row.SplitInFlight && ReferenceEquals(leaf.Stored, stored);
            leaf.FailRowWrites = false;
            await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            Assert.That(ReferenceEquals(leaf.Stored, stored) || !leaf.Row.SplitInFlight, Is.True, $"cut after {calls} calls: a snapshot although rows may be away");

            await shard.Root.RequestLeafDivisionAsync(shard.Leaves.Keys.First(), requestedByWrite: false);
            await TestPoll.UntilAsync(() => !leaf.Row.SplitInFlight && leaf.Row.UnlinkedSplitSiblingId is null, "the shard root to have the division end");
            await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);

            Assert.That(leaf.Row.SplitInFlight, Is.False);
            Assert.That(leaf.Stored, Is.Not.SameAs(stored), $"cut after {calls} calls, once divided");
        }

        Assert.That(wasRefused, Is.True);
    });

    /// <summary>
    /// A division breaks off after rows have moved, and nobody writes to the leaf any more. It keeps its part of the log
    /// for as long, so whoever wants a snapshot or the log has the division go on, also after the shard root was out of
    /// reach for long, and also if it is over but for the stored row.
    /// </summary>
    [Test]
    public Task An_idle_leaf_ends_its_division_once_its_log_is_wanted([Values] bool byTheDrive, [Values] bool onlyItsRow, [Values] bool asyncSplits) => OneTurnAtATimeAsync(async () =>
    {
        var brokenOff = 0;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { AsyncSplits = asyncSplits };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var leaf = shard.Leaves.Values.Single();
            // A leaf that has no position in the log would read that before it divides, and a timer would have to start that.
            await leaf.Grain.DriveStarvedCheckpointAsync();
            var failed = false;
            void Fail()
            {
                failed = leaf.FailRowWrites = true;
                if (!onlyItsRow)
                    shard.Cut(0, Fail);
            }

            shard.Cut(calls, Fail);
            try
            {
                for (var more = 0; more < 4 && leaf.Row.HighKeyExclusive is null; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
            }
            catch (IOException)
            {
            }

            struck = failed;
            shard.Heal();
            leaf.FailRowWrites = false;
            if (leaf.Row is not { SplitInFlight: true, NextSibling: not null })
                continue;
            brokenOff++;
            var logged = shard.Wal.Select(static wal => wal.NewestOffset).ToArray();
            var stored = leaf.Stored;
            shard.IsRootSilent = true;
            await WantAsync();
            for (var turn = 0; turn < BPlusLeafGrain.MaxDivisionWatchdogRequests + 3 && leaf.Row.SplitInFlight; turn++)
                await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);

            shard.IsRootSilent = false;
            await TestPoll.UntilAsync(async () =>
            {
                if (ArmedDivisionWatchdog(leaf) is { } armed)
                    await armed.Turn(CancellationToken.None);
                return leaf.Row is { SplitInFlight: false, UnlinkedSplitSiblingId: null };
            }, "the division to end");
            await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
            Assert.That(byTheDrive || !ReferenceEquals(leaf.Stored, stored), Is.True, $"cut after {calls} calls: the snapshot was owed");
            await leaf.Grain.DriveStarvedCheckpointAsync();

            Assert.That(leaf.Stored, Is.Not.SameAs(stored), $"cut after {calls} calls");
            var id = shard.Leaves.Single(known => known.Value == leaf).Key;
            Assert.That(shard.Pins[id].Zip(logged).All(static p => p.First >= p.Second), Is.True, $"cut after {calls} calls: {string.Join(',', shard.Pins[id])} of {string.Join(',', logged)}");

            async Task WantAsync()
            {
                try
                {
                    if (byTheDrive)
                        await leaf.Grain.DriveStarvedCheckpointAsync();
                    else
                        await leaf.Grain.CaptureSnapshotAsync();
                }
                catch (IOException)
                {
                    // It has the division go on itself, and does not reach the shard root.
                }
            }
        }

        Assert.That(brokenOff, Is.GreaterThan(1));
    });

    /// <summary>
    /// The division is over in the leaf's memory, but neither its last row write nor the one after the shard root has linked
    /// the new leaf was stored. Nothing is left to do for the division then, and nobody writes to the leaf. It stores its row
    /// all the same once its log is wanted.
    /// </summary>
    [Test]
    public Task A_division_that_is_over_but_not_stored_is_stored_once_the_log_is_wanted() => OneTurnAtATimeAsync(async () =>
    {
        var overInMemory = 0;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { AsyncSplits = true };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var leaf = shard.Leaves.Values.Single();
            await leaf.Grain.DriveStarvedCheckpointAsync();

            // The first division makes the parent node, and tells the leaf of it. The second one stores the leaf's row no more
            // than it has to.
            await shard.Root.SetAsync("z30", [5]);
            await TestPoll.UntilAsync(() => leaf.Row is { HighKeyExclusive: not null, SplitInFlight: false, UnlinkedSplitSiblingId: null }, "the first division to end");
            var high = leaf.Row.HighKeyExclusive;
            var failed = false;
            shard.Cut(calls, () => failed = leaf.FailRowWrites = true);
            try
            {
                for (var more = 0; more < 8 && leaf.Row.HighKeyExclusive == high; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
            }
            catch (IOException)
            {
            }

            struck = failed;
            shard.Heal();
            var held = leaf.State.State;
            if (!leaf.Row.SplitInFlight || held.SplitInFlight)
                continue;
            overInMemory++;
            var id = shard.Leaves.Single(known => known.Value == leaf).Key;
            await shard.Root.RequestLeafDivisionAsync(id, requestedByWrite: false);
            await TestPoll.UntilAsync(() => held.UnlinkedSplitSiblingId is null, "the shard root to link the new leaf");
            Assert.That(leaf.Row.SplitInFlight, Is.True, "precondition: the leaf could not store that");
            leaf.FailRowWrites = false;

            await leaf.Grain.DriveStarvedCheckpointAsync();
            await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
            Assert.That(leaf.Row.SplitInFlight, Is.False, $"cut after {calls} calls");
        }

        Assert.That(overInMemory, Is.GreaterThan(0));
    });

    /// <summary>
    /// An undecided batch creates a key, and its leaf divides. The new leaf stores a snapshot before it is told of a key without
    /// a row. It stops and opens from that snapshot, and must still know that the key waits for the batch: once the batch has
    /// committed, a read is refused until the value has come, and never answered without it.
    /// </summary>
    [Test]
    public Task A_new_leaf_that_opens_from_a_snapshot_knows_which_batches_are_open(
        [Values("new counter", "new set", "new value", "known counter", "known value")] string what,
        [Values] bool changedOnTheNewLeaf,
        [Values] bool scans) => OneTurnAtATimeAsync(async () =>
    {
        if (changedOnTheNewLeaf && what is not ("new counter" or "known counter"))
            return;
        var kept = 0;
        var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => { kept++; return LeafSnapshotSaveOutcome.Kept; } };
        await shard.OpenRootAsync();
        foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
            await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
        var (batch, right) = await StageAsync(shard, what);
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        var before = kept;
        for (var more = 0; shard.Leaves.Count == 1; more++)
            await shard.Root.SetAsync($"a0{more}", [5]);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(KeyThatMoves))!.Value);
        Assert.That(born, Is.Not.SameAs(shard.Leaves.Values.First()), "precondition: the key has moved");
        Assert.That(kept, Is.GreaterThan(before), "precondition: a snapshot was stored in the division");

        if (changedOnTheNewLeaf)
        {
            await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r3", 4));
            right = $"{int.Parse(right!) + 4}";
        }

        born.Crash();
        await shard.ReopenAsync(born);
        await shard.DecideAsync(batch, committed: true);
        try
        {
            await ReadAsync();
        }
        catch (StaleShardRoutingException)
        {
        }

        // The batch has ended, and the registry forgets it: a snapshot that still names it would have reads refused for good.
        await shard.EndAsync(batch, logs: true);
        await ReadAsync();
        await born.Grain.CaptureSnapshotAsync();
        born.Crash();
        await shard.ReopenAsync(born);
        await ReadAsync();

        async Task ReadAsync()
        {
            var held = scans
                ? Held((await AskAgain.AskAsync(() => born.Grain.GetEntriesAsync("m", "n"))).SingleOrDefault().Value, what)
                : await HeldAsync(shard, what);
            Assert.That(held, Is.EqualTo(right));
        }
    });
}
