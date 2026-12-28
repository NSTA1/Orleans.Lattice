using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    private const string KeyThatMoves = "m50";

    /// <summary>
    /// Issue #7047: a leaf stops in the middle of its division, opens again and reads a batch from the log that had ended
    /// before. The new leaf was told at its birth that this batch has ended, and passes its value over: it expects the row.
    /// So the old leaf must not leave the value to it. The stop comes after each call and each row write there is.
    /// </summary>
    [Test]
    public Task A_batchs_value_survives_a_stop_anywhere_in_the_division_of_its_leaf(
        [Values("new counter", "new value", "new set", "delete", "known counter", "known value")] string what,
        [Values("one stop", "stops again", "both stop")] string stops,
        [Values] bool deletedAfterwards,
        [Values] bool snapshots) => OneTurnAtATimeAsync(async () =>
    {
        var (beforeItsRowWasCopied, afterIt) = (false, false);
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            for (var second = 0; second < (stops is "stops again" ? 4 : 1); second++)
            {
                var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => snapshots ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined, RowInterval = static () => TimeSpan.FromHours(1) };
                await shard.OpenRootAsync();
                foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                    await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
                var (batch, right) = await StageAsync(shard, what);
                Assert.That(await shard.PrepareAsync(batch), Is.True);
                await shard.DecideAsync(batch, committed: true);
                await shard.EndAsync(batch, logs: true);
                if (deletedAfterwards)
                {
                    await shard.DeleteRangeAsync("m", "n");
                    right = null;
                }

                await Judge("before the division");
                var leaf = shard.Leaves.Values.Single();
                shard.Cut(calls, () =>
                {
                    var copied = shard.Leaves.Values.Any(other => other != leaf && other.Grain.EntriesForTest.ContainsKey(KeyThatMoves));
                    beforeItsRowWasCopied |= !copied && shard.Leaves.Count > 1;
                    afterIt |= copied;
                    if (stops is "both stop")
                    {
                        foreach (var other in shard.Leaves.Values)
                            other.Crash();
                    }

                    leaf.Crash();
                    if (stops is "stops again")
                        shard.Cut(second, leaf.Crash);
                });
                try
                {
                    await WriteUntilDividedAsync();
                }
                catch (IOException)
                {
                }

                struck = shard.WasCut || leaf.IsGone;
                shard.Heal();
                if (snapshots && leaf.IsGone)
                {
                    // It opens, stores how far it has come, and stops again.
                    await leaf.ActivateAsync();
                    await leaf.Grain.CaptureSnapshotAsync();
                    leaf.Crash();
                }

                await Judge("after the stop");
                await WriteUntilDividedAsync();
                await Judge("after the division");
                foreach (var stopped in shard.Leaves.Values.ToArray())
                {
                    stopped.Crash();
                    await stopped.ActivateAsync();
                }

                await Judge("after both leaves opened again");

                // The leaf has a key too many since the batch, but a division can wait for what the leaf has to read first.
                async Task WriteUntilDividedAsync()
                {
                    for (var more = 0; shard.Leaves.Count == 1 || leaf.Row.HighKeyExclusive is null; more++)
                    {
                        Assert.That(more, Is.LessThan(6), "the leaf divides");
                        await shard.Root.SetAsync($"a0{more}", [5]);
                    }
                }

                async Task Judge(string when)
                {
                    Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"{when}, stopped after {calls} calls, and again after {second}");
                    Assert.That(await shard.Root.CountAsync(), Is.EqualTo(shard.Leaves.Values.SelectMany(static l => l.Grain.EntriesForTest).Where(static row => !row.Value.IsTombstone).Select(static row => row.Key).Distinct().Count()), when);
                }
            }
        }

        Assert.That((beforeItsRowWasCopied, afterIt), Is.EqualTo((true, true)), "the stops met both");
    });

    /// <summary>
    /// The division cannot store its end, so the new leaf takes calls although the old one still divides by what it has
    /// stored. The key is deleted there and the delete is compacted. Then the old leaf opens again, and what it reads and
    /// passes on must not bring the key back.
    /// </summary>
    [Test]
    public Task A_deleted_key_stays_deleted_when_the_old_leaf_reads_the_batch_again(
        [Values("new counter", "new value", "new set")] string what,
        [Values] bool byRange,
        [Values(1, 2)] int stops) => OneTurnAtATimeAsync(async () =>
    {
        var stillDivided = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { OnSave = static () => LeafSnapshotSaveOutcome.Declined, RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var (batch, _) = await StageAsync(shard, what);
            await shard.PrepareAsync(batch);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
            var leaf = shard.Leaves.Values.Single();
            // No row of the old leaf is stored from the cut on.
            shard.Cut(calls, () => leaf.FailRowWrites = true);
            try
            {
                for (var more = 0; more < 4; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
            }
            catch (IOException)
            {
            }

            struck = shard.WasCut;
            shard.Heal();

            // A call that the shard root had sent before, since it answers no new one until the division is stored.
            var (newLeaf, deleted) = (shard.Leaves.Values.FirstOrDefault(other => other != leaf), false);
            if (struck && newLeaf is not null && leaf.State.State is { SplitInFlight: false, HighKeyExclusive: not null })
            {
                if (byRange)
                    await newLeaf.Grain.DeleteRangeAsync("m", "n");
                else
                    await leaf.Grain.DeleteAsync(KeyThatMoves);
                deleted = await newLeaf.Grain.GetAsync(KeyThatMoves) is null;
                Assert.That(deleted, Is.True);
                Assert.That((await newLeaf.Grain.CompactTombstonesAsync(TimeSpan.Zero)).EntriesRemoved, Is.EqualTo(1));
            }

            leaf.FailRowWrites = false;
            if (!deleted)
                continue;
            stillDivided |= leaf.Row.SplitInFlight;
            for (var stop = 0; stop < stops; stop++)
            {
                leaf.Crash();
                await leaf.ActivateAsync();
                Assert.That(await shard.Root.GetAsync(KeyThatMoves), Is.Null, $"cut after {calls} calls, stop {stop}");
            }

            for (var more = 4; more < 8; more++)
                await shard.Root.SetAsync($"a0{more}", [5]);
            Assert.That(await shard.Root.GetAsync(KeyThatMoves), Is.Null, $"cut after {calls} calls, at the end");
        }

        Assert.That(stillDivided, Is.True, "the old leaf opened in the middle of its division");
    });

    /// <summary>
    /// The key is changed again once the old leaf has stopped before the copy: what this change stores must not be taken for
    /// the whole value. A counter or a set has both changes in the end, a plain value the later one. Before the old
    /// leaf opens, only a call that was already on its way reaches the new one, since the parent does not name it yet.
    /// </summary>
    [Test]
    public Task A_later_change_does_not_stand_in_for_what_the_old_leaf_reads_back(
        [Values("new counter", "new value", "new set")] string what,
        [Values("on the new leaf, before", "after", "by a batch, after", "by a batch, while it divides on")] string later) => OneTurnAtATimeAsync(async () =>
    {
        var stoppedBeforeTheCopy = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { OnSave = static () => LeafSnapshotSaveOutcome.Declined, RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var (batch, _) = await StageAsync(shard, what);
            await CommitAsync(batch);
            var leaf = shard.Leaves.Values.Single();
            var stopped = false;

            // Nobody reaches the leaf until the cut is healed.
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
            var newLeaf = shard.Leaves.Values.FirstOrDefault(other => other != leaf);
            stoppedBeforeTheCopy |= leaf.IsGone && newLeaf?.Grain.EntriesForTest.ContainsKey(KeyThatMoves) == false;
            var (shape, delta, kind) = what is "new set"
                ? (CrdtShape.ForGSet(), JsonLatticeSerializer<GSetDelta>.Default.Serialize(new GSetDelta { Adds = [[8]] }), LatticeMergeMode.GSet)
                : (CrdtShape.ForGCounter(), GCounterDeltaBytes("r3", 40), LatticeMergeMode.GCounter);
            if (later.StartsWith("by a batch", StringComparison.Ordinal))
            {
                if (later is "by a batch, after")
                    await WriteOnAsync();
                var second = new StoryBatch(2);
                if (what is "new value")
                {
                    second.Values[KeyThatMoves] = [9];
                }
                else
                {
                    var state = await shard.Root.GetAsync(KeyThatMoves) is { } held ? shape.DeserializeState(held) : shape.CreateEmpty();
                    shape.MergeDelta(state, shape.DeserializeDelta(delta));
                    second.Changes[KeyThatMoves] = (delta, kind);
                    second.Values[KeyThatMoves] = shape.SerializeState(state);
                }

                await CommitAsync(second);
            }
            else if (later is "after" || leaf.Row.NextSibling is null)
            {
                await (what is "new value" ? shard.Root.SetAsync(KeyThatMoves, [9]) : shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, kind, delta));
            }
            else
            {
                if (what is "new value")
                    await newLeaf!.Grain.SetAsync(KeyThatMoves, [9]);
                else
                    await newLeaf!.Grain.ApplyCrdtDeltaAsync(KeyThatMoves, kind, delta);
            }

            var right = what switch { "new set" => "7,8", "new counter" => "42", _ => "9" };
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls");
            await WriteOnAsync();
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls, once divided");
            foreach (var each in shard.Leaves.Values.ToArray())
            {
                each.Crash();
                await each.ActivateAsync();
            }

            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls, opened again");

            async Task CommitAsync(StoryBatch staged)
            {
                Assert.That(await shard.PrepareAsync(staged), Is.True);
                await shard.DecideAsync(staged, committed: true);
                await shard.EndAsync(staged, logs: true);
            }

            async Task WriteOnAsync()
            {
                for (var more = 0; more < 4; more++)
                    await shard.Root.SetAsync($"a0{more}", [5]);
            }
        }

        Assert.That(stoppedBeforeTheCopy, Is.True, "one stop came after the birth and before the copy");
    });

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
    /// A batch has ended for its key, but that is not in the log yet, and the leaf begins to divide: the new leaf is told at its
    /// birth that the batch has ended. The old leaf stops, and the registry does not answer while it opens again. It must not
    /// go on without the batch's value then, because the new leaf would not take that later. On a tree that was resized
    /// before, a wrong name would find a registry that answers, but knows of no batch (issue #7168).
    /// </summary>
    [Test]
    public Task A_batchs_value_survives_a_registry_that_is_silent_while_the_leaf_opens(
        [Values("new counter", "new set", "new value", "known counter", "known value", "delete")] string what, [Values] bool ofACopy) => OneTurnAtATimeAsync(async () =>
    {
        var stops = 0;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), CopyOf = ofACopy ? "tree" : null };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var (batch, right) = await StageAsync(shard, what);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: false);
            var leaf = shard.Leaves.Values.Single();
            var stopped = false;
            void Stop()
            {
                stopped = true;
                leaf.Crash();
                shard.Cut(0, Stop);
            }

            shard.Cut(calls, Stop);
            await WriteOnAsync(0);
            struck = stopped;
            shard.Heal();
            if (!leaf.IsGone)
                break;
            stops++;

            shard.IsRegistrySilent = !ofACopy;
            await ReadAsync(mayRefuse: !ofACopy);
            await WriteOnAsync(4);
            await ReadAsync(mayRefuse: !ofACopy);
            shard.IsRegistrySilent = false;
            await shard.EndAsync(batch, logs: true);
            await ReadAsync(mayRefuse: false);
            await WriteOnAsync(8);
            await ReadAsync(mayRefuse: false);
            foreach (var each in shard.Leaves.Values.ToArray())
            {
                each.Crash();
                await shard.ReopenAsync(each);
            }

            await ReadAsync(mayRefuse: false);

            async Task ReadAsync(bool mayRefuse)
            {
                try
                {
                    Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls");
                }
                catch (Exception ex) when (mayRefuse && ex is LatticeTransactionOutcomeUnavailableException or IOException)
                {
                }
            }

            async Task WriteOnAsync(int from)
            {
                try
                {
                    for (var more = from; more < from + 4; more++)
                        await shard.Root.SetAsync($"a0{more}", [5]);
                }
                catch (Exception ex) when (ex is LatticeTransactionOutcomeUnavailableException or IOException)
                {
                }
            }
        }

        Assert.That(stops, Is.GreaterThan(3));
    });

    /// <summary>
    /// The row has moved, and the leaf that had it reads the log for its position, begun before the division or after it.
    /// The new leaf has a newer value then, and a read must not find the older one where it was.
    /// </summary>
    [Test]
    public Task A_read_of_the_log_brings_no_row_back_that_has_moved([Values] bool begunBefore) => OneTurnAtATimeAsync(async () =>
    {
        var wasAway = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), AsyncSplits = false };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var leaf = shard.Leaves.Values.Single();
            await leaf.Grain.DriveStarvedCheckpointAsync();
            await shard.Root.SetAsync(KeyThatMoves, [1]);
            Task? drive = null;
            var hold = new TaskCompletionSource();
            if (begunBefore)
                Drive();

            var failed = false;
            void Fail()
            {
                failed = true;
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
            var newLeaf = shard.Leaves.Values.FirstOrDefault(other => other != leaf);
            if (newLeaf is not null && !leaf.Grain.EntriesForTest.ContainsKey(KeyThatMoves) && leaf.Row.SplitInFlight)
            {
                wasAway = true;
                if (!begunBefore)
                    Drive();
                await newLeaf.Grain.SetAsync(KeyThatMoves, [9]);
                hold.SetResult();
                await drive!;
                Assert.That(leaf.Grain.EntriesForTest.ContainsKey(KeyThatMoves), Is.False, $"cut after {calls} calls");
                Assert.That((await leaf.Grain.GetAsync(KeyThatMoves))![0], Is.EqualTo(9), $"cut after {calls} calls");
                Assert.That((await shard.Root.GetAsync(KeyThatMoves))![0], Is.EqualTo(9), $"cut after {calls} calls");
            }

            hold.TrySetResult();
            if (drive is not null)
                await drive;

            // It has read the log, and waits before it does anything with that.
            void Drive()
            {
                foreach (var wal in shard.Wal)
                    wal.OnRead = () => hold.Task;
                drive = leaf.Grain.DriveStarvedCheckpointAsync();
                foreach (var wal in shard.Wal)
                    wal.OnRead = null;
            }
        }

        Assert.That(wasAway, Is.True);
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
                ? Held((await LatticeMissingValueContext.AskAsync(() => born.Grain.GetEntriesAsync("m", "n"))).SingleOrDefault().Value, what)
                : await HeldAsync(shard, what);
            Assert.That(held, Is.EqualTo(right));
        }
    });

    /// <summary>
    /// As above, and the leaf that divides stops as well, after each call and row write there is. So it also stops when the new
    /// leaf has its snapshot and has not been told of the key yet.
    /// </summary>
    [Test]
    public Task A_new_leaf_knows_which_batches_are_open_wherever_its_division_breaks_off(
        [Values("new counter", "new set", "new value", "known counter")] string what,
        [Values] bool endsTheDivisionFirst) => OneTurnAtATimeAsync(async () =>
    {
        var keptBeforeTheName = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            StoryShard shard = null!;
            shard = new StoryShard(maxLeafKeys: 6)
            {
                OnSave = () =>
                {
                    keptBeforeTheName |= shard.Leaves.Count > 1 && !shard.Calls.ContainsKey(nameof(IBPlusLeafGrain.MarkSagaShadowAsync));
                    return LeafSnapshotSaveOutcome.Kept;
                },
            };
            await shard.OpenRootAsync();
            foreach (var key in new[] { "a10", "a20", "a30", "a40", "z10", "z20" })
                await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
            var (batch, right) = await StageAsync(shard, what);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            var leaf = shard.Leaves.Values.Single();
            shard.Cut(calls, leaf.Crash);
            await WriteUntilDividedAsync();
            struck = shard.WasCut;
            shard.Heal();

            await ReopenAllAsync();
            if (endsTheDivisionFirst)
            {
                await WriteUntilDividedAsync();
                await ReopenAllAsync();
            }

            await shard.DecideAsync(batch, committed: true);
            try
            {
                Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls");
            }
            catch (StaleShardRoutingException)
            {
            }

            await shard.EndAsync(batch, logs: true);
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"after the end, stopped after {calls} calls");
            await ReopenAllAsync();
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"opened after the end, stopped after {calls} calls");

            async Task ReopenAllAsync()
            {
                foreach (var each in shard.Leaves.Values.ToArray())
                {
                    each.Crash();
                    await shard.ReopenAsync(each);
                }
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
        }

        if (what is not "known counter")
            Assert.That(keptBeforeTheName, Is.True, "the new leaf stored a snapshot before it was told of the key");
    });

    /// <summary>
    /// Two batches are open when a leaf opens and stores a snapshot, so its row keeps their prepares. One is committed, and then its
    /// key moves away in a division. The leaf reads on and stores a snapshot, which has to say that it lacks the other batch's
    /// value. That one is committed as well, the log is trimmed, and the leaf opens from that snapshot (issue #6964).
    /// </summary>
    [Test]
    public Task A_batchs_value_is_there_after_an_opening_when_another_batchs_key_has_moved_away(
        [Values("counter", "value", "delete")] string what,
        [Values(1, 2)] int keysThatMove,
        [Values] bool trims) => OneTurnAtATimeAsync(async () =>
    {
        const string staying = "a25";
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        foreach (var key in new[] { "a10", "a20", "a30", "z10", "z20" })
            await shard.Root.SetAsync(key, Encoding.UTF8.GetBytes(key));
        if (what is "delete")
            await shard.Root.SetAsync(staying, [1]);
        var moves = new StoryBatch(1);
        for (var i = 0; i < keysThatMove; i++)
            moves.Values[$"z1{i}"] = [3];
        var stays = new StoryBatch(2);
        stays.Values[staying] = what is "delete" ? [] : [2];
        if (what is "delete")
            stays.Deletes.Add(staying);
        if (what is "counter")
        {
            var (shape, delta) = (CrdtShape.ForGCounter(), GCounterDeltaBytes("r2", 2));
            var state = shape.CreateEmpty();
            shape.MergeDelta(state, shape.DeserializeDelta(delta));
            stays.Changes[staying] = (delta, LatticeMergeMode.GCounter);
            stays.Values[staying] = shape.SerializeState(state);
        }

        Assert.That(await shard.PrepareAsync(moves) && await shard.PrepareAsync(stays), Is.True);
        var leaf = shard.Leaves.Values.Single();
        leaf.Crash();
        await shard.ReopenAsync(leaf);
        Assert.That(leaf.Stored?.UnappliedReplayRecords, Has.Length.GreaterThan(keysThatMove), "precondition: the row keeps both batches");

        await shard.DecideAsync(moves, committed: true);
        await shard.EndAsync(moves, logs: true);
        for (var more = 0; leaf.Row.HighKeyExclusive is null; more++)
            await shard.Root.SetAsync($"a0{more}", [5]);
        Assert.That(string.CompareOrdinal(leaf.Row.HighKeyExclusive, "z10"), Is.LessThanOrEqualTo(0), "precondition: the first batch's keys have moved");
        var before = leaf.Stored;
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
        Assert.That(leaf.Stored, Is.Not.SameAs(before), "precondition: the leaf has stored another snapshot");
        Assert.That(shard.BrokenLedgers, Is.Zero);

        await shard.DecideAsync(stays, committed: true);
        await shard.EndAsync(stays, logs: true);
        var right = what is "counter" ? "2" : what is "value" ? "2" : null;
        Assert.That(await ReadAsync(), Is.EqualTo(right));
        if (trims)
            shard.Trim();
        leaf.Crash();
        await shard.ReopenAsync(leaf);
        Assert.That(await ReadAsync(), Is.EqualTo(right), "after the opening");

        async Task<string?> ReadAsync() => Held(await shard.Root.GetAsync(staying), what is "counter" ? "new counter" : "new value");
    });

    /// <summary>The batch's one key, and what it has to hold once the batch has committed.</summary>
    private static async Task<(StoryBatch Batch, string? Right)> StageAsync(StoryShard shard, string what)
    {
        var batch = new StoryBatch(1);
        if (what is "known counter")
            await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        else if (what is "known value" or "delete")
            await shard.Root.SetAsync(KeyThatMoves, [1]);

        if (what is "new value" or "known value")
        {
            batch.Values[KeyThatMoves] = [2];
            return (batch, "2");
        }

        if (what is "delete")
        {
            batch.Values[KeyThatMoves] = [];
            batch.Deletes.Add(KeyThatMoves);
            return (batch, null);
        }

        var (shape, delta, kind) = what is "new set"
            ? (CrdtShape.ForGSet(), JsonLatticeSerializer<GSetDelta>.Default.Serialize(new GSetDelta { Adds = [[7]] }), LatticeMergeMode.GSet)
            : (CrdtShape.ForGCounter(), GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter);
        var state = await shard.Root.GetAsync(KeyThatMoves) is { } held ? shape.DeserializeState(held) : shape.CreateEmpty();
        shape.MergeDelta(state, shape.DeserializeDelta(delta));
        batch.Changes[KeyThatMoves] = (delta, kind);
        batch.Values[KeyThatMoves] = shape.SerializeState(state);
        return (batch, what is "new set" ? "7" : what is "known counter" ? "3" : "2");
    }

    private static async Task<string?> HeldAsync(StoryShard shard, string what) => Held(await shard.Root.GetAsync(KeyThatMoves), what);

    private static async Task<string?> HeldAsync(BPlusLeafGrain leaf, string what) => Held(await leaf.GetAsync(KeyThatMoves), what);

    private static string? Held(byte[]? value, string what) =>
        value is null ? null
        : what is "new set" ? string.Join(',', ((GSet)CrdtShape.ForGSet().DeserializeState(value)).Values().Select(static element => element[0]).Order())
        : what is "new counter" or "known counter" ? $"{((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value}"
        : $"{value[0]}";
}
