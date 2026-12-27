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
    /// hands over must not bring the key back.
    /// </summary>
    [Test]
    public Task A_deleted_key_stays_deleted_when_the_old_leaf_hands_over_what_it_reads(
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
    public Task A_later_change_does_not_stand_in_for_what_the_old_leaf_hands_over(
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

            // The leaf reads what the new one has logged just before it drops the rows, so a snapshot can claim that.
            shard.OnHandedOver = async () => await leaf.Grain.DriveStarvedCheckpointAsync();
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
