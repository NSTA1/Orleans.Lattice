using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The late copy of another shard (issues #7067 and #7131) with more around it than in the test of all orders: what the shard that had
/// the key before did, a second late record, a further copy, and a snapshot with or without an opening. Read by a leaf that opens with what
/// is stored, three times, and from a backup, which folds the whole log.
/// </summary>
/// <remarks>
/// C own copy (2), L the late record, K a late delete that is newer than L, G a late RANGE delete of the other shard that is newer still and says nothing here but over
/// what is known only from there, N and R a further own copy (4), newer than all and older than L,
/// s the leaf stores a snapshot and goes on, S it stores one and opens, O it opens, W it changes the key, U the same by a call that brings a stamp
/// below the late one's, p and then e or a: a batch prepares that, and is committed or aborted.
/// </remarks>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The rule alone. A late record counts by its stamp over nothing and over a copy, and not over what this shard did itself. That counts always, and an
    /// increase goes on top of what is there. So an increase that is read after a late delete counts alone, 3, and one that the leaf had already done when
    /// it read the delete keeps what it was made on, 5: in the order of the log and from a stored row alike.
    /// </summary>
    private sealed class LateStoryModel(string change, bool lateIsValue, double lateAt, int late = 9, bool isCounter = false)
    {
        private enum Whose { Nobody, Copy, Other, Own }

        /// <param name="Value">What a reader gets.</param>
        /// <param name="Stamp">The newest that is in it.</param>
        /// <param name="Whose">Who has done that.</param>
        /// <param name="HasCopy">Whether the own copy is in it, or deleted.</param>
        /// <param name="HasIncrease">Whether this shard's increase is in it.</param>
        private readonly record struct Row(int? Value, double Stamp, Whose Whose, bool HasCopy, bool HasIncrease = false);

        private readonly List<(char What, double Stamp)> _log = [];
        private Row _live;
        private (Row Row, int Records)? _stored;
        private double _clock = 10;
        private double _preparedAt;

        internal int? Shown => _live.Value;

        internal void Take(char step)
        {
            switch (step)
            {
                case 's':
                    _stored = (_live, _log.Count);
                    return;
                case 'S' or 'O':
                    if (step == 'S')
                        _stored = (_live, _log.Count);
                    Open();
                    return;
                case 'W' or 'U' when change == "deletes" && _live.Value is null:
                    return; // nothing to delete, and nothing is logged
                case 'U' when _live.Whose == Whose.Other:
                    return; // it has lost to what the leaf had read, and its record says so
                case 'C' when change == "adds" && _live is { Whose: Whose.Own, HasCopy: false }:
                    step = 'J'; // the copy is joined with the increase that is here, and both are logged
                    break;
            }

            var stamp = step switch
            {
                'C' => 0, 'R' => 0.5, 'U' => lateAt > 1 ? 500 : 0.7, 'L' => lateAt, 'K' => lateAt + 0.25, 'G' => lateAt + 0.5, 'N' => 2000,
                'W' or 'J' => ++_clock, 'p' => _preparedAt = ++_clock, _ => _preparedAt,
            };
            _log.Add((step, stamp));
            if (step is 'L' or 'K' or 'G')
                return;
            _live = After(_live, step, stamp);
            _clock = Math.Max(_clock, step is 'N' or 'U' ? stamp : 0);
        }

        /// <param name="fromTheRowHere">The leaf stores what it has first, or reads on.</param>
        internal void Open(bool fromTheRowHere = false)
        {
            if (fromTheRowHere)
                _stored = (_live, _log.Count);
            _live = Read(_stored?.Row ?? default, _stored?.Records ?? 0);
            foreach (var (what, stamp) in _log)
                _clock = Math.Max(_clock, what is 'L' or 'K' or 'G' ? stamp : 0);
        }

        internal int? Backup() => Read(default, 0).Value;

        /// <summary>A range delete comes after all other records, wherever it stands, and the end of a batch after that.</summary>
        private Row Read(Row row, int known)
        {
            foreach (var turn in new[] { ' ', 'G', 'e' })
            for (var at = 0; at < _log.Count; at++)
            {
                var (what, stamp) = _log[at];
                if ((what is 'G' or 'e' ? what : ' ') == turn && (at >= known || what is 'L' or 'K' or 'G'))
                    row = After(row, what, stamp);
            }

            return row;
        }

        private Row After(Row row, char what, double stamp) => what switch
        {
            'J' => new(5, Math.Max(stamp, row.Stamp), Whose.Own, true, true),
            'C' or 'R' or 'N' => row.Whose == Whose.Nobody || (row.Whose != Whose.Own && stamp > row.Stamp) ? new(what == 'C' ? 2 : 4, stamp, Whose.Copy, true) : row,
            'L' or 'K' when row.Whose == Whose.Own || (row.Whose != Whose.Nobody && stamp <= row.Stamp) => row,
            'G' => row.Whose == Whose.Other && stamp > row.Stamp ? row with { Value = null, Stamp = stamp } : row,
            // All that is in a late counter had been copied here before.
            'L' when lateIsValue && isCounter && row.Whose == Whose.Copy => row,
            'L' when lateIsValue => new(late, stamp, Whose.Other, true),
            'L' or 'K' => new(null, stamp, Whose.Other, true),
            'U' when row.Whose is Whose.Copy or Whose.Own && stamp < row.Stamp => row,
            'W' or 'U' or 'e' => new(
                change switch { "writes" => 3, "deletes" => null, _ => (row.Value ?? 0) + (row.HasIncrease ? 0 : 3) }, Math.Max(stamp, row.Stamp), Whose.Own, row.HasCopy, true),
            _ => row,
        };
    }

    private static IEnumerable<string> LateStories(bool isPlain)
    {
        foreach (var more in isPlain ? "sSOKGNR" : "sSOKG")
        foreach (var does in isPlain ? new[] { "", "W", "U", "UW", "pe", "pa", "p" } : ["", "W", "pe", "pa", "p"])
        {
            foreach (var order in InAnyOrder($"L{more}{does}").Distinct())
            {
                // A further copy comes before the shard changes the key itself, and would not be taken after it.
                if (more == 'N' && does is not ("" or "pa" or "p"))
                    continue;
                // A shard does not take a row that is older than a range delete it has logged.
                if (more == 'G' && order.IndexOf('G') < order.IndexOf('L'))
                    continue;
                // Whether an opening has stored what a batch did just before is not for this test to say: with it the increase counts as done before
                // the delete is read, 5, and without it after that, 3. Both are told, by s and S and by the direct increase.
                if (order == "peOL")
                    continue;
                if (does.Length < 2 || order.IndexOf('p') < order.IndexOfAny(['e', 'a']))
                    yield return "C" + order;
            }
        }

        static IEnumerable<string> InAnyOrder(string rest) =>
            rest.Length <= 1 ? [rest] : rest.SelectMany((c, i) => InAnyOrder(rest.Remove(i, 1)).Select(o => c + o));
    }

    [Test]
    public async Task A_late_copy_counts_as_the_rule_says_whatever_else_happens(
        [Values("writes", "deletes", "deletes a counter, undeclared", "adds", "adds, undeclared")] string what, [Values("nothing", "nothing, and the copies tell", "a batch there", "it was here")] string before,
        [Values] bool lateIsValue, [Values] bool isAhead)
    {
        var change = what.Split(',', ' ')[0];
        var wrong = new List<string>();
        var played = 0;
        foreach (var steps in LateStories(IsPlainStory(what)))
        {
            played++;
            var model = new LateStoryModel(change, lateIsValue, isAhead ? 1000 : 1, late: IsPlainStory(what) ? 9 : 2, isCounter: !IsPlainStory(what));
            foreach (var step in steps)
                model.Take(step);
            var right = $"{Shown(model.Shown)} {OpenedAgain()} {OpenedAgain()} {OpenedAgain()} {Shown(model.Backup())}";
            string shown;
            try
            {
                shown = await TellLateStoryAsync(steps, what, before, lateIsValue, isAhead);
            }
            catch (Exception ex) when (ex is not SuccessException)
            {
                shown = $"{ex.GetType().Name} {ex.Message.Split('\n')[0]}";
            }

            if (shown != right)
                wrong.Add($"{steps}: {shown} for {right}");

            string OpenedAgain()
            {
                model.Open();
                return Shown(model.Shown);
            }
        }

        Assert.That(played, Is.GreaterThan(50), "the stories were told");
        Assert.That(wrong, Is.Empty, $"{wrong.Count} of {played}: {string.Join(" | ", wrong.Take(60))}");
    }

    private static string Shown(int? value) => value is null ? "-" : $"{value}";

    private static bool IsPlainStory(string what) => what is "writes" or "deletes";

    /// <summary>The open leaf, three openings with what is stored, and a backup of the whole log.</summary>
    private static async Task<string> TellLateStoryAsync(string steps, string what, string before, bool lateIsValue, bool isAhead)
    {
        var isPlain = IsPlainStory(what);
        // A copy that is sent by this build says what it stands on, and a plain value names itself.
        var tells = before.EndsWith("tell", StringComparison.Ordinal);
        var deletes = what.StartsWith("deletes", StringComparison.Ordinal);
        var mode = isPlain ? LatticeMergeMode.LwwRegister : LatticeMergeMode.GCounter;
        var it = what.EndsWith("undeclared", StringComparison.Ordinal) ? new DeletedBatchLeaf(mode, range: true, 0, 0) { Undeclared = true } : new DeletedBatchLeaf(mode, range: true, 0, 0);
        await it.OpenAsync();
        var copied = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 10);
        var batch = Guid.NewGuid();
        await TellWhatWasBeforeAsync();
        foreach (var step in steps)
        {
            switch (step)
            {
                case 'C':
                    if (before != "it was here")
                        await CopyAsync(2, copied);
                    break;
                case 'R' or 'N':
                    await CopyAsync(4, step == 'R' ? Later(copied, 0.5) : copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromMinutes(5).Ticks });
                    break;
                case 'L' or 'K':
                    var at = isAhead ? copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromMinutes(1).Ticks } : Later(copied, 1);
                    var isValue = step == 'L' && lateIsValue;
                    var late = isValue
                        ? BuildCommittedSet(it.Key, HeldAs(it, isPlain ? 9 : 2)) with { JoinedAs = !isPlain ? mode : tells ? LatticeMergeMode.LwwRegister : null, KnowsDeletes = tells, BuildsOnDelete = tells && isPlain ? at : null }
                        : BuildDelete(it.Key, treeId: MaterialiserTreeId);
                    // A shard that had written the row itself logs the copy of it without the mark.
                    Log(it.Leaf, 1, late with { Timestamp = step == 'K' ? Later(at, 0.25) : at, ShardIndex = step == 'K' ? 2 : 1, IsMerge = true, IsMigrated = isPlain || !isValue });
                    break;
                case 'G':
                    var from = isAhead ? copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromMinutes(1).Ticks } : Later(copied, 1);
                    Log(it.Leaf, 1, BuildDeleteRange(it.RangeStart, it.Neighbour + "\0", treeId: MaterialiserTreeId) with
                    {
                        Timestamp = Later(from, 0.5), ShardIndex = 1, DeleteScope = tells ? DeleteScope.NoneOpen : null, MatchedKeys = tells ? [it.Key] : null,
                    });
                    break;
                case 's':
                    await StoreSnapshotAsync(it);
                    break;
                case 'S' or 'O':
                    if (step == 'S')
                        await StoreSnapshotAsync(it);
                    await OpenAgainAsync();
                    break;
                case 'W':
                    await (deletes ? it.Leaf.Grain.DeleteAsync(it.Key) : it.WriteAsync(it.Key, 3));
                    break;
                case 'U':
                    using (LatticeHlcOverrideContext.With(isAhead ? copied with { WallClockTicks = copied.WallClockTicks + TimeSpan.FromSeconds(30).Ticks } : Later(copied, 0.7)))
                        await (deletes ? it.Leaf.Grain.DeleteAsync(it.Key) : it.WriteAsync(it.Key, 3));
                    break;
                case 'p' when deletes:
                    await PrepareDeleteAsync(it, batch);
                    break;
                case 'p':
                    if (isPlain)
                        await it.PrepareAsync(batch, 3);
                    else
                        await PrepareAsync(it, batch, await StageAsync(it, 3));
                    break;
                case 'e':
                    await it.CommitAsync(batch);
                    break;
                case 'a':
                    await it.AbortAsync(batch);
                    break;
            }
        }

        await it.PadAsync();
        var shown = Shown(await it.ReadAsync(it.Key));
        var backup = FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? $"{it.Decode(value)}" : "-";
        for (var i = 0; i < 3; i++)
        {
            await OpenAgainAsync();
            shown += $" {Shown(await it.ReadAsync(it.Key))}";
        }

        return $"{shown} {backup}";

        // A thousandth is a step of the counter.
        static HybridLogicalClock Later(HybridLogicalClock stamp, double by) => stamp with { Counter = stamp.Counter + (int)(by * 1000) };

        Task CopyAsync(int amount, HybridLogicalClock at)
        {
            var row = LwwValue<byte[]>.Create(HeldAs(it, amount), at);
            return tells
                ? CopyBatch.SendAsync(new LwwEntry(it.Key, row, mode) { DeletedUpTo = isPlain ? at : default(HybridLogicalClock), OpenChanges = [] }, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true))
                : it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = row }, isCrossShardMigration: true);
        }

        async Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            await it.Leaf.ActivateAsync();
        }

        async Task TellWhatWasBeforeAsync()
        {
            if (before == "a batch there")
            {
                var there = Guid.NewGuid();
                var record = BuildPreparedSet(there, it.Key, HeldAs(it, 2)) with { Timestamp = Later(copied, -5), ShardIndex = 1, PrepareStampOriginal = true };
                Log(it.Leaf, 1, isPlain ? record : record with { Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter });
                Log(it.Leaf, 1, BuildTerminal(there, committed: true) with { ShardIndex = 1 });
                it.Decide(there);
            }
            else if (before == "it was here")
            {
                // This shard wrote the row, the next one took it over, and it came back at the stamp it had. A counter is joined then, and logged without the mark.
                var written = BuildCommittedSet(it.Key, HeldAs(it, 2)) with { Timestamp = copied, ShardIndex = 0 };
                Log(it.Leaf, 1, isPlain ? written : written with { Value = null, Delta = GCounterDeltaBytes("r2", 2), Mode = LatticeMergeMode.GCounter });
                var back = written with { IsMerge = true, IsMigrated = isPlain, JoinedAs = isPlain ? null : LatticeMergeMode.GCounter, KnowsDeletes = !isPlain };
                Log(it.Leaf, 1, back with { ShardIndex = 1, IsMigrated = true });
                Log(it.Leaf, 1, back);
                await OpenAgainAsync();
            }
        }
    }
}
