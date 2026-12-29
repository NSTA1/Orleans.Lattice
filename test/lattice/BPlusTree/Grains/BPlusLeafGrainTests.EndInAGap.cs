using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The end of a batch is still being logged when the leaf opens, and others have ended above it (issue #7199). Once it has landed, the leaf
/// holds what it would hold had the append never been late, and so does one that opens after it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static IEnumerable<TestCaseData> EndsInAGap() =>
        from second in new[] { "a plain value", "a delete" }
        from late in new[] { "A", "V", "AV" }
        from end in new[] { "lands", "lands and is told again", "fails" }
        from steps in new[] { "aAbBvV", "aAsvV", "aAsvV, all in one log", "aAvVwW" }
        from delivered in new[] { true, false }
        where steps == "aAbBvV" || end == "lands"
        where end == "lands" || (second == "a plain value" && (late == "A" || end == "fails"))
        where (steps != "aAvVwW" && !steps.EndsWith("log") && delivered) || (late == "A" && end == "lands" && second == "a plain value")
        where delivered || steps == "aAbBvV"
        from decidedFirst in new[] { false, true }
        where !decidedFirst || (steps is "aAbBvV" or "aAsvV" && end == "lands" && delivered)
        select new TestCaseData(second, late, end, steps, delivered, decidedFirst);

    /// <summary>
    /// Two changes (a, b) and a batch that replaces the key (v), in every order. A small letter is a prepare and a capital one an end, and s is a
    /// single change, w a second value. The appends of the <paramref name="late"/> ends stay open: the leaf opens at '|', and they land at '!'. It opens twice there
    /// in every other story, but not beside a single change: a batch that has not ended by then can lose its effect without a late append too (#7182).
    /// Unless <paramref name="delivered"/>, the leaf only reads the ends that come after it has opened. If <paramref name="decidedFirst"/>, the registry has
    /// decided all of them before that. Such batches ran side by side, so any order of theirs is right.
    /// </summary>
    [TestCaseSource(nameof(EndsInAGap))]
    public async Task An_end_that_lands_after_the_opening_gets_its_place_in_every_order_of_three_batches(string second, string late, string end, string steps, bool delivered, bool decidedFirst)
    {
        var (wrong, runs) = (new List<string>(), 0);
        foreach (var order in Orders("", steps.Split(',')[0]))
        {
            for (var opens = late.Max(order.IndexOf) + 1; opens <= order.Length; opens++)
            {
                for (var lands = opens; lands <= order.Length; lands++)
                {
                    var story = order.Insert(lands, "!").Insert(opens, "|");
                    runs++;
                    var what = await TellAsync(story, late, second == "a delete", end, delivered, decidedFirst, endsIn: steps.EndsWith("log") ? 1 : 0, opensTwice: runs % 2 == 0 && !steps.Contains('w'));
                    if (what is not null)
                        wrong.Add($"{story}: {what}");
                }
            }
        }

        Assert.That(wrong, Is.Empty);

        static IEnumerable<string> Orders(string told, string left) => left.Length == 0 ? [told] :
            left.Where(step => char.IsLower(step) || !left.Contains(char.ToLowerInvariant(step)))
                .SelectMany(step => Orders(told + step, left.Replace(step.ToString(), "")));
    }

    /// <summary>
    /// Two appends are open, one of them the end (X) of a batch on another key. That one lands first ('1'), and the leaf reads its log ('?') before the
    /// other lands. Whatever ends or is read meanwhile, no row is logged that still has the change on top of the value. A row that a second value (w)
    /// has replaced is logged with what was changed beside that one. That value's prepare does not log it either.
    /// </summary>
    [Test]
    public async Task A_row_is_not_logged_while_a_change_in_it_may_have_no_place_there(
        [Values("xXavA|V|1?!?", "xXavA|V|?1?!?", "xXav|A|V|1?!?", "xXavA|Vs|1?!?", "xXavbA|V|1?B!?", "xXavbA|V|1?|B!?", "xXavbA|VB|1?!?", "avbA|V|?B?!?",
            "aAvV|wbBW!?", "aAvV|wbBW?!?", "aAvV|w!?", "aAvV|w!?W", "aAvV|wW!?", "aAvV|w?!?")] string story,
        [Values(0, 1)] int endsIn, [Values] bool isDelete) =>
        Assert.That(await TellAsync(story, "XA", isDelete, "lands", delivered: true, decidedFirst: false, endsIn, opensTwice: false), Is.Null);

    private static async Task<string?> TellAsync(string story, string late, bool isDelete, string end, bool delivered, bool decidedFirst, int endsIn, bool opensTwice)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.GoOnAsync(1);
        var log = it.Leaf.Wal[endsIn];
        var batches = "ABVWX".ToDictionary(name => name, _ => Guid.NewGuid());
        var isOpenedAgain = false;
        var open = new List<(char Name, long Offset, LatticeMutation End)>();
        foreach (var step in story)
        {
            switch (step)
            {
                case 'a': await StageOnAsync(it.Leaf.Grain, batches['A'], 2, it.Key); break;
                case 'x': await StageOnAsync(it.Leaf.Grain, batches['X'], 2, it.Key + "-other"); break;
                case 'b': await StageOnAsync(it.Leaf.Grain, batches['B'], 8, it.Key); break;
                case 's': await it.WriteAsync(it.Key, 16); break;
                case 'v' when isDelete: await StageDeleteAsync(it, batches['V'], it.Key); break;
                case 'v': await StageWholeCounterAsync(it, batches['V'], 4); break;
                case 'w': await StageWholeCounterAsync(it, batches['W'], 32); break;
                case 'A' or 'B' or 'V' or 'W' or 'X':
                    var ended = await EndAsync(step, delivers: !isOpenedAgain || delivered);
                    if (late.Contains(step))
                    {
                        open.Add((step, log.NewestOffset + 1, ended));
                        log.HoldOpen(log.NewestOffset + 1);
                    }

                    log.GrowTo(log.NewestOffset + 1, _ => ended);
                    break;
                case '|':
                    isOpenedAgain = true;
                    await it.GoOnAsync(1);
                    await it.PadAsync();
                    foreach (var name in DecidedAtTheOpening())
                        it.Decide(batches[name]);
                    await OpenAgainAsync();
                    if (opensTwice)
                        await OpenAgainAsync();
                    break;
                case '1':
                    log.Land(open[0].Offset, open[0].End);
                    open.RemoveAt(0);
                    break;
                case '?':
                    await it.Leaf.Grain.ReadLogForADeleteForTestAsync();
                    if (it.Leaf.Deactivated)
                        await OpenAgainAsync();
                    break;
                case '!':
                    foreach (var (_, offset, record) in open)
                    {
                        if (end == "fails")
                            log.GiveUp(offset);
                        else
                            log.Land(offset, record);
                    }

                    foreach (var (name, _, _) in open.Where(_ => end != "lands"))
                    {
                        var repeated = await EndAsync(name);
                        log.GrowTo(log.NewestOffset + 1, _ => repeated);
                    }

                    break;
            }
        }

        await it.Leaf.Grain.ReadLogForADeleteForTestAsync();
        if (it.Leaf.Deactivated)
            await OpenAgainAsync();
        var closed = await ReadAsync();
        await OpenAgainAsync();
        var again = await ReadAsync();
        if (story.Contains('w'))
        {
            // Which of two values stays is not the point here, only that a late append makes no difference.
            if (late.Length == 0)
                return $"{closed}, then {again}";
            var inTime = await TellAsync(story, "", isDelete, "lands", true, decidedFirst, endsIn, opensTwice);
            return $"{closed}, then {again}" == inTime ? null : $"{closed}, then {again}, instead of {inTime}";
        }

        // One that is logged a second time, because the first append failed, can stand above what had ended after it.
        if (decidedFirst)
            return closed == again && Orders().Any(at => closed == Expected(at)) ? null : $"{closed}, then {again}, instead of {string.Join(" or ", Orders().Select(Expected).Distinct())}";
        return closed == again && (closed == Expected(story.IndexOf) || (end == "fails" && closed == Expected(step => late.Contains(step) ? story.Length + story.IndexOf(step) : story.IndexOf(step) + (story.IndexOf(step) > story.IndexOf('!') ? 2 * story.Length : 0))))
            ? null : $"{closed}, then {again}, instead of {Expected(story.IndexOf)}";

        IEnumerable<char> DecidedAtTheOpening() => !decidedFirst ? [] :
            batches.Keys.Where(name => story.IndexOf(char.ToLowerInvariant(name)) is >= 0 and var prepared && prepared < story.IndexOf('|') && story.IndexOf(name) > story.IndexOf('|'));

        // Each of them ends at the opening or when the leaf is told.
        IEnumerable<Func<char, int>> Orders()
        {
            var decided = DecidedAtTheOpening().ToArray();
            for (var early = 0; early < 1 << decided.Length; early++)
            {
                foreach (var order in Permutations(decided.Where((_, i) => (early >> i & 1) == 1).ToArray()))
                    yield return step => 10 * story.IndexOf(step) is var at && Array.IndexOf(order, step) is >= 0 and var place ? 10 * story.IndexOf('|') + 1 + place : at;
            }
        }

        static IEnumerable<char[]> Permutations(char[] of) => of.Length < 2 ? [of] : of.SelectMany(first => Permutations([.. of.Where(x => x != first)]).Select(rest => (char[])[first, .. rest]));

        // A delete replaces what was prepared before it, a plain value what had ended before it as well.
        int? Expected(Func<char, int> at)
        {
            var stays = (Stays('a', 'A') ? 2 : 0) + (Stays('b', 'B') ? 8 : 0) + (at('s') > at('v') ? 16 : 0);
            return !isDelete ? 4 + stays : stays == 0 ? null : stays;

            bool Stays(char prepared, char ended) => at(prepared) > at('v') || (!isDelete && at(ended) > at('V'));
        }

        // What a batch stages beside its change is no counter here, and never to be read.
        async Task<int?> ReadAsync() => await it.Leaf.Grain.GetAsync(it.Key) is not { } value ? null : value.AsSpan().SequenceEqual("staged"u8) ? -1 : it.Decode(value);

        Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            return it.Leaf.ActivateAsync();
        }

        // As a batch does it: the leaf is told first, and the end is logged after that.
        async Task<LatticeMutation> EndAsync(char name, bool delivers = true)
        {
            it.Decide(batches[name]);
            var ended = BuildTerminal(batches[name], committed: true) with { Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) };
            if (delivers)
                await it.Leaf.Grain.ApplyTxTerminalAsync(batches[name], committed: true);
            return ended;
        }
    }
}
