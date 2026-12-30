using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The leaf has put an older batch's change on top of a newer value, because it had to take the batch from the registry, and will open again
    /// (issue #7199). What a caller gets confirmed until then is there afterwards. Where a value goes by the prepares no late append can change it, and the leaf need not open again.
    /// </summary>
    [Test]
    public async Task A_write_that_is_confirmed_before_the_leaf_opens_again_stays(
        [Values("an increment", "a plain value", "a plain value in a batch call", "a plain value on a version", "a value if absent", "a delete", "a batch's change", "a batch's value")] string write,
        [Values("before the end has landed", "before it is read", "once it is read")] string when, [Values] bool goesByEnds)
    {
        var it = goesByEnds ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = string.Empty } : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.GoOnAsync(1);
        var log = it.Leaf.Wal[0];
        var (change, value) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        var late = await EndAsync(change);
        var gap = log.NewestOffset + 1;
        log.HoldOpen(gap);
        log.GrowTo(gap);
        await StageWholeCounterAsync(it, value, 4);
        var ended = await EndAsync(value);
        log.GrowTo(log.NewestOffset + 1, _ => ended);
        await OpenAgainAsync();
        it.Leaf.Grain.OwedReadWait = TimeSpan.FromMilliseconds(50);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(goesByEnds ? 6 : 4), "precondition: the change is on top of the value if the ends count");

        var told = "";
        if (when == "before the end has landed")
            told = await WriteAsync();
        log.Land(gap, late);
        if (when == "before it is read")
            told = await WriteAsync();
        await it.Leaf.Grain.ReadLogForADeleteForTestAsync();
        if (when == "once it is read")
            told = await WriteAsync();
        await it.Leaf.Grain.ReadLogForADeleteForTestAsync();
        Assert.That(it.Leaf.Deactivated, Is.EqualTo(goesByEnds), "the leaf opens again if the ends count");
        if (!goesByEnds)
            Assert.That(told, Is.EqualTo("confirmed"));
        await OpenAgainAsync();
        var after = await it.ReadAsync(it.Key);
        TestContext.Out.WriteLine($"TABLEW|{write}|{when}|{told}|{after}");
        int? expected = told != "confirmed" ? 4 : write switch
        {
            "an increment" => 20,
            "a batch's change" => 20,
            "a delete" => null,
            "a value if absent" => 4,
            _ => 16,
        };
        Assert.That(after, Is.EqualTo(expected));

        Task OpenAgainAsync()
        {
            it.Leaf.Crash();
            return it.Leaf.ActivateAsync();
        }

        async Task<LatticeMutation> EndAsync(Guid batch)
        {
            it.Decide(batch);
            var end = BuildTerminal(batch, committed: true) with { Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) };
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
            return end;
        }

        async Task<string> WriteAsync()
        {
            var whole = WholeCounter(16);
            try
            {
                switch (write)
                {
                    case "an increment": await it.WriteAsync(it.Key, 16); break;
                    case "a plain value": await it.Leaf.Grain.SetAsync(it.Key, whole); break;
                    case "a plain value in a batch call": await it.Leaf.Grain.SetManyAsync([new(it.Key, whole)]); break;
                    case "a plain value on a version":
                        if (!(await it.Leaf.Grain.SetIfVersionAsync(it.Key, whole, (await it.Leaf.Grain.GetWithVersionAsync(it.Key)).Version)).Success)
                            return "another version";
                        break;
                    case "a value if absent": await it.Leaf.Grain.GetOrSetAsync(it.Key, whole); break;
                    case "a delete": await it.Leaf.Grain.DeleteAsync(it.Key); break;
                    default:
                        var batch = Guid.NewGuid();
                        await (write == "a batch's change" ? StageOnAsync(it.Leaf.Grain, batch, 16, it.Key) : StageWholeCounterAsync(it, batch, 16));
                        var end = await EndAsync(batch);
                        log.GrowTo(log.NewestOffset + 1, _ => end);
                        break;
                }

                return "confirmed";
            }
            catch (LatticeSaturatedException)
            {
                return "refused";
            }
        }

        static byte[] WholeCounter(int amount)
        {
            var shape = CrdtShape.ForGCounter();
            var state = shape.CreateEmpty();
            shape.MergeDelta(state, shape.DeserializeDelta(GCounterDeltaBytes($"r{amount}", amount)));
            return shape.SerializeState(state);
        }
    }

    /// <summary>In a tree where a value goes by the ends. The leaf opens again only where their order counts, and stores snapshots as soon as it has nothing left to put right.</summary>
    [TestCase("aAvV", "lands", true)]
    [TestCase("aAvV", "fails", false)]
    [TestCase("aAvV", "comes last", false)]
    [TestCase("aAvV", "lands within two minutes", true)]
    [TestCase("aAvV", "lands after two minutes", false)]
    [TestCase("aAvV", "never settles", false)]
    [TestCase("vVaA", "lands", false)]
    [TestCase("aA", "lands", false)]
    [TestCase("aAxX", "lands", false)]
    public Task A_leaf_beside_an_open_append_opens_again_only_if_the_order_of_the_ends_counts(string story, string end, bool opensAgain) =>
        OpenBesideAnAppendAsync(new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = string.Empty }, story, end, opensAgain, goesByEnds: true);

    /// <summary>In a tree that declares nothing a value goes by the prepares. No late end opens a leaf again there, and none holds a snapshot back.</summary>
    [Test]
    public Task A_leaf_beside_an_open_append_never_opens_again_where_the_prepares_count(
        [Values("aAvV", "vVaA", "aA", "aAxX")] string story, [Values("lands", "fails", "comes last", "never settles")] string end) =>
        OpenBesideAnAppendAsync(new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true }, story, end, opensAgain: false, goesByEnds: false);

    private static async Task OpenBesideAnAppendAsync(DeletedBatchLeaf it, string story, string end, bool opensAgain, bool goesByEnds)
    {
        var clock = new ManualTimeProvider();
        it.Leaf.Clock = clock;
        await it.OpenAsync();
        await it.GoOnAsync(1);
        var log = it.Leaf.Wal[0];
        var (change, value) = (Guid.NewGuid(), Guid.NewGuid());
        var (gap, late) = (0L, default(LatticeMutation));
        foreach (var step in story)
        {
            switch (step)
            {
                case 'a': await StageOnAsync(it.Leaf.Grain, change, 2, it.Key); break;
                case 'v': await StageWholeCounterAsync(it, value, 4); break;
                case 'x': await StageDeleteAsync(it, value, it.Key); break;
                case 'A':
                    late = await EndAsync(change);
                    if (end == "comes last")
                        break;
                    gap = log.NewestOffset + 1;
                    log.HoldOpen(gap);
                    log.GrowTo(gap);
                    break;
                default:
                    var ended = await EndAsync(value);
                    log.GrowTo(log.NewestOffset + 1, _ => ended);
                    break;
            }
        }

        await it.GoOnAsync(1);
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();

        // The opening may store one before it settles the batch.
        it.Leaf.Stored = null;
        await it.Leaf.Grain.CaptureSnapshotAsync();
        if (story == "aAvV" && end != "comes last" && goesByEnds)
            Assert.That(it.Leaf.Stored, Is.Null, "no snapshot holds what may be wrong");
        if (!goesByEnds)
            Assert.That(it.Leaf.Stored, Is.Not.Null, "nothing may be wrong");

        clock.Advance(TimeSpan.FromSeconds(end == "lands within two minutes" ? 119 : end is "lands after two minutes" or "never settles" ? 120 : 0));
        if (end == "fails")
            log.GiveUp(gap);
        else if (end == "comes last")
            log.GrowTo(log.NewestOffset + 1, _ => late);
        else if (end != "never settles")
            log.Land(gap, late);
        await it.Leaf.Grain.ReadLogForADeleteForTestAsync();
        Assert.That(it.Leaf.Deactivated, Is.EqualTo(opensAgain));
        await it.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(it.Leaf.Stored, opensAgain ? Is.Null : Is.Not.Null);

        async Task<LatticeMutation> EndAsync(Guid batch)
        {
            it.Decide(batch);
            var ended = BuildTerminal(batch, committed: true) with { Timestamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()) };
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
            return ended;
        }
    }
}
