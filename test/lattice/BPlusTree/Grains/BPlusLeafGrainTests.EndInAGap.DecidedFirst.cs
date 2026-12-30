using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A change is prepared, and then a value or delete of the key. That one ends, and its append is still open when the leaf opens. The change's batch is
    /// decided by then, but the leaf is told only after it has opened: so the change ended last (issue #7199). It was prepared first, and the value or delete removes it.
    /// It does not matter where the late append lands, so the leaf does not open again for it.
    /// </summary>
    [Test]
    public async Task A_change_that_was_decided_before_the_leaf_opened_beside_an_open_append_stays_removed(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet, LatticeMergeMode.OrMap)] LatticeMergeMode kind,
        [Values("a value", "a delete")] string second,
        [Values("told, lands", "lands, told", "told, lands, logged", "told, given up, logged again")] string then)
    {
        var story = await StartAsync(kind);
        await story.StageAsync(story.Change, 1, whole: false);
        await (second == "a value" ? story.StageAsync(story.Value, 2, whole: true) : StageDeleteAsync(story.It, story.Value));
        await story.EndInGapAsync(story.Value);
        story.It.Decide(story.Change);
        await story.OpenAsync();

        // The opening may store one before it settles the batches.
        var stored = story.It.Leaf.Stored;
        story.It.Leaf.Stored = null;
        await story.It.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(story.It.Leaf.Stored, Is.Not.Null, "nothing may be wrong");
        story.It.Leaf.Stored ??= stored;

        LatticeMutation told = default;
        foreach (var step in then.Split(", "))
        {
            switch (step)
            {
                case "told":
                    told = await story.TellAsync(story.Change);
                    if (!then.Contains("logged"))
                        story.Append(told);
                    break;
                case "lands":
                    story.Land();
                    break;
                case "given up":
                    story.Log.GiveUp(story.Gap);
                    break;
                default:
                    if (then.Contains("logged,") || then.EndsWith("logged"))
                        await story.ReadLogAsync();
                    if (step == "logged again")
                        story.Append(story.Late);
                    story.Append(told);
                    break;
            }
        }

        await story.ReadLogAsync();
        Assert.That(story.It.Leaf.Deactivated, Is.False, "it opens again once at most");
        var read = await story.ReadAsync();
        await story.It.Leaf.Grain.CaptureSnapshotAsync();
        Assert.That(story.It.Leaf.Stored, Is.Not.Null, "nothing is left to put right");
        await story.OpenAsync();
        Assert.That((read, await story.ReadAsync()), Is.EqualTo(second == "a value" ? ("2", "2") : ("", "")));
    }

    /// <summary>The value counts alone where the change ended before it, or was decided before the value was prepared, whatever is late.</summary>
    [Test]
    public async Task A_change_that_ended_before_a_value_does_not_come_back_beside_an_open_append(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet, LatticeMergeMode.OrMap)] LatticeMergeMode kind,
        [Values("ended and logged", "ended in the gap too", "decided before the value was prepared")] string change)
    {
        var story = await StartAsync(kind);
        await story.StageAsync(story.Change, 1, whole: false);
        if (change == "decided before the value was prepared")
            story.It.Decide(story.Change);
        await story.StageAsync(story.Value, 2, whole: true);
        LatticeMutation first = default;
        if (change != "decided before the value was prepared")
        {
            first = await story.TellAsync(story.Change);
            if (change == "ended and logged")
                story.Append(first);
            else
                story.Hold();
        }

        var before = story.Gap;
        await story.EndInGapAsync(story.Value);
        await story.OpenAsync();
        if (change == "ended in the gap too")
            story.Log.Land(before, first);
        story.Land();
        if (change == "decided before the value was prepared")
            story.Append(await story.TellAsync(story.Change));
        await story.ReadLogAsync();
        var read = await story.ReadAsync();
        await story.OpenAsync();
        Assert.That((read, await story.ReadAsync()), Is.EqualTo(("2", "2")));
    }

    /// <summary>One leaf opens beside one open append after the other, with a new pair of batches each time. It opens again once for each, where a value goes by the ends.</summary>
    [Test]
    public async Task A_leaf_opens_again_once_for_each_open_append()
    {
        var story = await StartAsync(LatticeMergeMode.GCounter, goesByEnds: true);
        for (var i = 0; i < 6; i++)
        {
            story = story with { Change = Guid.NewGuid(), Value = Guid.NewGuid() };
            await story.StageAsync(story.Change, 1, whole: false);
            await story.StageAsync(story.Value, 2, whole: true);
            await story.EndInGapAsync(story.Value);
            story.It.Decide(story.Change);
            await story.OpenAsync();
            story.Append(await story.TellAsync(story.Change));
            story.Land();
            await story.It.Leaf.Grain.ReadLogForADeleteForTestAsync();
            Assert.That(story.It.Leaf.Deactivated, Is.True);
            await story.OpenAsync();
            await story.It.Leaf.Grain.ReadLogForADeleteForTestAsync();
            Assert.That(story.It.Leaf.Deactivated, Is.False);
            Assert.That(await story.ReadAsync(), Is.EqualTo("1,2"));
        }
    }

    private static async Task<GapStory> StartAsync(LatticeMergeMode kind, bool goesByEnds = false)
    {
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, CrdtShape.ForOrMap<string, PnCounter>());
        var it = goesByEnds ? new DeletedBatchLeaf(kind, false, 1, 0) { ClusterId = string.Empty } : kind == LatticeMergeMode.OrMap ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Shapes = shapes } : new DeletedBatchLeaf(kind, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.GoOnAsync(1);
        return new(it, kind) { Change = Guid.NewGuid(), Value = Guid.NewGuid() };
    }

    private sealed record GapStory(DeletedBatchLeaf It, LatticeMergeMode Kind)
    {
        internal Guid Change { get; init; }
        internal Guid Value { get; init; }
        internal long Gap { get; private set; }
        internal LatticeMutation Late { get; private set; }
        internal GrowingWal Log => It.Leaf.Wal[0];

        private CrdtShape Shape => Kind switch
        {
            LatticeMergeMode.GCounter => CrdtShape.ForGCounter(),
            LatticeMergeMode.OrSet => CrdtShape.ForOrSet(),
            _ => CrdtShape.ForOrMap<string, PnCounter>(),
        };

        /// <summary>Adds the number to what the key holds, or replaces that by a value with the number alone.</summary>
        internal async Task StageAsync(Guid batch, int number, bool whole)
        {
            var delta = Kind switch
            {
                LatticeMergeMode.GCounter => GCounterDeltaBytes($"r{number}", number),
                LatticeMergeMode.OrSet => SingleAddOrSetDelta($"{number}", $"r{number}"),
                _ => ReplayDeltaBytes(LatticeMergeMode.OrMap, number),
            };
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            if (whole)
            {
                var state = Shape.CreateEmpty();
                Shape.MergeDelta(state, Shape.DeserializeDelta(delta));
                await PrepareAsync(It.Leaf.Grain, batch, Shape.SerializeState(state), It.Key);
                return;
            }

            using var change = LatticeDeltaContext.With(delta);
            using var kind = LatticeStagedKindContext.With(It.Key, Kind);
            await PrepareAsync(It.Leaf.Grain, batch, "staged"u8.ToArray(), It.Key);
        }

        internal async Task<LatticeMutation> TellAsync(Guid batch)
        {
            It.Decide(batch);
            var end = BuildTerminal(batch, committed: true) with { Timestamp = HybridLogicalClock.Tick(await It.Leaf.Grain.GetClockAsync()) };
            await It.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
            return end;
        }

        internal void Hold()
        {
            Gap = Log.NewestOffset + 1;
            Log.HoldOpen(Gap);
            Log.GrowTo(Gap);
        }

        internal async Task EndInGapAsync(Guid batch)
        {
            Late = await TellAsync(batch);
            Hold();
        }

        internal void Land() => Log.Land(Gap, Late);

        internal void Append(LatticeMutation end) => Log.GrowTo(Log.NewestOffset + 1, _ => end);

        internal async Task OpenAsync()
        {
            await It.GoOnAsync(1);
            It.Leaf.Crash();
            await It.Leaf.ActivateAsync();
        }

        /// <summary>The leaf reads its log, and is called again if it has given itself up.</summary>
        internal async Task ReadLogAsync()
        {
            await It.Leaf.Grain.ReadLogForADeleteForTestAsync();
            if (!It.Leaf.Deactivated)
                return;
            It.Leaf.Crash();
            await It.Leaf.ActivateAsync();
        }

        /// <summary>The numbers in the value.</summary>
        internal async Task<string> ReadAsync()
        {
            if (await It.Leaf.Grain.GetAsync(It.Key) is not { } value)
                return "";
            return Shape.DeserializeState(value) switch
            {
                GCounter counter => string.Join(',', counter.Increments.Values.Order()),
                OrSet set => string.Join(',', set.Elements().Select(static e => System.Text.Encoding.UTF8.GetString(e)).Order()),
                OrMap<string, PnCounter> map => string.Join(',', map.Keys().Select(static key => key[2..]).Order()),
                var other => throw new InvalidOperationException($"{other}"),
            };
        }
    }
}
