using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6979. A log partition shows a reader nothing at or above an append that is still
/// open, although later appends are stored and acknowledged. A leaf that opens then has to
/// hold what it owns above that append, and must never count as read what the append may
/// still land below.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// Every kind of record lies above the open append of partition 0: a write over an older
    /// one, a delete, a range delete of a key of partition 1, and the prepare of a saga whose
    /// commit is readable in partition 1, which is read last and so applies it in place.
    /// </summary>
    [Test]
    public async Task Opening_leaf_holds_what_is_stored_above_an_open_append_and_does_not_count_it_as_read(
        [Values] bool firstRecord, [Values(1, int.MaxValue)] int recordsPerPage)
    {
        var (written, deleted, prepared, late) = (DeferredWorkKey(0), DeferredWorkKey(0, 1), DeferredWorkKey(0, 2), DeferredWorkKey(0, 3));
        var (ranged, other) = (DeferredWorkKey(1), DeferredWorkKey(1, 1));
        var saga = Guid.NewGuid();
        var open = firstRecord ? 0L : 3L;
        var leaf = new DeferredWorkLeaf();
        var log = leaf.Wal[0];
        log.HoldOpen(open);
        log.GrowTo(open + 4, o => (o - open) switch
        {
            1 => BuildCommittedSet(written, DeferredWorkValue("new"), hlcPhysical: 200),
            2 => BuildDelete(deleted, hlcPhysical: 210, treeId: MaterialiserTreeId),
            3 => BuildDeleteRange(ranged, ranged + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId),
            4 => BuildPreparedSet(saga, prepared, DeferredWorkValue("saga"), hlcPhysical: 220),
            _ => BuildCommittedSet(o == 1 ? written : deleted, DeferredWorkValue("old"), hlcPhysical: 100),
        });
        log.MaxRecordsPerSlice = recordsPerPage;
        leaf.Wal[1].GrowTo(6, o => o switch
        {
            1 => BuildCommittedSet(ranged, DeferredWorkValue("old"), hlcPhysical: 100),
            6 => BuildTerminal(saga, committed: true),
            _ => BuildCommittedSet(other, DeferredWorkValue("other"), hlcPhysical: 100 + o),
        });

        await leaf.ActivateAsync();

        await AssertValuesAsync("behind the open append");
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(open - 1), "the open append is still to be read");

        await leaf.RestartAsync(cleanly: true);
        await AssertValuesAsync("after a restart behind it");
        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition?[0] ?? -1, Is.LessThan(open), "nor does the saved checkpoint pass it");

        log.Land(open, BuildCommittedSet(late, DeferredWorkValue("late"), hlcPhysical: 150));
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await AssertValuesAsync("once it has landed");
        Assert.That(await leaf.Grain.GetAsync(late), Is.EqualTo(DeferredWorkValue("late")));
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(log.NewestOffset));

        async Task AssertValuesAsync(string when)
        {
            var found = new List<string>();
            foreach (var key in new[] { written, deleted, prepared, ranged, other })
                found.Add(await leaf.Grain.GetAsync(key) is { } value ? System.Text.Encoding.UTF8.GetString(value) : "absent");
            Assert.That(string.Join(' ', found), Is.EqualTo("new absent saga absent other"), when);
        }
    }

    /// <summary>
    /// Load shedding, which one slow or failed append starts, defers the timer's other reads. It
    /// must not defer this one: until then the leaf answers without an acknowledged write.
    /// </summary>
    [Test]
    public async Task Timer_reads_an_append_that_landed_after_the_leaf_opened_also_while_the_storage_sheds_load()
    {
        var key = DeferredWorkKey(0);
        var leaf = new DeferredWorkLeaf();
        var log = leaf.Wal[0];
        log.HoldOpen(0);
        log.GrowTo(0);
        await leaf.ActivateAsync();
        var shedding = new SheddingGate();
        leaf.Grain.UseEstateLoadSheddingForTest(shedding);
        log.Land(0, BuildCommittedSet(key, DeferredWorkValue("late")));

        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("late")));
        Assert.That(shedding.Asks, Is.Empty);

        log.GrowTo(1, _ => BuildCommittedSet(key, DeferredWorkValue("later"), hlcPhysical: 900));
        await leaf.Grain.DispatchTimerDriveAsync(leaf.Wal.Length, BPlusLeafGrain.StalledDriveArm, cutFirst: true);

        Assert.That(shedding.Asks, Has.Count.EqualTo(1), "a leaf that owes no such read asks");
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.Zero, "and waits");
    }

    /// <summary>
    /// The append is stored after the leaf has opened, and is the only record the leaf owns in
    /// that partition. Its caller may still be told that it succeeded, so the timer reads it.
    /// </summary>
    [Test]
    public async Task Timer_reads_an_append_that_landed_after_the_leaf_opened_where_the_leaf_has_no_row_and_no_checkpoint()
    {
        var key = DeferredWorkKey(0);
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].HoldOpen(0);
        leaf.Wal[0].GrowTo(0);
        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(-1), "precondition");
        leaf.Wal[0].Coordinator.ClearReceivedCalls();

        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);
        Assert.That(ReadsOfPartition0(), Is.Zero, "nothing is readable yet");

        leaf.Wal[0].Land(0, BuildCommittedSet(key, DeferredWorkValue("late")));
        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("late")));

        leaf.Wal[0].Coordinator.ClearReceivedCalls();
        await leaf.Grain.OnCoverageLagTimerFireAsync(CancellationToken.None);
        Assert.That(ReadsOfPartition0(), Is.Zero, "and it is read once");

        int ReadsOfPartition0() => leaf.Wal[0].Coordinator.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync));
    }

    /// <summary>A partition without a row or a checkpoint is released to the log's trim, but not while an open append may hold a record of the leaf.</summary>
    [Test]
    public async Task Leaf_holds_the_log_of_a_partition_whose_open_append_may_be_its_own([Values] bool open)
    {
        var leaf = new DeferredWorkLeaf();
        if (open)
        {
            leaf.Wal[0].HoldOpen(0);
            leaf.Wal[0].GrowTo(0);
        }

        leaf.Wal[1].GrowTo(1, _ => BuildCommittedSet(DeferredWorkKey(1), DeferredWorkValue("v")));
        IReadOnlyList<MaterialiserPinReport>? pins = null;
        leaf.Reporter.FlushDurableMaterialiserFrontierAsync(
            Arg.Any<string>(), Arg.Do<IReadOnlyList<MaterialiserPinReport>>(reports => pins = reports), Arg.Any<CancellationToken>()).Returns(true);
        await leaf.ActivateAsync();

        await leaf.Grain.FlushDurableMaterialiserFrontierAsync();

        Assert.That(pins![0].Frontier == HybridLogicalClock.Zero, Is.EqualTo(open));
    }

    /// <summary>During a rolling upgrade the coordinator may run on a silo without the new call, or the log shard on one without the new field.</summary>
    [Test]
    public async Task Opening_leaf_reads_to_the_head_when_an_older_silo_answers([Values] bool coordinatorIsOlder)
    {
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].HoldOpen(2);
        leaf.Wal[0].GrowTo(3, o => BuildCommittedSet(DeferredWorkKey(0, (int)o), DeferredWorkValue("v")));
        leaf.Wal[0].Coordinator.GetReplayCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(_ => coordinatorIsOlder
                ? Task.FromException<WalSplitCut>(new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " \"x\"."))
                : Task.FromResult(new WalSplitCut(2, ForeignHigh: 3, UnstampedWatermark: -1)));

        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(0, 1)), Is.EqualTo(DeferredWorkValue("v")));
        Assert.That(leaf.Wal[0].Shard.ReceivedCalls().Select(c => c.GetMethodInfo().Name), Has.None.EqualTo(nameof(IWalShardGrain.ReadSettledAsync)));
    }
}
