using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An opening with a long log behind it reads in two passes: the first only as far as its cut asks, the second to the end. What tells in
/// which order the batches have ended belongs to the opening as a whole (issue #7198).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The leaf of <paramref name="it"/> on a new silo. Its first pass reads each partition only to <paramref name="caps"/>.</summary>
    private static async Task<DeferredWorkLeaf> OpenInTwoPassesAsync(DeletedBatchLeaf it, long[] caps, Func<Guid, TxStatus> decided, int room = LatticeOptions.DefaultMaxDurableUnresolvedReplayWork, Action<DeferredWorkLeaf>? beforeItOpens = null, int attemptsAllowed = 5)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var rig = new LiveAdvanceRig(DeferredWorkPartitions);
        rig.FenceGate.IsPreArmOpen = true;
        await InitialiseOwnMarkerAsync(rig);
        var leaf = new DeferredWorkLeaf(rig) { Wal = it.Leaf.Wal, WritesLog = true, Stored = it.Leaf.Stored, Cap = room, PersistInterval = TimeSpan.FromHours(1) };
        leaf.Registry.GetStatusAsync(Arg.Any<Guid>()).Returns(c => Task.FromResult(decided(c.ArgAt<Guid>(0))));
        leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(c => Task.FromResult(decided(c.ArgAt<Guid>(0))));
        var cuts = new int[DeferredWorkPartitions];
        for (var p = 0; p < DeferredWorkPartitions; p++)
        {
            var (wal, partition) = (leaf.Wal[p], p);
            wal.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
                .Returns(_ => Task.FromResult(new WalSplitCut(wal.Head, ForeignHigh: cuts[partition]++ == 0 ? caps[partition] : wal.NewestOffset, UnstampedWatermark: -1)));
            wal.Coordinator.ClearReceivedCalls();
        }

        it.Leaf.Crash();
        beforeItOpens?.Invoke(leaf);
        for (var attempts = 1; ; attempts++)
        {
            try
            {
                Array.Clear(cuts);
                await leaf.ActivateAsync();
                return leaf;
            }
            catch (OperationCanceledException) when (attempts < attemptsAllowed)
            {
                leaf.Crash();
            }
        }
    }

    private static long[] ReadsFrom(GrowingWal wal) =>
        [.. wal.Coordinator.ReceivedCalls().Where(static call => call.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync)).Select(static call => (long)call.GetArguments()[0]!)];

    private static void AssertReadInTwoPasses(DeferredWorkLeaf leaf, long[] caps)
    {
        for (var p = 0; p < DeferredWorkPartitions; p++)
        {
            var bounds = SliceReadUpperBounds(leaf.Wal[p].Coordinator);
            Assert.That(bounds, Does.Contain(caps[p]), $"precondition: the first pass reads partition {p} to its cap");
            Assert.That(bounds.Max(), Is.EqualTo(leaf.Wal[p].NewestOffset), $"the second pass reads partition {p} to its end");
        }
    }

    /// <summary>A change ends, and only its own shard logs that. Then a batch over two shards replaces it. The caps leave out the first end alone.</summary>
    private static async Task<(DeletedBatchLeaf It, long[] Caps, Guid Adds)> ReplacedAboveTheCapAsync(string second, int readLast, bool goesOn)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
        await it.GoOnAsync(6);
        var (adds, replaces, last) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, adds, 2, it.Key);
        var beforeItsEnd = it.Leaf.Wal[0].NewestOffset;
        await it.CommitAsync(adds);
        if (second == "a delete")
            await StageDeleteAsync(it, replaces, it.Key);
        else
            await StageWholeCounterAsync(it, replaces, 4);
        await it.CommitAsync(replaces);
        LogEndOfOtherShard(it, replaces);
        long[] caps = [beforeItsEnd, it.Leaf.Wal[1].NewestOffset];
        if (goesOn)
        {
            await StageOnAsync(it.Leaf.Grain, last, 8, it.Key);
            await it.CommitAsync(last);
        }

        await it.PadAsync();
        return (it, caps, adds);
    }

    /// <summary>
    /// The first pass reads the other shard's copy of the later end, and not the earlier end. It must not go by that, nor by what the registry says.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task A_batch_whose_end_the_first_pass_does_not_read_keeps_its_place(
        [Values("a plain value", "a delete")] string second, [Values] bool registryForgets, [Values(0, 1)] int readLast, [Values] bool goesOn, [Values(0, 1, 1000)] int room)
    {
        var (it, caps, _) = await ReplacedAboveTheCapAsync(second, readLast, goesOn);
        var expected = await it.ReadAsync(it.Key);
        Assert.That(expected, Is.EqualTo((second, goesOn) switch { ("a delete", false) => null, ("a delete", true) => 8, (_, false) => 4, _ => (int?)12 }), "the open leaf");

        var leaf = await OpenInTwoPassesAsync(it, caps, _ => registryForgets ? TxStatus.InFlight : TxStatus.Committed, room);

        AssertReadInTwoPasses(leaf, caps);
        if (room == 1000)
        {
            foreach (var wal in leaf.Wal)
                Assert.That(ReadsFrom(wal), Is.Unique, "the second pass begins where the first has ended");
        }

        Assert.That(await ReadCounterAsync(leaf.Grain, it.Key), Is.EqualTo(expected));
    }

    /// <summary>The opening ends at any read of either pass, and what it has stored by then is all that the next one has.</summary>
    [Test]
    [NonParallelizable]
    public async Task An_opening_that_ends_between_its_passes_forgets_no_end(
        [Values("a plain value", "a delete")] string second, [Values] bool registryForgets, [Values(0, 1)] int readLast, [Values(0, 1000)] int room, [Values] bool storesRowAtOnce)
    {
        var wasCutBetween = false;
        for (var cut = 1; ; cut += 7)
        {
            var (it, caps, _) = await ReplacedAboveTheCapAsync(second, readLast, goesOn: true);
            var (reads, isCut) = (0, false);
            var leaf = await OpenInTwoPassesAsync(it, caps, _ => registryForgets ? TxStatus.InFlight : TxStatus.Committed, room, leaf =>
            {
                foreach (var wal in leaf.Wal)
                {
                    wal.OnRead = async () =>
                    {
                        if (++reads != cut)
                            return;
                        isCut = true;
                        wasCutBetween |= leaf.State.State.UnresolvedReplayWork?.Any(static work => work.Mutation is { Kind: MutationKind.TxCommit, ShardIndex: 1 }) == true;
                        if (storesRowAtOnce)
                            await leaf.State.WriteStateAsync();
                        throw new OperationCanceledException("cut short");
                    };
                }
            });
            Assert.That(await ReadCounterAsync(leaf.Grain, it.Key), Is.EqualTo(second == "a delete" ? 8 : 12), $"cut at read {cut}");
            if (!isCut)
                break;
        }

        Assert.That(wasCutBetween || room == 0, Is.True, "precondition: one opening ended while a copy was held back");
    }

    /// <summary>An open leaf reads its log again only to a cap, past the prepares and the later end, and not to the earlier end.</summary>
    [Test]
    [NonParallelizable]
    public async Task A_capped_read_of_an_open_leaf_changes_nothing(
        [Values("a plain value", "a delete")] string second, [Values] bool registryForgets, [Values(0, 1)] int readLast, [Values] bool goesOn)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var (it, caps, _) = await ReplacedAboveTheCapAsync(second, readLast, goesOn);
        var expected = await it.ReadAsync(it.Key);
        if (registryForgets)
            it.Leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(Task.FromResult(TxStatus.InFlight));
        foreach (var wal in it.Leaf.Wal)
            wal.Coordinator.ClearReceivedCalls();
        for (var p = 0; p < DeferredWorkPartitions; p++)
            it.Leaf.Grain.NoteReportedBoundCatchUp(p, DeferredWorkPartitions, caps[p]);
        Assert.That(it.Leaf.Grain.TakeReportedBoundCatchUp(), Is.True, "precondition: the leaf owes a read");

        await it.Leaf.Grain.DispatchTimerDriveAsync(DeferredWorkPartitions, BPlusLeafGrain.ReportedBoundCatchUpArm);

        for (var p = 0; p < DeferredWorkPartitions; p++)
            Assert.That(SliceReadUpperBounds(it.Leaf.Wal[p].Coordinator), Is.Not.Empty.And.All.EqualTo(caps[p]), $"precondition: it reads partition {p} to its cap");
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected));
    }

    /// <summary>The first pass reads a batch's end, and what the batch has prepared only the second.</summary>
    [Test]
    [NonParallelizable]
    public async Task A_batch_whose_prepare_only_the_second_pass_reads_counts(
        [Values("a change", "a plain value", "a delete")] string what, [Values] bool registryForgets, [Values(0, 1)] int readLast, [Values(0, 1000)] int room)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 1);
        await it.GoOnAsync(1);
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
        await it.GoOnAsync(6);
        var beforeThePrepare = it.Leaf.Wal[1].NewestOffset;
        var batch = Guid.NewGuid();
        switch (what)
        {
            case "a change":
                await StageOnAsync(it.Leaf.Grain, batch, 2, it.Key);
                break;
            case "a delete":
                await StageDeleteAsync(it, batch, it.Key);
                break;
            default:
                await StageWholeCounterAsync(it, batch, 4);
                break;
        }

        await it.CommitAsync(batch);
        long[] caps = [it.Leaf.Wal[0].NewestOffset, beforeThePrepare];
        await it.GoOnAsync(1);
        await it.PadAsync();
        var expected = await it.ReadAsync(it.Key);
        Assert.That(expected, Is.EqualTo(what switch { "a change" => 3, "a delete" => null, _ => (int?)4 }), "the open leaf");

        var leaf = await OpenInTwoPassesAsync(it, caps, _ => registryForgets ? TxStatus.InFlight : TxStatus.Committed, room);

        AssertReadInTwoPasses(leaf, caps);
        Assert.That(await ReadCounterAsync(leaf.Grain, it.Key), Is.EqualTo(expected));
    }

    /// <summary>
    /// The first pass reads a confirmed increase of v10.6.0, which does not say what deletes it knows of, and the second a range delete from another
    /// partition that came before it. The increase is newer than the delete, and must not be taken for a late one.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task A_delete_that_only_the_second_pass_reads_leaves_an_increase_that_came_after_it([Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, true, 0, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.GoOnAsync(1);
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
        await it.GoOnAsync(6);
        var beforeTheDelete = it.Leaf.Wal[0].NewestOffset;
        await it.DeleteAsync();
        Assert.That(it.Leaf.Wal[0].NewestOffset, Is.EqualTo(beforeTheDelete + 1), "precondition: the delete stands in the other partition");
        Land(it, await LateIncreaseAsync(LatticeMergeMode.GCounter, TimeSpan.FromSeconds(30)) with { KnowsDeletes = false });
        long[] caps = [beforeTheDelete, it.Leaf.Wal[1].NewestOffset];
        await it.GoOnAsync(1);
        await it.PadAsync();

        var leaf = await OpenInTwoPassesAsync(it, caps, static _ => TxStatus.Committed);

        AssertReadInTwoPasses(leaf, caps);
        Assert.That(await ReadCounterAsync(leaf.Grain, it.Key) & LateAmount, Is.EqualTo(LateAmount));
    }

    /// <summary>
    /// The first pass holds back every end it reads, and the leaf's row has room for few. Openings that are cut off again and again
    /// must get further all the same (issue #7030).
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task An_opening_in_two_passes_with_many_batches_gets_further_each_time_it_is_cut_off([Values(0, 1)] int readLast, [Values(150, 400)] int cutAfter)
    {
        const int Batches = 300, Room = 50;
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        await it.GoOnAsync(1);
        await StoreSnapshotAsync(it);
        it.Leaf.Stored!.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)];
        for (var i = 0; i < Batches; i++)
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(it.Leaf.Grain, batch, 1 + i, it.Key);
            await it.CommitAsync(batch);
        }

        long[] caps = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset - 20)];
        await it.PadAsync();
        var expected = await it.ReadAsync(it.Key);
        var (reads, attempts) = (0, 1);

        var leaf = await OpenInTwoPassesAsync(it, caps, static _ => TxStatus.InFlight, Room, leaf =>
        {
            foreach (var wal in leaf.Wal)
            {
                wal.OnRead = () =>
                {
                    if (++reads % cutAfter != 0)
                        return Task.CompletedTask;
                    attempts++;
                    throw new OperationCanceledException("cut short");
                };
            }
        }, attemptsAllowed: 60);

        Assert.That(attempts, Is.LessThanOrEqualTo(10));
        Assert.That(await ReadCounterAsync(leaf.Grain, it.Key), Is.EqualTo(expected));
    }
}
