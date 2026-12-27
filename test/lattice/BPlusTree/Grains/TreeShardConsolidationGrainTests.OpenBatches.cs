using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7023. The survivor has a row whose key the donor does not hold. It can be the value of a batch that has reached
/// the survivor first. The fold asks the registry which batches are open, and goes by the row's age only if it has to.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    private static readonly Guid SomeBatch = new("6f9619ff-8b86-4011-b42d-00c04fc964ff");

    /// <summary>What the registry says once the donor is frozen, and whether a row goes that is younger than the grace period.</summary>
    [TestCase("no batch", 5, true, Description = "the grace period was made longer after the delete had been removed")]
    [TestCase("a batch", 5, false)]
    [TestCase("a batch", 2, false, Description = "its silo's clock can be two minutes slow")]
    [TestCase("a batch", 61, true)]
    [TestCase("a batch of another cluster", 5, false)]
    [TestCase("an older build", 5, false)]
    [TestCase("silence", 5, false, Description = "the donor is frozen, so the fold does not wait for long")]
    public async Task Swap_tombstones_a_young_row_only_if_no_batch_is_open(string answer, int rowAgeMinutes, bool isTombstoned)
    {
        var key = KeyInDonorSlot(0);
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [new()]);
        var frozen = false;
        h.Donor.EnterRejectPhaseAsync().Returns(_ => { frozen = true; return Task.CompletedTask; });
        var registry = Substitute.For<ITxRegistryGrain>();
        h.Factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(registry);
        if (answer == "an older build")
        {
            registry.GetOpenBatchesAsync(Arg.Any<IReadOnlyList<int>>()).ThrowsAsync(ShardBulkLoadCompletionTests.MethodUnknown());
        }
        else if (answer == "silence")
        {
            registry.GetOpenBatchesAsync(Arg.Any<IReadOnlyList<int>>()).Returns(new TaskCompletionSource<Dictionary<Guid, TimeSpan>?>().Task);
        }
        else
        {
            registry.GetOpenBatchesAsync(Arg.Any<IReadOnlyList<int>>()).Returns(_ => answer switch
            {
                "no batch" when frozen => [],
                "a batch of another cluster" => null,
                _ => new Dictionary<Guid, TimeSpan> { [SomeBatch] = TimeSpan.Zero },
            });
        }

        var stamp = new HybridLogicalClock { WallClockTicks = h.Clock.GetUtcNow().UtcTicks - TimeSpan.FromMinutes(rowAgeMinutes).Ticks };
        WireSurvivorRows(h, new() { [key] = LwwValue<byte[]>.Create([7], stamp) }, sealedSlots: DonorSlotsSorted);
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync().WaitAsync(TimeSpan.FromMinutes(1));

        Assert.That(merged.Any(m => m.Key == key && m.Row.IsTombstone), Is.EqualTo(isTombstoned));
        if (answer != "an older build")
            await registry.Received(1).GetOpenBatchesAsync(Arg.Is<IReadOnlyList<int>>(shards => shards.Order().SequenceEqual(new[] { 0, 1 })));
    }

    /// <summary>
    /// The fold waits for the batches that were open when it began, before it freezes the donor. Those that begin meanwhile
    /// do not hold it. It can be given up while it waits.
    /// </summary>
    [Test]
    public async Task Fold_waits_before_the_freeze_for_the_batches_that_were_open_when_it_began()
    {
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Drain), leafEntries: [Entries(KeyInDonorSlot(0))]);
        var open = AnswerOpenBatches(h);
        open[SomeBatch] = TimeSpan.Zero;

        Assert.That(await h.Grain.DrainAsync(), Is.False);
        open[Guid.NewGuid()] = TimeSpan.Zero;
        open[SomeBatch] = TreeShardConsolidationGrain.LongestWaitForBatch - TimeSpan.FromSeconds(1);
        Assert.That(await h.Grain.DrainAsync(), Is.False);
        Assert.That((h.State.State.Phase, await h.Grain.CancelAsync()), Is.EqualTo((ShardConsolidationPhase.Drain, true)));
        Assert.That(h.Log.Entries, Does.Not.Contain("donor.EnterReject"));
        Assert.That(h.State.State.LeavesScanned, Is.EqualTo(1), "the donor is not copied again while the fold waits");

        open.Remove(SomeBatch);
        Assert.That(await h.Grain.DrainAsync(), Is.True);
        Assert.That(h.State.State.Phase, Is.EqualTo(ShardConsolidationPhase.Swap));
    }

    [TestCase("it never ends")]
    [TestCase("the registry cannot tell")]
    public async Task Fold_does_not_wait_for_a_batch_without_an_end(string why)
    {
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Drain), leafEntries: [Entries(KeyInDonorSlot(0))]);
        if (why == "it never ends")
            AnswerOpenBatches(h)[SomeBatch] = TreeShardConsolidationGrain.LongestWaitForBatch;

        Assert.That(await h.Grain.DrainAsync(), Is.True);
    }

    /// <summary>
    /// The grace period is shorter than a batch is open. The fold has waited for all earlier batches, so the one that is open
    /// after the freeze began later, and so did its value. Without that the row's age says it is old.
    /// </summary>
    [Test]
    public async Task Swap_leaves_a_row_alone_that_is_younger_than_the_folds_first_question([Values] bool waited)
    {
        var key = KeyInDonorSlot(1);
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.Drain), leafEntries: [Entries(KeyInDonorSlot(0))],
            options: new LatticeOptions { TombstoneGracePeriod = TimeSpan.FromSeconds(1) });
        var open = AnswerOpenBatches(h);
        if (!waited)
            open[SomeBatch] = TreeShardConsolidationGrain.LongestWaitForBatch;
        Assert.That(await h.Grain.DrainAsync(), Is.True);

        open[Guid.NewGuid()] = TimeSpan.Zero;
        var stamp = new HybridLogicalClock { WallClockTicks = h.Clock.GetUtcNow().UtcTicks };
        for (var seconds = 0; seconds < 5; seconds++)
            h.Clock.GetUtcNow();
        WireSurvivorRows(h, new() { [key] = LwwValue<byte[]>.Create([7], stamp) }, sealedSlots: DonorSlotsSorted);
        var merged = CaptureMerges(h);
        await h.Grain.SwapAsync();

        Assert.That(merged.Any(m => m.Key == key && m.Row.IsTombstone), Is.EqualTo(!waited));
    }

    private static Dictionary<Guid, TimeSpan> AnswerOpenBatches(Harness h)
    {
        var open = new Dictionary<Guid, TimeSpan>();
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.GetOpenBatchesAsync(Arg.Any<IReadOnlyList<int>>()).Returns(_ => new Dictionary<Guid, TimeSpan>(open));
        h.Factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(registry);
        return open;
    }
}
