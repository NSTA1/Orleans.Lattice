using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #4522 through <see cref="PreparedBucketSweep"/>: a decided saga's
/// backstop terminal, applied by an adaptive split's retroactive sweep, carries
/// each marked prepare's original stamp P, so the target applies it under
/// last-writer-wins at P and a write acknowledged after the prepare - already on
/// the target at its source stamp - survives. An online resize copy mints its own
/// stamps for mirrored writes, which P does not order, so that caller keeps the
/// dominating backstop stamp; and an unmarked snapshot's stamp is never carried.
/// </summary>
[TestFixture]
public sealed class PreparedBucketSweepOriginalStampTests
{
    private static readonly HybridLogicalClock P = new() { WallClockTicks = 638_000_000_000_000_000, Counter = 2 };

    private sealed record Run(bool Called, bool CarriedStamp, HybridLogicalClock Stamp, Dictionary<string, bool>? Deletes, string? Origin, BatchValueOrder? Order);

    private static async Task<Run> SweepCommittedSnapshotAsync(bool carryOriginalStamps, bool stampIsOriginal, bool isDelete = false, string? origin = null, bool isChange = false, BatchValueOrder? order = null)
    {
        var tx = Guid.NewGuid();
        var leafId = GrainId.Create("leaf", "sweep-source");
        var factory = Substitute.For<IGrainFactory>();

        var leaf = LeafSubstituteCombinedCalls.CreateComposed();
        leaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(new List<PendingMutationSnapshot>
        {
            new()
            {
                TransactionId = tx,
                Key = "k",
                Value = isDelete ? null : [7],
                IsTombstone = isDelete,
                Timestamp = P,
                StampIsOriginal = stampIsOriginal,
                OriginClusterId = origin,
                Mode = isChange ? LatticeMergeMode.PnCounter : LatticeMergeMode.LwwRegister,
                Delta = isChange ? [1] : null,
                ValueOrder = order,
            },
        });
        leaf.GetNextSiblingAsync().Returns((GrainId?)null);
        factory.GetGrain<IBPlusLeafGrain>(leafId).Returns(leaf);

        var registry = Substitute.For<ITxRegistryGrain>();
        registry.GetStatusAsync(tx).Returns(TxStatus.Committed);
        registry.GetStatusForTerminalAsync(tx).Returns(TxStatus.Committed);
        registry.GetStatusForSettlementAsync(tx).Returns(TxStatus.Committed);
        factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(registry);

        var called = false;
        var carried = false;
        HybridLogicalClock stamp = default;
        Dictionary<string, bool>? deletes = null;
        string? sentAs = null;
        BatchValueOrder? sentOrder = null;
        var target = Substitute.For<IShardRootGrain>();
        target.AppendTxTerminalAsync(tx, true, Arg.Any<IReadOnlyDictionary<string, byte[]>?>(), Arg.Any<CancellationToken>(), Arg.Any<bool>())
            .Returns(_ =>
            {
                called = true;
                carried = LatticeOriginalPrepareStampContext.TryGetStamp("k", out stamp);
                deletes = LatticeTerminalDeleteContext.Current;
                sentAs = LatticeOriginContext.Current;
                sentOrder = LatticeValueOrderContext.Of("k");
                return Task.FromResult<WalRecord?>(null);
            });

        await PreparedBucketSweep.RunAsync(
            factory, "tree", leafId, target, [0], 1, new PreparedBucketSweepProgress(), carryOriginalStamps);

        Assert.That(LatticeOriginalPrepareStampContext.HasStamps, Is.False, "the carrier must not leak past the call");
        return new Run(called, carried, stamp, deletes, sentAs, sentOrder);
    }

    [Test]
    public async Task A_split_sweep_backstop_carries_a_marked_prepares_original_stamp()
    {
        var run = await SweepCommittedSnapshotAsync(carryOriginalStamps: true, stampIsOriginal: true);

        Assert.That(run.Called, Is.True);
        Assert.That(run.CarriedStamp, Is.True);
        Assert.That(run.Stamp, Is.EqualTo(P));
    }

    [Test]
    public async Task A_resize_snapshot_sweep_backstop_carries_no_stamp()
    {
        var run = await SweepCommittedSnapshotAsync(carryOriginalStamps: false, stampIsOriginal: true);

        Assert.That(run.Called, Is.True);
        Assert.That(run.CarriedStamp, Is.False);
    }

    [Test]
    public async Task An_unmarked_snapshot_never_carries_its_stamp()
    {
        var run = await SweepCommittedSnapshotAsync(carryOriginalStamps: true, stampIsOriginal: false);

        Assert.That(run.Called, Is.True);
        Assert.That(run.CarriedStamp, Is.False);
    }

    /// <summary>
    /// Issue #7066: the batch of another cluster has its source's stamp on every shard, so the value that a sweep
    /// takes over has it too. A counter's change has none.
    /// </summary>
    [Test]
    public async Task What_another_clusters_batch_prepared_carries_its_sources_stamp_and_origin(
        [Values("value", "delete", "change")] string kind)
    {
        var run = await SweepCommittedSnapshotAsync(
            carryOriginalStamps: true, stampIsOriginal: false, isDelete: kind == "delete", origin: "elsewhere", isChange: kind == "change");

        Assert.That(run.Called, Is.True);
        Assert.That(run.CarriedStamp, Is.EqualTo(kind != "change"));
        Assert.That(run.Stamp, Is.EqualTo(kind == "change" ? default : P));
        Assert.That(run.Origin, Is.EqualTo("elsewhere"));
    }

    /// <summary>Issue #7131: the target need not have the prepare that says by which order the value counts.</summary>
    [TestCase(1)]
    [TestCase(null)]
    public async Task The_terminal_says_the_order_of_a_value_that_its_prepare_says(int? order)
    {
        var run = await SweepCommittedSnapshotAsync(carryOriginalStamps: true, stampIsOriginal: true, order: (BatchValueOrder?)order);

        Assert.That(run.Called, Is.True);
        Assert.That(run.Order, Is.EqualTo((BatchValueOrder?)order));
        Assert.That(LatticeValueOrderContext.Of("k"), Is.Null, "it must not leak past the call");
    }

    /// <summary>The same for a batch that is still open: its prepare is written again on the target.</summary>
    [Test]
    public async Task The_replayed_prepare_says_the_order_of_a_value_that_its_original_says()
    {
        BatchValueOrder? sent = null;
        var target = Substitute.For<IShardRootGrain>();
        target.SetAsync("k", Arg.Any<byte[]>()).Returns(_ => { sent = LatticeValueOrderContext.Of("k"); return Task.CompletedTask; });

        await PreparedBucketSweep.ReplayPreparedSnapshotAsync(
            target, new() { TransactionId = Guid.NewGuid(), Key = "k", Value = [1], Timestamp = P, ValueOrder = BatchValueOrder.ByPrepares }, "tree");

        Assert.That(sent, Is.EqualTo(BatchValueOrder.ByPrepares));
    }

    /// <summary>Issue #6990: the terminal's values cannot carry a delete.</summary>
    [Test]
    public async Task A_committed_delete_is_named_at_its_stamp_and_a_committed_value_is_not([Values] bool isDelete)
    {
        var run = await SweepCommittedSnapshotAsync(carryOriginalStamps: true, stampIsOriginal: true, isDelete);

        Assert.That(run.Stamp, Is.EqualTo(P));
        Assert.That(run.Deletes, isDelete ? Is.EqualTo(new Dictionary<string, bool> { ["k"] = false }) : Is.Null);
    }
}
