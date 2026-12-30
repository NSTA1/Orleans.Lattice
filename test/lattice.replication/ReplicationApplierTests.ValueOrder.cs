using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// A peer's prepare says by which order its value replaces the changes of other batches (issue #7131). The copy here has to
/// say the same, whether it comes from the log or with the first copy of a region.
/// </summary>
public partial class ReplicationApplierTests
{
    [TestCase(1)]
    [TestCase(2)]
    [TestCase(null)]
    public async Task ApplyAsync_prepared_value_is_staged_with_the_order_that_the_peer_says(int? order)
    {
        var (applier, _, apply, _) = CreateApplier();
        BatchValueOrder? staged = null;
        apply.ApplyPreparedSetAsync(default!, default!, default, default!, default, default, default, default, default, default, default)
            .ReturnsForAnyArgs(_ => { staged = LatticeValueOrderContext.Of("k"); return Task.CompletedTask; });

        await applier.ApplyAsync(PreparedSetEntry("k", Hlc(10), Guid.NewGuid()) with { ValueOrder = (BatchValueOrder?)order });

        Assert.That(staged, Is.EqualTo((BatchValueOrder?)order));
        Assert.That(LatticeValueOrderContext.Of("k"), Is.Null, "it must not leak past the call");
    }

    [Test]
    public void Prepared_row_of_a_regions_first_copy_keeps_the_order_and_a_committed_row_has_none([Values] bool isPrepared)
    {
        var entry = new SnapshotEntry
        {
            Key = "k", Value = [1], Timestamp = Hlc(10), IsPrepared = isPrepared, TransactionId = Guid.NewGuid(), ValueOrder = BatchValueOrder.ByPrepares,
        };

        var record = LatticeBootstrapCoordinatorGrain.ToSnapshotWalRecord(entry, Tree, RemoteCluster, LatticeMergeMode.LwwRegister);

        Assert.That(record!.Value.ValueOrder, Is.EqualTo(isPrepared ? BatchValueOrder.ByPrepares : (BatchValueOrder?)null));
    }
}
