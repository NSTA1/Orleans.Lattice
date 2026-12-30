using Microsoft.Extensions.DependencyInjection;
using Newtonsoft.Json;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests;

/// <summary>What a batch's value says of the order it counts by, in each record that carries it, and what its absence means.</summary>
[TestFixture]
public sealed class BatchValueOrdersTests
{
    [TestCase(null, null, "ByPrepares")]
    [TestCase(null, LatticeMergeMode.LwwRegister, "ByPrepares")]
    [TestCase(null, LatticeMergeMode.PnCounter, "ByEnds")]
    [TestCase(1, LatticeMergeMode.PnCounter, "ByPrepares")]
    [TestCase(2, null, "ByEnds")]
    [TestCase(9, null, "ByPrepares", Description = "of a later build, which this one does not know")]
    [TestCase(9, LatticeMergeMode.PnCounter, "ByEnds")]
    public void Of_goes_by_what_is_said_and_else_by_the_tree(int? said, LatticeMergeMode? declared, string expected) =>
        Assert.That(BatchValueOrders.Of((BatchValueOrder?)said, declared).ToString(), Is.EqualTo(expected));

    [TestCase(null, true)]
    [TestCase(LatticeMergeMode.LwwRegister, true)]
    [TestCase(LatticeMergeMode.OrSet, false)]
    public void ToSay_says_only_what_an_older_silo_does_anyway(LatticeMergeMode? declared, bool says) =>
        Assert.That(BatchValueOrders.ToSay(declared), says ? Is.EqualTo(BatchValueOrder.ByPrepares) : Is.Null);

    [Test]
    public void Every_record_keeps_the_order([Values] bool asJson)
    {
        const BatchValueOrder order = BatchValueOrder.ByEnds;
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        T Copy<T>(T value) => asJson
            ? JsonConvert.DeserializeObject<T>(JsonConvert.SerializeObject(value))!
            : services.GetRequiredService<Serializer<T>>().Deserialize(services.GetRequiredService<Serializer<T>>().SerializeToArray(value))!;

        Assert.Multiple(() =>
        {
            Assert.That(Copy(new WalRecord { TreeId = "t", Key = "k", ValueOrder = order }).ValueOrder, Is.EqualTo(order));
            Assert.That(Copy(new LatticeMutation { TreeId = "t", Key = "k", ValueOrder = order }).ValueOrder, Is.EqualTo(order));
            Assert.That(Copy(new BatchOpenElsewhere("k", Guid.NewGuid(), null) { ValueOrder = order }).ValueOrder, Is.EqualTo(order));
            Assert.That(Copy(new PendingMutationSnapshot { Key = "k", ValueOrder = order }).ValueOrder, Is.EqualTo(order));
            Assert.That(Copy(new LeafBaselinePendingEntry(Guid.NewGuid(), "k", default, null, default) { ValueOrder = order }).ValueOrder, Is.EqualTo(order));
        });
    }

    [Test]
    public void Conversion_keeps_the_order_both_ways()
    {
        var record = WalRecordConverter.ToWalRecord(new LatticeMutation { TreeId = "t", Key = "k", ValueOrder = BatchValueOrder.ByEnds }, LatticeMergeMode.LwwRegister, "here");

        Assert.That(record.ValueOrder, Is.EqualTo(BatchValueOrder.ByEnds));
        Assert.That(WalRecordConverter.FromWalRecord(record).ValueOrder, Is.EqualTo(BatchValueOrder.ByEnds));
    }

    [Test]
    public void The_fold_goes_by_the_prepare_and_else_by_the_tree([Values] bool seeded, [Values] bool says)
    {
        var folder = new SnapshotProjectionFolder("t", new CrdtShapeRegistry()) { DeclaredKind = LatticeMergeMode.PnCounter };
        var batch = Guid.NewGuid();
        BatchValueOrder? said = says ? BatchValueOrder.ByPrepares : null;
        if (seeded)
        {
            folder.SeedPending(batch, "k", LwwValue<byte[]>.Create([1], HybridLogicalClock.Tick(default)), null, LatticeMergeMode.LwwRegister, valueOrder: said);
        }
        else
        {
            folder.Apply(new LatticeMutation
            {
                TreeId = "t", Kind = MutationKind.Set, Key = "k", Value = [1], Timestamp = HybridLogicalClock.Tick(default),
                IsPrepared = true, TransactionId = batch, ValueOrder = said,
            });
        }

        Assert.That(folder.OrderOfValue(batch, "k"), Is.EqualTo(says ? BatchValueOrder.ByPrepares : BatchValueOrder.ByEnds));
        Assert.That(folder.OrderOfValue(batch, "another"), Is.EqualTo(BatchValueOrder.ByEnds));
    }

    /// <summary>v10.6.0 fails a call that carries a type it does not know, and it knows none that came after it.</summary>
    [Test]
    public void Context_travels_in_a_type_that_v10_6_0_reads()
    {
        using var said = LatticeValueOrderContext.With("k", BatchValueOrder.ByEnds);

        Assert.That(Orleans.Runtime.RequestContext.Get(LatticeEventConstants.BatchValueOrdersRequestContextKey), Is.EqualTo(new Dictionary<string, byte> { ["k"] = 2 }).And.TypeOf<Dictionary<string, byte>>());
    }

    [Test]
    public void Context_says_nothing_after_its_scope_and_hides_what_an_outer_call_said()
    {
        using (LatticeValueOrderContext.With("k", BatchValueOrder.ByEnds))
        {
            using (LatticeValueOrderContext.With(null))
                Assert.That(LatticeValueOrderContext.Of("k"), Is.Null);
            Assert.That(LatticeValueOrderContext.Of("k"), Is.EqualTo(BatchValueOrder.ByEnds));
            Assert.That(LatticeValueOrderContext.Of("another"), Is.Null);
        }

        Assert.That(LatticeValueOrderContext.Of("k"), Is.Null);
        using var unknown = LatticeValueOrderContext.With("k", (BatchValueOrder)9);
        Assert.That(LatticeValueOrderContext.Of("k"), Is.Null);
    }
}
