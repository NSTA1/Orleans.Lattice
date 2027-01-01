using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The records of the log are structures, and an opening of a leaf copies whole lists of them several times for each page it reads. What few records carry
/// lies in an object of its own, so that it takes no room in the others.
/// </summary>
[TestFixture]
public sealed class LogRecordSizeTests
{
    private static readonly HybridLogicalClock Below = new() { WallClockTicks = 70, Counter = 1 }, Met = new() { WallClockTicks = 75, Counter = 2 };

    // v10.6.0 had 168 and 192. With 248 and 272 a leaf of a large tree needed a third more processor time to open.
    [Test]
    public void A_record_of_the_log_has_no_room_for_what_few_records_carry() =>
        Assert.That((Unsafe.SizeOf<LatticeMutation>(), Unsafe.SizeOf<WalRecord>()), Is.EqualTo((184, 216)),
            "A field that few records carry belongs in OtherStamps or in an object like it. One that all records need is worth a measurement first.");

    [Test]
    public void What_few_records_carry_comes_through_the_log_and_both_conversions()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var written = new LatticeMutation
        {
            TreeId = "t",
            Key = "k",
            BuildsOnDelete = Below,
            ReplacedAt = Met,
            JoinedAs = LatticeMergeMode.LwwRegister,
            StagedAs = LatticeMergeMode.MinRegister,
            ValueOrder = BatchValueOrder.ByEnds,
        };

        var serializer = services.GetRequiredService<Serializer<WalRecord>>();
        var record = serializer.Deserialize(serializer.SerializeToArray(WalRecordConverter.ToWalRecord(written, LatticeMergeMode.LwwRegister, "c")));
        var mutations = services.GetRequiredService<Serializer<LatticeMutation>>();
        var read = mutations.Deserialize(mutations.SerializeToArray(WalRecordConverter.FromWalRecord(record)));

        Assert.That((read.BuildsOnDelete, read.ReplacedAt, read.JoinedAs, read.StagedAs, read.ValueOrder),
            Is.EqualTo(((HybridLogicalClock?)Below, (HybridLogicalClock?)Met, (LatticeMergeMode?)LatticeMergeMode.LwwRegister, (LatticeMergeMode?)LatticeMergeMode.MinRegister, (BatchValueOrder?)BatchValueOrder.ByEnds)));
    }

    [Test]
    public void One_of_the_two_stamps_changes_without_the_other()
    {
        var record = new WalRecord { TreeId = "t", Key = "k", BuildsOnDelete = Below };

        var both = record with { ReplacedAt = Met };
        var neither = both with { ReplacedAt = null, BuildsOnDelete = null };

        Assert.That((record.BuildsOnDelete, record.ReplacedAt), Is.EqualTo(((HybridLogicalClock?)Below, (HybridLogicalClock?)null)));
        Assert.That((both.BuildsOnDelete, both.ReplacedAt), Is.EqualTo(((HybridLogicalClock?)Below, (HybridLogicalClock?)Met)));
        Assert.That(neither, Is.EqualTo(new WalRecord { TreeId = "t", Key = "k" }));
    }
}
