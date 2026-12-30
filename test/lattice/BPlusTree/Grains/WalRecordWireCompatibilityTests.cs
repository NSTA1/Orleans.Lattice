using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The log's records between this version and v10.6.0. A record that uses no field that is new since is written as v10.6.0 writes it, and only empty fields
/// follow: that version passes over them. The bytes here are what v10.6.0 wrote.
/// </summary>
[TestFixture]
public sealed class WalRecordWireCompatibilityTests
{
    private static readonly HybridLogicalClock Stamp = new() { WallClockTicks = 77, Counter = 3 };
    private static readonly Guid Batch = Guid.Parse("11111111-2222-3333-4444-555555555555");

    private static WalRecord Record(string which) => which switch
    {
        "prepare" => new() { TreeId = "t", Key = "k", Value = [1, 2], Timestamp = Stamp, TransactionId = Batch, IsPrepared = true, ShardIndex = 4 },
        "set" => new() { TreeId = "t", Key = "k", Value = [1, 2], Timestamp = Stamp, ShardIndex = 4 },
        _ => new() { TreeId = "t", Op = MutationKind.TxCommit, Key = "4", Timestamp = Stamp, TransactionId = Batch, ShardIndex = 4 },
    };

    [TestCase("prepare", "20E8400374010141036BC1014105010221E8006A02010DE001010101C101C201C101C20101010101412111111111222233334444555555555555010301110101010101010101C101C101C1010101010101010101C101C101C101E0")]
    [TestCase("set", "20E8400374010141036BC1014105010221E8006A02010DE001010101C101C201C101C20101010101412100000000000000000000000000000000010101110101010101010101C101C101C1010101010101010101C101C101C101E0")]
    [TestCase("end", "20E8400374010D410334C101C10121E8006A02010DE001010101C101C201C101C20101010101412111111111222233334444555555555555010101110101010101010101C101C101C1010101010101010101C101C101C101E0")]
    public void A_record_without_new_fields_is_v10_6_0s_and_empty_fields_after_it(string which, string v1060)
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<WalRecord>>();

        var written = Convert.ToHexString(serializer.SerializeToArray(Record(which)));

        const string End = "E0", Nothing = "C101", Zero = "0101";
        Assert.That(written, Does.StartWith(v1060[..^End.Length]).And.EndWith(End));
        var added = written[(v1060.Length - End.Length)..^End.Length];
        Assert.That(added.Chunk(4).Select(static field => new string(field)), Is.All.EqualTo(Nothing).Or.EqualTo(Zero));
        var read = serializer.Deserialize(Convert.FromHexString(v1060));
        Assert.That((read.Key, read.Op, read.Timestamp, read.TransactionId, read.IsPrepared, read.ReplacedAt, read.TakesWholeValues),
            Is.EqualTo((Record(which).Key, Record(which).Op, Stamp, Record(which).TransactionId, which == "prepare", (HybridLogicalClock?)null, false)));
    }
}
