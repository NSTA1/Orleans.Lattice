using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Epic #6907, item #6911: the <see cref="WalAcutePartitionLedger"/> holds each
/// acute WAL partition once between drains, and nothing until enabled.
/// </summary>
[TestFixture]
public sealed class WalAcutePartitionLedgerTests
{
    [Test]
    public void Note_is_ignored_until_the_ledger_is_enabled()
    {
        var ledger = new WalAcutePartitionLedger();
        var drained = new List<(string TreeId, int Partition, WalSaturationCause Cause)>();

        ledger.Note("tree", 0, WalSaturationCause.DispatchTimeouts);

        Assert.Multiple(() =>
        {
            Assert.That(ledger.IsEnabled, Is.False);
            Assert.That(ledger.Drain(drained), Is.Zero);
            Assert.That(drained, Is.Empty);
        });
    }

    [Test]
    public void Drain_returns_each_partition_once_with_its_first_cause_and_empties_the_ledger()
    {
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        ledger.Note("tree", 0, WalSaturationCause.DispatchTimeouts);
        ledger.Note("tree", 0, WalSaturationCause.FlushLatency);
        ledger.Note("tree", 1, WalSaturationCause.ProviderFailures);
        ledger.Note("other", 0, WalSaturationCause.FlushLatency);
        var drained = new List<(string TreeId, int Partition, WalSaturationCause Cause)>();

        var count = ledger.Drain(drained);
        var again = ledger.Drain(drained);

        Assert.Multiple(() =>
        {
            Assert.That(count, Is.EqualTo(3));
            Assert.That(again, Is.Zero, "a drain empties the ledger");
            Assert.That(drained, Is.EquivalentTo(new[]
            {
                ("tree", 0, WalSaturationCause.DispatchTimeouts),
                ("tree", 1, WalSaturationCause.ProviderFailures),
                ("other", 0, WalSaturationCause.FlushLatency),
            }));
        });
    }

    [Test]
    public void Members_reject_missing_arguments()
    {
        var ledger = new WalAcutePartitionLedger();

        Assert.That(() => ledger.Note(null!, 0, WalSaturationCause.DispatchTimeouts), Throws.ArgumentNullException);
        Assert.That(() => ledger.Drain(null!), Throws.ArgumentNullException);
    }
}
