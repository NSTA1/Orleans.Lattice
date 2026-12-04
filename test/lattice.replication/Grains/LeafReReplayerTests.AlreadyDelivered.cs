using System.Linq;
using NUnit.Framework;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication.Tests.Grains;

public sealed partial class LeafReReplayerTests
{
    [Test]
    public async Task ReplayAsync_every_entry_already_delivered_skips_already_delivered()
    {
        // Issue #5714: the peer accepted these rows under its current digest but
        // diverted them (a strict-ingest dead letter), so re-shipping them cannot
        // converge the range and must not happen every probe round.
        using var skipped = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName, LatticeReplicationMetrics.LeafReReplaySkippedName);
        var read = new WalReReplayReadResult { Entries = new[] { Entry("b", ticks: 150), Entry("c", ticks: 160) } };

        var (outcome, sink) = await RunAsync(
            read, new[] { Range("a", "m") }, peerCursor: Hlc(100), alreadyDelivered: _ => true);

        Assert.Multiple(() =>
        {
            Assert.That(outcome.Attempted, Is.False);
            Assert.That(outcome.SkipReason, Is.EqualTo(LeafReReplaySkipReason.AlreadyDelivered));
            Assert.That(sink.Calls, Is.Zero);
        });
        Assert.That(skipped.Measurements.Single().Tags, Has.Some.Matches<KeyValuePair<string, object?>>(t =>
            t.Key == LatticeReplicationMetrics.TagReason
            && (string?)t.Value == LatticeReplicationMetrics.LeafReReplaySkipAlreadyDelivered));
    }

    [Test]
    public async Task ReplayAsync_ships_only_the_entries_not_already_delivered()
    {
        var read = new WalReReplayReadResult { Entries = new[] { Entry("b", ticks: 150), Entry("c", ticks: 160) } };

        var (outcome, sink) = await RunAsync(
            read, new[] { Range("a", "m") }, peerCursor: Hlc(100), alreadyDelivered: e => e.Key == "b");

        Assert.Multiple(() =>
        {
            Assert.That(outcome.Attempted, Is.True);
            Assert.That(sink.LastEntries.Select(e => e.Key), Is.EqualTo(new[] { "c" }));
        });
    }

    [Test]
    public async Task ReplayAsync_never_splits_an_atomic_batch_with_an_undelivered_member()
    {
        var partial = Guid.NewGuid();
        var whole = Guid.NewGuid();
        var read = new WalReReplayReadResult
        {
            Entries = new[]
            {
                Entry("b", ticks: 150, atomicBatchSize: 2, atomicBatchIndex: 0, transactionId: partial),
                Entry("c", ticks: 150, atomicBatchSize: 2, atomicBatchIndex: 1, transactionId: partial),
                Entry("d", ticks: 160, atomicBatchSize: 2, atomicBatchIndex: 0, transactionId: whole),
                Entry("e", ticks: 160, atomicBatchSize: 2, atomicBatchIndex: 1, transactionId: whole),
            },
        };

        // "b" is delivered but its batch partner "c" is not, so the batch ships
        // whole; both members of the other batch are delivered, so it is dropped.
        var (_, sink) = await RunAsync(
            read, new[] { Range("a", "m") }, peerCursor: Hlc(100),
            alreadyDelivered: e => e.Key is "b" or "d" or "e");

        Assert.That(sink.LastEntries.Select(e => e.Key), Is.EquivalentTo(new[] { "b", "c" }));
    }
}
