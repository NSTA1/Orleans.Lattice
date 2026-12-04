using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Regression coverage for the anti-entropy re-ship loop over a dead-lettered
/// divergence (issue #5714). A strict-ingest peer acknowledges a refused
/// replicated row as accepted and diverts it to its dead letters, so its leaf
/// digest does not move and every probe round localises the same leaf again.
/// Repair must not re-ship a row the peer already accepted under that same
/// digest, and must ship again once the peer's digest changes.
/// </summary>
public partial class ReplicationDigestProbeGrainTests
{
    [Test]
    public async Task Repair_over_a_dead_lettered_divergence_does_not_re_ship_forever()
    {
        var (grain, state, replicationTransport) = CreateRemediationGrain(
            walPage: BelowCursorOrphanPage(),
            snapshotRows: new[] { Committed("fruit:apple", ticks: 100) },
            peerCursor: Hlc(500));

        using var skipped = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName, LatticeReplicationMetrics.BootstrapFallbackSkippedName);

        await RunProbeRoundAsync(grain, state);
        await RunProbeRoundAsync(grain, state);
        await RunProbeRoundAsync(grain, state);

        // On the pre-fix code every round re-shipped the row (three sends) and
        // each counted as a success, so the breaker never tripped either.
        await replicationTransport.Received(1).SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(skipped.Measurements.Select(m => m.Tags), Has.Some.Matches<KeyValuePair<string, object?>[]>(tags =>
            tags.Any(t => t.Key == LatticeReplicationMetrics.TagReason
                && (string?)t.Value == LatticeReplicationMetrics.BootstrapFallbackSkipAlreadyDelivered)));
    }

    [Test]
    public async Task Repair_re_ships_a_delivered_row_once_the_peer_digest_changes()
    {
        var peerHash = new byte[] { 9, 9, 9 };
        var (grain, state, replicationTransport) = CreateRemediationGrain(
            walPage: BelowCursorOrphanPage(),
            snapshotRows: new[] { Committed("fruit:apple", ticks: 100) },
            peerCursor: Hlc(500),
            peerLeafHash: () => peerHash);

        await RunProbeRoundAsync(grain, state);
        peerHash = new byte[] { 8, 8, 8 };
        await RunProbeRoundAsync(grain, state);

        await replicationTransport.Received(2).SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // Each call is one full probe pass: rewinding the cadence stamp makes the
    // next pass due immediately instead of an interval later.
    private static async Task RunProbeRoundAsync(
        ReplicationDigestProbeGrain grain, FakePersistentState<ReplicationDigestProbeState> state)
    {
        state.State.LastProbeTicks = 0;
        await grain.ProcessNextPhaseAsync();
    }

    private static WalShardPage BelowCursorOrphanPage() => new()
    {
        Entries = new[]
        {
            new WalShardSequencedEntry { Sequence = 0, Entry = OrphanWal("fruit:apple", ticks: 100) },
        },
        NextSequence = 1,
    };
}
