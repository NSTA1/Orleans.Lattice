using NSubstitute;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Regression coverage for #6566: the fall-off probe's WAL head scan is
/// bounded by a cancellable budget and is best-effort, so a slow or
/// failing scan neither leaves uncancellable reads running in the
/// walshard activations nor re-launches the full fan-out every phase
/// tick.
/// </summary>
public partial class ReplicationMaintenanceGrainTests
{
    private static ReplicationMaintenanceState FallOffOnlySeed()
    {
        var sentinel = DateTime.UtcNow.Ticks;
        return new ReplicationMaintenanceState
        {
            LastGcTicks = sentinel,
            LastOrphanSweepTicks = sentinel,
        };
    }

    [Test]
    public async Task ProcessNextPhaseAsync_passes_a_cancellable_token_to_the_fall_off_scan()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = "site-a",
            ReplicationPeers = new[] { "site-b" },
        };
        var (grain, _, _, _, _, introspection, _, _) = Create(opts, FallOffOnlySeed());
        var observed = CancellationToken.None;
        introspection.GetOldestAvailableHlcByOriginAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                observed = call.ArgAt<CancellationToken>(1);
                return new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
            });

        await grain.ProcessNextPhaseAsync();

        Assert.That(observed.CanBeCanceled, Is.True);
    }

    [Test]
    public async Task ProcessNextPhaseAsync_advances_fall_off_cadence_when_scan_throws()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = "site-a",
            ReplicationPeers = new[] { "site-b" },
        };
        var (grain, state, _, _, detector, introspection, _, _) = Create(opts, FallOffOnlySeed());
        introspection.GetOldestAvailableHlcByOriginAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns<Task<IReadOnlyDictionary<string, HybridLogicalClock>>>(
                _ => throw new TimeoutException("simulated walshard timeout"));

        await grain.ProcessNextPhaseAsync();
        await grain.ProcessNextPhaseAsync();

        Assert.That(state.State.LastFallOffCheckTicks, Is.GreaterThan(0L));
        await introspection.Received(1).GetOldestAvailableHlcByOriginAsync(
            Arg.Any<string>(), Arg.Any<CancellationToken>());
        await detector.DidNotReceive().CheckAndTriggerAsync(
            Arg.Any<string>(), Arg.Any<string>(),
            Arg.Any<HybridLogicalClock>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task ProcessNextPhaseAsync_cancels_a_fall_off_scan_that_exceeds_its_budget()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = "site-a",
            ReplicationPeers = new[] { "site-b" },
            MaintenanceFallOffCheckInterval = TimeSpan.FromMilliseconds(200),
        };
        var (grain, state, _, _, detector, introspection, _, _) = Create(opts, FallOffOnlySeed());
        introspection.GetOldestAvailableHlcByOriginAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(async call =>
            {
                await Task.Delay(Timeout.Infinite, call.ArgAt<CancellationToken>(1));
                return (IReadOnlyDictionary<string, HybridLogicalClock>)
                    new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
            });

        var tick = grain.ProcessNextPhaseAsync();
        var finished = await Task.WhenAny(tick, Task.Delay(TimeSpan.FromSeconds(30)));

        Assert.That(finished, Is.SameAs(tick), "the phase tick must not be held by a stalled scan");
        await tick;
        Assert.That(state.State.LastFallOffCheckTicks, Is.GreaterThan(0L));
        await detector.DidNotReceive().CheckAndTriggerAsync(
            Arg.Any<string>(), Arg.Any<string>(),
            Arg.Any<HybridLogicalClock>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public void FallOffScanBudget_is_bounded_by_the_phase_tick_and_the_probe_cadence()
    {
        var (grain, _, _, _, _, _, _, _) = Create();

        Assert.Multiple(() =>
        {
            Assert.That(
                grain.FallOffScanBudget(new LatticeReplicationOptions
                {
                    MaintenanceFallOffCheckInterval = TimeSpan.FromSeconds(30),
                }),
                Is.EqualTo(TimeSpan.FromSeconds(5)));
            Assert.That(
                grain.FallOffScanBudget(new LatticeReplicationOptions
                {
                    MaintenanceFallOffCheckInterval = TimeSpan.FromSeconds(1),
                }),
                Is.EqualTo(TimeSpan.FromSeconds(1)));
        });
    }
}
