using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Estate load shedding of the WAL-usage poll (epic #6907, item #6915): the
/// scan of each WAL target that is shedding is deferred, its partitions serve
/// their last measured figures with their age, and the scan runs once overdue.
/// </summary>
public sealed partial class LatticeWalUsageGrainTests
{
    private static readonly StorageTargetKey AccountB = ScriptedEstateLoadGate.WalTarget("acct-b");

    [Test]
    public async Task GetWalUsageAsync_defers_only_the_shedding_targets_scan_and_serves_its_last_figure_with_its_age()
    {
        var clock = new VirtualTimeProvider();
        var gate = new ScriptedEstateLoadGate();
        var factory = Substitute.For<IGrainFactory>();
        StubRegistry(factory, () => TwoAccountEntry(WalPlacementPin.Create().WithPartition(1, "acct-b", newVersion: 1)));
        var (onDefault, onAccountB) = StubTwoPartitions(factory, defaultBytes: 100, accountBBytes: 200);
        var grain = CreateGrain(factory, out _, NoCache(), clock, gate.Services());

        var first = await grain.GetWalUsageAsync(CancellationToken.None);
        var firstSampledAt = first.SampledAt;

        gate.Shedding.Add(AccountB);
        onAccountB.GetByteSizesAsync(Arg.Any<CancellationToken>()).Returns((999L, 999L));
        // Past the five-minute bound a refused scan's figure gets: a deferred
        // scan is carried anyway, because the gate bounds the deferral.
        clock.Advance(TimeSpan.FromMinutes(10));

        var report = await grain.GetWalUsageAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(first.Stale, Is.False);
            Assert.That(report.WalRetainedBytes, Is.EqualTo(300L), "the deferred partition serves its last figure, the other is measured");
            Assert.That(report.Partial, Is.False);
            Assert.That(report.Stale, Is.True);
            Assert.That(report.OldestMeasuredAtUtc, Is.EqualTo(firstSampledAt), "the report states how old the served figure is");
            Assert.That(grain.DeferredScanTargetsForTest, Is.EqualTo(1));
            Assert.That(
                gate.AsksFor(EstateWorkKind.StorageUsagePoll).Select(a => (a.Targets.Single(), a.Decision)).TakeLast(2),
                Is.EquivalentTo(new[]
                {
                    (ScriptedEstateLoadGate.WalTarget(), EstateAdmissionDecision.Admit),
                    (AccountB, EstateAdmissionDecision.Defer),
                }));
        });
        await onDefault.Received(2).GetByteSizesAsync(Arg.Any<CancellationToken>());
        await onAccountB.Received(1).GetByteSizesAsync(Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task GetWalUsageAsync_runs_a_deferred_scan_once_overdue_and_returns_its_trickle_token()
    {
        var gate = new ScriptedEstateLoadGate { ShedEverything = true };
        var factory = Substitute.For<IGrainFactory>();
        var wal = Substitute.For<IWalShardGrain>();
        wal.GetByteSizesAsync(Arg.Any<CancellationToken>()).Returns((400L, 400L));
        factory.GetGrain<IWalShardGrain>($"{TreeId}/0").Returns(wal);
        var grain = CreateGrain(factory, out _, NoCache(), activationServices: gate.Services());

        var stampedAt = gate.Now;
        var deferred = await grain.GetWalUsageAsync(CancellationToken.None);
        gate.Now += gate.MaxDeferral;
        var overdue = await grain.GetWalUsageAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(deferred.Partial, Is.True, "nothing was ever measured, so nothing stands in");
            Assert.That(overdue.WalRetainedBytes, Is.EqualTo(400L));
            Assert.That(overdue.Stale, Is.False);
            Assert.That(gate.Asks.Select(a => a.Decision),
                Is.EqualTo(new[] { EstateAdmissionDecision.Defer, EstateAdmissionDecision.Overdue }));
            Assert.That(gate.Asks[1].DeferredSince, Is.EqualTo(stampedAt), "the second ask carries the first deferral's stamp");
            Assert.That(gate.ReleasedTickets, Has.Count.EqualTo(1), "the overdue scan returns its trickle token once it completes");
            Assert.That(grain.DeferredScanTargetsForTest, Is.Zero);
        });
        await wal.Received(1).GetByteSizesAsync(Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task GetWalUsageAsync_drops_the_stamp_of_a_target_the_tree_no_longer_scans()
    {
        var gate = new ScriptedEstateLoadGate();
        gate.Shedding.Add(AccountB);
        var pin = WalPlacementPin.Create().WithPartition(1, "acct-b", newVersion: 1);
        var factory = Substitute.For<IGrainFactory>();
        StubRegistry(factory, () => TwoAccountEntry(pin));
        StubTwoPartitions(factory, defaultBytes: 100, accountBBytes: 200);
        var grain = CreateGrain(factory, out _, NoCache(), activationServices: gate.Services());

        await grain.GetWalUsageAsync(CancellationToken.None);
        var deferredWhilePinned = grain.DeferredScanTargetsForTest;

        // The partition moves off the shedding account: its deferred scan is no
        // longer owed, so its stamp must not linger to jump a later queue.
        pin = pin.WithPartition(1, IWalStorageProviderCatalog.DefaultProviderKey, newVersion: 2);
        await grain.GetWalUsageAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(deferredWhilePinned, Is.EqualTo(1));
            Assert.That(grain.DeferredScanTargetsForTest, Is.Zero);
        });
    }

    private static LatticeOptions NoCache() => new() { StorageUsageCacheTtl = TimeSpan.Zero };

    private static TreeRegistryEntry TwoAccountEntry(WalPlacementPin pin) => new()
    {
        MaxLeafKeys = 128,
        MaxInternalChildren = 128,
        ShardCount = 1,
        WalPartitions = 2,
        WalPlacement = pin,
    };

    private static (IWalShardGrain OnDefault, IWalShardGrain OnAccountB) StubTwoPartitions(
        IGrainFactory factory, long defaultBytes, long accountBBytes)
    {
        var onDefault = Substitute.For<IWalShardGrain>();
        onDefault.GetByteSizesAsync(Arg.Any<CancellationToken>()).Returns((defaultBytes, defaultBytes));
        factory.GetGrain<IWalShardGrain>($"{TreeId}/0").Returns(onDefault);
        var onAccountB = Substitute.For<IWalShardGrain>();
        onAccountB.GetByteSizesAsync(Arg.Any<CancellationToken>()).Returns((accountBBytes, accountBBytes));
        factory.GetGrain<IWalShardGrain>($"{TreeId}/1").Returns(onAccountB);
        return (onDefault, onAccountB);
    }
}
