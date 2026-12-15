using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Backup;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Coverage of restoring the same backup into the same tree again (#6383). Saga
/// ids are deterministic, so the second dispatch lands on the coordinator that
/// recorded the first verdict. A verdict whose effect no longer stands - a
/// committed cutover since reverted, or an aborted run - is retired so the saga
/// runs again; a committed cutover that still stands is re-attached unchanged.
/// </summary>
public partial class RestoreSagaDispatcherTests
{
    private static readonly TreeRegistryEntry LiveCutover = new()
    {
        RestoreShadowOfTreeId = TargetTree,
        RestoreRevertPhysicalTreeId = "orders-previous",
    };

    private static ILatticeRegistry RegistryReporting(Harness h, Func<TreeRegistryEntry?> entry)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(ShadowTree).Returns(_ => Task.FromResult(entry()));
        h.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        return registry;
    }

    [Test]
    public async Task A_committed_verdict_whose_cutover_was_reverted_is_retired_and_restored_again()
    {
        var h = CreateHarness();
        TreeRegistryEntry? entry = null;
        RegistryReporting(h, () => entry);
        SagaCoordinatorStub.PreviouslyCompleted(
            h.Coordinator, CrossClusterSagaOutcome.Committed, CrossClusterSagaOutcome.Committed,
            drive: () =>
            {
                entry = LiveCutover;
                return Task.CompletedTask;
            });

        var result = await RestoreAsync(h);

        await h.Coordinator.Received(1).RetireCompletedAsync();
        await h.Coordinator.Received(1).DriveAsync();
        Assert.Multiple(() =>
        {
            Assert.That(result!.ShadowPhysicalTreeId, Is.EqualTo(ShadowTree));
            Assert.That(result.PreviousPhysicalTreeId, Is.EqualTo("orders-previous"));
        });
    }

    [Test]
    public async Task A_committed_verdict_whose_cutover_still_stands_is_reattached()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => LiveCutover);
        SagaCoordinatorStub.PreviouslyCompleted(
            h.Coordinator, CrossClusterSagaOutcome.Committed, CrossClusterSagaOutcome.Committed);

        var result = await RestoreAsync(h);

        await h.Coordinator.DidNotReceive().RetireCompletedAsync();
        await h.Coordinator.DidNotReceive().DriveAsync();
        Assert.That(result!.PreviousPhysicalTreeId, Is.EqualTo("orders-previous"));
    }

    [Test]
    public async Task A_failing_cutover_check_leaves_the_committed_verdict_in_place()
    {
        var h = CreateHarness();
        var registry = RegistryReporting(h, () => null);
        registry.GetEntryAsync(ShadowTree).ThrowsAsync(new TimeoutException("registry unreachable"));
        SagaCoordinatorStub.PreviouslyCompleted(
            h.Coordinator, CrossClusterSagaOutcome.Committed, CrossClusterSagaOutcome.Committed);

        var result = await RestoreAsync(h);

        await h.Coordinator.DidNotReceive().RetireCompletedAsync();
        await h.Coordinator.DidNotReceive().DriveAsync();
        Assert.That(result!.PreviousPhysicalTreeId, Is.Null, "an unestablished revert target fails closed");
    }

    [Test]
    public async Task An_aborted_verdict_is_retired_and_restored_again()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => null);
        SagaCoordinatorStub.PreviouslyCompleted(
            h.Coordinator, CrossClusterSagaOutcome.Aborted, CrossClusterSagaOutcome.Committed);

        var result = await RestoreAsync(h);

        await h.Coordinator.Received(1).RetireCompletedAsync();
        await h.Coordinator.Received(1).DriveAsync();
        Assert.That(result, Is.Not.Null);
    }
}
