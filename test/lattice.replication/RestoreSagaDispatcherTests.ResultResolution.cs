using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Backup;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Coverage of how the dispatcher reports a committed coordinated restore when the
/// silo it runs on does not hold the participant's in-memory result (#6368): the
/// revert target is resolved from the shadow's registry entry, and every case in
/// which it cannot be established fails closed with no physical ids.
/// </summary>
public partial class RestoreSagaDispatcherTests
{
    private const string ShadowTree = TargetTree + "-bkprestore-shadow";

    private static ILatticeRegistry RegistryReturning(Harness h, TreeRegistryEntry? entry)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(ShadowTree).Returns(Task.FromResult(entry));
        h.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        return registry;
    }

    private static Task<LatticeRestoreResult?> RestoreAsync(Harness h) =>
        h.Dispatcher.TryDispatchAsync(
            new LatticeRestoreRequest(BackupId, targetTreeId: TargetTree, mode: LatticeRestoreMode.ShadowCutover));

    [Test]
    public async Task A_result_not_held_on_this_silo_is_resolved_from_the_shadows_revert_target()
    {
        var h = CreateHarness();
        RegistryReturning(h, new TreeRegistryEntry
        {
            RestoreShadowOfTreeId = TargetTree,
            RestoreRevertPhysicalTreeId = "orders-previous",
        });

        var result = await RestoreAsync(h);

        Assert.Multiple(() =>
        {
            Assert.That(result!.Mode, Is.EqualTo(LatticeRestoreMode.ShadowCutover));
            Assert.That(result.ShadowPhysicalTreeId, Is.EqualTo(ShadowTree));
            Assert.That(result.PreviousPhysicalTreeId, Is.EqualTo("orders-previous"));
        });
    }

    private static IEnumerable<TestCaseData> UnrevertableEntries()
    {
        yield return new TestCaseData(null as object).SetName("No registry entry for the shadow fails closed");
        yield return new TestCaseData(new TreeRegistryEntry { RestoreShadowOfTreeId = TargetTree })
            .SetName("A shadow with no revert target fails closed");
        yield return new TestCaseData(new TreeRegistryEntry
        {
            RestoreShadowOfTreeId = TargetTree,
            RestoreRevertPhysicalTreeId = "orders-previous",
            RestoreFinal = true,
        }).SetName("A finalised restore fails closed");
        yield return new TestCaseData(new TreeRegistryEntry
        {
            RestoreShadowOfTreeId = "users",
            RestoreRevertPhysicalTreeId = "users-previous",
        }).SetName("A shadow of a different tree fails closed");
    }

    [TestCaseSource(nameof(UnrevertableEntries))]
    public async Task An_unestablished_revert_target_reports_no_physical_ids(object? entry)
    {
        var h = CreateHarness();
        RegistryReturning(h, (TreeRegistryEntry?)entry);

        var result = await RestoreAsync(h);

        Assert.Multiple(() =>
        {
            Assert.That(result!.ShadowPhysicalTreeId, Is.Null);
            Assert.That(result.PreviousPhysicalTreeId, Is.Null);
        });
    }

    [Test]
    public async Task A_failing_registry_read_reports_no_physical_ids()
    {
        var h = CreateHarness();
        var registry = RegistryReturning(h, null);
        registry.GetEntryAsync(ShadowTree).ThrowsAsync(new TimeoutException("registry unreachable"));

        var result = await RestoreAsync(h);

        Assert.Multiple(() =>
        {
            Assert.That(result!.ShadowPhysicalTreeId, Is.Null);
            Assert.That(result.PreviousPhysicalTreeId, Is.Null);
        });
    }
}
