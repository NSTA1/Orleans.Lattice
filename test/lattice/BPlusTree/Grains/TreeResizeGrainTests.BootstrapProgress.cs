using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6577: a held bootstrap copy reported its last copy unit unchanged while
/// the coordinator applied the snapshot for minutes, so a progress watchdog read
/// the hold as a stall. The coordinator's applied-entry reports surface in
/// <see cref="ResizeProgress.BootstrapEntriesApplied"/>.
/// </summary>
public partial class TreeResizeGrainTests
{
    [Test]
    public async Task GetProgressAsync_advances_while_a_held_bootstrap_copy_applies_its_snapshot()
    {
        var (grain, state, _, _, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);

        var before = await grain.GetProgressAsync();
        await grain.ReportBootstrapProgressAsync(BootstrapOperationId, 100);
        var first = await grain.GetProgressAsync();
        await grain.ReportBootstrapProgressAsync(BootstrapOperationId, 200);
        var second = await grain.GetProgressAsync();

        Assert.Multiple(() =>
        {
            Assert.That(before.BootstrapEntriesApplied, Is.Zero);
            Assert.That(first.BootstrapEntriesApplied, Is.EqualTo(100));
            Assert.That(second.BootstrapEntriesApplied, Is.EqualTo(200));
            Assert.That(second, Is.Not.EqualTo(first), "the hold must present as progress");
        });
    }

    [Test]
    public async Task ReportBootstrapProgressAsync_ignores_a_report_for_another_operation()
    {
        var (grain, state, _, _, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.BootstrapHold);

        await grain.ReportBootstrapProgressAsync("someone-elses-copy", 500);

        Assert.That((await grain.GetProgressAsync()).BootstrapEntriesApplied, Is.Zero);
    }

    [Test]
    public async Task ReportBootstrapProgressAsync_ignores_a_resize_that_is_not_a_bootstrap_copy()
    {
        var (grain, state, _, _, _) = CreateGrain();
        SeedHeldBootstrapCopy(state, ResizePhase.Snapshot);
        state.State.HoldForBootstrap = false;

        await grain.ReportBootstrapProgressAsync(BootstrapOperationId, 500);

        Assert.That((await grain.GetProgressAsync()).BootstrapEntriesApplied, Is.Zero);
    }

    [Test]
    public void ReportBootstrapProgressAsync_rejects_an_empty_operation_id()
    {
        var (grain, _, _, _, _) = CreateGrain();

        Assert.ThrowsAsync<ArgumentException>(() => grain.ReportBootstrapProgressAsync(string.Empty, 1));
    }
}
