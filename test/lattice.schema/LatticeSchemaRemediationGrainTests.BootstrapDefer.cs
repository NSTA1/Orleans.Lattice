using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Schema.Tests;

public partial class LatticeSchemaRemediationGrainTests
{
    // Issue #6535: a dry run or build never reads a source a held bootstrap copy is
    // about to replace, and restarts at once over a copy that already replaced it.

    [TestCase(LatticeSchemaRemediationPhase.DryRun)]
    [TestCase(LatticeSchemaRemediationPhase.Build)]
    public async Task A_slice_defers_without_progress_while_a_bootstrap_copy_is_held(LatticeSchemaRemediationPhase phase)
    {
        var h = CreateGrain(FiveDocuments);
        h.Grain.SliceObservationWindow = TimeSpan.Zero;
        var resize = Substitute.For<ITreeResizeGrain>();
        h.GrainFactory.GetGrain<ITreeResizeGrain>(TreeId).Returns(resize);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (h.State.State.Phase != phase)
        {
            await h.Grain.RunSliceAsync("op");
        }

        var scanned = h.State.State.ScannedCount;
        var cursor = h.State.State.ScanCursor;
        var destination = h.State.State.DestinationTreeId;
        h.Destination.ClearReceivedCalls();
        resize.GetHeldBootstrapCopyOperationIdAsync().Returns("resize:copy");

        var ex = Assert.ThrowsAsync<LatticeAliasOperationInProgressException>(() => h.Grain.RunSliceAsync("op"));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.HolderOperationId, Is.EqualTo("resize:copy"));
            Assert.That(h.State.State.InProgress, Is.True);
            Assert.That(h.State.State.Phase, Is.EqualTo(phase));
            Assert.That(h.State.State.ScannedCount, Is.EqualTo(scanned));
            Assert.That(h.State.State.ScanCursor, Is.EqualTo(cursor));
            Assert.That(h.State.State.DestinationTreeId, Is.EqualTo(destination));
            Assert.That(h.State.State.AliasReservationId, Is.Null, "the reservation is given back to the copy");
            Assert.That(h.Destination.ReceivedCalls(), Is.Empty, "nothing is built over the replaced source");
        });
    }

    [Test]
    public async Task A_build_restarts_at_once_over_a_bootstrap_copy_that_replaced_its_source()
    {
        var h = CreateGrain(FiveDocuments);
        h.Grain.SliceObservationWindow = TimeSpan.Zero;
        h.Registry.ResolveAsync(TreeId).Returns(TreeId);
        var resize = Substitute.For<ITreeResizeGrain>();
        resize.IsBootstrapCopyCutoverTreeAsync("bootstrap-copy").Returns(true);
        h.GrainFactory.GetGrain<ITreeResizeGrain>(TreeId).Returns(resize);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (h.State.State.Phase != LatticeSchemaRemediationPhase.Build)
        {
            await h.Grain.RunSliceAsync("op");
        }

        var discarded = h.State.State.DestinationTreeId;
        var dryRunTotal = h.State.State.PhaseTotal;
        h.Registry.ResolveAsync(TreeId).Returns("bootstrap-copy");

        await h.Grain.RunSliceAsync("op");

        // Issue #6571: the passed dry run is not repeated; the build restarts from the
        // start of the copy into a fresh destination.
        Assert.Multiple(async () =>
        {
            Assert.That(h.State.State.InProgress, Is.True);
            Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Build));
            Assert.That(h.State.State.PhaseTotal, Is.EqualTo(dryRunTotal).And.EqualTo(5));
            Assert.That(h.State.State.SourcePhysicalTreeId, Is.EqualTo("bootstrap-copy"));
            Assert.That(h.State.State.ScannedCount, Is.Zero);
            Assert.That(h.State.State.ScanCursor, Is.Null);
            Assert.That(h.State.State.DestinationTreeId, Is.Not.EqualTo(discarded));
            await h.Destination.Received(1).DeleteTreeAsync(Arg.Any<CancellationToken>());
        });
    }

    [Test]
    public async Task A_dry_run_restarts_its_dry_run_over_a_bootstrap_copy_that_replaced_its_source()
    {
        var h = CreateGrain(FiveDocuments);
        h.Grain.SliceObservationWindow = TimeSpan.Zero;
        h.Grain.SliceSize = 2;
        h.Registry.ResolveAsync(TreeId).Returns(TreeId);
        var resize = Substitute.For<ITreeResizeGrain>();
        resize.IsBootstrapCopyCutoverTreeAsync("bootstrap-copy").Returns(true);
        h.GrainFactory.GetGrain<ITreeResizeGrain>(TreeId).Returns(resize);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        await h.Grain.RunSliceAsync("op");
        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.DryRun), "the dry run is part-way");
        Assert.That(h.State.State.ScannedCount, Is.Positive);

        h.Registry.ResolveAsync(TreeId).Returns("bootstrap-copy");
        await h.Grain.RunSliceAsync("op");

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.DryRun));
            Assert.That(h.State.State.PhaseTotal, Is.Null);
            Assert.That(h.State.State.ScannedCount, Is.Zero);
            Assert.That(h.State.State.ScanCursor, Is.Null);
            Assert.That(h.State.State.SourcePhysicalTreeId, Is.EqualTo("bootstrap-copy"));
        });
    }

    [Test]
    public async Task A_build_restarted_over_a_bootstrap_copy_reaches_cutover_without_a_second_dry_run()
    {
        var h = CreateGrain(FiveDocuments);
        h.Grain.SliceObservationWindow = TimeSpan.Zero;
        h.Registry.ResolveAsync(TreeId).Returns(TreeId);
        var resize = Substitute.For<ITreeResizeGrain>();
        resize.IsBootstrapCopyCutoverTreeAsync("bootstrap-copy").Returns(true);
        h.GrainFactory.GetGrain<ITreeResizeGrain>(TreeId).Returns(resize);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (h.State.State.Phase != LatticeSchemaRemediationPhase.Build)
        {
            await h.Grain.RunSliceAsync("op");
        }

        h.Registry.ResolveAsync(TreeId).Returns("bootstrap-copy");
        var phases = new List<LatticeSchemaRemediationPhase>();
        var report = default(LatticeSchemaRemediationReport);
        while (h.State.State.InProgress && h.State.State.Phase != LatticeSchemaRemediationPhase.Cutover)
        {
            report = (await h.Grain.RunSliceAsync("op")).Report;
            phases.Add(h.State.State.Phase);
        }

        Assert.Multiple(() =>
        {
            Assert.That(report.DidAbort, Is.False, report.Reason);
            Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Cutover));
            Assert.That(h.State.State.ScannedCount, Is.EqualTo(5), "the build covered the whole copy");
            Assert.That(phases, Does.Not.Contain(LatticeSchemaRemediationPhase.DryRun));
        });
    }

    [Test]
    public async Task A_build_over_a_source_an_administrator_superseded_continues_to_the_refusing_cutover()
    {
        var h = CreateGrain(FiveDocuments);
        h.Grain.SliceObservationWindow = TimeSpan.Zero;
        h.Registry.ResolveAsync(TreeId).Returns(TreeId);
        await h.Grain.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), "op");
        while (h.State.State.Phase != LatticeSchemaRemediationPhase.Build)
        {
            await h.Grain.RunSliceAsync("op");
        }

        h.Registry.ResolveAsync(TreeId).Returns("admin-copy");
        var report = default(LatticeSchemaRemediationReport);
        while (h.State.State.InProgress)
        {
            report = (await h.Grain.RunSliceAsync("op")).Report;
        }

        Assert.Multiple(() =>
        {
            Assert.That(report.DidAbort, Is.True);
            Assert.That(report.Reason, Does.Contain("'admin-copy'").And.Contain("superseded"));
        });
    }
}
