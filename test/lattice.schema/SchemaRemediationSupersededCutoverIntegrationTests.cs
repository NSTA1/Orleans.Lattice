using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Schema.Tests;

/// <summary>
/// Issue #5289: a schema remediation published its transformed copy of tree T over an
/// alias change an administrator made while it ran, so the admin's publication was
/// lost and readers got a tree that no single physical tree ever served. An explicit
/// alias change is now refused while the remediation holds T's alias reservation, and
/// the cutover publishes only while T still resolves to the physical tree the
/// remediation captured (or, on a resume after its swap, to its own destination);
/// otherwise it refuses with no swap, discards its destination, releases the
/// reservation and ends with a terminal abort naming the supersession.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class SchemaRemediationSupersededCutoverIntegrationTests
{
    private const int KeyCount = 600;
    private const string OperationId = "op";

    private SchemaRemediationClusterFixture _fixture = null!;

    private IGrainFactory Grains => _fixture.Cluster.GrainFactory;

    private ILatticeRegistry Registry => Grains.GetLatticeRegistry();

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new SchemaRemediationClusterFixture();
        await _fixture.InitializeAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    private static string Key(int i) => $"k-{i:D4}";

    private static LatticeSchemaPolicy JsonPolicy() => new([LatticeSchemaRule.Json()]);

    [Test]
    public async Task Cutover_after_the_alias_moved_to_another_tree_is_refused_with_no_swap_and_the_new_alias_intact()
    {
        var (treeId, other) = await SeedAsync("superseded");
        var remediation = Grains.GetGrain<ILatticeSchemaRemediationGrain>(treeId);
        var destination = await DriveThroughFirstBuildSliceAsync(remediation);

        // The publication an explicit alias change makes (the swap
        // AliasCutoverShardMaps.CarryAcrossExplicitAliasAsync performs), landing after
        // the remediation captured its source - as one that passed its reservation
        // check before the remediation reserved, or one from a silo that predates it.
        await MoveAliasAsync(treeId, other);

        var terminal = await DriveToTerminalAsync(remediation);
        var counts = await CountSourcesAsync(treeId);
        var policy = await _fixture.SiloServices.GetRequiredService<ILatticeSchemaPolicyStore>().GetPolicyAsync(treeId);
        var destinationDeleted = await Grains.GetGrain<ITreeDeletionGrain>(destination).IsDeletedAsync();

        Assert.Multiple(() =>
        {
            Assert.That(terminal.InProgress, Is.False, "the remediation is terminal");
            Assert.That(terminal.Succeeded, Is.False, "a superseded publication must not report a cutover");
            Assert.That(terminal.DidAbort, Is.True, "the refusal is an abort");
            Assert.That(terminal.OffendingKey, Is.Null, "no value is at fault");
            Assert.That(terminal.Reason ?? string.Empty, Does.Contain("superseded").And.Contain(other), terminal.Reason);
            Assert.That(counts, Is.EqualTo(("X", KeyCount)), "the tree serves the tree the administrator aliased, whole");
            Assert.That(policy, Is.Null, "no target policy was installed over the administrator's tree");
            Assert.That(destinationDeleted, Is.True, "the unpublished destination is discarded");
        });
        Assert.That(await Registry.ResolveAsync(treeId), Is.EqualTo(other), "the administrator's alias is intact");
        await AssertReservationReleasedAsync(treeId);
    }

    [Test]
    public async Task An_explicit_alias_while_a_remediation_holds_the_reservation_is_refused_naming_it()
    {
        var (treeId, other) = await SeedAsync("reserved");
        var remediation = Grains.GetGrain<ILatticeSchemaRemediationGrain>(treeId);
        await DriveThroughFirstBuildSliceAsync(remediation);
        var lineage = (await Registry.GetEntryAsync(treeId))?.Lineage;

        // The exact call LatticeTreeAdmin.SetTreeAliasAsync makes (the #5289 repro).
        var refused = Assert.ThrowsAsync<InvalidOperationException>(() =>
            AliasCutoverShardMaps.CarryAcrossExplicitAliasAsync(Grains, treeId, other));

        Assert.Multiple(async () =>
        {
            Assert.That(refused!.Message, Does.Contain(treeId).And.Contain("remediation:"), refused.Message);
            Assert.That(await Registry.ResolveAsync(treeId), Is.EqualTo(treeId), "the refused alias moved nothing");
            Assert.That((await Registry.GetEntryAsync(treeId))?.Lineage, Is.EqualTo(lineage),
                "the refusal precedes the lineage re-stamp");
        });

        var terminal = await DriveToTerminalAsync(remediation);
        Assert.That(terminal.Succeeded, Is.True, "the remediation goes on to cut over the tree it captured");
        Assert.That(await CountSourcesAsync(treeId), Is.EqualTo(("T", KeyCount)));
        await AssertReservationReleasedAsync(treeId);
    }

    [Test]
    public async Task Cutover_resumed_after_its_swap_still_completes()
    {
        var (treeId, _) = await SeedAsync("resumed");
        var remediation = Grains.GetGrain<ILatticeSchemaRemediationGrain>(treeId);
        await DriveThroughFirstBuildSliceAsync(remediation);
        LatticeSchemaRemediationReport status;
        do
        {
            status = (await remediation.RunSliceAsync(OperationId)).Report;
        }
        while (status.Phase != LatticeSchemaRemediationPhase.Cutover);

        // The swap a cutover performs before it records completion: a silo lost
        // after it resumes the remediation with the alias already on the destination.
        var destination = status.DestinationTreeId!;
        await AliasCutoverShardMaps.PrepareCutoverResolvingAsync(Grains, treeId, destination);
        await AliasCutoverShardMaps.SwapCutoverAsync(Grains, treeId, destination);

        var terminal = await DriveToTerminalAsync(remediation);

        Assert.Multiple(async () =>
        {
            Assert.That(terminal.Succeeded, Is.True, terminal.Reason);
            Assert.That(await Registry.ResolveAsync(treeId), Is.EqualTo(destination));
            Assert.That(await CountSourcesAsync(treeId), Is.EqualTo(("T", KeyCount)));
        });
        await AssertReservationReleasedAsync(treeId);
    }

    /// <summary>
    /// Issue #6490: a remediation that reached its cutover while a replication
    /// bootstrap copy held the same tree swapped the alias under the copy, so the
    /// copy's own cutover found the alias moved and the bootstrap handoff failed. The
    /// cutover now defers while the copy is held, releasing its reservation, and the
    /// copy cuts over unsuperseded. The remediation then restarts over the published
    /// copy and completes (issue #6390) rather than refusing itself as superseded.
    /// </summary>
    [Test]
    public async Task Cutover_defers_while_a_bootstrap_copy_holds_the_tree_and_the_copy_cuts_over()
    {
        var (treeId, _) = await SeedAsync("bootstrap");
        var remediation = Grains.GetGrain<ILatticeSchemaRemediationGrain>(treeId);
        await DriveThroughFirstBuildSliceAsync(remediation);
        LatticeSchemaRemediationReport status;
        do
        {
            status = (await remediation.RunSliceAsync(OperationId)).Report;
        }
        while (status.Phase != LatticeSchemaRemediationPhase.Cutover);

        var resize = Grains.GetGrain<ITreeResizeGrain>(treeId);
        var copyOperation = Guid.NewGuid().ToString("N");
        await resize.BeginBootstrapCopyAsync(copyOperation);
        await resize.RunResizePassAsync();
        Assert.That(await resize.IsBootstrapCopyReadyAsync(copyOperation), Is.True, "precondition: the copy is held");
        Assert.That(await resize.GetHeldBootstrapCopyOperationIdAsync(), Is.EqualTo(copyOperation));
        var copy = await resize.GetBootstrapCopyTreeIdAsync();

        var deferred = Assert.ThrowsAsync<LatticeAliasOperationInProgressException>(
            () => remediation.RunSliceAsync(OperationId));
        var afterDeferral = await remediation.GetStatusAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(deferred!.Message, Does.Contain(copyOperation), deferred.Message);
            Assert.That(afterDeferral.InProgress, Is.True, "the deferral is not terminal");
            Assert.That(afterDeferral.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Cutover));
            Assert.That(await Registry.ResolveAsync(treeId), Is.EqualTo(treeId), "the deferred cutover swapped nothing");
        });

        // The bootstrap's cutover takes the reservation the deferral released, and is
        // not superseded by the remediation.
        await resize.CompleteBootstrapCopyAsync(copyOperation);
        await resize.RunResizePassAsync();
        Assert.Multiple(async () =>
        {
            Assert.That(await resize.GetHeldBootstrapCopyOperationIdAsync(), Is.Null, "the copy is no longer held");
            Assert.That(await Registry.ResolveAsync(treeId), Is.EqualTo(copy), "the bootstrap copy is published");
            Assert.That(await resize.IsBootstrapCopyCutoverTreeAsync(copy!), Is.True, "the copy's tree is recorded as the bootstrap cutover");
        });

        // Issue #6390: the copy's cutover moved the alias off the source the remediation
        // captured, and by the time the remediation resumes the copy's resize has fully
        // completed. The remediation must not refuse its cutover as superseded by the
        // bootstrap - that failed the C1.8 migration - but restart over the published
        // copy and cut over a destination built from it.
        var originalDestination = status.DestinationTreeId!;
        var terminal = await DriveToTerminalAsync(remediation);
        var resolved = await Registry.ResolveAsync(treeId);
        var originalDestinationDeleted = await Grains.GetGrain<ITreeDeletionGrain>(originalDestination).IsDeletedAsync();
        Assert.Multiple(async () =>
        {
            Assert.That(terminal.InProgress, Is.False, terminal.Reason);
            Assert.That(terminal.Succeeded, Is.True, terminal.Reason);
            Assert.That(terminal.DidAbort, Is.False, terminal.Reason);
            Assert.That(resolved, Is.Not.EqualTo(copy).And.Not.EqualTo(treeId).And.Not.EqualTo(originalDestination),
                "the remediation cut over a destination rebuilt from the published copy");
            Assert.That(resolved, Does.StartWith($"{treeId}/remediated/"));
            Assert.That(originalDestinationDeleted, Is.True, "the destination built from the superseded source is discarded");
            Assert.That(await CountSourcesAsync(treeId), Is.EqualTo(("T", KeyCount)));
        });
        await AssertReservationReleasedAsync(treeId);
    }

    /// <summary>
    /// Writes <see cref="KeyCount"/> keys to a tree T and to a second tree X, each
    /// value naming its tree.
    /// </summary>
    private async Task<(string TreeId, string Other)> SeedAsync(string prefix)
    {
        var treeId = $"{prefix}-t-{Guid.NewGuid():N}";
        var other = $"{prefix}-x-{Guid.NewGuid():N}";
        await WriteAsync(treeId, "T");
        await WriteAsync(other, "X");
        return (treeId, other);
    }

    private async Task WriteAsync(string treeId, string source)
    {
        var tree = Grains.GetGrain<ILattice>(treeId);
        var value = Encoding.UTF8.GetBytes($"{{\"src\":\"{source}\"}}");
        for (var i = 0; i < KeyCount; i++)
        {
            await tree.SetAsync(Key(i), value);
        }
    }

    /// <summary>
    /// Accepts a passthrough remediation and slices it through the dry run and the
    /// first build slice, returning its destination tree id.
    /// </summary>
    private static async Task<string> DriveThroughFirstBuildSliceAsync(ILatticeSchemaRemediationGrain remediation)
    {
        await remediation.AcceptAsync(LatticeValueTransform.Passthrough(), JsonPolicy(), OperationId);
        LatticeSchemaRemediationReport status;
        do
        {
            status = (await remediation.RunSliceAsync(OperationId)).Report;
        }
        while (status.Phase == LatticeSchemaRemediationPhase.DryRun);

        Assert.That(status.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Build), "precondition: the dry run passed");
        status = (await remediation.RunSliceAsync(OperationId)).Report;
        Assert.That(status.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Build),
            "precondition: the build is part way through");
        return status.DestinationTreeId!;
    }

    private static async Task<LatticeSchemaRemediationReport> DriveToTerminalAsync(ILatticeSchemaRemediationGrain remediation)
    {
        LatticeSchemaRemediationReport status;
        do
        {
            status = (await remediation.RunSliceAsync(OperationId)).Report;
        }
        while (status.InProgress);

        return status;
    }

    private async Task MoveAliasAsync(string treeId, string other)
    {
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var target = await Registry.GetEntryAsync(other);
            await Registry.SwapAliasAsync(
                treeId,
                other,
                AliasCutoverShardMaps.EffectiveMap(target),
                target?.NextShardIndex,
                expectedPhysicalTreeId: treeId);
        }
    }

    /// <summary>
    /// Reads every key through the logical tree and returns the one tree every value
    /// came from with the number read, or a mixed marker when the values disagree.
    /// </summary>
    private async Task<(string Source, int Count)> CountSourcesAsync(string treeId)
    {
        var tree = Grains.GetGrain<ILattice>(treeId);
        _ = await tree.GetRoutingAsync(forceRefresh: true);
        var sources = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < KeyCount; i++)
        {
            var value = await tree.GetAsync(Key(i));
            var source = value is null ? "absent" : Encoding.UTF8.GetString(value).Contains("\"X\"") ? "X" : "T";
            sources[source] = sources.GetValueOrDefault(source) + 1;
        }

        return sources.Count == 1
            ? (sources.Keys.Single(), sources.Values.Single())
            : (string.Join(",", sources.Select(p => $"{p.Key}:{p.Value}")), KeyCount);
    }

    /// <summary>
    /// The reservation is released when another alias operation can take it.
    /// </summary>
    private async Task AssertReservationReleasedAsync(string treeId)
    {
        var deletion = Grains.GetGrain<ITreeDeletionGrain>(treeId);
        await deletion.BeginAliasChangeAsync("probe");
        await deletion.EndAliasChangeAsync("probe");
    }
}
