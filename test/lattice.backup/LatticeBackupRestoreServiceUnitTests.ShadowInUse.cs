using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Backup.Tests;

public sealed partial class LatticeBackupRestoreServiceUnitTests
{
    /// <summary>
    /// Issue #6420: a coordinated restore that reuses a shadow a replication
    /// re-seed's bootstrap resize still forwards off must not fail the build
    /// outright and then purge the shadow from under that resize. These cover the
    /// two seams: the build refuses with the typed transient refusal (after
    /// releasing its reservation), and the orphan-shadow GC refuses to delete a
    /// shadow that is still in use.
    /// </summary>
    private sealed class ShadowInUseHarness
    {
        public IGrainFactory Factory { get; } = Substitute.For<IGrainFactory>();

        public ILatticeRegistry Registry { get; } = Substitute.For<ILatticeRegistry>();

        public ITreeResizeGrain Resize { get; } = Substitute.For<ITreeResizeGrain>();

        public ITreeSnapshotGrain Snapshot { get; } = Substitute.For<ITreeSnapshotGrain>();

        public ITreeDeletionGrain Deletion { get; } = Substitute.For<ITreeDeletionGrain>();

        public IShardRootGrain Shard { get; } = Substitute.For<IShardRootGrain>();

        public RoutingInfo Routing { get; } = new("shadow", ShardMap.CreateDefault(64, 1));

        public ShadowInUseHarness()
        {
            Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(Registry);
            Factory.GetGrain<ITreeResizeGrain>("orders").Returns(Resize);
            Factory.GetGrain<ITreeSnapshotGrain>("shadow").Returns(Snapshot);
            Factory.GetGrain<ITreeDeletionGrain>("orders").Returns(Deletion);
            Factory.GetGrain<IShardRootGrain>("shadow/0").Returns(Shard);
            Resize.IsIdleAsync().Returns(true);
            Snapshot.IsIdleAsync().Returns(true);

            Registry.GetEntryAsync("shadow").Returns(Task.FromResult<TreeRegistryEntry?>(new TreeRegistryEntry
            {
                RestoreShadowOfTreeId = "orders",
                DerivedFrom = "orders",
            }));
            Registry.GetEntriesAsync(Arg.Any<IReadOnlyList<string>>()).Returns(async call =>
            {
                var rows = new Dictionary<string, TreeRegistryEntry>(StringComparer.Ordinal);
                foreach (var id in call.Arg<IReadOnlyList<string>>())
                {
                    if (await Registry.GetEntryAsync(id) is { } row) rows[id] = row;
                }

                return rows;
            });
            var lattice = Substitute.For<ILattice>();
            lattice.GetRoutingAsync(Arg.Any<bool>(), Arg.Any<CancellationToken>())
                .Returns(new ValueTask<RoutingInfo>(Routing));
            Factory.GetGrain<ILattice>("shadow").Returns(lattice);
        }

        public LatticeBackupRestoreService CreateService(Orleans.Serialization.Serializer serializer)
        {
            var gate = Substitute.For<ILatticeAccessGate>();
            gate.AuthorizeAsync(Arg.Any<LatticeAccessRequest>(), Arg.Any<CancellationToken>())
                .Returns(new ValueTask<LatticeAccessDecision>(LatticeAccessDecision.Allow()));
            return new LatticeBackupRestoreService(
                Factory, Substitute.For<ILatticeBackupSink>(), Substitute.For<ILatticeBackupCatalogStore>(),
                new BackupAccessAuthorizer(gate), serializer, Substitute.For<ITagIndexReconcileTrigger>(),
                Substitute.For<IServiceProvider>(), Substitute.For<ILatticeBackupTenantScope>(),
                NullLogger<LatticeBackupRestoreService>.Instance);
        }

        public async Task AssertNothingDeletedAsync()
        {
            await Registry.DidNotReceive().UpdateAsync(Arg.Any<string>(), Arg.Any<TreeRegistryEntry>());
            await Shard.DidNotReceive().PurgeAsync();
            await Registry.DidNotReceive().UnregisterAsync(Arg.Any<string>());
        }
    }

    [Test]
    public async Task DeleteShadow_refuses_a_shadow_that_is_the_owners_live_physical_tree()
    {
        var h = new ShadowInUseHarness();
        h.Registry.GetEntryAsync("orders").Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry { PhysicalTreeId = "shadow" }));

        Assert.That(async () => await h.CreateService(_serializer).DeleteShadowAsync("shadow"),
            Throws.InvalidOperationException.With.Message.Contains("live physical tree"));
        await h.AssertNothingDeletedAsync();
    }

    [Test]
    public async Task DeleteShadow_refuses_a_shadow_a_running_resize_of_the_owner_references()
    {
        var h = new ShadowInUseHarness();
        h.Resize.IsIdleAsync().Returns(false);
        h.Resize.ReferencesPhysicalTreeAsync("shadow").Returns(true);

        Assert.That(async () => await h.CreateService(_serializer).DeleteShadowAsync("shadow"),
            Throws.InvalidOperationException.With.Message.Contains("resize"));
        await h.AssertNothingDeletedAsync();
    }

    [Test]
    public async Task DeleteShadow_refuses_a_shadow_whose_snapshot_is_running()
    {
        var h = new ShadowInUseHarness();
        h.Snapshot.IsIdleAsync().Returns(false);

        Assert.That(async () => await h.CreateService(_serializer).DeleteShadowAsync("shadow"),
            Throws.InvalidOperationException.With.Message.Contains("snapshot"));
        await h.AssertNothingDeletedAsync();
    }

    [Test]
    public async Task DeleteShadow_deletes_a_shadow_a_running_resize_does_not_reference()
    {
        var h = new ShadowInUseHarness();
        h.Resize.IsIdleAsync().Returns(false);
        h.Resize.ReferencesPhysicalTreeAsync("shadow").Returns(false);

        await h.CreateService(_serializer).DeleteShadowAsync("shadow");

        await h.Shard.Received(1).PurgeAsync();
        await h.Registry.Received(1).UnregisterAsync("shadow");
    }

    [Test]
    public async Task ClearStaleShadowForward_refuses_with_the_transient_alias_refusal_while_a_resize_forwards_off_the_shadow()
    {
        var h = new ShadowInUseHarness();
        h.Shard.GetShadowForwardOperationIdAsync().Returns(Task.FromResult<string?>("reseed-bootstrap"));
        h.Resize.IsIdleAsync().Returns(false);
        h.Resize.ReferencesPhysicalTreeAsync("shadow").Returns(true);
        var service = h.CreateService(_serializer);

        var thrown = Assert.ThrowsAsync<LatticeAliasOperationInProgressException>(
            async () => await service.ClearStaleShadowForwardAsync("orders", "shadow-op", h.Routing));

        Assert.That(thrown!.Message, Does.Contain("reseed-bootstrap"));
        await h.Deletion.Received(1).EndAliasChangeAsync("shadow-op");
        await h.Shard.DidNotReceive().ClearShadowForwardAsync(Arg.Any<string>());
    }

    [Test]
    public async Task ClearStaleShadowForward_refuses_with_the_transient_alias_refusal_while_a_snapshot_of_the_shadow_runs()
    {
        var h = new ShadowInUseHarness();
        h.Shard.GetShadowForwardOperationIdAsync().Returns(Task.FromResult<string?>("snap-op"));
        h.Snapshot.IsIdleAsync().Returns(false);
        var service = h.CreateService(_serializer);

        Assert.ThrowsAsync<LatticeAliasOperationInProgressException>(
            async () => await service.ClearStaleShadowForwardAsync("orders", "shadow-op", h.Routing));

        await h.Deletion.Received(1).EndAliasChangeAsync("shadow-op");
        await h.Shard.DidNotReceive().ClearShadowForwardAsync(Arg.Any<string>());
    }

    [Test]
    public async Task ClearStaleShadowForward_clears_a_marker_no_running_operation_owns()
    {
        var h = new ShadowInUseHarness();
        h.Shard.GetShadowForwardOperationIdAsync().Returns(Task.FromResult<string?>("finished-resize"));

        await h.CreateService(_serializer).ClearStaleShadowForwardAsync("orders", "shadow-op", h.Routing);

        await h.Shard.Received(1).ClearShadowForwardAsync("finished-resize");
        await h.Deletion.DidNotReceive().EndAliasChangeAsync(Arg.Any<string>());
    }
}
