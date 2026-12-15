using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Issue #6390: a resize that moved a tree's alias off a restore shadow leaves the
/// shadow's shards forwarding under its operation, and nothing clears that marker.
/// Restoring the same request again reuses the same deterministic shadow, so the
/// stale marker refused every later resize of the tree ("already participating in
/// shadow-forward operation"). The shadow build must clear a marker no running
/// resize or snapshot owns before it builds into the shadow.
/// </summary>
[Category("Integration")]
public sealed class ShadowCutoverReusedShadowForwardIntegrationTests
{
    private RestoreClusterFixture _fixture = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new RestoreClusterFixture();
        await _fixture.InitializeAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    private ILatticeCoordinatedRestoreEngine Engine => (ILatticeCoordinatedRestoreEngine)_fixture.Restore;

    [Test]
    public async Task BuildShadowAsync_reusing_a_shadow_clears_a_finished_operations_shadow_forward_marker()
    {
        var source = $"source-{Guid.NewGuid():N}";
        var target = $"target-{Guid.NewGuid():N}";
        await _fixture.GrainFactory.GetGrain<ILattice>(source).SetAsync("k", [1]);
        var backup = await _fixture.Capture.CaptureAsync(
            new LatticeBackupCaptureRequest($"capture-{source}", BackupScopeSelector.WholeTree(source)));
        var request = new LatticeRestoreRequest(
            backup.BackupId, target, scope: null, mode: LatticeRestoreMode.ShadowCutover,
            operationId: $"restore-{Guid.NewGuid():N}");

        var first = await Engine.BuildShadowAsync(request);
        var shadowId = first.ShadowPhysicalTreeId!;
        var shards = await ShadowShardsAsync(shadowId);

        // The marker a finished resize leaves on the copy it moved the alias off.
        const string finishedResize = "resize-finished-6390";
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            foreach (var shard in shards)
            {
                await shard.BeginShadowForwardAsync($"{target}-resized", finishedResize, target);
            }
        }

        var again = await Engine.BuildShadowAsync(request);
        Assert.That(again.ShadowPhysicalTreeId, Is.EqualTo(shadowId), "precondition: the same request reuses the same shadow");

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var remaining = new List<string>();
            foreach (var shard in shards)
            {
                if (await shard.GetShadowForwardOperationIdAsync() is { } op)
                {
                    remaining.Add($"{shard.GetPrimaryKeyString()}:{op}");
                }
            }

            Assert.That(remaining, Is.Empty, "a reused shadow must not carry a finished operation's shadow-forward marker");

            // The cleared shards admit a new operation, as the next resize needs.
            foreach (var shard in shards)
            {
                await shard.BeginShadowForwardAsync($"{target}-next", "resize-next-6390", target);
                await shard.ClearShadowForwardAsync("resize-next-6390");
            }
        }
    }

    private async Task<IReadOnlyList<IShardRootGrain>> ShadowShardsAsync(string shadowId)
    {
        var routing = await _fixture.GrainFactory.GetGrain<ILattice>(shadowId).GetRoutingAsync();
        return routing.Map.GetPhysicalShardIndices()
            .Select(i => _fixture.GrainFactory.GetGrain<IShardRootGrain>($"{shadowId}/{i}"))
            .ToList();
    }
}
