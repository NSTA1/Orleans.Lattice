using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6893: an empty-leaf fold interrupted after it cleared the folded leaf's
/// grain state, but before it completed the predecessor's pending-reclaim marker,
/// leaves a marker naming a leaf with no row of any kind. The recovery used to
/// probe that leaf, which since issue #4654 fails closed with
/// <c>LeafStateRowLostException</c>, so every reclaim pass aborted and the marker
/// was never completed. The recovery now completes the marker when the
/// predecessor's own routing corroborates that the fold committed, and quarantines
/// the leaf when it does not.
/// </summary>
public sealed partial class VanishedLeafRowIntegrationTests
{
    private sealed record InterruptedFoldSetup(
        ILattice Tree,
        string LogicalTreeId,
        string TreeId,
        IShardRootGrain Shard,
        GrainId PredecessorId,
        GrainId VictimId,
        string VictimLowKey,
        IReadOnlyList<string> SurvivingKeys);

    /// <summary>
    /// Drives an empty-leaf fold of the second leaf by hand, step for step as
    /// <c>ShardRootGrain.TryReclaimLeafAsync</c> does, and stops it after the
    /// clear: the predecessor's compare-and-swap has written its pending-reclaim
    /// marker and absorbed the range, routing has been retired (unless
    /// <paramref name="retireRouting"/> is false), the successor's back pointer has
    /// been re-pointed, and the folded leaf's state has been cleared - but the
    /// marker has not been completed.
    /// </summary>
    private async Task<InterruptedFoldSetup> CreateFoldInterruptedAfterClearAsync(string prefix, bool retireRouting)
    {
        var logical = $"{prefix}-{Guid.NewGuid():N}";
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(logical, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(logical);
        var treeId = (await tree.GetRoutingAsync()).PhysicalTreeId;
        var keys = new List<string>();
        for (var i = 0; i < 40; i++)
        {
            var key = $"r-{i:D2}";
            keys.Add(key);
            await tree.SetAsync(key, Bytes($"v-{i}"));
        }

        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/0");
        var predecessorId = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var predecessor = _cluster.Client.GetGrain<IBPlusLeafGrain>(predecessorId.GetGuidKey());
        var predecessorLink = await predecessor.GetKeyRangeAndNextSiblingAsync();
        Assert.That(predecessorLink.NextSibling, Is.Not.Null, "precondition: the tree split into more than one leaf");
        var victimId = predecessorLink.NextSibling!.Value;
        var victim = _cluster.Client.GetGrain<IBPlusLeafGrain>(victimId.GetGuidKey());
        var victimLink = await victim.GetKeyRangeAndNextSiblingAsync();
        var victimLow = victimLink.KeyRange.LowKeyInclusive!;
        var victimHigh = victimLink.KeyRange.HighKeyExclusive;
        Assert.That(victimLink.NextSibling, Is.Not.Null, "precondition: the folded leaf has a successor to re-point");
        var successorId = victimLink.NextSibling!.Value;

        // The fold only ever retires an empty leaf, so empty it first.
        var surviving = new List<string>();
        foreach (var key in keys)
        {
            var inVictim = string.CompareOrdinal(key, victimLow) >= 0
                && (victimHigh is null || string.CompareOrdinal(key, victimHigh) < 0);
            if (inVictim)
            {
                await tree.DeleteAsync(key);
            }
            else
            {
                surviving.Add(key);
            }
        }

        // The compare-and-swap: the predecessor unlinks the leaf, widens onto its
        // range, and records the pending-reclaim marker, in one persist.
        var outcome = await predecessor.TryUnlinkSuccessorAsync(victimId, successorId, victimHigh);
        Assert.That(outcome, Is.EqualTo(LeafUnlinkOutcome.Unlinked), "precondition: the fold's compare-and-swap committed");

        if (retireRouting)
        {
            var parentId = await FindLeafParentAsync(shard, victimLow);
            Assert.That(await _cluster.Client.GetGrain<IBPlusInternalGrain>(parentId).RemoveChildAsync(victimId), Is.True,
                "precondition: the folded leaf's routing entry was retired");
        }

        await _cluster.Client.GetGrain<IBPlusLeafGrain>(successorId.GetGuidKey()).SetPrevSiblingAsync(predecessorId);
        await victim.ClearGrainStateAsync();

        // The interruption: the shard root forgets the pass (it never got to
        // complete the marker), and the cleared leaf is not active anywhere.
        await shard.ForceDeactivateAsync();
        await Task.Delay(200);

        var probe = await predecessor.GetReclaimProbeAsync();
        Assert.That(probe.PendingReclaimSuccessorId, Is.EqualTo(victimId), "precondition: the marker names the cleared leaf");
        Assert.That(await LeafRowExistsAsync(victimId), Is.False, "precondition: the cleared leaf has no state row");

        return new InterruptedFoldSetup(tree, logical, treeId, shard, predecessorId, victimId, victimLow, surviving);
    }

    /// <summary>Descends the shard's routing from its root on <paramref name="key"/> to the internal node whose children are leaves.</summary>
    private async Task<GrainId> FindLeafParentAsync(IShardRootGrain shard, string key)
    {
        var root = await shard.GetRootNodeRefAsync();
        Assert.That(root, Is.Not.Null);
        Assert.That(root!.Value.IsLeaf, Is.False, "precondition: the shard root is an internal node");
        var nodeId = root.Value.NodeId;
        for (var level = 0; level < 16; level++)
        {
            var table = await _cluster.Client.GetGrain<IBPlusInternalGrain>(nodeId).GetRoutingTableAsync();
            var (childId, childrenAreLeaves) = table.Route(key);
            if (childrenAreLeaves)
            {
                return nodeId;
            }

            nodeId = childId;
        }

        throw new InvalidOperationException("the descent did not reach a leaf level");
    }

    private static async Task<bool> LeafRowExistsAsync(GrainId leafId)
    {
        var storage = Services.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);
        var row = new GrainState<LeafNodeState>();
        await storage.ReadStateAsync("leaf", leafId, row);
        return row.RecordExists;
    }

    [Test]
    public async Task A_fold_interrupted_after_the_clear_completes_its_marker_on_the_next_reclaim_pass()
    {
        var setup = await CreateFoldInterruptedAfterClearAsync("interrupted-fold-clear", retireRouting: true);
        var quarantine = Services.GetRequiredService<RowlessLeafQuarantine>();
        using var met = new MetCounter(new RowlessLeafSetup(
            setup.Tree, setup.LogicalTreeId, setup.TreeId, setup.Shard, setup.VictimId, setup.VictimLowKey, new GrainState<LeafNodeState>()));

        var first = await TryReclaimAsync(setup.Shard);
        TestContext.Out.WriteLine($"pass 1: failure={first}");
        Assert.That(first, Is.Null,
            "the pending-reclaim recovery met the leaf its fold had already cleared; it must complete the marker, not fail the pass");

        var predecessor = _cluster.Client.GetGrain<IBPlusLeafGrain>(setup.PredecessorId.GetGuidKey());
        var probe = await predecessor.GetReclaimProbeAsync();
        Assert.That(probe.PendingReclaimSuccessorId, Is.Null, "the interrupted fold's marker is completed");
        Assert.That(probe.PendingReclaimNextId, Is.Null);

        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null, "a later pass walks past the predecessor cleanly");
        Assert.That(met.Count, Is.Zero, "a corroborated cleared leaf is healed, not counted as a rowless leaf");
        Assert.That(quarantine.IsQuarantined(setup.TreeId, setup.VictimId), Is.False);
        Assert.That(await LeafRowExistsAsync(setup.VictimId), Is.False, "nothing re-created the cleared leaf's row");

        // The predecessor serves the absorbed range.
        foreach (var key in setup.SurvivingKeys)
        {
            Assert.That(await setup.Tree.GetAsync(key), Is.Not.Null, $"key {key} survives the healed fold");
        }

        await setup.Tree.SetAsync(setup.VictimLowKey, Bytes("after-heal"));
        Assert.That(await setup.Tree.GetAsync(setup.VictimLowKey), Is.EqualTo(Bytes("after-heal")),
            "a write into the folded range lands on the predecessor");
    }

    [Test]
    public async Task A_cleared_marker_leaf_that_routing_still_names_is_quarantined_not_completed()
    {
        var setup = await CreateFoldInterruptedAfterClearAsync("interrupted-fold-routed", retireRouting: false);
        var quarantine = Services.GetRequiredService<RowlessLeafQuarantine>();
        using var met = new MetCounter(new RowlessLeafSetup(
            setup.Tree, setup.LogicalTreeId, setup.TreeId, setup.Shard, setup.VictimId, setup.VictimLowKey, new GrainState<LeafNodeState>()));
        using var throws = new RowLostThrows();

        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null, "the pass quarantines the leaf rather than failing");

        var predecessor = _cluster.Client.GetGrain<IBPlusLeafGrain>(setup.PredecessorId.GetGuidKey());
        Assert.That((await predecessor.GetReclaimProbeAsync()).PendingReclaimSuccessorId, Is.EqualTo(setup.VictimId),
            "routing still names the leaf, so the fold is not corroborated and its marker must stay");
        Assert.That(quarantine.IsQuarantined(setup.TreeId, setup.VictimId), Is.True);
        Assert.That(met.Count, Is.EqualTo(1));

        var throwsAfterFirst = throws.Count;
        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null);
        Assert.That(throws.Count, Is.EqualTo(throwsAfterFirst), "a quarantined marker leaf is not called again inside its backoff");
        Assert.That(met.Count, Is.EqualTo(1));

        // Fail-closed data semantics are unchanged (issue #4654).
        var (_, readFailure) = await TryGetAsync(setup.Tree, setup.VictimLowKey);
        Assert.That(readFailure, Is.InstanceOf<ILatticeLeafUnavailable>(), "a read routed to the rowless leaf still fails closed");
        Assert.That(await LeafRowExistsAsync(setup.VictimId), Is.False, "nothing re-created the leaf's row");
    }
}
