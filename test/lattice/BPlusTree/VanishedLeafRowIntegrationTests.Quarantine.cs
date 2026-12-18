using System.Diagnostics.Metrics;
using System.Runtime.ExceptionServices;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6875: a leaf that routing still reaches but whose rows are all gone
/// (no leaf row, no snapshot, no row record) used to be re-activated by every
/// background maintenance pass, which threw <c>LeafStateRowLostException</c>,
/// logged, and retried on the next pass forever with no metric naming it. A
/// maintenance walk now meets it once, quarantines it with backoff, and counts
/// it, while reads and writes routed to it keep failing closed (issue #4654).
/// </summary>
public sealed partial class VanishedLeafRowIntegrationTests
{
    /// <summary>The hand-driven clock the fixture's quarantine reads, so backoff is deterministic.</summary>
    private static readonly ManualTimeProvider QuarantineClock = new();

    private sealed record RowlessLeafSetup(
        ILattice Tree,
        string LogicalTreeId,
        string TreeId,
        IShardRootGrain Shard,
        GrainId VictimId,
        string VictimLowKey,
        GrainState<LeafNodeState> VictimRow);

    /// <summary>
    /// Builds a one-shard, many-leaf tree and deletes every row of its second
    /// leaf - the shape issue #6875 observed: the head leaf's sibling pointer and
    /// the parent's routing still name the leaf, so the reclaim walk and routed
    /// operations reach it, but nothing on storage describes it any more.
    /// </summary>
    private async Task<RowlessLeafSetup> CreateTreeWithRowlessSecondLeafAsync(
        string prefix, bool markVictimDirty, bool loseSnapshot = true)
    {
        var logical = $"{prefix}-{Guid.NewGuid():N}";
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(logical, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(logical);
        var treeId = (await tree.GetRoutingAsync()).PhysicalTreeId;
        for (var i = 0; i < 40; i++)
        {
            await tree.SetAsync($"r-{i:D2}", Bytes($"v-{i}"));
        }

        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/0");
        var headId = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var headLink = await _cluster.Client.GetGrain<IBPlusLeafGrain>(headId.GetGuidKey()).GetKeyRangeAndNextSiblingAsync();
        Assert.That(headLink.NextSibling, Is.Not.Null, "precondition: the tree split into more than one leaf");
        Assert.That(headLink.KeyRange.HighKeyExclusive, Is.Not.Null, "precondition: the head leaf has a high bound");
        var victimId = headLink.NextSibling!.Value;
        var victimLowKey = headLink.KeyRange.HighKeyExclusive!;

        if (markVictimDirty)
        {
            // A delete routed to the victim marks it dirty on the shard root, so the
            // compaction pass nominates it through the dirty-set fast path.
            await tree.DeleteAsync(victimLowKey);
        }

        var victim = _cluster.Client.GetGrain<IBPlusLeafGrain>(victimId.GetGuidKey());
        await victim.ForceDeactivateAsync();
        await Task.Delay(200);

        var storage = Services.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);
        var row = new GrainState<LeafNodeState>();
        await storage.ReadStateAsync("leaf", victimId, row);

        await _cluster.Client.GetGrain<ILeafRowRecordGrain>(victimId.GetGuidKey()).ClearAsync();
        if (loseSnapshot)
        {
            await _cluster.Client.GetGrain<ILeafSnapshotStorageGrain>(victimId.GetGuidKey()).ClearAsync(CancellationToken.None);
        }

        await DeleteLeafRowAsync(victimId);

        return new RowlessLeafSetup(tree, logical, treeId, shard, victimId, victimLowKey, row);
    }

    /// <summary>Counts <c>orleans.lattice.maintenance.rowless_leaves.met</c> for one tree.</summary>
    private sealed class MetCounter : IDisposable
    {
        private readonly MeterListener _listener;
        private long _count;

        public MetCounter(RowlessLeafSetup setup)
        {
            _listener = MeterListening.StartForInstrument(
                LatticeMetrics.MaintenanceRowlessLeavesMet,
                listener => listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
                {
                    foreach (var tag in tags)
                    {
                        if (tag.Key == LatticeMetrics.TagTree
                            && (Equals(tag.Value, setup.TreeId) || Equals(tag.Value, setup.LogicalTreeId)))
                        {
                            Interlocked.Add(ref _count, value);
                        }
                    }
                }));
        }

        public long Count => Interlocked.Read(ref _count);

        public void Dispose() => _listener.Dispose();
    }

    /// <summary>
    /// Counts first-chance <c>LeafStateRowLostException</c>s raised in this process
    /// - the quantity <c>dotnet_exceptions_total</c> reports - so a test can show a
    /// quarantined leaf is not called at all, not merely that a call was caught.
    /// </summary>
    private sealed class RowLostThrows : IDisposable
    {
        private long _count;

        public RowLostThrows() => AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;

        public long Count => Interlocked.Read(ref _count);

        private void OnFirstChance(object? sender, FirstChanceExceptionEventArgs e)
        {
            if (e.Exception is LeafStateRowLostException)
            {
                Interlocked.Increment(ref _count);
            }
        }

        public void Dispose() => AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
    }

    private static async Task<Exception?> TryReclaimAsync(IShardRootGrain shard)
    {
        try
        {
            await shard.ReclaimEmptyLeavesAsync(64);
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private static async Task<Exception?> TrySetAsync(ILattice tree, string key)
    {
        try
        {
            await tree.SetAsync(key, Bytes("overwrite"));
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    [Test]
    public async Task A_rowless_reachable_leaf_is_probed_once_by_the_reclaim_walk_then_skipped_with_backoff()
    {
        var setup = await CreateTreeWithRowlessSecondLeafAsync("reclaim-quarantine", markVictimDirty: false);
        var quarantine = Services.GetRequiredService<RowlessLeafQuarantine>();
        using var met = new MetCounter(setup);
        using var throws = new RowLostThrows();

        var first = await TryReclaimAsync(setup.Shard);
        TestContext.Out.WriteLine($"pass 1: failure={first?.GetType().Name}; met={met.Count}; first-chance LeafStateRowLostException={throws.Count}");
        Assert.That(first, Is.Null,
            "the reclaim walk met a rowless leaf; it must quarantine it rather than fail the pass on every compaction");
        Assert.That(met.Count, Is.EqualTo(1), "meeting the rowless leaf is counted");
        Assert.That(quarantine.IsQuarantined(setup.TreeId, setup.VictimId), Is.True);

        var throwsAfterFirst = throws.Count;
        for (var pass = 2; pass <= 3; pass++)
        {
            var failure = await TryReclaimAsync(setup.Shard);
            TestContext.Out.WriteLine($"pass {pass}: failure={failure?.GetType().Name}; met={met.Count}; first-chance LeafStateRowLostException={throws.Count}");
            Assert.That(failure, Is.Null);
        }

        Assert.That(met.Count, Is.EqualTo(1), "a quarantined leaf is skipped, not met again, inside its backoff");
        Assert.That(throws.Count, Is.EqualTo(throwsAfterFirst),
            "a quarantined leaf is not called at all inside its backoff, so it raises nothing");

        // Fail-closed data semantics are unchanged (issue #4654).
        var (read, readFailure) = await TryGetAsync(setup.Tree, setup.VictimLowKey);
        Assert.That(read, Is.Null);
        Assert.That(readFailure, Is.InstanceOf<ILatticeLeafUnavailable>(), "a read routed to the rowless leaf still fails closed");
        Assert.That(await TrySetAsync(setup.Tree, setup.VictimLowKey), Is.InstanceOf<ILatticeLeafUnavailable>(),
            "a write routed to the rowless leaf still fails closed");

        QuarantineClock.Advance(RowlessLeafQuarantine.InitialBackoff + TimeSpan.FromSeconds(1));
        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null);
        Assert.That(met.Count, Is.EqualTo(2), "once the backoff elapses the walk re-probes the leaf exactly once");
        Assert.That(quarantine.IsQuarantined(setup.TreeId, setup.VictimId), Is.True,
            "a leaf still rowless at the re-probe stays quarantined, with a longer backoff");

        QuarantineClock.Advance(RowlessLeafQuarantine.InitialBackoff + TimeSpan.FromSeconds(1));
        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null);
        Assert.That(met.Count, Is.EqualTo(2), "the second backoff is doubled, so one initial window does not re-probe");
    }

    [Test]
    public async Task A_rowless_dirty_leaf_is_probed_once_by_tombstone_compaction_then_skipped_with_backoff()
    {
        var setup = await CreateTreeWithRowlessSecondLeafAsync("compaction-quarantine", markVictimDirty: true);
        var compaction = _cluster.Client.GetGrain<ITombstoneCompactionGrain>(setup.LogicalTreeId);
        using var met = new MetCounter(setup);
        using var throws = new RowLostThrows();

        await compaction.RunCompactionPassAsync();
        TestContext.Out.WriteLine($"pass 1: met={met.Count}; first-chance LeafStateRowLostException={throws.Count}");
        Assert.That(met.Count, Is.EqualTo(1), "compaction met the rowless leaf it was nominated and counted it");

        var throwsAfterFirst = throws.Count;
        await compaction.RunCompactionPassAsync();
        TestContext.Out.WriteLine($"pass 2: met={met.Count}; first-chance LeafStateRowLostException={throws.Count}");
        Assert.That(met.Count, Is.EqualTo(1), "a quarantined leaf is skipped, not met again, inside its backoff");
        Assert.That(throws.Count, Is.EqualTo(throwsAfterFirst),
            "compaction does not re-activate a quarantined leaf, which would only fail closed again");

        var (read, readFailure) = await TryGetAsync(setup.Tree, setup.VictimLowKey);
        Assert.That(read, Is.Null);
        Assert.That(readFailure, Is.InstanceOf<ILatticeLeafUnavailable>(), "a read routed to the rowless leaf still fails closed");

        QuarantineClock.Advance(RowlessLeafQuarantine.MaxBackoff);
        await compaction.RunCompactionPassAsync();
        Assert.That(met.Count, Is.EqualTo(2),
            "the dirty mark was retained while the leaf was skipped, so the pass after the backoff re-probes it");
    }

    [Test]
    public async Task A_quarantined_leaf_is_released_when_it_activates_with_its_row_again()
    {
        // The snapshot survives here, so restoring the row alone - as a restore of
        // the leaf's row from a backup would - leaves a leaf that loads cleanly.
        var setup = await CreateTreeWithRowlessSecondLeafAsync("quarantine-release", markVictimDirty: false, loseSnapshot: false);
        var quarantine = Services.GetRequiredService<RowlessLeafQuarantine>();
        using var met = new MetCounter(setup);

        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null);
        Assert.That(quarantine.IsQuarantined(setup.TreeId, setup.VictimId), Is.True);

        // Restore the row, as a restore from backup would, and let the leaf
        // activate with it.
        var victim = _cluster.Client.GetGrain<IBPlusLeafGrain>(setup.VictimId.GetGuidKey());
        await victim.ForceDeactivateAsync();
        await Task.Delay(200);
        var storage = Services.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);
        setup.VictimRow.ETag = null;
        await storage.WriteStateAsync("leaf", setup.VictimId, setup.VictimRow);
        await TryGetAsync(setup.Tree, setup.VictimLowKey);

        Assert.That(quarantine.IsQuarantined(setup.TreeId, setup.VictimId), Is.False,
            "a leaf that activates with its row is released from the quarantine at once");
        Assert.That(await TryReclaimAsync(setup.Shard), Is.Null);
        Assert.That(met.Count, Is.EqualTo(1), "the released leaf is probed healthy, not met rowless again");
    }
}
