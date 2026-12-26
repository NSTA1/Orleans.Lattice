using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7098: a shard is merged away while one of its leaves is dividing. The hand-over of rows to
/// the new leaf has stopped half-way, so some keys are on a leaf that the parent does not know.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class FoldOfADividingLeafIntegrationTests
{
    private const int MaxLeafKeys = 16;
    private static volatile bool s_interrupt;
    private static GrainId? s_newLeaf;
    private static int s_handOvers;

    [Test]
    public async Task Merge_of_a_shard_with_a_dividing_leaf_loses_no_key()
    {
        (s_interrupt, s_newLeaf, s_handOvers) = (false, null, 0);
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.WaitForAppendFenceGateAsync();
        var registry = cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync("t", new TreeRegistryEntry { ShardCount = 2, WalPartitions = 1, MaxLeafKeys = MaxLeafKeys });
        var tree = cluster.Client.GetGrain<ILattice>("t");
        await tree.SetAsync("warm-up", [1]);
        var map = await tree.GetRoutingAsync() is { Map: { } routed } ? routed : throw new InvalidOperationException("no map");
        var donor = cluster.Client.GetGrain<IShardRootGrain>("t/1");

        // Older than the grace period, or the merge would leave them alone for their age.
        var stamp = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddHours(-3).Ticks };
        var keys = Enumerable.Range(0, 1000).Select(i => $"k{i:D4}").Where(k => map.Resolve(k) == 1).Take(MaxLeafKeys + 1).ToList();
        await donor.MergeManyAsync(
            keys.Take(MaxLeafKeys).ToDictionary(k => k, _ => LwwValue<byte[]>.Create(new byte[100], stamp)), isCrossShardMigration: false);

        s_interrupt = true;
        try { await tree.SetAsync(keys[^1], new byte[100]); }
        catch (Exception) when (s_newLeaf is not null) { }
        for (var i = 0; i < 100 && Volatile.Read(ref s_handOvers) < 2; i++) await Task.Delay(100);
        Assert.That(Volatile.Read(ref s_handOvers), Is.GreaterThanOrEqualTo(2), "precondition: the hand-over stops after some rows");
        var old = cluster.Client.GetGrain<IBPlusLeafGrain>((await donor.GetLeftmostLeafIdAsync())!.Value);
        var link = await old.GetKeyRangeAndNextSiblingAsync();
        Assert.That((link.NextSibling, link.KeyRange.HighKeyExclusive), Is.EqualTo((s_newLeaf, (string?)null)), "precondition: the leaf is dividing");
        Assert.That(await donor.GetLeafIdForKeyAsync(keys[^2]), Is.EqualTo(old.GetGrainId()), "precondition: the parent does not know the new leaf");

        var merge = cluster.Client.GetGrain<ITreeShardConsolidationGrain>("t/1");
        await merge.StartAsync(0);
        for (var i = 0; i < 64 && !await merge.IsIdleAsync(); i++) await merge.RunConsolidationPassAsync();
        Assert.That(await merge.IsIdleAsync(), Is.True, "the merge ends");
        Assert.That((await registry.GetShardMapAsync("t"))!.GetPhysicalShardIndices(), Is.EqualTo(new[] { 0 }), "precondition: the shard is merged");

        var lost = new List<string>();
        foreach (var key in keys) if (await tree.GetAsync(key) is null) lost.Add(key);
        Assert.That(lost, Is.Empty);
        Assert.That(await tree.CountAsync(), Is.EqualTo(keys.Count + 1));
    }

    /// <summary>Lets the first rows reach the new leaf, and fails every later hand-over to it.</summary>
    private sealed class HandOver : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (s_interrupt && s_newLeaf is null && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))
                s_newLeaf = context.TargetId;
            if (s_interrupt && context.MethodName == nameof(IBPlusLeafGrain.MergeEntriesAsync) && context.TargetId == s_newLeaf
                && Interlocked.Increment(ref s_handOvers) > 1)
            {
                throw new IOException("the new leaf did not answer");
            }

            await context.Invoke();
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options =>
            {
                options.AutoSplitEnabled = false;
                options.ShardHealingEnabled = false;
                options.TombstoneGracePeriod = TimeSpan.FromHours(1);
                options.ConsolidationDrainBatchSize = 1;
                options.LeafHydrationResidentBytes = 256;
            });
            siloBuilder.AddOutgoingGrainCallFilter<HandOver>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
