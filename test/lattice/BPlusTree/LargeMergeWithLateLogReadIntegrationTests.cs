using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issues #6997 and #7042. The first leaf of a new shard takes a large merge and may not divide before it has read
/// its log. Here it reads the log only after the shard has divided, so that no write and no merge is left to divide it.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class LargeMergeWithLateLogReadIntegrationTests
{
    private const int Keys = 600;
    private const int LeafKeys = 4;
    private const string InlineTree = "late-read-inline";

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<Silo>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        LogReads.Release();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task First_leaf_of_a_new_shard_divides_to_its_size_when_it_reads_the_log_after_the_merge([Values] bool asyncSplits)
    {
        var id = asyncSplits ? "late-read-async" : InlineTree;
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = LeafKeys });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, Keys).Select(static i => $"key-{i:D5}").ToArray();
        await tree.SetManyAsync([.. keys.Select(static key => KeyValuePair.Create(key, new byte[] { 1 }))]);

        LogReads.Hold();
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(sourceShardIndex: 0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the shard has divided");
        Assert.That(await LargestLeafAsync(id), Is.GreaterThan(LeafKeys * 8), "precondition: the leaf waits for its log");
        LogReads.Release();

        await TestPoll.UntilAsync(async () => await LargestLeafAsync(id) <= LeafKeys, "every leaf of the new shard within its size", TimeSpan.FromMinutes(2));
        Assert.That(await tree.CountAsync(), Is.EqualTo(Keys));
    }

    private async Task<int> LargestLeafAsync(string id)
    {
        var largest = 0;
        for (var leaf = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/1").GetLeftmostLeafIdAsync(); leaf is { } at;)
        {
            var grain = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(at);
            largest = Math.Max(largest, await grain.CountAsync());
            leaf = await grain.GetNextSiblingAsync();
        }

        return largest;
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(InlineTree, static options => options.AsyncLeafSplitCompletion = false);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<LogReads>();
        }
    }

    /// <summary>Holds what leaves read from the log.</summary>
    private sealed class LogReads : IOutgoingGrainCallFilter
    {
        private static volatile TaskCompletionSource? _held;

        internal static void Hold() => _held = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Release() => _held?.TrySetResult();

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_held is { } held && context.SourceContext?.GrainInstance is BPlusLeafGrain
                && context.InterfaceMethod.DeclaringType == typeof(ILeafReplayCoordinatorGrain)
                && context.MethodName == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync))
                await held.Task;
            await context.Invoke();
        }
    }
}