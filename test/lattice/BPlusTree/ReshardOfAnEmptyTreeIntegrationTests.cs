using System.Globalization;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7150: a reshard of an empty tree only writes a new shard map. The first writes can arrive beside it: after
/// the tree was found empty, and before its shards refuse the slots they give up.
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class ReshardOfAnEmptyTreeIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(2);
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
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => Hook.Clear();

    [Test]
    public async Task Writes_confirmed_before_the_first_fence_stay_readable([Values(2, 16)] int target)
    {
        var (tree, map) = await CreateTreeAsync();
        string[] keys = [];
        Hook.Once(nameof(IShardRootGrain.FenceMovedSlotsAsync), async shard =>
        {
            // The other shards may refuse these slots by now, and make a write wait for the new map.
            keys = KeysOf(map, shard);
            foreach (var key in keys)
                await tree.SetAsync(key, [1]);
        });

        await ReshardAsync(tree, target);

        await AssertHoldsAsync(tree, keys);
    }

    /// <summary>The shard has let the batch in, and refuses the slots before a leaf has a row of it.</summary>
    [Test]
    public async Task Writes_on_their_way_to_a_leaf_during_the_reshard_stay_readable([Values(2, 16)] int target)
    {
        var (tree, map) = await CreateTreeAsync();
        var keys = KeysOf(map, shard: 3);
        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously), go = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Hook.Once(nameof(IBPlusLeafGrain.SetManyAsync), async _ =>
        {
            reached.TrySetResult();
            await go.Task;
        });
        Hook.Once(nameof(IBPlusLeafGrain.SetManyStampedAsync), async _ =>
        {
            reached.TrySetResult();
            await go.Task;
        });
        var write = tree.SetManyAsync([.. keys.Select(static key => KeyValuePair.Create(key, new byte[] { 1 }))]);
        await reached.Task.WaitAsync(Limit);

        // The shards are asked again only once all of them refuse their slots: then the batch goes on.
        Hook.Once(nameof(IShardRootGrain.FenceMovedSlotsAsync), _ =>
        {
            Hook.Once(nameof(IShardRootGrain.AnyBoundedAsync), _ =>
            {
                go.TrySetResult();
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });
        var reshard = ReshardAsync(tree, target);
        await go.Task.WaitAsync(Limit);
        await write.WaitAsync(Limit);
        await reshard;

        await AssertHoldsAsync(tree, keys);
    }

    /// <summary>
    /// The commit brings the values to the new shards, one shard after the other. A reader between the decision and
    /// that must not see the batch in part.
    /// </summary>
    [Test]
    public async Task A_batch_that_is_prepared_before_the_first_fence_and_decided_later_stays_whole([Values(2, 16)] int target)
    {
        var (tree, map) = await CreateTreeAsync();
        string[] keys = [];
        TaskCompletionSource prepared = new(TaskCreationOptions.RunContinuationsAsynchronously), decide = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? batch = null;
        Hook.Once(nameof(ITxRegistryGrain.MarkCommittedAsync), async _ =>
        {
            prepared.TrySetResult();
            await decide.Task;
        });
        Hook.Once(nameof(IShardRootGrain.FenceMovedSlotsAsync), async shard =>
        {
            keys = KeysOf(map, shard);
            batch = tree.SetManyAtomicAsync([.. keys.Select(static key => KeyValuePair.Create(key, new byte[] { 1 }))]);
            await (await Task.WhenAny(prepared.Task, batch)).WaitAsync(Limit);
        });

        await tree.ReshardAsync(target);
        Assert.That(batch, Is.Not.Null);
        Assert.That(batch!.IsCompleted, Is.False, "precondition: the batch is open");
        var seen = -1;
        Hook.Once(nameof(IShardRootGrain.AppendTxTerminalAsync), async _ =>
            seen = (await tree.GetManyAsync([.. keys])).Count);
        decide.TrySetResult();
        await batch.WaitAsync(Limit);
        Assert.That(seen, Is.EqualTo(0).Or.EqualTo(keys.Length), "keys of the decided batch that a reader found");
        await ReshardAsync(tree, target);

        await AssertHoldsAsync(tree, keys);
    }

    /// <summary>The reshard stops half way, once with the slots refused and once while the shards take them back.</summary>
    [Test]
    public async Task A_reshard_that_stops_half_way_ends_later_and_no_key_stays_refused([Values(2, 16)] int target, [Values] bool wasWrittenTo)
    {
        var (tree, map) = await CreateTreeAsync();
        string[] keys = [];
        if (wasWrittenTo)
        {
            Hook.Once(nameof(IShardRootGrain.FenceMovedSlotsAsync), async shard =>
            {
                keys = KeysOf(map, shard);
                foreach (var key in keys)
                    await tree.SetAsync(key, [1]);
            });
        }

        Hook.Once(
            wasWrittenTo ? nameof(IShardRootGrain.ReclaimSlotsAsync) : nameof(ILatticeRegistry.SetShardMapAsync),
            static _ => throw new IOException("the storage failed"));
        await Assert.ThatAsync(() => tree.ReshardAsync(target), Throws.Exception, "precondition: it stopped");

        await ReshardAsync(tree, target);

        await AssertHoldsAsync(tree, keys);
        string[] all = [.. Enumerable.Range(0, 200).Select(static i => $"k{i:D3}")];
        foreach (var key in all)
            await tree.SetAsync(key, [1]).WaitAsync(Limit);
        await AssertHoldsAsync(tree, all);
        Assert.That((await tree.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices(), Has.Count.EqualTo(target));
    }

    private async Task<(ILattice Tree, ShardMap Map)> CreateTreeAsync()
    {
        var id = $"reshard-empty-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 8 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        return (tree, (await tree.GetRoutingAsync()).Map);
    }

    private static string[] KeysOf(ShardMap map, int shard) =>
        [.. Enumerable.Range(0, 200).Select(static i => $"k{i:D3}").Where(key => map.Resolve(key) == shard)];

    private static async Task ReshardAsync(ILattice tree, int target)
    {
        await tree.ReshardAsync(target);
        await TestPoll.UntilAsync(() => tree.IsReshardCompleteAsync(), "the reshard to end", timeout: Limit);
    }

    private static async Task AssertHoldsAsync(ILattice tree, string[] keys)
    {
        var missing = new List<string>();
        foreach (var key in keys)
        {
            if (await tree.GetAsync(key) is null)
                missing.Add(key);
        }

        Assert.That(missing, Is.Empty, $"{missing.Count} of {keys.Length} confirmed keys");
        Assert.That(await tree.CountAsync(), Is.EqualTo(keys.Length));
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<Hook>();
        }
    }

    /// <summary>Runs an action once, before the first call of a method, outside the calling grain.</summary>
    private sealed class Hook : IOutgoingGrainCallFilter
    {
        private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, Func<int, Task>> Actions = new();

        internal static void Once(string method, Func<int, Task> action) => Actions[method] = action;

        internal static void Clear() => Actions.Clear();

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (Actions.TryRemove(context.MethodName, out var action))
            {
                var shard = context.TargetId.Key.ToString()!.Split('/')[^1];
                await Task.Run(() => action(int.TryParse(shard, NumberStyles.None, CultureInfo.InvariantCulture, out var index) ? index : -1));
            }

            await context.Invoke();
        }
    }
}