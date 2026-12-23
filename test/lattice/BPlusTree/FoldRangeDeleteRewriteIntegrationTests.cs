using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A key is written again after a range delete that ran inside a shard fold. In a fold both
/// shards are in the map, so the delete also tombstones the row the drain has already copied to
/// the survivor, which does not own the slot yet. A later write to the donor must still replace
/// that tombstone when the fold carries it across.
/// </summary>
/// <remarks>
/// The survivor never held the folding slots, as when a reshard shrinks. When it once gave them
/// away, its leaves hold them sealed, and imports are then ordered by stamp.
/// </remarks>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class FoldRangeDeleteRewriteIntegrationTests
{
    private const int Survivor = 0;
    private const int Donor = 1;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static readonly InMemoryWalStorageProvider SharedWal = new();

    /// <summary>Where the fold is held while the key is deleted and written again.</summary>
    public enum HeldAt
    {
        /// <summary>Before the coordinator's first import into the survivor.</summary>
        Drain,

        /// <summary>After the last background drain, before the donor is frozen.</summary>
        Freeze,
    }

    [OneTimeSetUp]
    public void OneTimeSetUp() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void OneTimeTearDown() => ProcessScopeMemoryGrainStorage.Reset();

    [TearDown]
    public void TearDown() => FoldHold.Disarm();

    [TestCase(HeldAt.Drain, false)]
    [TestCase(HeldAt.Freeze, false)]
    [TestCase(HeldAt.Drain, true)]
    [TestCase(HeldAt.Freeze, true)]
    public async Task A_key_written_again_after_a_range_delete_inside_a_fold_survives_the_fold(HeldAt at, bool atomic)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        var ran = false;
        FoldHold.Arm(at, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic);
            ran = true;
        });

        await FoldAsync(cluster, id);

        Assert.That(ran, Is.True, "precondition: the delete and the rewrite ran inside the fold");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("v2"), "acknowledged, then lost when the map flipped");
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The survivor is lost after the delete. It replays only the slots the map gives it, so it
    /// comes back with neither the copied rows nor their tombstones, and the last drain must
    /// bring the later write across.
    /// </summary>
    [Test]
    public async Task A_key_written_again_after_the_survivor_was_lost_survives_the_fold()
    {
        string id;
        string[] keys;
        await using (var first = await DeployAsync())
        {
            (var tree, id, keys) = await CreateAsync(first);
            var deleted = new TaskCompletionSource();
            FoldHold.Arm(HeldAt.Drain, async () =>
            {
                try
                {
                    await DeleteCopiedRowsAsync(first, tree, id, keys);
                    deleted.TrySetResult();
                }
                catch (Exception fault)
                {
                    deleted.TrySetException(fault);
                }

                await Task.Delay(Timeout.Infinite);
            });
            var fold = first.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}");
            await fold.StartAsync(Survivor);
            _ = fold.RunConsolidationPassAsync();
            await deleted.Task.WaitAsync(Limit);
            await first.KillSiloAsync(first.Primary!);
        }

        await using var second = await DeployAsync();
        var again = second.Client.GetGrain<ILattice>(id);
        var ran = false;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await WriteAsync(again, keys, atomic: false);
            ran = true;
        });

        await DriveAsync(second, id);

        Assert.That(ran, Is.True, "precondition: the rewrite ran inside the fold");
        Assert.That(await ReadAsync(again, keys), Is.All.EqualTo("v2"), "acknowledged, then lost when the map flipped");
        await second.StopAllSilosAsync();
    }

    /// <summary>
    /// Writes the keys, which mirrors them to the survivor, and deletes them there and on the
    /// donor with one range delete.
    /// </summary>
    private static async Task DeleteCopiedRowsAsync(TestCluster cluster, ILattice tree, string id, string[] keys)
    {
        foreach (var key in keys)
        {
            await tree.SetAsync(key, "v1"u8.ToArray());
        }

        var leafId = await cluster.Client.GetGrain<IShardRootGrain>($"{id}/{Survivor}").GetLeftmostLeafIdAsync();
        var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value);
        Assert.That(await leaf.GetRawEntryAsync(keys[0]), Is.Not.Null, "precondition: the survivor holds a copy");

        await tree.DeleteRangeAsync("k-000", "k-999");
        Assert.That((await leaf.GetRawEntryAsync(keys[0]))?.IsTombstone, Is.True, "precondition: the delete walked the survivor");
        Assert.That(await tree.GetAsync(keys[0]), Is.Null);
    }

    private static async Task WriteAsync(ILattice tree, string[] keys, bool atomic)
    {
        var value = "v2"u8.ToArray();
        if (atomic)
        {
            await tree.SetManyAtomicAsync([.. keys.Select(key => KeyValuePair.Create(key, value))]);
            return;
        }

        foreach (var key in keys)
        {
            await tree.SetAsync(key, value);
        }
    }

    private static async Task<string[]> ReadAsync(ILattice tree, string[] keys)
    {
        var values = new List<string>();
        foreach (var key in keys)
        {
            values.Add(await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        }

        return [.. values];
    }

    /// <summary>A tree of two shards, and some keys that the donor owns.</summary>
    private static async Task<(ILattice Tree, string Id, string[] Keys)> CreateAsync(TestCluster cluster)
    {
        var id = $"fold-rewrite-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        for (var i = 0; i < 24; i++)
        {
            await tree.SetAsync($"k-{i:D3}", "v0"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var keys = Enumerable.Range(0, 24).Select(i => $"k-{i:D3}").Where(key => map.Resolve(key) == Donor).Take(4).ToArray();
        Assert.That(keys, Has.Length.EqualTo(4), "precondition: the donor owns some of the keys");
        return (tree, id, keys);
    }

    private static async Task FoldAsync(TestCluster cluster, string id)
    {
        await cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}").StartAsync(Survivor);
        await DriveAsync(cluster, id);
    }

    private static async Task DriveAsync(TestCluster cluster, string id)
    {
        var fold = cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}");
        for (var pass = 0; pass < 50 && !await fold.IsIdleAsync(); pass++)
        {
            await fold.RunConsolidationPassAsync();
        }

        Assert.That(await fold.IsIdleAsync(), Is.True, "the fold completed");
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<Orleans.Storage.IGrainStorage>(name, (_, _) => new ProcessScopeMemoryGrainStorage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<FoldHold>();
        }
    }

    /// <summary>
    /// Runs an action once inside a fold, before the coordinator's next call of the step it is
    /// armed for. Static because the silos run in this process.
    /// </summary>
    private sealed class FoldHold : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _action;
        private static HeldAt _at;

        public static void Arm(HeldAt at, Func<Task> action)
        {
            _at = at;
            Volatile.Write(ref _action, action);
        }

        public static void Disarm() => Volatile.Write(ref _action, null);

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.SourceContext?.GrainInstance is TreeShardConsolidationGrain
                && context.MethodName == (_at == HeldAt.Drain
                    ? nameof(IShardRootGrain.MergeManyAsync)
                    : nameof(IShardRootGrain.SealMovedSlotsAndEnterRejectAsync))
                && Interlocked.Exchange(ref _action, null) is { } action)
            {
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(action);
                }

                await run;
            }

            await context.Invoke();
        }
    }
}
