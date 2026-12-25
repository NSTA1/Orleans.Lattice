using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard gives slots away and takes them back while one of its leaves divides (issue #7101). The
/// leaves refuse the slots that have moved away, and the merge lifts that on every leaf the chain
/// names. The new leaf is born with a copy of the refusal and is not in the chain yet.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class SealLiftBesideDivisionIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => MergeHook.Disarm();

    [Test]
    public async Task A_leaf_born_while_a_merge_lifts_the_seals_serves_the_slots_that_came_back()
    {
        var id = $"seal-lift-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 60).Select(static i => $"k-{i:D3}").ToList();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, Value(key));
        }

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(0).WaitAsync(Limit);
        await split.RunSplitPassAsync().WaitAsync(Limit);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var donor = keys.Select(key => map.Resolve(key)).Distinct().Single(static shard => shard != 0);

        // A leaf of the shard that takes the slots back, whose last key is one of them.
        var (dividing, low) = await FindLeafAsync(id, keys, last => map.Resolve(last) == donor);
        SplitResult? division = null;
        MergeHook.Arm(async () =>
        {
            for (var i = 0; division is null && i < 200; i++)
            {
                var key = $"{low}-{i:D3}";
                if (map.Resolve(key) != 0)
                {
                    continue;
                }

                keys.Add(key);
                division = await Leaf(dividing).SetAsync(key, Value(key));
            }
        });

        var fold = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{id}/{donor}");
        await fold.StartAsync(0);
        for (var pass = 0; pass < 200 && !await fold.IsIdleAsync(); pass++)
        {
            await fold.RunConsolidationPassAsync().WaitAsync(Limit);
        }

        await MergeHook.Division!.WaitAsync(Limit);
        var after = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        Assert.Multiple(async () =>
        {
            Assert.That(division, Is.Not.Null, "precondition: the leaf divided beside the merge");
            Assert.That(keys.Select(after.Resolve), Is.All.Zero, "precondition: the slots came back");
            Assert.That(await Leaf(dividing).GetNextSiblingAsync(), Is.EqualTo(division!.NewSiblingId));
        });

        // A write to the new leaf's range has its parent link it.
        await tree.SetAsync(division!.PromotedKey, Value(division.PromotedKey));

        var wrong = new List<string>();
        foreach (var key in keys)
        {
            string read;
            try
            {
                read = await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent";
            }
            catch (Exception ex)
            {
                read = ex.GetType().Name;
            }

            var versioned = (await tree.GetWithVersionAsync(key)).Value is { } withVersion ? Encoding.UTF8.GetString(withVersion) : "absent";
            if (read != key || versioned != key)
            {
                wrong.Add($"{key}: {read}, with version: {versioned}");
            }
        }

        Assert.That(wrong, Is.Empty);
    }

    private async Task<(GrainId Leaf, string Low)> FindLeafAsync(string id, List<string> keys, Func<string, bool> last)
    {
        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");
        for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } leaf; next = await Leaf(leaf).GetNextSiblingAsync())
        {
            var range = (await Leaf(leaf).GetKeyRangeAndNextSiblingAsync()).KeyRange;
            var held = keys.Where(key => (range.LowKeyInclusive is null || string.CompareOrdinal(key, range.LowKeyInclusive) >= 0)
                && (range.HighKeyExclusive is null || string.CompareOrdinal(key, range.HighKeyExclusive) < 0)).ToList();
            if (range.LowKeyInclusive is not null && held.Count >= 2 && last(held[^1]))
            {
                return (leaf, held[0]);
            }
        }

        throw new InvalidOperationException("precondition: no leaf fits");
    }

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private static byte[] Value(string key) => Encoding.UTF8.GetBytes(key);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<MergeHook>();
        }
    }

    /// <summary>
    /// Starts a division when the merge asks the shard to take the slots back. Holds it between the
    /// birth of the new leaf and the write that names it in the chain, until the shard has listed its leaves.
    /// </summary>
    private sealed class MergeHook : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _divide;
        private static TaskCompletionSource _born = new();
        private static TaskCompletionSource _listed = new();

        public static Task? Division { get; private set; }

        public static void Arm(Func<Task> divide)
        {
            _born = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _listed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Division = null;
            _divide = divide;
        }

        public static void Disarm()
        {
            _divide = null;
            _listed.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            switch (context.MethodName)
            {
                case nameof(IShardRootGrain.ReclaimSlotsAsync) when Interlocked.Exchange(ref _divide, null) is { } divide:
                    using (ExecutionContext.SuppressFlow())
                    {
                        Division = Task.Run(divide);
                    }

                    await _born.Task.WaitAsync(Limit);
                    await context.Invoke();
                    break;

                case nameof(IBPlusLeafGrain.InitializeSiblingAsync) when Division is not null:
                    await context.Invoke();
                    _born.TrySetResult();
                    await _listed.Task.WaitAsync(Limit);
                    break;

                case nameof(IBPlusLeafGrain.UnmarkSlotsMovedAwayAsync):
                    _listed.TrySetResult();
                    await context.Invoke();
                    break;

                default:
                    await context.Invoke();
                    break;
            }
        }
    }
}