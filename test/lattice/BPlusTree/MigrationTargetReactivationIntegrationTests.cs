using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The survivor of a fold loses the rows the fold copied to it. Replay gives a row only to the
/// shard that owns its slot in the current map, so a survivor's leaf that reactivates after the
/// last drain and before the flip skips every copied row, and its read position passes them. The
/// map then sends readers and writers to a shard without the rows, until the finalise drain sends
/// them again. A split is not affected: its new shard is not in the map yet, so replay goes by
/// the shard each record was logged for.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class MigrationTargetReactivationIntegrationTests
{
    private const string Original = "original";
    private const string Fresh = "fresh";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private TestCluster _cluster = null!;

    /// <summary>The kind of migration.</summary>
    public enum Migration
    {
        /// <summary>An adaptive split of shard 0 onto a new shard.</summary>
        Split,

        /// <summary>A fold of shard 1 into shard 0.</summary>
        Fold,
    }

    /// <summary>Which leaves reactivate, and when.</summary>
    public enum Reactivated
    {
        /// <summary>None: the control.</summary>
        None,

        /// <summary>The new owner's, between the last drain and the flip.</summary>
        Target,

        /// <summary>The same, and the source's between the flip and the finalise drain.</summary>
        TargetThenSource,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => FlipHook.Disarm();

    [Test]
    public async Task Acknowledged_keys_survive_a_reactivation_of_their_new_owner_before_the_flip(
        [Values] Migration migration, [Values] Reactivated reactivated)
    {
        var (source, target) = migration == Migration.Split ? (0, 1) : (1, 0);
        var id = $"target-loss-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = migration == Migration.Split ? 1 : 2 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var before = Enumerable.Range(0, 64).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in before)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(Original));
        }

        var sourceKeys = (await tree.GetRoutingAsync(forceRefresh: true)).Map is var old
            ? before.Where(key => old.Resolve(key) == source).ToArray()
            : [];
        string[] moved = [];
        string[] gap = [];
        string? existing = null;
        var createOnlyWrote = false;
        FlipHook.Arm(
            id,
            beforeFlip: async () =>
            {
                if (reactivated != Reactivated.None)
                {
                    await ReactivateLeavesAsync(id, target);
                }
            },
            afterFlip: async () =>
            {
                if (reactivated == Reactivated.TargetThenSource)
                {
                    await ReactivateLeavesAsync(id, source);
                }

                var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
                moved = [.. sourceKeys.Where(key => map.Resolve(key) == target)];
                gap = await ReadAsync(tree, moved);
                existing = await tree.GetOrSetAsync(moved[0], Encoding.UTF8.GetBytes(Fresh)) is { } found
                    ? Encoding.UTF8.GetString(found)
                    : null;
                createOnlyWrote = await tree.SetIfVersionAsync(moved[1], Encoding.UTF8.GetBytes(Fresh), HybridLogicalClock.Zero);
            });

        await RunAsync(migration, id);

        Assert.That(moved, Has.Length.GreaterThan(2), "precondition: the hook ran, and the migration moved keys");
        var after = await ReadAsync(tree, moved);
        TestContext.Out.WriteLine(
            $"{migration}, {reactivated}: {moved.Length} moved; in the gap {gap.Count(v => v == "absent")} absent; "
            + $"GetOrSet found {existing ?? "nothing"}; create-only wrote {createOnlyWrote}; "
            + $"at the end {after.Count(v => v == "absent")} absent and {after.Count(v => v == Fresh)} overwritten");
        Assert.Multiple(() =>
        {
            Assert.That(gap, Is.All.EqualTo(Original), "read after the flip, before the finalise drain");
            Assert.That(existing, Is.EqualTo(Original), "GetOrSet must find the acknowledged value");
            Assert.That(createOnlyWrote, Is.False, "a create-only write must find the key present");
            Assert.That(after, Is.All.EqualTo(Original), "once the migration has finished");
        });
    }

    /// <summary>Ends every leaf activation of a shard and brings it back with a read.</summary>
    private async Task ReactivateLeavesAsync(string id, int shard)
    {
        var next = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}").GetLeftmostLeafIdAsync();
        while (next is { } leafId)
        {
            var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
            await leaf.ForceDeactivateAsync();
            await Task.Delay(500);
            next = await leaf.GetNextSiblingAsync();
            await leaf.GetRawEntryAsync("k-000");
        }
    }

    private async Task RunAsync(Migration migration, string id)
    {
        if (migration == Migration.Split)
        {
            var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
            await split.SplitAsync(0);
            await split.RunSplitPassAsync();
            Assert.That(await split.IsIdleAsync(), Is.True, "the split completed");
            return;
        }

        var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");
        await fold.StartAsync(0);
        for (var pass = 0; pass < 50 && !await fold.IsIdleAsync(); pass++)
        {
            await fold.RunConsolidationPassAsync();
        }

        Assert.That(await fold.IsIdleAsync(), Is.True, "the fold completed");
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

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<FlipHook>();
        }
    }

    /// <summary>
    /// Runs one action when a migration's last drain has finished and its map has not changed,
    /// and another once it has, before the coordinator's next shard or leaf call. Static because
    /// the silo runs in this process.
    /// </summary>
    private sealed class FlipHook : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static Func<Task>? _beforeFlip;
        private static Func<Task>? _afterFlip;
        private static object? _coordinator;

        public static void Arm(string tree, Func<Task> beforeFlip, Func<Task> afterFlip)
        {
            _coordinator = null;
            _afterFlip = afterFlip;
            _beforeFlip = beforeFlip;
            _tree = tree;
        }

        public static void Disarm()
        {
            _tree = null;
            _beforeFlip = _afterFlip = null;
            _coordinator = null;
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var caller = context.SourceContext?.GrainInstance;
            if (_tree is { } tree && caller is TreeShardSplitGrain or TreeShardConsolidationGrain)
            {
                if (context.MethodName == nameof(ILatticeRegistry.ReassignSlotsAsync)
                    && Equals(context.Request.GetArgument(0), tree)
                    && context.Request.GetArgument(1) is int[] { Length: > 0 }
                    && Interlocked.Exchange(ref _beforeFlip, null) is { } before)
                {
                    await RunAsync(before);
                    await context.Invoke();
                    _coordinator = caller;
                    return;
                }

                if (ReferenceEquals(_coordinator, caller)
                    && context.InterfaceMethod.DeclaringType is { } target
                    && (target == typeof(IShardRootGrain) || target == typeof(IBPlusLeafGrain))
                    && Interlocked.Exchange(ref _afterFlip, null) is { } after)
                {
                    await RunAsync(after);
                }
            }

            await context.Invoke();
        }

        private static async Task RunAsync(Func<Task> action)
        {
            Task run;
            using (ExecutionContext.SuppressFlow())
            {
                run = Task.Run(action);
            }

            await run.WaitAsync(Limit);
        }
    }
}
