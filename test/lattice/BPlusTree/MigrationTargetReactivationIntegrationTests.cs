using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The new owner of a slot keeps the rows a split or fold has copied to it when its leaves
/// reactivate after the last copy and before the map changes (issue #6978). Replay gives a row
/// to the shard that owns its slot in the current map, and the map still names the old owner. A
/// fold therefore notes itself on the map. A split needs no note: its new shard is not in the
/// map yet, so replay goes by the shard each record was logged for.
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
    public Task Acknowledged_keys_survive_a_reactivation_of_their_new_owner_before_the_flip(
        [Values] Migration migration, [Values] Reactivated reactivated)
        => MigrateAsync(migration, reactivated, aliased: false);

    /// <summary>
    /// The leaves of a resized or restored tree belong to a physical copy and read that copy's
    /// row, while the fold is named after the logical tree.
    /// </summary>
    [Test]
    public Task Acknowledged_keys_of_a_tree_on_a_physical_copy_survive_a_reactivation_of_the_survivor_before_the_flip()
        => MigrateAsync(Migration.Fold, Reactivated.Target, aliased: true);

    /// <summary>
    /// A note outlives its fold when a silo on an earlier build abandons it. The survivor's
    /// leaves then keep the copied rows when they reactivate, as they do when they do not. No
    /// key is reported twice, and the donor's next fold takes the note with it.
    /// </summary>
    [Test]
    public async Task A_note_left_behind_reports_no_key_twice_and_goes_with_the_next_fold([Values] bool beforeLastCopy)
    {
        var id = $"stale-note-{Guid.NewGuid():N}";
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        await registry.SetShardMapAsync(id, ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, 2));
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 64).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(Original));
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var donated = keys.Where(key => map.Resolve(key) == 1).ToArray();
        var copies = new Dictionary<string, LwwValue<byte[]>>();
        foreach (var key in donated)
        {
            var row = await tree.GetWithVersionAsync(key);
            copies[key] = LwwValue<byte[]>.Create(row.Value!, row.Version);
        }

        await registry.NoteFoldAsync(id, 1, 0, beforeLastCopy);
        await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").MergeManyAsync(copies, isCrossShardMigration: true);
        await ReactivateLeavesAsync(id, 0);

        var leafId = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync();
        Assert.That(
            await _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value).GetRawEntryAsync(donated[0]),
            Is.Not.Null,
            "precondition: the survivor kept a copy");
        await AssertHoldsAsync(keys, "beside the copies");

        await tree.DeleteAsync(donated[0]);
        await RunAsync(Migration.Fold, id);

        await AssertHoldsAsync([.. keys.Where(key => key != donated[0])], "after the next fold");
        Assert.That((await registry.GetShardMapAsync(id))!.FoldNotes, Is.Null);

        async Task AssertHoldsAsync(string[] expected, string when)
        {
            var scanned = new List<string>();
            await foreach (var entry in tree.ScanEntriesAsync())
            {
                scanned.Add(entry.Key);
            }

            var count = await tree.CountAsync();
            Assert.Multiple(() =>
            {
                Assert.That(scanned, Is.EqualTo(expected), when);
                Assert.That(count, Is.EqualTo(expected.Length), when);
            });
        }
    }

    private async Task MigrateAsync(Migration migration, Reactivated reactivated, bool aliased)
    {
        var (source, target) = migration == Migration.Split ? (0, 1) : (1, 0);
        var id = $"target-loss-{Guid.NewGuid():N}";
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var entry = new TreeRegistryEntry { ShardCount = migration == Migration.Split ? 1 : 2 };
        await registry.RegisterAsync(id, entry);
        var physical = id;
        if (aliased)
        {
            physical = $"{id}-copy";
            await registry.RegisterAsync(
                physical,
                entry with { DerivedFrom = id, ShardMap = ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, 2) });
            await registry.SetAliasAsync(id, physical);
        }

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
                    await ReactivateLeavesAsync(physical, target);
                }
            },
            afterFlip: async () =>
            {
                if (reactivated == Reactivated.TargetThenSource)
                {
                    await ReactivateLeavesAsync(physical, source);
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
            $"{migration}, {reactivated}, aliased {aliased}: {moved.Length} moved; in the gap {gap.Count(v => v == "absent")} absent; "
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
