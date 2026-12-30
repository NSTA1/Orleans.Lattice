using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A slot leaves a shard by a split and comes back by a fold. The shard's leaf still has its old row, and an old
/// record of its own in the log. What the shard in between did to the key counts, wherever in the fold the leaf
/// closes and reads the log anew: the leaf takes no other shard's record for a key it has logged itself (issue
/// #7067), so the fold's copy has to have brought it all by the time the map changes.
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class SlotThatComesBackIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        FoldCalls.Disarm();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task What_the_shard_in_between_did_counts_wherever_the_leaf_closes(
        [Values("delete", "value", "range delete", "batch", "nothing")] string what)
    {
        var closedBefore = 0;
        for (var ended = false; !ended; closedBefore++)
        {
            var id = $"back-{Guid.NewGuid():N}";
            await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
            var tree = _cluster.Client.GetGrain<ILattice>(id);
            var home = _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");
            var keys = Enumerable.Range(0, 16).Select(static i => $"k-{i:D3}").ToArray();
            // The shard's clock was ahead when it wrote.
            using (LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks }))
            {
                foreach (var key in keys)
                    await tree.SetAsync(key, "first"u8.ToArray());
            }

            var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
            await split.SplitAsync(0);
            await UntilIdleAsync(split.RunSplitPassAsync, split.IsIdleAsync);
            await tree.GetRoutingAsync(forceRefresh: true);
            var map = (await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id))!;
            string[] moved = [.. keys.Where(key => map.Resolve(key) == 1)];
            Assert.That(moved, Has.Length.InRange(2, 15), "precondition: the split moved some keys");
            var changed = moved[..^1];
            switch (what)
            {
                case "delete":
                    foreach (var key in changed)
                        await tree.DeleteAsync(key);
                    break;
                case "value":
                    foreach (var key in changed)
                        await tree.SetAsync(key, "second"u8.ToArray());
                    break;
                case "range delete":
                    await tree.DeleteRangeAsync(changed[0], changed[^1] + "\0");
                    break;
                case "batch":
                    await tree.SetManyAtomicAsync([.. changed.Select(static key => KeyValuePair.Create(key, "second"u8.ToArray()))]);
                    break;
            }

            var expected = new Dictionary<string, string?>();
            foreach (var key in keys)
                expected[key] = await ReadAsync(tree, key);
            Assert.That(expected[moved[0]], Is.EqualTo(what switch { "nothing" => "first", "delete" or "range delete" => null, _ => "second" }), "precondition: the shard in between");
            Assert.That(expected[moved[^1]], Is.EqualTo("first"), "precondition: a key it left alone");

            FoldCalls.Arm(id, closedBefore, () => home.ReopenLeavesAsync(_cluster.Client));
            var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");
            await fold.StartAsync(0);
            await UntilIdleAsync(fold.RunConsolidationPassAsync, fold.IsIdleAsync);
            ended = !FoldCalls.Reached;
            FoldCalls.Disarm();
            await tree.GetRoutingAsync(forceRefresh: true);
            await home.ReopenLeavesAsync(_cluster.Client);

            foreach (var key in keys)
                Assert.That(await ReadAsync(tree, key), Is.EqualTo(expected[key]), $"{key}, closed before {FoldCalls.Name}, call {closedBefore} of the fold");
        }

        Assert.That(closedBefore, Is.GreaterThan(5), "the fold's calls were seen");
        TestContext.Out.WriteLine($"{what}: closed before each of {closedBefore - 1} calls");
    }

    private static async Task<string?> ReadAsync(ILattice tree, string key) =>
        await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : null;

    private static Task UntilIdleAsync(Func<Task> pass, Func<Task<bool>> isIdle) => TestPoll.UntilAsync(
        async () =>
        {
            if (await isIdle())
                return true;
            await pass();
            return false;
        },
        "the migration to end",
        timeout: TimeSpan.FromMinutes(2));

    /// <summary>Runs an action before the n-th call that the fold of a tree makes to its shards, their leaves or the registry.</summary>
    private sealed class FoldCalls : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static int _left;
        private static Func<Task>? _action;

        internal static bool Reached { get; private set; }

        internal static string? Name { get; private set; }

        internal static void Arm(string tree, int before, Func<Task> action) =>
            (_left, _action, Reached, Name, _tree) = (before, action, false, null, tree);

        internal static void Disarm() => _tree = null;

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_tree is { } tree
                && context.SourceContext is { GrainInstance: TreeShardConsolidationGrain } source
                && source.GrainId.Key.ToString()!.StartsWith(tree, StringComparison.Ordinal)
                && context.Grain is IShardRootGrain or IBPlusLeafGrain or ILatticeRegistry
                && Interlocked.Decrement(ref _left) == -1)
            {
                (Name, Reached) = (context.MethodName, true);
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(_action!);
                }

                await run;
            }

            await context.Invoke();
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<FoldCalls>();
        }
    }
}
