using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A copy of a tree is made while a batch's change of a counter is decided and has not reached its leaf yet. The leaf
/// shows the counter then as it was when the change was staged. What happened to it since has to be in the copy too.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class CopyBesideADecidedCounterChangeIntegrationTests
{
    private const string Key = "k-1";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static readonly ConcurrentDictionary<string, LatticeMergeMode> DeclaredTrees = new(StringComparer.Ordinal);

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
        Hold.ReleaseAll();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => Hold.ReleaseAll();

    /// <summary>
    /// Not here: an online copy of a counter that was deleted. It gets the batch's end as well, which brings the value
    /// along that the change was staged with, and the deleted amount with it. The end can do the same in the tree, if
    /// the leaf has read it in its log before it arrives.
    /// </summary>
    private static IEnumerable<object[]> Cases() =>
        from meanwhile in new[] { "nothing", "increased", "deleted", "deleted, increased" }
        from mode in Enum.GetValues<SnapshotMode>()
        from beside in new[] { "one batch", "two batches", "the leaf divides" }
        where mode == SnapshotMode.Offline || !meanwhile.StartsWith("deleted")
        select new object[] { meanwhile, mode, beside };

    [TestCaseSource(nameof(Cases))]
    public async Task The_copy_has_what_the_tree_has_once_the_batch_has_ended(string meanwhile, SnapshotMode mode, string beside)
    {
        var id = $"decided-{Guid.NewGuid():N}";
        (DeclaredTrees[id], DeclaredTrees[$"{id}-copy"]) = (LatticeMergeMode.GCounter, LatticeMergeMode.GCounter);
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        await tree.GCounter(Key).IncrementAsync("before", 8);
        var staged = await tree.GCounter(Key).StageIncrementAsync("batch", 2);

        var prepared = Hold.Arm(nameof(IAtomicWriteGrain.PrepareForCoordinatorAsync));
        var ended = Hold.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync));
        var batch = _cluster.GrainFactory.BeginAtomicWrite($"add-{id}").ForTree(id).Set(staged).CommitAsync();
        await (await Task.WhenAny(prepared.Task, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");
        var second = Task.CompletedTask;
        if (beside == "two batches")
        {
            var other = await tree.GCounter(Key).StageIncrementAsync("other", 16);
            second = _cluster.GrainFactory.BeginAtomicWrite($"second-{id}").ForTree(id).Set(other).CommitAsync();
            await TestPoll.UntilAsync(async () => await PreparesAsync(id) == 2, "both batches to have staged their changes", Limit);
        }

        if (meanwhile.StartsWith("deleted"))
        {
            await _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id)
                .ApplyDeleteAsync(Key, new() { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks }, "peer", sourceVectorClock: null);
        }

        if (meanwhile.EndsWith("increased"))
            await tree.GCounter(Key).IncrementAsync("after", 4);

        if (beside == "the leaf divides")
        {
            for (var i = 0; i < 9; i++)
                await tree.GCounter($"a-{i}").IncrementAsync("filler", 1);
            var first = Leaf((await FirstLeafAsync(id))!.Value);
            Assert.That((await first.GetPendingMutationsForSlotsAsync([0], 1)).Count, Is.EqualTo(1), "precondition: the prepare has stayed");
            Assert.That(string.CompareOrdinal((await first.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive, Key), Is.LessThanOrEqualTo(0), "precondition: the row has gone");
        }

        Hold.Release(nameof(IAtomicWriteGrain.PrepareForCoordinatorAsync));
        await (await Task.WhenAny(ended.Task, batch)).WaitAsync(Limit);
        if (beside == "two batches")
            await TestPoll.UntilAsync(() => Hold.WaitingFor(nameof(IShardRootGrain.AppendTxTerminalAsync)) == 2, "both batches to be decided", Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch's end has not arrived");
        var expected = (meanwhile.StartsWith("deleted") ? 0 : 8) + (meanwhile.EndsWith("increased") ? 4 : 0) + 2 + (beside == "two batches" ? 16 : 0);
        // On the new leaf a read waits for the batch's end.
        if (beside != "the leaf divides")
            Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected), "a read before the end arrives");

        await tree.SnapshotAsync($"{id}-copy", mode).WaitAsync(Limit);
        if (mode == SnapshotMode.Online)
        {
            // It only ends once the batch has.
            var copied = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}-copy/0");
            await TestPoll.UntilAsync(async () => await copied.GetRawEntryAsync(Key) is not null, "the copy to have the counter", Limit);
            Hold.ReleaseAll();
        }

        await TestPoll.UntilAsync(() => tree.IsSnapshotCompleteAsync(), "the copy to be done", Limit);
        Hold.ReleaseAll();
        await Task.WhenAll(batch, second).WaitAsync(Limit);

        if (!meanwhile.StartsWith("deleted"))
            Assert.That(await tree.GCounter(Key).ValueAsync(), Is.EqualTo(expected), "the tree");
        Assert.That(await _cluster.GrainFactory.GetGrain<ILattice>($"{id}-copy").GCounter(Key).ValueAsync(), Is.EqualTo(expected), "the copy");
    }

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private Task<GrainId?> FirstLeafAsync(string id) => _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync();

    private async Task<int> PreparesAsync(string id) => (await Leaf((await FirstLeafAsync(id))!.Value).GetPendingMutationsForSlotsAsync([0], 1)).Count;

    /// <summary>
    /// Holds a batch until it is released: at the call that brings its end to a shard, or once it has staged its changes.
    /// The second is held at the coordinator, which decides as soon as it hears of it. From then on a leaf can settle the
    /// batch by itself, whether or not the registry has been told.
    /// </summary>
    private sealed class Hold : IOutgoingGrainCallFilter
    {
        private static readonly ConcurrentDictionary<string, (TaskCompletionSource Reached, TaskCompletionSource Released)> Armed = new();
        private static readonly ConcurrentDictionary<string, int> Waiting = new();

        public static int WaitingFor(string method) => Waiting.GetValueOrDefault(method);

        public static TaskCompletionSource Arm(string method)
        {
            var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Waiting[method] = 0;
            Armed[method] = (reached, new(TaskCreationOptions.RunContinuationsAsynchronously));
            return reached;
        }

        public static void Release(string method)
        {
            if (Armed.TryRemove(method, out var hold))
                hold.Released.TrySetResult();
        }

        public static void ReleaseAll()
        {
            foreach (var method in Armed.Keys)
                Release(method);
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var holdsAnswer = context.MethodName == nameof(IAtomicWriteGrain.PrepareForCoordinatorAsync);
            if (holdsAnswer)
                await context.Invoke();

            if (Armed.TryGetValue(context.MethodName, out var hold)
                && (holdsAnswer || context.SourceId?.Type.ToString()?.Contains("atomicwrite", StringComparison.OrdinalIgnoreCase) == true))
            {
                Waiting.AddOrUpdate(context.MethodName, 1, static (_, n) => n + 1);
                hold.Reached.TrySetResult();
                await hold.Released.Task;
            }

            if (!holdsAnswer)
                await context.Invoke();
        }
    }

    private sealed class DeclaredModes : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => DeclaredTrees.TryGetValue(treeId, out var mode) ? mode : null;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, DeclaredModes>();
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<Hold>();
        }
    }
}
