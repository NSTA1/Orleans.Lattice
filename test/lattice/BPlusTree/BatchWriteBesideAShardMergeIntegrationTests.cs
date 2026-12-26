using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard is merged into another while a batch write that it has let in still passes its rows on. The write
/// reads them back from the old shard's leaves, so these must not be cleared before it has ended.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchWriteBesideAShardMergeIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private TestCluster _cluster = null!;

    /// <summary>The calls that write a batch and do not wait for one another.</summary>
    public enum Batch
    {
        /// <summary>A plain batch write.</summary>
        SetMany,

        /// <summary>A batch write with a condition.</summary>
        SetManyWhere,
    }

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
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown()
    {
        _readBack?.LetGo();
        _readBack = null;
        _clear = null;
    }

    [Test]
    public async Task Batch_write_that_the_old_shard_has_let_in_succeeds_when_the_merge_ends_first([Values] Batch kind)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, keys, batch) = await MergeBesideABatchAsync(kind);

        await Task.WhenAny(_clear!.Reached, Task.Delay(TimeSpan.FromSeconds(2)));
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        _readBack!.LetGo();
        await batch.WaitAsync(Limit);

        var values = await tree.GetManyAsync(keys);
        Assert.That(keys.Select(key => Encoding.UTF8.GetString(values.GetValueOrDefault(key) ?? [])), Is.All.EqualTo(New));
        await _clear.Reached.WaitAsync(Limit);
    }

    /// <summary>The old shard waits for the write to end, however it ends.</summary>
    [Test]
    public async Task Old_shard_is_cleared_after_a_batch_write_that_it_has_let_in_fails([Values] Batch kind)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (_, _, batch) = await MergeBesideABatchAsync(kind);

        _readBack!.Fail(new TimeoutException("The read is lost."));

        Assert.That(async () => await batch.WaitAsync(Limit), Throws.TypeOf<TimeoutException>());
        await _clear!.Reached.WaitAsync(Limit);
    }

    /// <summary>Runs a merge to its end while a batch write waits for the first row it reads back.</summary>
    private async Task<(ILattice Tree, List<string> Keys, Task Batch)> MergeBesideABatchAsync(Batch kind)
    {
        var treeId = $"batch-merge-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 64 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var map = (await tree.GetRoutingAsync()).Map;
        var keys = Enumerable.Range(0, 100).Select(i => $"k{i:D3}").Where(key => map.Resolve(key) == 1).Take(5).ToList();
        await tree.SetManyAsync(Rows(keys, Old));

        var oldShard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/1").GetGrainId();
        var merge = _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/1");
        _clear = new WatchedCall(oldShard, nameof(IBPlusLeafGrain.ClearGrainStateAndGetNextSiblingAsync));
        _clear.LetGo();
        _readBack = new WatchedCall(oldShard, nameof(IBPlusLeafGrain.GetRawEntryAsync));

        await merge.StartAsync(0);
        Task batch = kind == Batch.SetMany
            ? tree.SetManyAsync(Rows(keys, New))
            : tree.SetManyWherePredicateAsync(Rows(keys, New), AnyScore);
        await _readBack.Reached.WaitAsync(Limit);

        var deadline = DateTime.UtcNow + Limit;
        while (!await merge.IsIdleAsync() && DateTime.UtcNow < deadline)
            await merge.RunConsolidationPassAsync();
        Assert.That(await merge.IsIdleAsync(), Is.True, "precondition: the merge has ended");
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch write has not");
        return (tree, keys, batch);
    }

    private const string Old = "{\"Score\":1}";

    private const string New = "{\"Score\":2}";

    private sealed record Scored(int Score);

    private static LatticePredicateNode AnyScore =>
        LatticePredicatePushdown.Compile<Scored>(s => s.Score >= 0, JsonLatticeSerializer<Scored>.Default);

    private static List<KeyValuePair<string, byte[]>> Rows(List<string> keys, string value) =>
        [.. keys.Select(key => new KeyValuePair<string, byte[]>(key, Encoding.UTF8.GetBytes(value)))];

    private static WatchedCall? _readBack;

    private static WatchedCall? _clear;

    /// <summary>The first call of one method that a grain makes to a leaf. It waits until it is let go.</summary>
    private sealed class WatchedCall(GrainId caller, string method)
    {
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _letGo = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _seen;

        internal Task Reached => _reached.Task;

        internal void LetGo() => _letGo.TrySetResult();

        internal void Fail(Exception fault) => _letGo.TrySetException(fault);

        internal Task MeetAsync(IOutgoingGrainCallContext call)
        {
            if (call.SourceId != caller || call.InterfaceMethod?.DeclaringType != typeof(IBPlusLeafGrain)
                || call.InterfaceMethod.Name != method || Interlocked.Exchange(ref _seen, 1) != 0)
            {
                return Task.CompletedTask;
            }

            _reached.TrySetResult();
            return _letGo.Task;
        }
    }

    private sealed class WatchedCallFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_clear is { } clear)
                await clear.MeetAsync(context);
            if (_readBack is { } readBack)
                await readBack.MeetAsync(context);
            await context.Invoke();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<WatchedCallFilter>();
        }
    }
}
