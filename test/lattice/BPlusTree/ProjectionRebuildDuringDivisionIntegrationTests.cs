using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6994. A division reads the rows it moves only after several calls to other grains. A projection
/// rebuild empties the leaf's cache, and may be asked for during any of those calls.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class ProjectionRebuildDuringDivisionIntegrationTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(20);
    private TestCluster _cluster = null!;

    /// <summary>Where the division stands when the rebuild is asked for.</summary>
    public enum At
    {
        SiblingSetUp,
        Transfer,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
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
    public void TearDown() => HoldSibling.Release();

    [Test]
    public async Task Rebuild_during_a_division_loses_no_row([Values] At at, [Values] bool shardRootDrivesTheDivision)
    {
        var id = TreeId(at, shardRootDrivesTheDivision);
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 10).Select(i => $"k-{i:D2}").ToArray();
        foreach (var key in keys[..8])
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(key));

        var held = HoldSibling.Hold(at == At.SiblingSetUp
            ? nameof(IBPlusLeafGrain.InitializeSiblingAsync)
            : nameof(IBPlusLeafGrain.MergeEntriesAsync));
        var write = tree.SetManyAsync([.. keys[8..].Select(key => KeyValuePair.Create(key, Encoding.UTF8.GetBytes(key)))]);
        await held.WaitAsync(Patience);
        if (shardRootDrivesTheDivision)
            await write.WaitAsync(Patience);
        else
            Assert.That(write.IsCompleted, Is.False, "precondition: the write divides the leaf itself");
        var rebuild = tree.RebuildLeafProjectionAsync(0);
        await Task.WhenAny(rebuild, Task.Delay(1000));
        HoldSibling.Release();
        await write.WaitAsync(Patience);
        await rebuild.WaitAsync(Patience);
        await Task.Delay(1000);

        var missing = new List<string>();
        foreach (var key in keys)
        {
            if (await tree.GetAsync(key).WaitAsync(Patience) is null)
                missing.Add(key);
        }

        Assert.That(missing, Is.Empty);
        var first = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync();
        Assert.That(await _cluster.Client.GetGrain<IBPlusLeafGrain>(first!.Value).GetNextSiblingAsync(), Is.Not.Null, "the leaf divided");
    }

    private static string TreeId(At at, bool shardRootDrivesTheDivision) => $"rebuild-division-{at}-{shardRootDrivesTheDivision}";

    private sealed class HoldSibling : IIncomingGrainCallFilter
    {
        private static string? _method;
        private static TaskCompletionSource _reached = new();
        private static TaskCompletionSource _gate = new();

        public static Task Hold(string method)
        {
            _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _method = method;
            return _reached.Task;
        }

        public static void Release()
        {
            _method = null;
            _gate.TrySetResult();
        }

        public async Task Invoke(IIncomingGrainCallContext context)
        {
            if (_method is { } method && context.InterfaceMethod?.Name == method)
            {
                _method = null;
                _reached.TrySetResult();
                await _gate.Task;
            }

            await context.Invoke();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options =>
            {
                options.WalPartitions = 1;
                options.WalGcInterval = TimeSpan.Zero;
                options.LeafSnapshotMaxCoverageLagSeconds = 0;
            });
            foreach (var at in Enum.GetValues<At>())
            {
                siloBuilder.ConfigureLattice(TreeId(at, true), options =>
                {
                    options.WalPartitions = 1;
                    options.AsyncLeafSplitCompletion = options.AsyncBatchLeafSplitCompletion = true;
                });
            }

            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddIncomingGrainCallFilter<HoldSibling>();
        }
    }
}
