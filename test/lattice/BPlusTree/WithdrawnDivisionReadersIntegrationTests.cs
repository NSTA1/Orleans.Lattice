using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Two silos read a leaf that divides, each through its own read cache. The division's first row write fails once, and the leaf takes the division back. Every key that was acknowledged stays readable
/// on both silos.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class WithdrawnDivisionReadersIntegrationTests
{
    private static readonly OneFailedDivision Fault = new();
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(2);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!_cluster.Silos.All(static silo => Services(silo).GetRequiredService<IWalAppendFenceGate>().IsPreArmOpen))
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), "the division is only taken back with this gate open");
            await Task.Delay(100);
        }
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test, CancelAfter(120_000)]
    public async Task Readers_on_both_silos_find_every_key_after_a_division_was_taken_back([Values] bool dividedBefore, CancellationToken cancelled)
    {
        var id = $"taken-back-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 8, ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var written = new List<string>();
        async Task WriteAsync(string key)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(key), cancelled);
            written.Add(key);
        }

        for (var i = 0; i < 8; i++)
            await WriteAsync($"k{i}");
        var leaf = (await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync())!.Value;
        if (dividedBefore)
        {
            await WriteAsync("k8");
            for (var i = 0; i < 4; i++)
                await WriteAsync($"k0-{i}");
        }

        var mine = written.Where(key => !dividedBefore || string.CompareOrdinal(key, "k4") < 0).ToList();
        Assert.That(mine, Has.Count.EqualTo(8), "precondition: the leaf is full");
        var caches = _cluster.Silos.Select(silo => Services(silo).GetRequiredService<IGrainFactory>().GetGrain<ILeafCacheGrain>(leaf.ToString())).ToArray();
        foreach (var cache in caches)
        {
            foreach (var key in mine)
                Assert.That(await cache.GetAsync(key), Is.EqualTo(Encoding.UTF8.GetBytes(key)), $"precondition: {key}");
        }

        var held = Fault.ArmFor(leaf);
        var write = tree.SetAsync("k1-last", Encoding.UTF8.GetBytes("k1-last"), cancelled);
        await UntilAsync("the division writes its row", () => held.IsCompleted, cancelled);

        // Readers go on through all of it: a key is never missing, neither while the leaf divides nor after.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancelled);
        var missed = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var refusals = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var rounds = new int[caches.Length];
        var readers = caches.Select((cache, silo) => Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                try
                {
                    foreach (var key in mine)
                    {
                        if (await cache.GetAsync(key) is null)
                            missed.Enqueue($"{key} on silo {silo}, round {rounds[silo]}");
                    }

                    var many = await cache.GetManyAsync([.. mine]);
                    foreach (var key in mine.Where(key => !many.ContainsKey(key)))
                        missed.Enqueue($"{key} among many on silo {silo}, round {rounds[silo]}");
                    Interlocked.Increment(ref rounds[silo]);
                }
                catch (Exception refused) when (!stop.IsCancellationRequested)
                {
                    // A refusal is an honest answer. The caller asks again.
                    refusals.Enqueue($"silo {silo}: {refused.GetType().Name} {refused.Message}");
                    await Task.Delay(20);
                }
            }
        }, CancellationToken.None)).ToArray();
        await UntilAsync("both silos read while the row write is held", () => rounds.All(static count => count >= 2), cancelled);
        Fault.FailNow();
        await write.ContinueWith(static _ => { }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
        var then = rounds.ToArray();
        await UntilAsync("both silos read on", () => rounds.Select((count, silo) => count >= then[silo] + 3).All(static enough => enough), cancelled, () => string.Join(" | ", refusals.Distinct().Take(4)));

        // Moves the leaf's revision and divides nothing, so that a cache beside it asks again too.
        await tree.DeleteAsync("k0", cancelled);
        mine = [.. mine.Where(static key => key != "k0")];
        then = rounds.ToArray();
        await UntilAsync("both silos read on", () => rounds.Select((count, silo) => count >= then[silo] + 3).All(static enough => enough), cancelled, () => string.Join(" | ", refusals.Distinct().Take(4)));
        await stop.CancelAsync();
        await Task.WhenAll(readers);

        Assert.That(Fault.Failed, Is.EqualTo(1), "precondition: one row write of a division failed");
        Assert.That(missed.Where(static miss => !miss.StartsWith("k0 ", StringComparison.Ordinal)).Distinct().Take(12), Is.Empty);
        foreach (var key in written.Where(static key => key != "k0"))
            Assert.That(await tree.GetAsync(key, cancelled), Is.EqualTo(Encoding.UTF8.GetBytes(key)), $"{key} through the tree");
    }

    private static async Task UntilAsync(string what, Func<bool> condition, CancellationToken cancelled, Func<string>? more = null)
    {
        for (var deadline = DateTime.UtcNow.AddSeconds(20); !condition(); await Task.Delay(10, cancelled))
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), "still waiting: " + what + " " + more?.Invoke());
    }

    private static IServiceProvider Services(SiloHandle silo) => ((InProcessSiloHandle)silo).SiloHost.Services;

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name)).UseInMemoryReminderService();
            siloBuilder.ConfigureLattice(static options => options.CacheTtl = TimeSpan.Zero);
            var services = siloBuilder.Services;
            var registered = services.Last(static d => d.IsKeyedService && d.ServiceType == typeof(IGrainStorage) && Equals(d.ServiceKey, LatticeOptions.StorageProviderName));
            services.Remove(registered);
            services.AddKeyedSingleton<IGrainStorage>(LatticeOptions.StorageProviderName, (provider, key) => new Storage((IGrainStorage)registered.KeyedImplementationFactory!(provider, key)));
        }
    }

    private sealed class OneFailedDivision
    {
        private GrainId _leaf;
        private TaskCompletionSource _held = new(), _fail = new();
        private int _armed;

        internal int Failed { get; private set; }

        internal Task ArmFor(GrainId leaf)
        {
            (_leaf, _held, _fail, Failed) = (leaf, new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously), 0);
            Volatile.Write(ref _armed, 1);
            return _held.Task;
        }

        internal void FailNow() => _fail.TrySetResult();

        internal async Task BeforeAsync(GrainId grain, object? row)
        {
            if (row is not LeafNodeState { SplitInFlight: true } || grain != _leaf || Interlocked.Exchange(ref _armed, 0) != 1)
                return;
            _held.TrySetResult();
            await _fail.Task;
            Failed++;
            throw new IOException("the row store is away for a moment");
        }
    }

    private sealed class Storage(IGrainStorage inner) : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>
    {
        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => inner.ReadStateAsync(stateName, grainId, grainState);

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            await Fault.BeforeAsync(grainId, grainState.State);
            await inner.WriteStateAsync(stateName, grainId, grainState);
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => inner.ClearStateAsync(stateName, grainId, grainState);

        public void Participate(ISiloLifecycle lifecycle) => (inner as ILifecycleParticipant<ISiloLifecycle>)?.Participate(lifecycle);
    }
}
