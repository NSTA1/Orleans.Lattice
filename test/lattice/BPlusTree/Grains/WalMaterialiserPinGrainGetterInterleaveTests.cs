using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Concurrency;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The pin store's read getters answer while a seed's durable write is in flight.
/// <see cref="IWalMaterialiserPinGrain.SeedManyAsync"/> interleaves and awaits its
/// storage write outside any exclusive section, so a getter that was not
/// <see cref="AlwaysInterleaveAttribute"/> could not start until that write landed.
/// Under a burst of leaf births the WAL GC and the floor-holder probe behind the
/// Explorer's WAL retention page queued behind one storage round trip after another
/// and timed out. The getters copy state synchronously, so they are safe to
/// interleave.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class WalMaterialiserPinGrainGetterInterleaveTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        GatingPinStorage.Reset();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [Test]
    public void The_pin_store_getters_are_marked_AlwaysInterleave()
    {
        var getters = new[]
        {
            nameof(IWalMaterialiserPinGrain.GetPinsAsync),
            nameof(IWalMaterialiserPinGrain.GetPinOffsetsAsync),
            nameof(IWalMaterialiserPinGrain.GetOverrideHoldsAsync),
        };

        Assert.Multiple(() =>
        {
            foreach (var name in getters)
            {
                var method = typeof(IWalMaterialiserPinGrain).GetMethod(name);
                Assert.That(method, Is.Not.Null, $"{name} was renamed; update this guard test.");
                Assert.That(method!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                    $"{name} must not queue behind an interleaved seed's durable write.");
            }
        });
    }

    [Test]
    public async Task The_getters_answer_while_a_seed_write_is_parked_in_storage()
    {
        const string tree = "pin-getter-interleave-tree";
        var grain = _cluster.Client.GetGrain<IWalMaterialiserPinGrain>(tree);
        await grain.SeedManyAsync(new[] { new MaterialiserPinReport("leaf-0", HybridLogicalClock.Tick(HybridLogicalClock.Zero), -1) });

        GatingPinStorage.Arm(tree);
        Task seed = Task.CompletedTask;
        try
        {
            seed = grain.SeedManyAsync(new[] { new MaterialiserPinReport("leaf-1", HybridLogicalClock.Tick(HybridLogicalClock.Zero), -1) });
            await GatingPinStorage.WriteEntered!.Task.WaitAsync(TimeSpan.FromSeconds(30));
            var held = GatingPinStorage.WriteGate!.Task;

            var pins = await InterleaveProbe.AnswersWhileHeldAsync(
                grain.GetPinsAsync(), held, "GetPinsAsync issued while a seed write is parked in storage");
            await InterleaveProbe.AnswersWhileHeldAsync(
                grain.GetPinOffsetsAsync(), held, "GetPinOffsetsAsync issued while a seed write is parked in storage");
            await InterleaveProbe.AnswersWhileHeldAsync(
                grain.GetOverrideHoldsAsync(), held, "GetOverrideHoldsAsync issued while a seed write is parked in storage");

            Assert.That(pins.ContainsKey("leaf-0"), Is.True, "the durable pin from the first seed is visible");
        }
        finally
        {
            GatingPinStorage.Release();
        }

        await seed.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That((await grain.GetPinsAsync()).ContainsKey("leaf-1"), Is.True);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new GatingPinStorage()));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.ConfigureLattice(o => o.WalPartitions = 1);
        }
    }

    /// <summary>
    /// ETag-enforcing in-memory storage that, when armed for a tree, parks every write of
    /// that tree's pin state on a gate. Static control state is safe because the
    /// TestingHost silo is in-process and the gate is scoped to a unique tree id.
    /// </summary>
    private sealed class GatingPinStorage : IGrainStorage
    {
        private readonly ConcurrentDictionary<string, (string ETag, object State)> _store = new();

        internal static volatile TaskCompletionSource? WriteGate;
        internal static volatile TaskCompletionSource? WriteEntered;
        private static volatile string? _gatedTree;

        internal static void Arm(string tree)
        {
            WriteEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            WriteGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _gatedTree = tree;
        }

        internal static void Release() => WriteGate?.TrySetResult();

        internal static void Reset()
        {
            _gatedTree = null;
            WriteGate = null;
            WriteEntered = null;
        }

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            if (_store.TryGetValue(MakeKey(stateName, grainId), out var entry))
            {
                grainState.State = (T)entry.State;
                grainState.ETag = entry.ETag;
                grainState.RecordExists = true;
            }
            else
            {
                grainState.RecordExists = false;
            }

            return Task.CompletedTask;
        }

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            var gate = WriteGate;
            if (gate is not null
                && string.Equals(grainId.Key.ToString(), _gatedTree, StringComparison.Ordinal))
            {
                WriteEntered?.TrySetResult();
                await gate.Task.ConfigureAwait(false);
            }

            var key = MakeKey(stateName, grainId);
            var current = _store.TryGetValue(key, out var existing) ? existing.ETag : null;
            if (!string.Equals(current, grainState.ETag, StringComparison.Ordinal))
            {
                throw new InconsistentStateException("ETag mismatch.", current ?? "<none>", grainState.ETag ?? "<none>");
            }

            var newEtag = Guid.NewGuid().ToString("N");
            _store[key] = (newEtag, grainState.State!);
            grainState.ETag = newEtag;
            grainState.RecordExists = true;
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            _store.TryRemove(MakeKey(stateName, grainId), out _);
            grainState.ETag = null!;
            grainState.RecordExists = false;
            return Task.CompletedTask;
        }

        private static string MakeKey(string stateName, GrainId grainId) => $"{stateName}/{grainId}";
    }
}
