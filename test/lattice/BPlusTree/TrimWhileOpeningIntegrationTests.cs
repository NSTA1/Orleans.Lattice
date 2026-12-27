using System.Reflection;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Lattice.Tests.Wal;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7009 in a real cluster: the log is trimmed between two reads of one opening, past what the
/// leaf's snapshot holds. The leaf must refuse, must not keep trying by itself, and a projection
/// rebuild must open it with what is left.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class TrimWhileOpeningIntegrationTests
{
    private const string TreeId = "trim-while-opening";
    private const int Saved = 20;
    private const int Written = 60;
    private TestCluster _cluster = null!;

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

    [Test]
    public async Task Leaf_refuses_does_not_keep_trying_and_opens_after_a_rebuild()
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(TreeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 1024 });
        var tree = _cluster.Client.GetGrain<ILattice>(TreeId);
        await WriteAsync(tree, 0, Saved);
        var leafId = (await _cluster.Client.GetGrain<IShardRootGrain>($"{TreeId}/0").GetLeftmostLeafIdAsync())!.Value;
        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
        await leaf.SetCheckpointOffsetHintsAsync([Saved - 1]);
        await leaf.CaptureSnapshotAsync();
        Storage.RefuseSnapshots = true;
        await WriteAsync(tree, Saved, Written);

        // Every activation goes, the log's caches included. The rows from 20 on are in the log only.
        await _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        await Task.Delay(1000);
        // As the log's trimmer does before each trim.
        await _cluster.Client.GetGrain<IWalShardGrain>($"{TreeId}/0").NoteTrimPendingAsync(Written - 2, CancellationToken.None);
        TrimmingWal.TrimOnRead = 2;

        await Assert.ThatAsync(() => tree.GetAsync(Key(0)), Throws.InstanceOf<LeafProjectionStaleException>());
        Assert.That(TrimmingWal.TrimOnRead, Is.LessThanOrEqualTo(0), "precondition: the log was trimmed while the leaf was reading it");
        await Assert.ThatAsync(() => tree.GetAsync(Key(Written - 1)), Throws.InstanceOf<LeafProjectionStaleException>(), "it stays closed");

        var gc = SiloServiceProviderCaptureForWalTests.Captured!.GetRequiredService<ILatticeWalGc>();
        TrimmingWal.LogReads = 0;
        for (var pass = 0; pass < 5; pass++)
        {
            await gc.RunOnceAsync(TreeId);
            await Task.Delay(1000);
        }

        TestContext.Out.WriteLine($"COUNT log reads while nobody called the leaf: {TrimmingWal.LogReads}");
        Assert.That(TrimmingWal.LogReads, Is.LessThan(20), "nothing opens the leaf again and again");

        Storage.RefuseSnapshots = false;
        await tree.RebuildLeafProjectionAsync(0);
        await Task.Delay(500);
        for (var i = 0; i < Written; i++)
        {
            // The snapshot holds the first rows, and the log its last record.
            var expected = i < Saved || i == Written - 1 ? Key(i) : null;
            var value = await tree.GetAsync(Key(i));
            Assert.That(value is null ? null : Encoding.UTF8.GetString(value), Is.EqualTo(expected), Key(i));
        }
    }

    private static string Key(int i) => $"k-{i:D2}";

    private static async Task WriteAsync(ILattice tree, int from, int to)
    {
        for (var i = from; i < to; i++)
            await tree.SetAsync(Key(i), Encoding.UTF8.GetBytes(Key(i)));
    }

    /// <summary>A log that is trimmed up to its last record just before a chosen read of the tree.</summary>
    public class TrimmingWal : DispatchProxy
    {
        internal static readonly InMemoryWalStorageProvider Inner = new();
        internal static int TrimOnRead;
        internal static int LogReads;

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (method!.Name.StartsWith("Read", StringComparison.Ordinal) && args![0] is TreeId)
            {
                Interlocked.Increment(ref LogReads);
                if (TrimOnRead > 0 && Interlocked.Decrement(ref TrimOnRead) == 0)
                    Inner.TrimAsync(TreeId, 0, Written - 2, CancellationToken.None).GetAwaiter().GetResult();
            }

            return method.Invoke(Inner, args);
        }
    }

    private sealed class Storage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();

        internal static volatile bool RefuseSnapshots;

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            RefuseSnapshots && stateName == "leaf-snapshot"
                ? throw new InvalidOperationException("The row is too large.")
                : _inner.WriteStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new Storage()));
            siloBuilder.AddWalStorage(_ => DispatchProxy.Create<IWalStorageProvider, TrimmingWal>());
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(options =>
            {
                options.WalPartitions = 1;
                options.DigestCoalescingWindowMs = 0;
                options.WalReplaySliceBudget = 8;
                options.WalGcInterval = TimeSpan.Zero;
            });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<SiloServiceProviderCaptureForWalTests>();
            siloBuilder.Services.AddHostedService(sp => sp.GetRequiredService<SiloServiceProviderCaptureForWalTests>());
        }
    }
}
