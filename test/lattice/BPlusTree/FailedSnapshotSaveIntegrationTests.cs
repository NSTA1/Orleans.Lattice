using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Lattice.Tests.Wal;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6999. A leaf's snapshot save fails and the leaf opens again while its snapshot store is still active.
/// The log may be trimmed only as far as a stored snapshot reaches: once the store is gone too, the
/// rows written after the last good save are nowhere else.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class FailedSnapshotSaveIntegrationTests
{
    private TestCluster _cluster = null!;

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
    public void TearDown() => RefusingStorage.RefuseSnapshots = false;

    [Test]
    public async Task Rows_written_after_the_last_good_save_survive_a_failed_one([Values] bool aLaterSaveSucceeds)
    {
        var treeId = $"failed-save-{aLaterSaveSucceeds}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 1024 });
        var tree = _cluster.Client.GetGrain<ILattice>(treeId);
        await WriteAsync(tree, 0, 20);
        var leafId = await _cluster.Client.GetGrain<IShardRootGrain>($"{treeId}/0").GetLeftmostLeafIdAsync();
        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value);
        await CaptureThroughTheHeadAsync(leaf, treeId);

        await WriteAsync(tree, 20, 40);
        RefusingStorage.RefuseSnapshots = true;
        Assert.That(async () => await CaptureThroughTheHeadAsync(leaf, treeId), Throws.Exception, "precondition: the save fails");
        await leaf.CloseAsync(leaf.ForceDeactivateAsync, "the leaf to close", TimeSpan.FromSeconds(60));
        Assert.That(await tree.GetAsync(Key(0)), Is.Not.Null, "the leaf opens again");
        if (aLaterSaveSucceeds)
        {
            RefusingStorage.RefuseSnapshots = false;
            await CaptureThroughTheHeadAsync(leaf, treeId);
        }

        // The next write publishes the leaf's pin, in its own time, and the pass trims as far as it allows.
        await WriteAsync(tree, 40, 41);
        var trimmer = SiloServiceProviderCaptureForWalTests.Captured!.GetRequiredService<ILatticeWalGc>();
        await TestPoll.UntilAsync(
            async () => (await trimmer.RunOnceAsync(treeId)).EntriesTrimmed > 0,
            "the log to be trimmed, which the first snapshot alone allows",
            timeout: TimeSpan.FromSeconds(60),
            cadence: TimeSpan.FromMilliseconds(100));

        // Every activation goes, the snapshot store's included, as when the silos restart.
        await _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        await Task.Delay(1000);

        // Every write above took one offset, so a row is in the log while the log still reads that far back.
        var log = _cluster.Client.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/0");
        Assert.That(await log.GetHeadOffsetAsync(CancellationToken.None), Is.EqualTo(41), "precondition");
        var tail = await log.GetTailOffsetAsync(CancellationToken.None);
        var stored = await _cluster.Client.GetGrain<ILeafSnapshotStorageGrain>(leafId.Value.GetGuidKey()).LoadAsync(CancellationToken.None);
        LeafSnapshotRow[] rows = [.. stored!.EnumerateRows()];
        var lost = Enumerable.Range(0, 41).Where(i => i < tail && rows.All(row => row.Key != Key(i))).Select(Key).ToArray();

        var missing = new List<string>();
        Exception? refusal = null;
        try
        {
            for (var i = 0; i < 41; i++)
            {
                if (await tree.GetAsync(Key(i)) is not { } value || Encoding.UTF8.GetString(value) != Key(i))
                    missing.Add(Key(i));
            }
        }
        catch (Exception ex)
        {
            refusal = ex;
        }

        Assert.Multiple(() =>
        {
            Assert.That(lost, Is.Empty, "neither the stored snapshot nor the log holds these rows");
            Assert.That(refusal?.GetType().Name, Is.Null, "the leaf answers");
            Assert.That(missing, Is.Empty);
        });
    }

    private static string Key(int i) => $"k-{i:D2}";

    private static async Task WriteAsync(ILattice tree, int from, int to)
    {
        for (var i = from; i < to; i++)
            await tree.SetAsync(Key(i), Encoding.UTF8.GetBytes(Key(i)));
    }

    /// <summary>Moves the leaf's read position to the log's head, as its materialiser would, and captures.</summary>
    private async Task CaptureThroughTheHeadAsync(IBPlusLeafGrain leaf, string treeId)
    {
        var head = await _cluster.Client.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/0").GetHeadOffsetAsync(CancellationToken.None);
        await leaf.SetCheckpointOffsetHintsAsync([head - 1]);
        await leaf.CaptureSnapshotAsync();
    }

    /// <summary>Refuses snapshot rows on demand, as a provider does whose row limit they exceed.</summary>
    private sealed class RefusingStorage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();

        public static volatile bool RefuseSnapshots;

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
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new RefusingStorage()));
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(options =>
            {
                options.WalPartitions = 1;
                options.DigestCoalescingWindowMs = 0;
                options.MaterialiserCheckpointInterval = TimeSpan.Zero;
                options.WalGcInterval = TimeSpan.Zero;
            });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<SiloServiceProviderCaptureForWalTests>();
            siloBuilder.Services.AddHostedService(sp => sp.GetRequiredService<SiloServiceProviderCaptureForWalTests>());
        }
    }
}
