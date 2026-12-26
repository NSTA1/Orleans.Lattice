using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7035: a new shard takes over the prepare of a batch that ends while it does so. The batch's commit is
/// in the log of the old shard only, and the batch's record is removed at once, so nothing tells the new
/// shard's leaf how the batch ended. The batch's value must come with the row.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchThatEndsDuringATakeoverIntegrationTests
{
    private const int Partitions = 2;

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
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void ClearAmbientContext() => LatticeTransactionContext.Set(Guid.Empty);

    [Test]
    public async Task Value_of_a_batch_that_ends_while_its_prepare_is_taken_over_is_read_on_the_new_shard(
        [Values] bool endsBeforeThePrepareArrives, [Values] bool deletes, [Values] bool hadValue)
    {
        var grains = (IGrainFactory)_cluster.Client;
        var tree = $"takeover-{Guid.NewGuid():N}";
        var source = grains.GetGrain<IShardRootGrain>($"{tree}/0");
        var target = grains.GetGrain<IShardRootGrain>($"{tree}/1");
        var batch = Guid.NewGuid();
        var registry = TxRegistryRouting.GetRegistry(grains, tree, batch);
        byte[]? expected = deletes ? null : [2];
        long[] endsAtBirth = [];

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await source.SetAsync("seed", [0]);
            if (hadValue)
                await source.SetAsync("k", [1]);
            await registry.RegisterParticipantsAsync(batch, [0]);
            LatticeTransactionContext.Set(batch);
            using (LatticePreparedContext.BeginScope())
                await (deletes ? source.DeleteAsync("k") : source.SetAsync("k", [2]));
            LatticeTransactionContext.Set(Guid.Empty);

            // The batch ends on its own path: it has asked who takes part before the new shard is one of them.
            var (takingOver, ended) = (new TaskCompletionSource(), new TaskCompletionSource());
            var ending = Task.Run(async () =>
            {
                await takingOver.Task;
                await registry.MarkCommittedAsync(batch);
                await source.AppendTxTerminalAsync(batch, committed: true);
                await registry.ForgetAsync(batch);
                Assert.That(await registry.GetStatusAsync(batch), Is.EqualTo(TxStatus.InFlight), "precondition: the batch's record is gone");
                ended.SetResult();
            });

            async Task EndBatchAsync()
            {
                takingOver.SetResult();
                await Task.WhenAny(ended.Task, ending);
                await ending;
            }

            async Task TakeOverAsync(Func<Task> prepare)
            {
                if (endsBeforeThePrepareArrives)
                {
                    var before = await LogEndsAsync(tree);
                    await EndBatchAsync();
                    Assert.That((await LogEndsAsync(tree)).Sum(), Is.GreaterThan(before.Sum()), "precondition: the batch's commit is in the log before the new leaf is born");
                }

                Assert.That(await target.GetLeftmostLeafIdAsync(), Is.Null, "precondition: the new shard has no leaf yet");
                endsAtBirth = await LogEndsAsync(tree);
                await prepare();
                if (endsBeforeThePrepareArrives)
                    return;
                var first = grains.GetGrain<IBPlusLeafGrain>((await target.GetLeftmostLeafIdAsync())!.Value);
                Assert.That(await first.GetPendingKeysViaCacheRefreshAsync(), Is.EqualTo(new[] { "k" }), "precondition: the new shard holds the prepare");
                await EndBatchAsync();
            }

            var hooked = Substitute.For<IShardRootGrain>();
            hooked.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>())
                .Returns(call => TakeOverAsync(() => target.SetAsync(call.ArgAt<string>(0), call.ArgAt<byte[]>(1))));
            hooked.DeleteAsync(Arg.Any<string>()).Returns(async call =>
            {
                await TakeOverAsync(() => target.DeleteAsync(call.ArgAt<string>(0)));
                return true;
            });
            hooked.MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>())
                .Returns(call => target.MarkSagaShadowAsync(call.ArgAt<Guid>(0), call.ArgAt<IReadOnlyList<string>>(1)));
            var progress = new PreparedBucketSweepProgress();
            int[] slots = [.. Enumerable.Range(0, LatticeConstants.DefaultVirtualShardCount)];

            await PreparedBucketSweep.RunAsync(grains, tree, (await source.GetLeftmostLeafIdAsync())!.Value, hooked, slots,
                LatticeConstants.DefaultVirtualShardCount, progress, carryOriginalStamps: true);

            Assert.That(progress.Replayed, Is.EqualTo(1), "precondition: the batch was undecided when the sweep asked");
            await hooked.DidNotReceiveWithAnyArgs().AppendTxTerminalAsync(default, default, default, default, default);

            // The drain that follows every sweep.
            var sourceLeaf = grains.GetGrain<IBPlusLeafGrain>((await source.GetLeftmostLeafIdAsync())!.Value);
            var rows = await sourceLeaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new(), slots, LatticeConstants.DefaultVirtualShardCount);
            await target.MergeManyAsync(new(rows.Delta.Entries), isCrossShardMigration: true);

            Assert.That(await target.GetAsync("k"), Is.EqualTo(expected), "the open leaf");
            var leaf = grains.GetGrain<IBPlusLeafGrain>((await target.GetLeftmostLeafIdAsync())!.Value);
            await CloseAsync(leaf);
            Assert.That(await target.GetAsync("k"), Is.EqualTo(expected), "the leaf after it has opened again");

            // Everything from before the new leaf's birth goes, the old shard's commit with it if it is there.
            for (var p = 0; p < endsAtBirth.Length; p++)
                await Log.TrimAsync(tree, p, endsAtBirth[p], CancellationToken.None);
            await CloseAsync(leaf);
            Assert.That(await grains.GetGrain<ILeafSnapshotStorageGrain>(leaf.GetPrimaryKey()).LoadAsync(CancellationToken.None), Is.Null,
                "precondition: the leaf has only the log");
            Assert.That(await target.GetAsync("k"), Is.EqualTo(expected), "the leaf after the log was trimmed up to its birth");
            Assert.That(await leaf.GetPendingKeysViaCacheRefreshAsync(), Is.Empty, "no prepare stays behind");
            Assert.That(await leaf.ExistsAsync("k"), Is.EqualTo(!deletes));
        }
    }

    private static readonly InMemoryWalStorageProvider Log = new();

    private static Task<long[]> LogEndsAsync(string tree) => Task.WhenAll(Enumerable.Range(0, Partitions)
        .Select(p => Log.GetHighestOffsetAsync(tree, p, CancellationToken.None)));

    private async Task CloseAsync(IBPlusLeafGrain leaf)
    {
        var management = _cluster.Client.GetGrain<IManagementGrain>(0);
        for (var attempt = 0; attempt < 100 && await management.GetActivationAddress(leaf) is not null; attempt++)
        {
            await management.ForceActivationCollection(TimeSpan.Zero);
            await Task.Delay(50);
        }

        Assert.That(await management.GetActivationAddress(leaf), Is.Null, "precondition: the leaf is closed");
    }

    /// <summary>Keeps no leaf's snapshot, so that every opening has only the log.</summary>
    private sealed class StorageWithoutSnapshots : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            stateName.StartsWith("leaf-snapshot", StringComparison.Ordinal)
                ? throw new InvalidOperationException("no snapshots here")
                : _inner.WriteStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.Services.AddSingleton<IWalStorageProvider>(Log);
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new StorageWithoutSnapshots()));
            siloBuilder.ConfigureLattice(o =>
            {
                o.WalPartitions = Partitions;
                o.TxDecisionRetention = TimeSpan.Zero;
                o.LeafSnapshotMaxCoverageLagSeconds = 0;
            });
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
