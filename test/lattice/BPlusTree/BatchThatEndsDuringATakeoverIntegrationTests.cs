using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Core.Internal;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.Lattice.Testing;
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
            await grains.CloseLeavesAsync([leaf.GetGrainId()]);
            Assert.That(await target.GetAsync("k"), Is.EqualTo(expected), "the leaf after it has opened again");

            // Everything from before the new leaf's birth goes, the old shard's commit with it if it is there.
            for (var p = 0; p < endsAtBirth.Length; p++)
                await TrimAsync(tree, p, endsAtBirth[p]);
            await grains.CloseLeavesAsync([leaf.GetGrainId()]);
            Assert.That(await grains.GetGrain<ILeafSnapshotStorageGrain>(leaf.GetPrimaryKey()).LoadAsync(CancellationToken.None), Is.Null,
                "precondition: the leaf has only the log");
            Assert.That(await target.GetAsync("k"), Is.EqualTo(expected), "the leaf after the log was trimmed up to its birth");
            Assert.That(await leaf.GetPendingKeysViaCacheRefreshAsync(), Is.Empty, "no prepare stays behind");
            Assert.That(await leaf.ExistsAsync("k"), Is.EqualTo(!deletes));
        }
    }

    /// <summary>
    /// Issue #7091: a leaf divides while a batch on a counter that moves is undecided. The new leaf opens, finds the batch's
    /// prepare and commit in the log, and stops before the batch's end has come. No pin of it keeps the prepare. Once that is
    /// trimmed, the leaf must say that the change is missing, and take it when the end is sent again.
    /// </summary>
    [Test]
    public async Task Change_of_a_batch_that_was_open_at_a_division_is_counted_once_when_its_end_comes_after_two_restarts_and_a_trim()
    {
        var grains = (IGrainFactory)_cluster.Client;
        var tree = $"divided-{Guid.NewGuid():N}";
        var shard = grains.GetGrain<IShardRootGrain>($"{tree}/0");
        var batch = Guid.NewGuid();
        var registry = TxRegistryRouting.GetRegistry(grains, tree, batch);
        const string counter = "k";
        var shape = CrdtShape.ForGCounter();
        static byte[] Change(string replica, int amount) => JsonLatticeSerializer<GCounterDelta>.Default.Serialize(
            new() { Increments = new Dictionary<string, long>(StringComparer.Ordinal) { [replica] = amount } });

        byte[] Joined(params byte[][] changes)
        {
            var state = shape.CreateEmpty();
            foreach (var change in changes)
                shape.MergeDelta(state, shape.DeserializeDelta(change));
            return shape.SerializeState(state);
        }

        var (before, staged) = (Change("before", 8), Change("staged", 2));
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
                .RegisterAsync(tree, new TreeRegistryEntry { ShardCount = 1, WalPartitions = Partitions, MaxLeafKeys = 8 });
            await shard.ApplyCrdtDeltaAsync(counter, LatticeMergeMode.GCounter, before);
            await registry.RegisterParticipantsAsync(batch, [0]);
            LatticeTransactionContext.Set(batch);
            using (LatticePreparedContext.BeginScope())
            using (LatticeDeltaContext.With(staged))
            using (LatticeStagedKindContext.With(counter, LatticeMergeMode.GCounter))
                await shard.SetAsync(counter, Joined(before, staged));
            LatticeTransactionContext.Set(Guid.Empty);
            var partition = WalPartitionHash.Compute(counter, Partitions);
            var prepare = await Log.GetHighestOffsetAsync(tree, partition, CancellationToken.None);

            var old = grains.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
            var written = 0;
            await TestPoll.UntilAsync(
                async () =>
                {
                    if (await old.GetNextSiblingAsync() is not null)
                        return true;
                    await shard.SetAsync($"a{written++:D3}", [0]);
                    return false;
                },
                "the leaf to divide", TimeSpan.FromSeconds(60), TimeSpan.FromMilliseconds(5));
            var born = grains.GetGrain<IBPlusLeafGrain>((await old.GetNextSiblingAsync())!.Value);
            Assert.That(await born.ExistsAsync(counter), Is.True, "precondition: the counter moved");

            await registry.MarkCommittedAsync(batch);
            EndsAreRefused = true;
            try
            {
                await Assert.ThatAsync(EndAsync, Throws.Exception, "precondition: the end reaches no leaf");
                await grains.CloseLeavesAsync([born.GetGrainId()]);
                Assert.That(await ReadAsync(), Is.EqualTo(10), "precondition: the leaf has read prepare and commit");

                // In this order: another call may open the leaf as soon as it is closed.
                await TrimAsync(tree, partition, prepare);
                await grains.CloseLeavesAsync([born.GetGrainId()]);
                await Assert.ThatAsync(ReadAsync, Throws.InstanceOf<StaleShardRoutingException>(), "the change is missing");
            }
            finally
            {
                EndsAreRefused = false;
            }

            for (var sent = 0; sent < 2; sent++)
            {
                await EndAsync();
                Assert.That(await ReadAsync(), Is.EqualTo(10), $"the end, {sent}");
            }

            await grains.CloseLeavesAsync([born.GetGrainId()]);
            Assert.That(await ReadAsync(), Is.EqualTo(10), "after another restart");

            async Task<long> ReadAsync() =>
                (long)((GCounter)shape.DeserializeState((await born.GetAsync(counter))!)).Value;

            async Task EndAsync()
            {
                using var changes = LatticeTerminalChangeContext.With(new() { [counter] = (staged, LatticeMergeMode.GCounter) });
                await shard.AppendTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [counter] = Joined(before, staged) });
            }
        }
    }

    /// <summary>While set, no leaf takes the end of a batch.</summary>
    private static volatile bool EndsAreRefused;

    private sealed class RefusesEnds : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context) =>
            EndsAreRefused && context.InterfaceMethod?.Name == nameof(IBPlusLeafGrain.ApplyTxTerminalAsync)
                ? throw new InvalidOperationException("the end does not arrive")
                : context.Invoke();
    }

    private static readonly InMemoryWalStorageProvider Log = new();

    /// <summary>
    /// As the log's clean-up does it: the partition hears of it first, and forgets the records it has read before. The grain that
    /// leaves read through would still have them for a while. It is closed, as it would be after a time without readers.
    /// </summary>
    private async Task TrimAsync(string tree, int partition, long through)
    {
        await _cluster.Client.GetGrain<IWalShardGrain>($"{tree}/{partition}").NoteTrimPendingAsync(through, CancellationToken.None);
        await Log.TrimAsync(tree, partition, through, CancellationToken.None);

        var reader = _cluster.Client.GetGrain<ILeafReplayCoordinatorGrain>($"{tree}/{partition}");
        await reader.AsReference<IGrainManagementExtension>().DeactivateOnIdle();
        await TestPoll.UntilAsync(
            async () => await _cluster.Client.GetGrain<IManagementGrain>(0).GetActivationAddress(reader) is null,
            "the partition's reader to close (precondition)", TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(20));
    }

    private static Task<long[]> LogEndsAsync(string tree) => Task.WhenAll(Enumerable.Range(0, Partitions)
        .Select(p => Log.GetHighestOffsetAsync(tree, p, CancellationToken.None)));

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
            siloBuilder.AddIncomingGrainCallFilter<RefusesEnds>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
