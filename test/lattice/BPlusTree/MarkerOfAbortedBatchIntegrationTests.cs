using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7114, on a real cluster. A key moves to another shard or leaf while an atomic batch that has
/// prepared it is undecided, so the key gets a marker where it goes. The batch then aborts, and no abort
/// removes the marker. Once the registry no longer reports the decision, the key must still be readable.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class MarkerOfAbortedBatchIntegrationTests
{
    private const string Refused = "refused";

    private static readonly TimeSpan Retention = TimeSpan.FromSeconds(1);

    private TestCluster _cluster = null!;

    /// <summary>The calls that look at a marker.</summary>
    public enum ReadOf
    {
        /// <summary>One key.</summary>
        OneKey,

        /// <summary>Several keys.</summary>
        ManyKeys,

        /// <summary>Rows with their stamps.</summary>
        Rows,

        /// <summary>A write that asks for the key to be absent, and returns the value otherwise.</summary>
        GetOrSet,

        /// <summary>A write that asks for the key to have no version.</summary>
        SetIfAbsent,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        ShardCalls.LetGo();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    /// <summary>
    /// The split reads the batch as undecided and passes its prepare on. The abort reaches the new shard
    /// before the split sets the marker, and the abort that the split sends afterwards is a repeat.
    /// </summary>
    [Test]
    public async Task Key_stays_readable_when_its_batch_aborts_while_a_split_passes_its_prepares_on()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (treeId, key) = await CreateTreeAsync();
        var (batch, decisions) = await BeginBatchAsync(treeId);
        await PrepareAsync(Shard(treeId, 0), batch, key);

        ShardCalls.HoldPrepareFrom("treeshardsplit");
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        var start = split.SplitAsync(sourceShardIndex: 0);
        var target = await AbortBeforeTheMarkerAsync(treeId, batch, decisions);
        await start;
        await Shard(treeId, 0).AppendTxTerminalAsync(batch, committed: false);
        await FinishAsync(split);

        Assert.That(await ReadAsync(target, key, ReadOf.OneKey), Is.EqualTo("old"), "while the abort is reported");
        await EndRetentionAsync(batch, decisions);

        Assert.That(await ReadAsync(target, key, ReadOf.OneKey), Is.EqualTo("old"));
    }

    /// <summary>
    /// The prepare comes while the split is under way, so the old shard passes it on itself. The abort
    /// reaches the new shard before the old one sets the marker, and no second abort follows.
    /// </summary>
    [Test]
    public async Task Key_stays_readable_when_its_batch_aborts_while_a_shard_passes_its_prepare_on()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (treeId, key) = await CreateTreeAsync();
        var source = Shard(treeId, 0);
        ShardCalls.HoldPrepareFrom("shardroot", andTheSplit: true);
        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        await split.SplitAsync(sourceShardIndex: 0);

        var (batch, decisions) = await BeginBatchAsync(treeId);
        var prepare = PrepareAsync(source, batch, key);
        var target = await AbortBeforeTheMarkerAsync(treeId, batch, decisions);
        await prepare;
        await source.AppendTxTerminalAsync(batch, committed: false);
        await FinishAsync(split);
        await EndRetentionAsync(batch, decisions);

        Assert.That(await ReadAsync(target, key, ReadOf.OneKey), Is.EqualTo("old"));
    }

    /// <summary>
    /// A leaf divides while the batch is undecided and hands the marker to the new leaf. The abort goes to
    /// the leaf that took the prepare, not to the new one.
    /// </summary>
    [Test]
    public async Task Key_stays_readable_when_its_batch_aborts_after_a_leaf_division_moved_it([Values] ReadOf read)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (shard, key, batch, decisions) = await PrepareAndDivideAsync();

        await decisions.MarkAbortedAsync(batch);
        await shard.AppendTxTerminalAsync(batch, committed: false);
        await EndRetentionAsync(batch, decisions);

        Assert.That(await ReadAsync(shard, key, read), Is.EqualTo("old"));
        Assert.That(await ReadAsync(shard, key, ReadOf.OneKey), Is.EqualTo("old"), "and again, without the marker");
    }

    /// <summary>The marker of a committed batch whose value has not come yet must go on hiding the old value.</summary>
    [Test]
    public async Task Key_is_still_refused_when_its_batch_committed_and_the_value_has_not_come([Values] ReadOf read)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (shard, key, batch, decisions) = await PrepareAndDivideAsync();

        await decisions.MarkCommittedAsync(batch);
        await EndRetentionAsync(batch, decisions);

        Assert.That(await ReadAsync(shard, key, read), Is.EqualTo(Refused));
    }

    private IShardRootGrain Shard(string treeId, int index) =>
        _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/{index}");

    /// <summary>A tree of one shard with one key that a split of that shard moves.</summary>
    private async Task<(string TreeId, string Key)> CreateTreeAsync(int? maxLeafKeys = null)
    {
        var treeId = $"aborted-marker-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = maxLeafKeys });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var slots = (await tree.GetRoutingAsync(forceRefresh: true)).Map.Slots.Length;
        var key = Enumerable.Range(0, 200).Select(i => $"k{i:D3}").First(k => ShardMap.GetVirtualSlot(k, slots) >= slots / 2);
        await tree.SetAsync(key, Encoding.UTF8.GetBytes("old"));
        return (treeId, key);
    }

    private async Task<(Guid Batch, ITxRegistryGrain Decisions)> BeginBatchAsync(string treeId)
    {
        var batch = Guid.NewGuid();
        var decisions = TxRegistryRouting.GetRegistry(_cluster.GrainFactory, treeId, batch);
        await decisions.RegisterParticipantsAsync(batch, [0]);
        return (batch, decisions);
    }

    private static async Task PrepareAsync(IShardRootGrain shard, Guid batch, string key)
    {
        LatticeTransactionContext.Set(batch);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            await shard.SetAsync(key, Encoding.UTF8.GetBytes("new"));
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    /// <summary>Aborts the batch while its prepare is on the way, and gives the new shard the abort before the marker.</summary>
    private async Task<IShardRootGrain> AbortBeforeTheMarkerAsync(string treeId, Guid batch, ITxRegistryGrain decisions)
    {
        await ShardCalls.PrepareOnItsWay.WaitAsync(TimeSpan.FromSeconds(30));
        await decisions.MarkAbortedAsync(batch);
        ShardCalls.DeliverPrepare();
        await ShardCalls.PrepareDelivered.WaitAsync(TimeSpan.FromSeconds(30));
        var participants = await decisions.GetParticipantsAsync(batch);
        Assert.That(participants, Has.Count.EqualTo(2), "precondition: the new shard has joined the batch");
        var target = Shard(treeId, participants.Single(shard => shard != 0));
        await target.AppendTxTerminalAsync(batch, committed: false);
        ShardCalls.LetGo();
        return target;
    }

    private static async Task FinishAsync(ITreeShardSplitGrain split)
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        while (!await split.IsIdleAsync())
        {
            await split.RunSplitPassAsync();
            await Task.Delay(20, budget.Token);
        }
    }

    /// <summary>Prepares a key in a batch, then lets its leaf divide so that the key goes to the new leaf.</summary>
    private async Task<(IShardRootGrain Shard, string Key, Guid Batch, ITxRegistryGrain Decisions)> PrepareAndDivideAsync()
    {
        var (treeId, _) = await CreateTreeAsync(maxLeafKeys: 4);
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        var shard = Shard(treeId, 0);
        const string key = "z9";
        await tree.SetAsync(key, Encoding.UTF8.GetBytes("old"));
        var (batch, decisions) = await BeginBatchAsync(treeId);
        await PrepareAsync(shard, batch, key);
        for (var i = 1; i <= 6; i++)
            await tree.SetAsync($"z{i}", Encoding.UTF8.GetBytes("other"));

        var first = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
        await TestPoll.UntilAsync(async () => !(await first.GetKeysAsync()).Contains(key),
            "the division to move the key to a new leaf", timeout: TimeSpan.FromSeconds(30));
        return (shard, key, batch, decisions);
    }

    private static async Task EndRetentionAsync(Guid batch, ITxRegistryGrain decisions)
    {
        await decisions.ForgetAsync(batch);
        await Task.Delay(Retention + TimeSpan.FromMilliseconds(500));
        Assert.That(await decisions.GetStatusAsync(batch), Is.EqualTo(TxStatus.Indeterminate),
            "precondition: the registry no longer reports the decision");
    }

    private static async Task<string> ReadAsync(IShardRootGrain shard, string key, ReadOf read)
    {
        try
        {
            var value = read switch
            {
                ReadOf.OneKey => await shard.GetAsync(key),
                ReadOf.ManyKeys => (await shard.GetManyAsync([key])).GetValueOrDefault(key),
                ReadOf.Rows => (await shard.GetVisibleRawEntriesAsync([key]))[0]?.Value,
                ReadOf.GetOrSet => await shard.GetOrSetAsync(key, Encoding.UTF8.GetBytes("other")),
                _ => await shard.SetIfVersionAsync(key, Encoding.UTF8.GetBytes("other"), HybridLogicalClock.Zero) ? null : await shard.GetAsync(key),
            };
            return value is null ? "absent" : Encoding.UTF8.GetString(value);
        }
        catch (StaleShardRoutingException)
        {
            return Refused;
        }
    }

    /// <summary>Holds a prepare that is passed on to another shard: before it is delivered, and before its sender goes on.</summary>
    private static class ShardCalls
    {
        private static TaskCompletionSource _onItsWay = New(), _deliver = New(), _delivered = New(), _letGo = New();
        private static volatile string? _sender;
        private static volatile bool _holdsSplit;

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static Task PrepareOnItsWay => _onItsWay.Task;

        internal static Task PrepareDelivered => _delivered.Task;

        internal static void HoldPrepareFrom(string sender, bool andTheSplit = false)
        {
            (_onItsWay, _deliver, _delivered, _letGo) = (New(), New(), New(), New());
            _holdsSplit = andTheSplit;
            _sender = sender;
        }

        internal static void DeliverPrepare() => _deliver.TrySetResult();

        internal static void LetGo()
        {
            _sender = null;
            _holdsSplit = false;
            _deliver.TrySetResult();
            _letGo.TrySetResult();
        }

        internal static async Task InvokeAsync(IOutgoingGrainCallContext call)
        {
            var sender = call.SourceId?.Type.ToString() ?? "";
            var method = call.InterfaceMethod?.Name;
            if (_holdsSplit && method == nameof(IShardRootGrain.MergeManyAsync)
                && sender.Contains("treeshardsplit", StringComparison.OrdinalIgnoreCase))
            {
                await _letGo.Task;
            }

            if (_sender is not { } held || method != nameof(IShardRootGrain.SetAsync)
                || call.InterfaceMethod?.DeclaringType != typeof(IShardRootGrain) || !LatticePreparedContext.Current
                || !sender.Contains(held, StringComparison.OrdinalIgnoreCase))
            {
                await call.Invoke();
                return;
            }

            _onItsWay.TrySetResult();
            await _deliver.Task;
            await call.Invoke();
            _delivered.TrySetResult();
            await _letGo.Task;
        }
    }

    private sealed class ShardCallFilter : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) => ShardCalls.InvokeAsync(context);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(o =>
            {
                o.TxDecisionRetention = Retention;

                // So that no drive settles a prepare before the split finds it.
                o.LeafSnapshotMaxCoverageLagSeconds = 0;
            });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<ShardCallFilter>();
        }
    }
}
