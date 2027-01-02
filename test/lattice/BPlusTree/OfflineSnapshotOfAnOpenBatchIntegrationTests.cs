using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// An offline snapshot is taken while an atomic batch is open, and a leaf has divided meanwhile (issue
/// #7108). The batch's prepare stays on the old leaf, and the row it replaces has gone to the new one.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class OfflineSnapshotOfAnOpenBatchIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private const int LeafKeys = 4;
    private const string DeclaredPrefix = "declared-";
    private TestCluster _cluster = null!;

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
        Hold.ReleaseAll();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => Hold.ReleaseAll();

    [Test]
    public async Task The_copy_has_a_committed_batch_whole_when_a_leaf_divided_meanwhile(
        [Values] bool deletes, [Values] bool divisionHasEnded)
    {
        var (tree, copy) = await SnapshotBesideABatchAsync(deletes, divisionHasEnded, isDecided: true);

        Assert.That(copy, Is.EqualTo(tree.Select(_ => deletes ? "absent" : "batch")));
    }

    [Test]
    public async Task The_copy_has_nothing_of_a_batch_that_is_not_decided(
        [Values] bool deletes, [Values] bool divisionHasEnded)
    {
        var (_, copy) = await SnapshotBesideABatchAsync(deletes, divisionHasEnded, isDecided: false);

        Assert.That(copy, Is.All.EqualTo("old"));
    }

    [Test]
    public async Task A_key_deleted_after_the_batch_was_prepared_stays_deleted_in_the_copy([Values] bool divisionHasEnded)
    {
        var (_, copy) = await SnapshotBesideABatchAsync(deletes: false, divisionHasEnded, isDecided: true, deletesLater: true);

        Assert.That(copy, Is.EqualTo(new[] { "batch", "absent" }));
    }

    /// <summary>
    /// The key is deleted while its leaf still has it. Between the copy's two calls to that leaf, a division
    /// takes the delete to the new one. The old leaf must ask there before it shows the batch's value as live. In a tree
    /// that declares no kind it also applies the batch first, since that is decided, so the value loses to the delete there.
    /// </summary>
    [Test]
    public async Task A_key_deleted_after_the_batch_was_prepared_stays_deleted_when_its_leaf_divides_while_it_is_copied([Values] bool isDeclared)
    {
        var (id, tree, all) = await CreateOneShardAsync(isDeclared);
        var (dividing, held) = await SecondLeafAsync(id);
        string[] keys = [all[0], held[^1]];

        // Deleted before the batch is decided: a delete after that applies the batch's value first.
        var prepared = Hold.Arm(nameof(ITxRegistryGrain.MarkCommittedAsync), typeof(AtomicWriteGrain));
        var decided = Hold.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync), typeof(AtomicWriteGrain));
        var batch = StartBatch(tree, keys, deletes: false);
        await (await Task.WhenAny(prepared, batch)).WaitAsync(Limit);
        await Leaf(dividing).DeleteAsync(keys[1]);
        Hold.Release(nameof(ITxRegistryGrain.MarkCommittedAsync));
        await (await Task.WhenAny(decided, batch)).WaitAsync(Limit);
        Assert.That((await Leaf(dividing).GetPendingMutationsForSlotsAsync([0], 1)).Select(static prepare => prepare.SupersededByRow), Is.EqualTo(new[] { true }), "precondition: the delete is newer");
        var between = Hold.Arm(nameof(IBPlusLeafGrain.GetLiveRawEntriesAndNextSiblingAsync), typeof(TreeSnapshotGrain), dividing);

        var snapshot = SnapshotAsync(tree, $"{id}-copy");
        await (await Task.WhenAny(between, snapshot)).WaitAsync(Limit);
        var range = await DivideAsync(dividing, held[0], ends: false);
        Assert.Multiple(async () =>
        {
            Assert.That((await Leaf(dividing).GetPendingMutationsForSlotsAsync([0], 1)).Select(static prepare => prepare.SupersededByRow), Is.EqualTo(new[] { true }), "the old leaf asks the new one, which has the delete");
            Assert.That((await Leaf(dividing).GetLiveRawEntriesAndNextSiblingAsync()).Entries.Any(row => row.Key == keys[1]), Is.False, "nor does it show the value as live");
            Assert.That((await Leaf(range.NextSibling!.Value).GetRawEntryAsync(keys[1]))?.IsTombstone, Is.True, "precondition: the new leaf has it");
            Assert.That(string.CompareOrdinal(keys[1], range.KeyRange.HighKeyExclusive) < 0, Is.True, "precondition: the range is as before");
        });
        Hold.Release(nameof(IBPlusLeafGrain.GetLiveRawEntriesAndNextSiblingAsync));
        await snapshot;

        Assert.That(await ReadAsync($"{id}-copy", keys), Is.EqualTo(new[] { "batch", "absent" }));
        Assert.That(await ReadAsync($"{id}-copy", all.Except(keys)), Is.All.EqualTo("old"), "the copy has the rest");
        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
    }

    /// <summary>
    /// The shards have let the batch's prepares in and were then locked, before a leaf had one. If the lock
    /// does not wait for them, the snapshot sees no open batch, and the leaf that is loaded again settles it.
    /// </summary>
    [Test]
    public async Task The_copy_has_all_or_nothing_of_a_batch_whose_prepares_were_on_their_way([Values] bool deletes)
    {
        var (id, tree, all, keys) = await CreateTwoShardsAsync();
        var onTheirWay = Hold.Arm(nameof(IBPlusLeafGrain.SetManyPreparedAsync), typeof(ShardRootGrain));
        var batch = StartBatch(tree, keys, deletes);
        await (await Task.WhenAny(onTheirWay, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");
        var firstCopied = Hold.Arm(nameof(IShardRootGrain.UnmarkDeletedAsync), typeof(TreeSnapshotGrain));
        var committed = Hold.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync), typeof(AtomicWriteGrain));

        var snapshot = SnapshotAsync(tree, $"{id}-copy");
        // A snapshot that does not wait for the batch would have copied the first shard by then. One that does tells nobody.
        await Task.WhenAny(firstCopied, snapshot, Task.Delay(TimeSpan.FromSeconds(2)));
        Hold.Release(nameof(IBPlusLeafGrain.SetManyPreparedAsync));
        await (await Task.WhenAny(committed, batch)).WaitAsync(Limit);
        await (await Task.WhenAny(firstCopied, snapshot)).WaitAsync(Limit);
        await ReloadLeavesAsync(id, shard: 1);
        Hold.Release(nameof(IShardRootGrain.UnmarkDeletedAsync));
        await snapshot;

        var copy = await ReadAsync($"{id}-copy", keys);
        Assert.That(await ReadAsync($"{id}-copy", all.Except(keys)), Is.All.EqualTo("old"), "precondition: the copy has the rest");
        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
        Assert.That(copy, Is.All.EqualTo(deletes ? "absent" : "batch"));
    }

    /// <summary>
    /// Issue #7111: the shards are copied one after the other, and the batch commits after the first
    /// one was copied. It was not decided when the shards were locked, so the copy has nothing of it.
    /// One that was committed before is there with both shards.
    /// </summary>
    [Test]
    public async Task The_copy_has_all_or_nothing_of_a_batch_over_two_shards([Values] bool deletes, [Values] bool commitsBefore)
    {
        var (id, tree, all, keys) = await CreateTwoShardsAsync();
        var prepared = Hold.Arm(nameof(ITxRegistryGrain.MarkCommittedAsync), typeof(AtomicWriteGrain));
        var batch = StartBatch(tree, keys, deletes);
        await (await Task.WhenAny(prepared, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");
        var firstCopied = Hold.Arm(nameof(IShardRootGrain.UnmarkDeletedAsync), typeof(TreeSnapshotGrain));
        var committed = Hold.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync), typeof(AtomicWriteGrain));

        if (commitsBefore)
        {
            Hold.Release(nameof(ITxRegistryGrain.MarkCommittedAsync));
            await committed.WaitAsync(Limit);
        }

        var snapshot = SnapshotAsync(tree, $"{id}-copy");
        await (await Task.WhenAny(firstCopied, snapshot)).WaitAsync(Limit);
        Hold.Release(nameof(ITxRegistryGrain.MarkCommittedAsync));
        await committed.WaitAsync(Limit);
        Hold.Release(nameof(IShardRootGrain.UnmarkDeletedAsync));
        await snapshot;

        var copy = await ReadAsync($"{id}-copy", keys);
        Assert.That(await ReadAsync($"{id}-copy", all.Except(keys)), Is.All.EqualTo("old"), "precondition: the copy has the rest");
        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
        var changed = deletes ? "absent" : "batch";
        Assert.That(await ReadAsync(id, keys), Is.All.EqualTo(changed), "the source has all of it");
        Assert.That(copy, Is.All.EqualTo(commitsBefore ? changed : "old"));
    }

    /// <summary>
    /// A batch commits just after the shards were locked, and a leaf that has its prepare is loaded again
    /// before its shard is copied. Such a leaf settles its batches by itself, whatever the snapshot has stored.
    /// </summary>
    [Test]
    public async Task The_copy_has_all_of_a_batch_when_a_leaf_is_loaded_again_meanwhile([Values] bool deletes)
    {
        var (id, tree, all, keys) = await CreateTwoShardsAsync();
        var prepared = Hold.Arm(nameof(ITxRegistryGrain.MarkCommittedAsync), typeof(AtomicWriteGrain));
        var batch = StartBatch(tree, keys, deletes);
        await (await Task.WhenAny(prepared, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");
        var firstCopied = Hold.Arm(nameof(IShardRootGrain.UnmarkDeletedAsync), typeof(TreeSnapshotGrain));
        var committed = Hold.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync), typeof(AtomicWriteGrain));
        var asked = Hold.Answer(nameof(ITxRegistryGrain.GetStatusManyForSettlementAsync), typeof(TreeSnapshotGrain));

        var snapshot = SnapshotAsync(tree, $"{id}-copy");
        await (await Task.WhenAny(asked, snapshot)).WaitAsync(Limit);
        Hold.Release(nameof(ITxRegistryGrain.MarkCommittedAsync));
        await committed.WaitAsync(Limit);
        await (await Task.WhenAny(firstCopied, snapshot)).WaitAsync(Limit);
        await ReloadLeavesAsync(id, shard: 1);
        Hold.Release(nameof(IShardRootGrain.UnmarkDeletedAsync));
        await snapshot;

        var copy = await ReadAsync($"{id}-copy", keys);
        Assert.That(await ReadAsync($"{id}-copy", all.Except(keys)), Is.All.EqualTo("old"), "precondition: the copy has the rest");
        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
        Assert.That(copy, Is.All.EqualTo(deletes ? "absent" : "batch"));
    }

    private async Task ReloadLeavesAsync(string id, int shard)
    {
        var reloaded = 0;
        var next = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/{shard}").GetLeftmostLeafIdAsync();
        while (next is { } leaf)
        {
            next = await Leaf(leaf).GetNextSiblingAsync();
            await Leaf(leaf).ForceDeactivateAsync();
            reloaded++;
        }

        Assert.That(reloaded, Is.Positive, "precondition: the shard has leaves");
    }

    /// <summary>Returns a tree of two shards, its keys, and one key on each shard for the batch.</summary>
    private async Task<(string Id, ILattice Tree, string[] All, string[] Keys)> CreateTwoShardsAsync()
    {
        var id = $"open-batch-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = LeafKeys });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var all = Enumerable.Range(0, 24).Select(static i => $"k-{i:D2}").ToArray();
        foreach (var key in all)
        {
            await tree.SetAsync(key, "old"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        return (id, tree, all, [all.First(key => map.Resolve(key) == 0), all.First(key => map.Resolve(key) == 1)]);
    }

    private static Task StartBatch(ILattice tree, string[] keys, bool deletes) => tree.SetManyAtomicAsync(
        deletes ? [] : [.. keys.Select(key => KeyValuePair.Create(key, "batch"u8.ToArray()))],
        deletes ? [.. keys] : [],
        $"batch-{Guid.NewGuid():N}");

    private static async Task SnapshotAsync(ILattice tree, string copyId)
    {
        await tree.SnapshotAsync(copyId, SnapshotMode.Offline).WaitAsync(Limit);
        await TestPoll.UntilAsync(() => tree.IsSnapshotCompleteAsync(), "the snapshot to end", timeout: TimeSpan.FromMinutes(1));
    }

    private async Task<string[]> ReadAsync(string id, IEnumerable<string> keys)
    {
        var values = new List<string>();
        foreach (var key in keys)
        {
            values.Add(await _cluster.GrainFactory.GetGrain<ILattice>(id).GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        }

        return [.. values];
    }

    /// <summary>Returns the batch's keys, and what the copy holds for them.</summary>
    private async Task<(string[] Keys, string[] Copy)> SnapshotBesideABatchAsync(
        bool deletes, bool divisionHasEnded, bool isDecided, bool deletesLater = false)
    {
        var (id, tree, all) = await CreateOneShardAsync();
        var (dividing, held) = await SecondLeafAsync(id);
        string[] keys = [all[0], held[^1]];

        var decided = Hold.Arm(isDecided ? nameof(IShardRootGrain.AppendTxTerminalAsync) : nameof(ITxRegistryGrain.MarkCommittedAsync), typeof(AtomicWriteGrain));
        var batch = StartBatch(tree, keys, deletes);
        await (await Task.WhenAny(decided, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");

        var range = await DivideAsync(dividing, held[0], divisionHasEnded);
        var prepares = await Leaf(dividing).GetPendingMutationsForSlotsAsync([0], 1);
        Assert.Multiple(async () =>
        {
            Assert.That(prepares.Select(prepare => prepare.Key), Is.EqualTo(new[] { keys[1] }), "precondition: the prepare has stayed");
            Assert.That((await Leaf(range.NextSibling!.Value).GetRawEntryAsync(keys[1])) is not null, Is.True, "precondition: the row has gone");
            Assert.That(string.CompareOrdinal(keys[1], range.KeyRange.HighKeyExclusive) >= 0, Is.EqualTo(divisionHasEnded), "precondition");
        });

        if (deletesLater)
        {
            await Leaf(range.NextSibling!.Value).DeleteAsync(keys[1]);
            Assert.That((await Leaf(range.NextSibling!.Value).GetRawEntryAsync(keys[1]))?.IsTombstone, Is.True, "precondition: deleted on the new leaf");
        }
        var copyId = $"{id}-copy";
        await SnapshotAsync(tree, copyId);
        var copy = await ReadAsync(copyId, keys);
        Assert.That(await ReadAsync(copyId, all.Except(keys)), Is.All.EqualTo("old"), "precondition: the copy has the rest");

        Assert.That(Hold.IsWaiting, Is.True, "precondition: the batch is still open");
        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
        return (keys, copy);
    }

    private async Task<(string Id, ILattice Tree, string[] All)> CreateOneShardAsync(bool isDeclared = false)
    {
        var id = $"{(isDeclared ? DeclaredPrefix : "")}open-batch-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = LeafKeys });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var all = Enumerable.Range(0, 24).Select(static i => $"k-{i:D2}").ToArray();
        foreach (var key in all)
        {
            await tree.SetAsync(key, "old"u8.ToArray());
        }

        await TestPoll.UntilAsync(() => LeavesAreWithinTheirSizeAsync(id), "every leaf to have divided", timeout: TimeSpan.FromMinutes(1));
        return (id, tree, all);
    }

    /// <summary>A leaf that has to read its log first divides later (issue #7042), which here must not be beside the batch.</summary>
    private async Task<bool> LeavesAreWithinTheirSizeAsync(string id)
    {
        for (var leaf = await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync(); leaf is { } at; leaf = await Leaf(at).GetNextSiblingAsync())
        {
            if ((await Leaf(at).GetKeysAsync()).Count > LeafKeys || (await Leaf(at).GetReclaimProbeAsync()).SplitTargetSiblingId is not null)
            {
                return false;
            }
        }

        return true;
    }

    private async Task<(GrainId Leaf, List<string> Keys)> SecondLeafAsync(string id)
    {
        var first = (await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync())!.Value;
        var second = (await Leaf(first).GetNextSiblingAsync())!.Value;
        return (second, await Leaf(second).GetKeysAsync());
    }

    /// <summary>
    /// Divides a leaf by new keys behind its first one, so that its last row moves. It gets one row more than it may
    /// hold: with more it would divide again, and the row would go on to a third leaf. As when a silo stops, an
    /// interrupted division stays where it is: behind the move of the rows, before its end.
    /// </summary>
    private async Task<LeafChainLink> DivideAsync(GrainId leaf, string firstKey, bool ends)
    {
        Hold.InterruptsDivisions = !ends;
        var next = (await Leaf(leaf).GetNextSiblingAsync())!.Value;
        try
        {
            for (var rows = (await Leaf(leaf).GetKeysAsync()).Count; rows <= LeafKeys; rows++)
            {
                await Leaf(leaf).SetAsync($"{firstKey}-{rows}", "old"u8.ToArray());
            }
        }
        catch (TimeoutException) when (!ends)
        {
        }

        // A leaf that has to read its log first divides after the write (issue #7042).
        await TestPoll.UntilAsync(
            async () =>
            {
                var probe = await Leaf(leaf).GetReclaimProbeAsync();
                return probe.NextSibling != next && (ends ? probe.SplitTargetSiblingId is null : Hold.HasInterrupted);
            },
            ends ? "the leaf to have divided" : "the leaf's division to be interrupted",
            timeout: TimeSpan.FromMinutes(1));
        return await Leaf(leaf).GetKeyRangeAndNextSiblingAsync();
    }

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<Hold>();
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, DeclaredTrees>();
        }
    }

    private sealed class DeclaredTrees : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => treeId.StartsWith(DeclaredPrefix, StringComparison.Ordinal) ? LatticeMergeMode.LwwRegister : null;
    }

    /// <summary>Holds calls of the armed methods, made by the given kind of grain, until all are released.</summary>
    private sealed class Hold : IOutgoingGrainCallFilter
    {
        private static readonly Lock Sync = new();
        private static readonly Dictionary<string, (Type Caller, GrainId? Target, TaskCompletionSource Reached, TaskCompletionSource Released)> Armed = [];

        private static (string Method, Type? Caller, TaskCompletionSource Reached) _answered = ("", null, new());

        private static volatile bool _hasInterrupted;

        /// <summary>Whether a division was interrupted since the last release.</summary>
        public static bool HasInterrupted => _hasInterrupted;

        public static bool IsWaiting
        {
            get
            {
                lock (Sync)
                {
                    return Armed.Count > 0;
                }
            }
        }

        /// <summary>Whether a division fails once its rows have moved, and again whenever it is resumed.</summary>
        public static bool InterruptsDivisions { get; set; }

        public static Task Arm(string method, Type caller, GrainId? target = null)
        {
            lock (Sync)
            {
                var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Armed[method] = (caller, target, reached, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
                return reached.Task;
            }
        }

        /// <summary>Completes when the method has answered its caller for the first time.</summary>
        public static Task Answer(string method, Type caller)
        {
            lock (Sync)
            {
                _answered = (method, caller, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
                return _answered.Reached.Task;
            }
        }

        public static void Release(string method)
        {
            lock (Sync)
            {
                if (Armed.Remove(method, out var hold))
                {
                    hold.Released.TrySetResult();
                }
            }
        }

        public static void ReleaseAll()
        {
            lock (Sync)
            {
                InterruptsDivisions = false;
                _hasInterrupted = false;
                foreach (var method in Armed.Keys.ToList())
                {
                    Release(method);
                }
            }
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (InterruptsDivisions
                && context.SourceContext?.GrainInstance is BPlusLeafGrain
                && (context.MethodName == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync)
                    || (_hasInterrupted && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))))
            {
                _hasInterrupted = true;
                throw new TimeoutException("The test interrupts the division.");
            }

            Task? released = null;
            lock (Sync)
            {
                if (Armed.TryGetValue(context.MethodName, out var hold) && context.SourceContext?.GrainInstance?.GetType() == hold.Caller
                    && (hold.Target is not { } target || target == context.TargetId))
                {
                    hold.Reached.TrySetResult();
                    released = hold.Released.Task;
                }
            }

            if (released is not null)
            {
                await released;
            }

            await context.Invoke();
            lock (Sync)
            {
                if (context.MethodName == _answered.Method && context.SourceContext?.GrainInstance?.GetType() == _answered.Caller)
                {
                    _answered.Reached.TrySetResult();
                }
            }
        }
    }
}