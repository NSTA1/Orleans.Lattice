using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A standalone online snapshot beside a shard split, a fold or a grow (issue #6995). It used
/// to copy by the shard map of its start while a migration changed the map, so writes and
/// deletes acknowledged while it ran were missing from a copy it reported as complete.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class SnapshotDuringMigrationIntegrationTests
{
    private const int Shards = 4;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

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
    public void TearDown()
    {
        CopyGate.Open();
        CommitGate.Open();
    }

    [Test]
    public async Task A_snapshot_that_meets_a_running_split_has_every_write_acknowledged_while_it_ran()
    {
        var (tree, id, expected) = await CreateAsync("snap-split");
        var copy = _cluster.Client.GetGrain<ILattice>($"{id}-copy");
        TreeShardSplitGrain.HoldBackgroundDrainForTest(id);
        try
        {
            var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
            await split.SplitAsync(0);
            CopyGate.Close(id);
            await tree.SnapshotAsync($"{id}-copy", SnapshotMode.Online);

            // Long enough for a snapshot that does not wait to reach its copy, and for a
            // router to learn the destination's first map.
            await Task.WhenAny(CopyGate.Reached, Task.Delay(TimeSpan.FromSeconds(5)));
            foreach (var key in expected.Keys) _ = await copy.GetAsync(key);

            await split.RunSplitPassAsync();
            Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the split has finished");
            var moved = await OwnedByAsync(id, expected.Keys, Shards);
            Assert.That(moved, Has.Length.GreaterThan(2), "precondition: the split moved keys");
            await RewriteAsync(tree, expected, moved);
        }
        finally
        {
            CopyGate.Open();
            TreeShardSplitGrain.ReleaseBackgroundDrainForTest(id);
        }

        await AssertCompleteCopyAsync(id, expected);
    }

    [Test]
    public async Task A_snapshot_that_meets_a_fold_before_its_map_change_has_every_write_acknowledged_while_it_ran()
    {
        var (tree, id, expected) = await CreateAsync("snap-fold");
        var folded = await OwnedByAsync(id, expected.Keys, 3);
        CopyGate.Close(id);
        await _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/3").StartAsync(2);
        await tree.SnapshotAsync($"{id}-copy", SnapshotMode.Online);
        await UntilAsync(async () => (await OwnedByAsync(id, folded, 2)).Length == folded.Length, "the fold changed the map");

        await RewriteAsync(tree, expected, folded);
        CopyGate.Open();

        await AssertCompleteCopyAsync(id, expected);
        await UntilAsync(() => _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/3").IsIdleAsync(), "the fold finished");
    }

    [Test]
    public async Task A_snapshot_and_a_fold_that_has_changed_the_map_do_not_wait_for_each_other()
    {
        // The fold is past its map change and only waits for the snapshot. Its own timer could
        // finish it just before the snapshot starts, so the arrangement is repeated until it holds.
        for (var attempt = 0; attempt < 5; attempt++)
        {
            var (tree, id, expected) = await CreateAsync($"snap-folded-{attempt}");
            var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/3");
            await fold.StartAsync(2);
            await UntilAsync(async () => (await OwnedByAsync(id, expected.Keys, 3)).Length == 0, "the fold changed the map");
            CopyGate.Close(id);
            await tree.SnapshotAsync($"{id}-copy", SnapshotMode.Online);
            if (await fold.IsIdleAsync())
            {
                CopyGate.Open();
                continue;
            }

            await CopyGate.Reached.WaitAsync(Limit);
            Assert.That(await fold.IsIdleAsync(), Is.False, "the fold still waits for the snapshot");
            CopyGate.Open();

            await AssertCompleteCopyAsync(id, expected);
            await UntilAsync(() => fold.IsIdleAsync(), "the fold finished");
            return;
        }

        Assert.Fail("precondition: no fold was still open when its snapshot started");
    }

    [Test]
    public async Task A_batch_whose_commit_outlives_a_fold_reaches_a_snapshot_that_started_in_between()
    {
        // The batch is prepared on the donor and decided only once the fold has changed the map
        // and the snapshot copies, so only the survivor can pass its values on to the copy.
        var (tree, id, expected) = await CreateAsync("snap-late-commit");
        var folded = await OwnedByAsync(id, expected.Keys, 3);
        Assert.That(folded, Is.Not.Empty, "precondition: the donor owns keys");
        CommitGate.Close(id);
        HasWaitedForBatches.In(id);
        try
        {
            foreach (var key in folded) expected[key] = $"batch-{key}";
            var batch = tree.SetManyAtomicAsync([.. folded.Select(key => KeyValuePair.Create(key, Encoding.UTF8.GetBytes(expected[key])))]);
            await CommitGate.Reached.WaitAsync(Limit);
            var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/3");
            await fold.StartAsync(2);
            await UntilAsync(async () => (await OwnedByAsync(id, folded, 3)).Length == 0, "the fold changed the map");
            CopyGate.Close(id);
            await tree.SnapshotAsync($"{id}-copy", SnapshotMode.Online);
            await CopyGate.Reached.WaitAsync(Limit);
            CommitGate.Open();
            await batch.WaitAsync(Limit);
        }
        finally
        {
            CommitGate.Open();
            CopyGate.Open();
        }

        await AssertCompleteCopyAsync(id, expected);
    }

    [Test]
    public async Task A_grow_starts_no_split_while_a_snapshot_runs_and_goes_on_afterwards()
    {
        var (tree, id, expected) = await CreateAsync("snap-grow");
        TreeShardSplitGrain.HoldBackgroundDrainForTest(id);
        try
        {
            // The held split keeps the snapshot waiting, so it runs for as long as the test needs.
            var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
            await split.SplitAsync(0);
            await tree.SnapshotAsync($"{id}-copy", SnapshotMode.Online);
            await tree.ReshardAsync(Shards + 3);
            await Task.Delay(TimeSpan.FromSeconds(7));

            for (var shard = 1; shard < Shards; shard++)
            {
                Assert.That(await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}").IsSplittingAsync(), Is.False,
                    $"the grow split shard {shard} while the snapshot ran");
            }

            Assert.That(await tree.IsSnapshotCompleteAsync(), Is.False, "precondition: the snapshot still runs");
        }
        finally
        {
            TreeShardSplitGrain.ReleaseBackgroundDrainForTest(id);
        }

        await AssertCompleteCopyAsync(id, expected);
        await UntilAsync(() => tree.IsReshardCompleteAsync(), "the grow finished");
        Assert.That((await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id))!.GetPhysicalShardIndices(), Has.Count.EqualTo(Shards + 3));
        await AssertHoldsAsync(tree, expected, "in the source");
    }

    private async Task<(ILattice Tree, string Id, Dictionary<string, string> Expected)> CreateAsync(string name)
    {
        var id = $"{name}-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 4, ShardCount = Shards });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var expected = new Dictionary<string, string>();
        for (var i = 0; i < 80; i++)
        {
            expected[$"key-{i:D3}"] = $"first-{i}";
            await tree.SetAsync($"key-{i:D3}", Encoding.UTF8.GetBytes($"first-{i}"));
        }

        return (tree, id, expected);
    }

    /// <summary>Overwrites every key but the last, which it deletes.</summary>
    private static async Task RewriteAsync(ILattice tree, Dictionary<string, string> expected, string[] keys)
    {
        foreach (var key in keys[..^1])
        {
            expected[key] = $"second-{key}";
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(expected[key]));
        }

        await tree.DeleteAsync(keys[^1]);
        expected.Remove(keys[^1]);
    }

    private async Task<string[]> OwnedByAsync(string id, IEnumerable<string> keys, int shard)
    {
        var map = await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id)
            ?? ShardMap.CreateDefault(LatticeConstants.DefaultVirtualShardCount, Shards);
        return [.. keys.Where(key => map.Resolve(key) == shard)];
    }

    private async Task AssertCompleteCopyAsync(string id, Dictionary<string, string> expected)
    {
        var snapshot = _cluster.Client.GetGrain<ITreeSnapshotGrain>(id);
        await UntilAsync(() => snapshot.IsIdleAsync(), "the snapshot ended");
        Assert.That((await snapshot.GetProgressAsync()).FailureReason, Is.Null);
        await AssertHoldsAsync(_cluster.Client.GetGrain<ILattice>($"{id}-copy"), expected, "in the copy");
    }

    private static async Task AssertHoldsAsync(ILattice tree, Dictionary<string, string> expected, string where)
    {
        var read = new Dictionary<string, string>();
        for (var i = 0; i < 80; i++)
        {
            if (await tree.GetAsync($"key-{i:D3}") is { } value) read[$"key-{i:D3}"] = Encoding.UTF8.GetString(value);
        }

        var scanned = new Dictionary<string, string>();
        await foreach (var (key, value) in tree.ScanEntriesAsync()) scanned[key] = Encoding.UTF8.GetString(value);
        Assert.Multiple(() =>
        {
            Assert.That(read, Is.EquivalentTo(expected), $"point reads {where}");
            Assert.That(scanned, Is.EquivalentTo(expected), $"scan {where}");
        });
    }

    private static async Task UntilAsync(Func<Task<bool>> condition, string what)
    {
        var deadline = DateTime.UtcNow + Limit;
        while (!await condition())
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), $"timed out before {what}");
            await Task.Delay(100);
        }
    }

    /// <summary>
    /// Keeps a snapshot from finishing once it has copied a shard, so that a migration it does
    /// not wait for changes the map beneath it.
    /// </summary>
    private sealed class CopyGate : IOutgoingGrainCallFilter
    {
        private static volatile string? _treeId;
        private static TaskCompletionSource _reached = New();
        private static TaskCompletionSource _open = New();

        public static Task Reached => _reached.Task;

        public static void Close(string treeId)
        {
            _reached = New();
            _open = New();
            _treeId = treeId;
        }

        public static void Open()
        {
            _treeId = null;
            _open.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_treeId is { } treeId
                && context.MethodName == nameof(IShardRootGrain.MarkDrainedAsync)
                && context.TargetId.Key.ToString()!.StartsWith($"{treeId}/", StringComparison.Ordinal))
            {
                var open = _open.Task;
                _reached.TrySetResult();
                await open;
            }

            await context.Invoke();
        }

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>Holds back the commit decision of a tree's atomic batches, once they are prepared.</summary>
    private sealed class CommitGate : IOutgoingGrainCallFilter
    {
        private static volatile string? _treeId;
        private static TaskCompletionSource _reached = New();
        private static TaskCompletionSource _open = New();

        public static Task Reached => _reached.Task;

        public static void Close(string treeId)
        {
            _reached = New();
            _open = New();
            _treeId = treeId;
        }

        public static void Open()
        {
            _treeId = null;
            _open.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (_treeId is { } treeId
                && context.MethodName == nameof(ITxRegistryGrain.MarkCommittedAsync)
                && context.TargetId.Key.ToString()!.Contains(treeId, StringComparison.Ordinal))
            {
                var open = _open.Task;
                _reached.TrySetResult();
                await open;
            }

            await context.Invoke();
        }

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<CopyGate>();
            siloBuilder.AddOutgoingGrainCallFilter<CommitGate>();
            siloBuilder.AddIncomingGrainCallFilter<HasWaitedForBatches>();
        }
    }
}