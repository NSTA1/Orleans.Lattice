using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Holds the durable writes of leaf splits and range deletes to <see cref="WriteBudgets"/> on a
/// two-silo cluster (epic #6938). <c>benchmark/split-write-budget</c> measures the same
/// operations under load.
/// </summary>
/// <remarks>
/// Each operation is repeated, and its median is held to the budget: an occasional extra
/// background publish does not fail the test, and a write added to every operation does. A
/// split is counted by row over everything written until the cluster falls quiet, because with
/// batch deferral on the shard root runs the division behind the call, where the operation's
/// name need not follow.
/// Timers of other leaves write in that window too and can only add, so there the lowest
/// repetition is held to the budget. The split trees keep those timers rare; what a new leaf's
/// timer stores is counted on a tree of its own.
/// </remarks>
[TestFixture]
[Category("Integration")]
public sealed class WriteBudgetTests
{
    private const int Repetitions = 7;
    private const int KeysPerBatch = WriteBudgetClusterFixture.MaxLeafKeys / 2;
    private const string InternalNode = "bplusinternal";
    private const string LeafRow = "bplusleaf";
    private const string LeafBirthRecord = "leafrowrecord";
    private const string LeafSnapshot = "leafsnapshotstorage";
    private const string PinSlot = "walmaterialiserpin";
    private const string ShardRoot = "shardroot";
    private const string RangeDeleteFence = "treerangedeletefence";

    private readonly WriteBudgetClusterFixture _fixture = new();
    private readonly List<Split> _inlineSplits = [];
    private readonly List<Split> _splits = [];
    private readonly Dictionary<int, List<Measured>> _rangeDeletes = [];

    [OneTimeSetUp]
    public async Task SetUpAsync()
    {
        await _fixture.InitializeAsync();
        await MeasureSplitsAsync(WriteBudgetClusterFixture.InlineSplitTreeId, _inlineSplits);
        await MeasureSplitsAsync(WriteBudgetClusterFixture.DeferredSplitTreeId, _splits);
        await MeasureRangeDeletesAsync(shardCount: 2);
        await MeasureRangeDeletesAsync(shardCount: 16);
    }

    [OneTimeTearDown]
    public Task TearDownAsync() => _fixture.DisposeAsync();

    // A leaf sends its own pin reports without waiting for them, so of the pin writes only the
    // birth seed, which the split does wait for, is counted.
    [TestCase(false, WriteBudgets.SplitBatchAwaited)]
    [TestCase(true, WriteBudgets.DeferredSplitBatchAwaited)]
    public void A_split_bearing_batch_awaits_its_budget_of_writes(bool deferred, int budget)
    {
        var splits = deferred ? _splits : _inlineSplits;
        AssertBudget(
            splits.Select(static s => s.Batch.Awaited.Count(w => w.RowType != PinSlot || SeedsPinsOf(s.Sibling, w))),
            budget,
            $"writes a split-bearing batch awaits ({ByRowType(splits[^1].Batch.Awaited)}; landed after it returned: {splits.Sum(static s => s.Batch.All.Count - s.Batch.Awaited.Count)})",
            mayBeZero: deferred);
    }

    [Test]
    public void A_split_makes_its_budget_of_writes_on_the_call_or_behind_it() =>
        AssertBudget(
            _splits.Select(static s => s.Batch.All.Count(w => w.RowType != PinSlot || SeedsPinsOf(s.Sibling, w))),
            WriteBudgets.WritesPerSplit,
            $"writes per split ({ByRowType(_splits[^1].Batch.All)})",
            lowest: true);

    /// <summary>
    /// Seven leaves of a tree divide once each, and nothing is written after that: a new leaf that is written to
    /// again also stores more snapshots.
    /// </summary>
    [Test]
    public async Task A_new_leaf_stores_its_first_snapshots_within_budget()
    {
        const int Gap = 10;
        var tree = await _fixture.CreateTreeAsync(WriteBudgetClusterFixture.NewLeafTreeId, shardCount: 1);
        for (var b = 0; b <= Repetitions; b++)
        {
            await tree.SetManyAsync([.. Enumerable.Range(b * KeysPerBatch, KeysPerBatch).Select(static i => new KeyValuePair<string, byte[]>(Key(i * Gap), [1]))]);
        }

        await SettleSnapshotsAsync();
        var from = _fixture.Log.Landed.Count;
        for (var b = 0; b < Repetitions; b++)
        {
            await tree.SetManyAsync(Keys((b * KeysPerBatch * Gap) + 1, KeysPerBatch + 1));
        }

        await SettleSnapshotsAsync();
        var landed = _fixture.Log.Landed.Skip(from).ToArray();
        var born = landed.Where(static w => w.RowType == LeafBirthRecord).Select(static w => Guid.Parse(w.Key)).Distinct().ToArray();
        Assert.That(born, Has.Length.EqualTo(Repetitions), "precondition: every leaf that is written to divides once");
        AssertBudget(
            born.Select(leaf => landed.Count(w => w.RowType == LeafSnapshot && Guid.Parse(w.Key) == leaf)),
            WriteBudgets.SnapshotsPerNewLeaf,
            "snapshots per new leaf");

        // Several of the timer's periods, so that every leaf has ticked and had nothing left to store.
        async Task SettleSnapshotsAsync()
        {
            var period = TimeSpan.FromSeconds(4);
            for (var seen = -1; seen != Count();)
            {
                seen = Count();
                await Task.Delay(period);
            }

            int Count() => _fixture.Log.Landed.Count(static w => w.RowType == LeafSnapshot);
        }
    }

    [Test]
    public void A_split_writes_its_parent_node_within_budget() =>
        AssertBudget(_splits.Select(static s => s.Batch.All.Count(static w => w.RowType == InternalNode)), WriteBudgets.ParentWritesPerSplit, "parent-node writes per split", lowest: true);

    [Test]
    public void A_split_writes_the_sibling_leaf_within_budget() =>
        AssertBudget(_splits.Select(static s => s.Batch.All.Count(w => w.RowType == LeafRow && w.Key == s.Sibling)), WriteBudgets.SiblingLeafWritesPerSplit, "sibling-leaf writes per split", lowest: true);

    [Test]
    public void A_newborn_leaf_seeds_its_pins_within_budget() =>
        AssertBudget(
            _splits.Select(static s => s.Batch.All.Count(w => SeedsPinsOf(s.Sibling, w))),
            WriteBudgets.PinSlotWritesPerBirthSeed,
            "pin-slot writes per birth seed",
            lowest: true);

    // A range delete creates no leaf, so every pin write it sets off is a report no caller waits for.
    [TestCase(2)]
    [TestCase(16)]
    public void A_range_delete_awaits_its_budget_of_writes(int shardCount) =>
        AssertBudget(
            _rangeDeletes[shardCount].Select(static d => d.Awaited.Count(static w => w.RowType != PinSlot)),
            WriteBudgets.RangeDeleteAwaitedFixed + (WriteBudgets.RangeDeleteAwaitedPerShard * shardCount),
            $"writes a range delete over {shardCount} shards awaits ({ByRowType(_rangeDeletes[shardCount][^1].Awaited)})",
            mayBeZero: true);

    [TestCase(2)]
    [TestCase(16)]
    public void A_range_delete_writes_its_markers_within_budget(int shardCount) =>
        AssertBudget(
            _rangeDeletes[shardCount].Select(static d => d.All.Count(static w => w.RowType == HandOffMarkerRows.ShardGrainType)),
            WriteBudgets.MarkerWritesPerRangeDeletePerShard * shardCount,
            $"shard marker writes per range delete over {shardCount} shards, within a burst",
            mayBeZero: true);

    [Test]
    public async Task A_burst_of_range_deletes_writes_each_shards_marker_within_budget_its_windows_end_included()
    {
        const int Shards = 16;
        const int Deletes = 4;
        var tree = await _fixture.CreateTreeAsync(WriteBudgetClusterFixture.BurstTreeId, Shards);
        await tree.SetManyAsync(Keys(0, KeysPerBatch * Deletes));
        await SettleAsync();

        var from = _fixture.Log.Landed.Count;
        for (var i = 0; i < Deletes; i++)
        {
            await tree.DeleteRangeAsync(Key(i * KeysPerBatch), Key((i + 1) * KeysPerBatch));
        }

        await SettleRangeDeletesAsync(WriteBudgetClusterFixture.BurstTreeId);
        await _fixture.Cluster.Client.GetGrain<ITreeRangeDeleteFenceGrain>(WriteBudgetClusterFixture.BurstTreeId)
            .AsReference<IRemindable>()
            .ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);
        await SettleAsync();
        var markers = _fixture.Log.Landed.Skip(from).Count(static w => w.RowType == HandOffMarkerRows.ShardGrainType);
        var fence = await _fixture.Cluster.ReadRangeDeleteFenceAsync(Storage, WriteBudgetClusterFixture.BurstTreeId);

        Assert.That(fence.Window, Is.Null, "vacuousness guard: the window's end must land inside the measurement");
        AssertBudget([markers], WriteBudgets.MarkerWritesPerRangeDeleteBurstPerShard * Shards, $"shard marker writes for a burst of {Deletes} range deletes over {Shards} shards");
    }

    [TestCase(2)]
    [TestCase(16)]
    public void A_range_delete_writes_its_fence_within_budget_its_deferred_close_included(int shardCount) =>
        AssertBudget(
            _rangeDeletes[shardCount].Select(static d => d.All.Count(static w =>
                w.RowType is RangeDeleteFence or WalAppendFenceRows.GenerationGrainType)),
            WriteBudgets.FenceWritesPerRangeDelete,
            $"fence and generation-claim writes per range delete over {shardCount} shards");

    [Test]
    public async Task A_stream_of_deletes_writes_the_dirty_leaf_hint_within_budget()
    {
        // The hint is written from a grain timer, which carries no operation's name, so it is
        // counted by row, and for a full stream interval after the last delete.
        const string TreeId = "write-budget-hint";
        const int Deletes = 6;
        var streamInterval = TimeSpan.FromMilliseconds(LatticeOptions.DefaultDirtyLeafStreamFlushIntervalMs);
        var betweenDeletes = TimeSpan.FromMilliseconds(LatticeOptions.DefaultDirtyLeafFlushIntervalMs * 5);
        var tree = await _fixture.CreateTreeAsync(TreeId, shardCount: 1);
        await tree.SetManyAsync(Keys(0, KeysPerBatch * 2));
        await SettleAsync();

        var from = _fixture.Log.Landed.Count;
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        for (var i = 0; i < Deletes; i++)
        {
            await tree.DeleteAsync(Key(i));
            await Task.Delay(betweenDeletes);
        }

        var intervals = (int)Math.Ceiling(System.Diagnostics.Stopwatch.GetElapsedTime(started) / streamInterval);
        await Task.Delay(streamInterval);
        await SettleAsync();
        var hints = _fixture.Log.Landed.Skip(from).Count(static w => w.RowType == ShardRoot && w.Key == TreeId + "/0");
        AssertBudget([hints], 1 + (WriteBudgets.DirtyHintWritesPerStreamInterval * intervals), $"dirty-leaf hint writes for {Deletes} deletes");
    }

    private static void AssertBudget(IEnumerable<int> measured, int budget, string what, bool mayBeZero = false, bool lowest = false)
    {
        var counts = measured.Order().ToArray();
        var typical = lowest ? counts[0] : counts[counts.Length / 2];
        TestContext.Out.WriteLine($"{what}: {typical} against a budget of {budget} (all: {string.Join(", ", counts)})");
        if (!mayBeZero)
        {
            Assert.That(lowest ? counts[0] : counts[^1], Is.GreaterThan(0), $"vacuousness guard: {what} were never seen; has the row type changed?");
        }

        Assert.That(typical, Is.LessThanOrEqualTo(budget), $"{what}, sorted over {counts.Length} repetitions: {string.Join(", ", counts)}");
    }

    private static bool SeedsPinsOf(string leaf, WriteRecordingGrainStorage.Entry write) =>
        write.RowType == PinSlot && write.PinnedConsumers.Any(c => c.Contains(leaf, StringComparison.Ordinal));

    /// <summary>What the writes were, so a failure names the row that gained one.</summary>
    private static string ByRowType(IEnumerable<WriteRecordingGrainStorage.Entry> writes) =>
        string.Join(", ", writes.GroupBy(static w => w.RowType).OrderBy(static g => g.Key, StringComparer.Ordinal).Select(static g => $"{g.Key} {g.Count()}"));

    /// <summary>Appends batches to a one-shard tree; once it has an inner root, each splits its last leaf.</summary>
    private async Task MeasureSplitsAsync(string treeId, List<Split> splits)
    {
        var tree = await _fixture.CreateTreeAsync(treeId, shardCount: 1);
        const int WarmupBatches = 4;
        for (var b = 0; b < WarmupBatches; b++)
        {
            await tree.SetManyAsync(Keys(b * KeysPerBatch, KeysPerBatch));
        }

        await SettleAsync();
        for (var b = WarmupBatches; b < WarmupBatches + Repetitions; b++)
        {
            var batch = Keys(b * KeysPerBatch, KeysPerBatch);
            var measured = await MeasureAsync(() => tree.SetManyAsync(batch));
            var born = measured.All.Where(static w => w.RowType == LeafBirthRecord).Select(static w => w.Key).Distinct().ToArray();
            Assert.That(born, Has.Length.EqualTo(1), "each measured batch must split exactly one leaf");
            splits.Add(new Split(measured, born[0]));
        }
    }

    private async Task MeasureRangeDeletesAsync(int shardCount)
    {
        var treeId = $"write-budget-delete-{shardCount}";
        var tree = await _fixture.CreateTreeAsync(treeId, shardCount);
        await tree.SetManyAsync(Keys(0, (Repetitions + 1) * KeysPerBatch * 4));

        // The first range delete of a tree also claims the fence's first generation.
        await tree.DeleteRangeAsync(Key(0), Key(KeysPerBatch));
        await SettleRangeDeletesAsync(treeId);
        var deletes = _rangeDeletes[shardCount] = [];
        for (var r = 1; r <= Repetitions; r++)
        {
            var start = r * KeysPerBatch;
            var measured = await MeasureAsync(
                () => tree.DeleteRangeAsync(Key(start), Key(start + KeysPerBatch)),
                () => SettleRangeDeletesAsync(treeId));
            Assert.That(measured.Own, Is.Not.Empty, "vacuousness guard: the delete's own writes must be recognised");
            Assert.That(measured.All.Count(static w => w.RowType == WalAppendFenceRows.GenerationGrainType), Is.GreaterThan(0),
                "vacuousness guard: the delete's deferred close must land inside its measurement");
            deletes.Add(measured);
        }
    }

    private async Task<Measured> MeasureAsync(Func<Task> operation, Func<Task>? settle = null)
    {
        var name = Guid.NewGuid().ToString("N");
        var from = _fixture.Log.Landed.Count;
        RequestContext.Set(WriteRecordingGrainStorage.OperationKey, name);
        try
        {
            await operation();
        }
        finally
        {
            RequestContext.Remove(WriteRecordingGrainStorage.OperationKey);
        }

        var returned = _fixture.Log.Landed.Count;
        await (settle?.Invoke() ?? SettleAsync());
        var all = _fixture.Log.Landed.Skip(from).ToArray();
        return new Measured(
            [.. all.Take(returned - from).Where(w => w.Operation == name)],
            [.. all.Where(w => w.Operation == name)],
            all);
    }

    /// <summary>
    /// Waits for the tree's range-delete fence to close every delete, then for quiet: the close
    /// runs behind the call on a timer of its own (#6940), later than any quiet period here.
    /// </summary>
    private async Task SettleRangeDeletesAsync(string treeId)
    {
        await _fixture.Cluster.WaitForRangeDeleteClosesAsync(Storage, treeId);
        await SettleAsync();
    }

    private IGrainStorage Storage => ((InProcessSiloHandle)_fixture.Cluster.Primary!).SiloHost.Services
        .GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);

    /// <summary>Waits until no write has landed for a while, so one operation's work never counts toward the next.</summary>
    private async Task SettleAsync()
    {
        var quiet = TimeSpan.FromMilliseconds(300);
        for (var seen = -1; seen != _fixture.Log.Landed.Count;)
        {
            seen = _fixture.Log.Landed.Count;
            await Task.Delay(quiet);
        }
    }

    private static string Key(int index) => $"k{index:d6}";

    private static List<KeyValuePair<string, byte[]>> Keys(int from, int count) =>
        [.. Enumerable.Range(from, count).Select(static i => new KeyValuePair<string, byte[]>(Key(i), [1]))];

    /// <summary>The writes around one operation.</summary>
    /// <param name="Awaited">Its own writes that landed before the call returned.</param>
    /// <param name="Own">Its own writes, those landing after the call returned included.</param>
    /// <param name="All">Every write from its start until the cluster fell quiet.</param>
    private sealed record Measured(
        IReadOnlyList<WriteRecordingGrainStorage.Entry> Awaited,
        IReadOnlyList<WriteRecordingGrainStorage.Entry> Own,
        IReadOnlyList<WriteRecordingGrainStorage.Entry> All);

    /// <summary>One batch that split a leaf, and the leaf it created.</summary>
    private sealed record Split(Measured Batch, string Sibling);
}