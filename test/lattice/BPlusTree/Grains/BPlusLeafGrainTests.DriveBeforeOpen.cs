using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6985. The WAL GC's sweep calls a leaf whether or not it is open. A drive that replayed
/// while the leaf was still loading its snapshot filled the empty cache, the leaf kept those rows
/// in place of the snapshot, and every row only the snapshot held was lost for good.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The leaf's snapshot holds one row of each partition, and its log one or more after it. The
    /// snapshot answers either after the drive has ended or while it is reading.
    /// </summary>
    [Test]
    [NonParallelizable]
    public Task Drive_that_arrives_while_the_snapshot_loads_costs_no_row(
        [Values] bool trimmed, [Values] bool snapshotAnswersFirst) => OneTurnAtATimeAsync(async () =>
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            // As in production, a checkpoint advance waits in memory before it is saved.
            var leaf = await StopWithSnapshotAndLogAsync(trimmed, persistInterval: TimeSpan.FromHours(1));
            var load = leaf.HoldLoad = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var read = new HeldRead();
            if (snapshotAnswersFirst)
                leaf.Wal[0].OnRead = read.HoldAsync;
            try
            {
                var activation = leaf.ActivateAsync();
                var drive = leaf.Grain.DriveStarvedCheckpointAsync();
                await Task.WhenAny(drive, read.Entered, Task.Delay(TimeSpan.FromMilliseconds(300)));
                load.SetResult();
                await Task.WhenAny(activation, Task.Delay(TimeSpan.FromMilliseconds(300)));
                read.Release();
                await activation;
                Assert.That(await drive, Is.AnyOf(LeafStarvationDriveOutcome.Lifted, LeafStarvationDriveOutcome.NoAdvance), "it ran once the leaf was open");
            }
            finally
            {
                load.TrySetResult();
                read.Release();
                leaf.HoldLoad = null;
            }

            var missing = await MissingRowsAsync(leaf);
            await leaf.RestartAsync(cleanly: true);
            Assert.That(
                (string.Join(' ', missing), string.Join(' ', await MissingRowsAsync(leaf))),
                Is.EqualTo((string.Empty, string.Empty)),
                "rows missing after opening, and after the next restart");
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    });

    /// <summary>
    /// A leaf that cannot load its snapshot is reported as not admitted, which the sweep retries
    /// at no charge, and the next drive makes it try again without any other traffic.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task Drive_of_a_leaf_that_cannot_open_replays_nothing_and_opens_it_once_it_can()
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var leaf = await StopWithSnapshotAndLogAsync(trimmed: true);
            leaf.HoldLoad = new TaskCompletionSource();
            leaf.HoldLoad.SetException(new IOException("the store does not answer"));
            Assert.That(async () => await leaf.ActivateAsync(), Throws.InstanceOf<LeafSnapshotUnavailableException>());

            for (var i = 0; i < 2; i++)
            {
                Assert.That(await leaf.Grain.DriveStarvedCheckpointAsync(), Is.EqualTo(LeafStarvationDriveOutcome.AdmissionRefused));
                Assert.That(leaf.Wal[0].Coordinator.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.ReadSliceAsync)), Is.Zero, "nothing was replayed");
            }

            leaf.HoldLoad = null;
            Assert.That(await leaf.Grain.DriveStarvedCheckpointAsync(), Is.Not.EqualTo(LeafStarvationDriveOutcome.AdmissionRefused));
            Assert.That(leaf.Grain.ReplayBarrierSatisfiedForTest, Is.True, "the drive opened it");
            await AssertHoldsEveryRowAsync(leaf, "once it could load its snapshot");
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }

    /// <summary>
    /// A drive of an earlier version can have saved a checkpoint past the snapshot and then
    /// crashed. The snapshot holds no row of that stretch, so the leaf reads it again.
    /// </summary>
    [Test]
    public async Task Leaf_reads_the_stretch_again_when_its_saved_checkpoint_is_past_its_snapshot([Values] bool trimmed)
    {
        var leaf = await StopWithSnapshotAndLogAsync(trimmed);
        leaf.EditRow(row =>
        {
            row.ProjectionCheckpointOffset = leaf.Wal[0].NewestOffset;
            row.ProjectionCheckpointOffsetAssigned = true;
            row.ProjectionCheckpointOffsetsByPartition = [leaf.Wal[0].NewestOffset, leaf.Wal[1].NewestOffset];
        });

        await leaf.ActivateAsync();

        await AssertHoldsEveryRowAsync(leaf, "after opening");
    }

    /// <summary>
    /// An opening that failed part way leaves checkpoint advances in memory only. When the retry
    /// loads the snapshot in place of the cache, those advances describe rows that are gone.
    /// </summary>
    [Test]
    public async Task Retried_opening_that_loads_the_snapshot_again_forgets_advances_it_never_saved()
    {
        var leaf = await StopWithSnapshotAndLogAsync(trimmed: true, persistInterval: TimeSpan.FromHours(1));
        leaf.FailRowWrites = true;
        leaf.Wal[0].OnRead = () => throw new OperationCanceledException("the read of partition 0 was cancelled");
        Assert.That(async () => await leaf.ActivateAsync(), Throws.InstanceOf<OperationCanceledException>());
        Assert.That(
            (leaf.Grain.GetCurrentCheckpointForPartition(1), leaf.Row.ProjectionCheckpointOffsetsByPartition?[1] ?? -1),
            Is.EqualTo((leaf.Wal[1].NewestOffset, 1L)),
            "precondition: partition 1 was read, and the advance was not saved");
        leaf.FailRowWrites = false;
        leaf.Wal[0].OnRead = null;

        Assert.That(async () => await leaf.Grain.GetAsync("any"), Throws.InstanceOf<LatticeSaturatedException>(), "the failed opening is reported once");
        await AssertHoldsEveryRowAsync(leaf, "after the retry");
    }

    /// <summary>
    /// Runs <paramref name="body"/> as a silo runs a grain: interleaving at awaits, never in
    /// parallel. Two replays in flight at once would otherwise race on the leaf's cache.
    /// </summary>
    private static Task OneTurnAtATimeAsync(Func<Task> body) => Task.Factory.StartNew(
        body, CancellationToken.None, TaskCreationOptions.None, new ConcurrentExclusiveSchedulerPair().ExclusiveScheduler).Unwrap();

    /// <summary>A stopped leaf whose snapshot covers offset 1 of each partition, with later records in the log only.</summary>
    private static async Task<DeferredWorkLeaf> StopWithSnapshotAndLogAsync(bool trimmed, TimeSpan persistInterval = default)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxConcurrentReplays = TimerAdmissionCeiling, PersistInterval = persistInterval };
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].GrowTo(1, o => Row(p, o));
        await leaf.ActivateAsync();
        await leaf.RestartAsync(cleanly: true);
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition, Is.EqualTo(new[] { 1L, 1L }), "precondition: the snapshot covers the first record of each partition");
        leaf.Wal[0].GrowTo(20, o => Row(0, o));
        leaf.Wal[1].GrowTo(2, o => Row(1, o));
        if (trimmed)
        {
            foreach (var wal in leaf.Wal)
                wal.TrimThrough(1);
        }

        foreach (var wal in leaf.Wal)
            wal.Coordinator.ClearReceivedCalls();
        return leaf;

        static LatticeMutation Row(int partition, long offset) =>
            BuildCommittedSet(DeferredWorkKey(partition, (int)offset), DeferredWorkValue($"{partition}.{offset}"), hlcPhysical: 100 + offset);
    }

    private static async Task AssertHoldsEveryRowAsync(DeferredWorkLeaf leaf, string when) =>
        Assert.That(await MissingRowsAsync(leaf), Is.Empty, $"rows missing {when}");

    private static async Task<List<string>> MissingRowsAsync(DeferredWorkLeaf leaf)
    {
        var missing = new List<string>();
        for (var p = 0; p < DeferredWorkPartitions; p++)
        {
            for (var offset = 1; offset <= leaf.Wal[p].NewestOffset; offset++)
            {
                if (await leaf.Grain.GetAsync(DeferredWorkKey(p, offset)) is not { } value || !value.SequenceEqual(DeferredWorkValue($"{p}.{offset}")))
                    missing.Add($"{p}#{offset}");
            }
        }

        return missing;
    }

    /// <summary>A log read that waits until the test lets it go.</summary>
    private sealed class HeldRead
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task Entered => _entered.Task.WaitAsync(TimeSpan.FromSeconds(20));

        internal Task HoldAsync()
        {
            _entered.TrySetResult();
            return _released.Task;
        }

        internal void Release() => _released.TrySetResult();
    }
}
