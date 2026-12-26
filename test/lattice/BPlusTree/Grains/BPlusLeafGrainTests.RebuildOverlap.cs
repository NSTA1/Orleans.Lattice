using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6961: a projection rebuild empties the leaf's cache and then waits for its own
/// persist, so the activation lives on for a while with nothing in it. Whatever runs in that
/// window must not record the emptied cache as the leaf's contents.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf whose rows <c>k0</c> to <c>k5</c> only its stored snapshot holds: the log was
    /// trimmed through offset 5 behind that snapshot and still serves 6 and 7.
    /// </summary>
    private sealed class RebuildLeaf
    {
        private readonly Guid _key = Guid.NewGuid();
        private readonly LeafSnapshotStorageGrain _store;
        private readonly TaskCompletionSource _persisting = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _releasePersist = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal GrowingWal Wal { get; } = new();
        internal FakePersistentState<LeafNodeState> State { get; } = new();
        internal FakePersistentState<LeafSnapshotBlob> Stored { get; } = new();
        internal BPlusLeafGrain Grain { get; private set; } = null!;

        private RebuildLeaf()
        {
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("leafsnapshot", _key.ToString("N")));
            _store = new LeafSnapshotStorageGrain(context, Stored);
        }

        internal static async Task<RebuildLeaf> CreateAsync()
        {
            var leaf = new RebuildLeaf();
            leaf.Grow(7);
            leaf.Wal.TrimThrough(5);
            leaf.State.State.TreeId = MaterialiserTreeId;
            leaf.State.State.ProjectionCheckpointOffset = 5;
            leaf.State.State.ProjectionCheckpointOffsetAssigned = true;
            await leaf._store.SaveAsync(TrimmedPrefixSnapshot(5), CancellationToken.None);
            await leaf.ActivateAsync();
            Assert.That(await leaf.Grain.GetAsync("k1"), Is.Not.Null, "precondition: the row is readable before the rebuild");
            return leaf;
        }

        internal void Grow(long through) =>
            Wal.GrowTo(through, o => BuildCommittedSet($"k{o}", Encoding.UTF8.GetBytes($"v{o}")));

        internal async Task ActivateAsync()
        {
            Grain = ActivateTrimmedPrefixLeafOver(State, _store, Wal.Coordinator, _key);
            await LeafActivationHarness.ActivateAsync(Grain, CancellationToken.None);
        }

        /// <summary>Starts a rebuild and returns once it has emptied the cache and is waiting for its persist.</summary>
        internal async Task<Task> BeginRebuildAsync()
        {
            State.BeforeWrite = () => { _persisting.TrySetResult(); return _releasePersist.Task; };
            var rebuild = Grain.RebuildProjectionFromWalAsync();
            await _persisting.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(Grain.EntriesForTest, Is.Empty, "precondition: the rebuild has emptied the cache");
            return rebuild;
        }

        internal void ReleasePersist()
        {
            State.BeforeWrite = null;
            _releasePersist.TrySetResult();
        }

        internal Task DeactivateAsync() => ((IGrainBase)Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ApplicationRequested, "rebuild"), CancellationToken.None);

        internal List<string> StoredKeys()
        {
            var keys = new List<string>();
            foreach (var row in Stored.State.EnumerateRows()) keys.Add(row.Key);
            return keys;
        }
    }

    private static readonly string[] RebuildSnapshotOnlyKeys = ["k0", "k1", "k2", "k3", "k4", "k5"];

    [Test]
    public async Task Rebuild_keeps_the_stored_snapshot_when_a_drive_runs_while_its_persist_is_in_flight()
    {
        var leaf = await RebuildLeaf.CreateAsync();
        leaf.Grow(9);

        var rebuild = await leaf.BeginRebuildAsync();
        var drive = leaf.Grain.DriveStarvedCheckpointAsync();
        await Task.WhenAny(drive, Task.Delay(TimeSpan.FromMilliseconds(300)));
        leaf.ReleasePersist();
        await rebuild;
        await drive;
        await leaf.DeactivateAsync();

        Assert.That(leaf.StoredKeys(), Is.SupersetOf(RebuildSnapshotOnlyKeys),
            "the stored snapshot is the only copy of these rows");
        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.EntriesForTest.Keys, Is.SupersetOf(RebuildSnapshotOnlyKeys.Append("k9")));
    }

    [Test]
    public async Task Rebuild_keeps_the_stored_snapshot_when_a_drive_was_already_reading_the_log()
    {
        var leaf = await RebuildLeaf.CreateAsync();
        leaf.Grow(9);

        var reading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        leaf.Wal.OnRead = () => { reading.TrySetResult(); return releaseRead.Task; };
        var drive = leaf.Grain.DriveStarvedCheckpointAsync();
        await reading.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var rebuild = await leaf.BeginRebuildAsync();
        leaf.Wal.OnRead = null;
        releaseRead.TrySetResult();
        await Task.WhenAny(drive, Task.Delay(TimeSpan.FromMilliseconds(300)));
        leaf.ReleasePersist();
        await rebuild;
        await drive;
        await leaf.DeactivateAsync();

        Assert.That(leaf.StoredKeys(), Is.SupersetOf(RebuildSnapshotOnlyKeys),
            "the stored snapshot is the only copy of these rows");
        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.EntriesForTest.Keys, Is.SupersetOf(RebuildSnapshotOnlyKeys.Append("k9")));
    }

    [Test]
    public async Task Rebuilt_leaf_takes_snapshots_again_after_it_reactivates()
    {
        var leaf = await RebuildLeaf.CreateAsync();
        var rebuild = await leaf.BeginRebuildAsync();
        leaf.ReleasePersist();
        await rebuild;
        await leaf.DeactivateAsync();

        await leaf.ActivateAsync();
        leaf.Grow(9);
        await leaf.Grain.DriveStarvedCheckpointAsync();

        Assert.Multiple(() =>
        {
            Assert.That(leaf.Stored.State.SnapshotOffsetsByPartition, Is.All.EqualTo(9L),
                "coverage advances again, so the log behind it can be reclaimed");
            Assert.That(leaf.StoredKeys(), Is.SupersetOf(RebuildSnapshotOnlyKeys.Append("k9")));
        });
    }

    [Test]
    public async Task Rebuild_does_not_release_the_block_pin_of_a_leaf_whose_rows_only_the_log_holds()
    {
        var published = new List<MaterialiserPinReport>();
        var reporter = Substitute.For<ILeafCursorReporter>();
        reporter.FlushDurableMaterialiserFrontierAsync(
                Arg.Any<string>(), Arg.Do<IReadOnlyList<MaterialiserPinReport>>(published.AddRange), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));
        reporter.WhenForAnyArgs(r => r.NoteDurableMaterialiserFrontier(default!, default!, default, default))
            .Do(call => published.Add(new MaterialiserPinReport(
                call.ArgAt<string>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<long>(3))));

        // One written row, no snapshot: the log is their only copy.
        var (grain, _, _) = CreateGrainWithReporterForPartitions(walPartitions: 1, reporter);
        AsProjection(grain).Apply(BuildSet("k1", Encoding.UTF8.GetBytes("v"), hlcPhysical: 500, treeId: UncheckpointedTreeId));

        await grain.RebuildProjectionFromWalAsync();
        await ((IGrainBase)grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ApplicationRequested, "rebuild"), CancellationToken.None);

        // The pin store keeps the maximum, so one (clock, -1) report lifts the block for good
        // and lets the WAL GC trim rows the next activation still has to replay.
        Assert.That(published.Where(p => p.Frontier > HybridLogicalClock.Zero && p.CheckpointOffset < 0), Is.Empty);
    }

    [Test]
    public async Task Rebuild_whose_persist_fails_deactivates_instead_of_serving_an_empty_leaf()
    {
        var leaf = await RebuildLeaf.CreateAsync();
        leaf.State.ThrowOnWrite = new IOException("storage down");

        Assert.That(async () => await leaf.Grain.RebuildProjectionFromWalAsync(), Throws.InstanceOf<IOException>());

        ((IGrainBase)leaf.Grain).GrainContext.Received().Deactivate(Arg.Any<DeactivationReason>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task Conditional_write_during_a_rebuild_is_refused_and_can_be_retried()
    {
        var leaf = await RebuildLeaf.CreateAsync();
        var rebuild = await leaf.BeginRebuildAsync();

        // Judged against the emptied cache it would answer "no match" for a row that is there.
        var refusal = Assert.CatchAsync(async () => await leaf.Grain.SetManyWherePredicateAsync(
            [Kv("k1", 99)], ScoreAtLeast(40)));
        leaf.ReleasePersist();
        await rebuild;

        Assert.Multiple(() =>
        {
            Assert.That(ShardActivationRetry.IsRetryableSaturation(refusal!), Is.True, "the lattice grain retries it");
            Assert.That(ShardRootGrain.IsRetriedStorageFault(refusal!), Is.True, "the shard root retries it");
        });
    }

    [Test]
    public async Task Delete_during_a_rebuild_is_recorded_although_the_emptied_cache_has_no_row()
    {
        var leaf = await RebuildLeaf.CreateAsync();
        var rebuild = await leaf.BeginRebuildAsync();
        var delete = leaf.Grain.DeleteAsync("k1");
        await Task.WhenAny(delete, Task.Delay(TimeSpan.FromMilliseconds(300)));
        leaf.ReleasePersist();
        await rebuild;

        Assert.That(await delete, Is.True, "reporting nothing to delete would leave the row live once the leaf reactivates");
    }
}
