using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Unit tests for the activation-time snapshot rehydration seam.
/// On activation, the leaf consults the
/// dedicated snapshot storage grain; when a blob exists whose
/// <c>SnapshotOffset</c> exceeds the persisted
/// <c>ProjectionCheckpointOffset</c>, the leaf rebuilds the
/// in-memory entry cache from the canonical byte rows and advances
/// the persisted checkpoint to the snapshot's offset before driving
/// the existing WAL tail replay.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static (BPlusLeafGrain Grain, FakePersistentState<LeafNodeState> State, ILeafSnapshotStorageGrain SnapshotStub, ILeafReplayCoordinatorGrain Coordinator) CreateGrainWithSnapshotAndCoordinator(
        LeafSnapshotBlob? preloadedSnapshot,
        long persistedCheckpoint,
        long walHead,
        ILoggerFactory? loggerFactory = null,
        Action<LatticeOptions>? configureOptions = null,
        IWalStorageProvider? walStorageProvider = null,
        LeafResidentWorkingSet? workingSet = null)
    {
        var snapshotStub = Substitute.For<ILeafSnapshotStorageGrain>();
        snapshotStub.LoadAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(preloadedSnapshot));

        var coord = Substitute.For<ILeafReplayCoordinatorGrain>();
        coord.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(FakeLogEnd.Above(walHead, persistedCheckpoint, preloadedSnapshot)));
        coord.ReadSliceAsync(
                Arg.Any<long>(),
                Arg.Any<long>(),
                Arg.Any<int>(),
                Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>(Array.Empty<CommitLogSliceEntry>()));

        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<ILeafSnapshotStorageGrain>(Arg.Any<Guid>()).Returns(snapshotStub);
        grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(Arg.Any<string>()).Returns(coord);

        var sc = new ServiceCollection();
        sc.AddSingleton(Substitute.For<ICommitLogReader>());
        sc.AddSingleton(Substitute.For<ILeafCursorReporter>());
        if (loggerFactory is not null)
            sc.AddSingleton(loggerFactory);
        if (walStorageProvider is not null)
            sc.AddSingleton(walStorageProvider);
        if (workingSet is not null)
            sc.AddSingleton(workingSet);
        var services = sc.BuildServiceProvider();

        var leafKey = Guid.NewGuid();
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("leaf", leafKey.ToString("N")));
        context.ActivationServices.Returns(services);

        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = "tree-rehydrate";
        state.State.ProjectionCheckpointOffset = persistedCheckpoint;

        var baseOptions = new LatticeOptions { MaterialiserCheckpointInterval = TimeSpan.Zero };
        configureOptions?.Invoke(baseOptions);
        var optionsResolver = TestOptionsResolver.Create(
            baseOptions: baseOptions,
            maxLeafKeys: 128,
            shardCount: 1,
            factory: grainFactory);

        var grain = new BPlusLeafGrain(
            context, state, grainFactory, optionsResolver,
            TestMutationObservers.NoObservers(),
            TestOriginClusterIdResolver.Default());

        return (grain, state, snapshotStub, coord);
    }

    private static LeafSnapshotBlob NewSnapshotBlob(long offset, params (string key, byte[] value)[] rows)
    {
        var list = new List<LeafSnapshotRow>(rows.Length);
        foreach (var (k, v) in rows)
        {
            list.Add(new LeafSnapshotRow(k, new LwwValue<byte[]>
            {
                Value = v,
                Timestamp = HybridLogicalClock.Zero,
            }));
        }
        return new LeafSnapshotBlob
        {
            SnapshotOffset = offset,
            Rows = list,
            CapturedAtTicks = 1L,
        };
    }

    [Test]
    public async Task Activation_rehydrates_cache_from_snapshot_when_offset_exceeds_checkpoint()
    {
        var blob = NewSnapshotBlob(
            offset: 50,
            ("a", new byte[] { 1 }),
            ("b", new byte[] { 2 }));
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: blob,
            persistedCheckpoint: 10,
            walHead: 50);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(50L));
        Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "a", "b" }));
        Assert.That(state.State.ProjectionHash, Is.Null,
            "Digest must be invalidated so the lazy backfill re-folds the canonical full-walk hash.");
    }

    [Test]
    public async Task Activation_hydrates_empty_cache_from_snapshot_older_than_persisted_checkpoint()
    {
        var blob = NewSnapshotBlob(offset: 5, ("a", new byte[] { 1 }));
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: blob,
            persistedCheckpoint: 20,
            walHead: 20);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        // Issue #2278. The cache is empty on a fresh activation, so there is no
        // live cache for the decline to protect. Declining here would not avoid
        // a cache replace - it would force the whole readable WAL window to be
        // replayed instead of loading a blob that already covers a prefix of it.
        // The accept path lowers the checkpoint to exactly what the reloaded
        // cache holds, and the tail replay then covers (5, head].
        Assert.Multiple(() =>
        {
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(5L),
                "the checkpoint must drop to the snapshot offset, because the reloaded cache "
                + "holds only the snapshot's rows and the tail replay resumes from there");
            Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "a" }));
        });
    }

    [Test]
    public async Task Activation_hydrates_empty_cache_from_snapshot_at_equal_offset()
    {
        // Issue #2278, and this is the converged steady state rather than an
        // edge case: a capture stamps the checkpoint it covers, so offset ==
        // checkpoint is exactly where a healthy leaf sits. Declining it left the
        // cache empty, which is precisely the condition step 0.5 of
        // OnActivateAsync reads as "cold" - so the leaf replayed its entire WAL
        // window on every single activation and re-entered the same state, which
        // is why the deployed cold total ran to 2.04 per distinct leaf rather
        // than the 1.00 of a one-time first activation.
        var blob = NewSnapshotBlob(offset: 30, ("a", new byte[] { 1 }));
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: blob,
            persistedCheckpoint: 30,
            walHead: 30);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(30L),
                "an equal-offset snapshot moves the checkpoint nowhere");
            Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "a" }),
                "but it MUST fill the empty cache, or the activation is cold");
        });
    }

    [Test]
    public async Task Activation_still_ignores_snapshot_at_equal_offset_when_the_cache_is_populated()
    {
        // The control for the two tests above, and the preservation of issue
        // #919's original intent. The decline exists to avoid a POINTLESS CACHE
        // REPLACE, so it is still exactly right when there is a populated cache
        // to replace - an upstream seam such as a sibling-at-birth attach having
        // already supplied a coherent anchor. Without this test, widening the
        // accept condition would look indistinguishable from deleting the
        // decline outright.
        var blob = NewSnapshotBlob(offset: 30, ("fromSnapshot", new byte[] { 1 }));
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: blob,
            persistedCheckpoint: 30,
            walHead: 30);

        grain.CacheForTest.StoreRow("fromCache", new LwwValue<byte[]>
        {
            Value = [9],
            Timestamp = new HybridLogicalClock { WallClockTicks = 1, Counter = 0 },
        });

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(30L));
            Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "fromCache" }),
                "the populated cache must survive: the snapshot is genuinely redundant here, "
                + "and replacing it would be the pointless work #919 removed");
        });
    }

    [Test]
    public async Task Activation_no_op_when_no_snapshot_present()
    {
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: null,
            persistedCheckpoint: 5,
            walHead: 5);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        // No snapshot rehydrate and empty cache - the activation-time
        // coherence override drives the WAL replay from -1 locally,
        // but the persisted checkpoint slot is not mutated.
        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(5L));
    }

    [Test]
    public async Task Activation_handles_blob_with_null_rows_collection_defensively()
    {
        // LeafSnapshotBlob.Rows is documented as never-null and
        // defaults to Array.Empty, but the setter is public and a
        // partially-deserialised blob (or a future format-rev) could
        // surface null. The rehydrate path must treat null Rows as
        // an empty row set rather than NPE-ing on the foreach.
        var blob = new LeafSnapshotBlob
        {
            SnapshotOffset = 25,
            Rows = null!,
            CapturedAtTicks = 1L,
        };
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: blob,
            persistedCheckpoint: 10,
            walHead: 25);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        // Checkpoint still advances to the snapshot offset; the cache
        // is empty (no rows were carried) and the digest is invalidated
        // so the lazy backfill recomputes from the empty cache.
        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(25L));
        Assert.That(grain.EntriesForTest, Is.Empty);
        Assert.That(state.State.ProjectionHash, Is.Null);
    }

    [Test]
    public async Task Activation_snapshot_load_failure_fails_the_replay_closed_instead_of_falling_through_to_WAL_replay()
    {
        var snapshotStub = Substitute.For<ILeafSnapshotStorageGrain>();
        snapshotStub.LoadAsync(Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromException<LeafSnapshotBlob?>(new InvalidOperationException("storage transient")));

        var coord = Substitute.For<ILeafReplayCoordinatorGrain>();
        coord.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(10L));
        coord.ReadSliceAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>(Array.Empty<CommitLogSliceEntry>()));

        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<ILeafSnapshotStorageGrain>(Arg.Any<Guid>()).Returns(snapshotStub);
        grainFactory.GetGrain<ILeafReplayCoordinatorGrain>(Arg.Any<string>()).Returns(coord);

        var sc = new ServiceCollection();
        sc.AddSingleton(Substitute.For<ICommitLogReader>());
        sc.AddSingleton(Substitute.For<ILeafCursorReporter>());
        var services = sc.BuildServiceProvider();

        var leafKey = Guid.NewGuid();
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("leaf", leafKey.ToString("N")));
        context.ActivationServices.Returns(services);

        var state = new FakePersistentState<LeafNodeState>();
        state.State.TreeId = "tree-rehydrate";
        state.State.ProjectionCheckpointOffset = 5;

        var optionsResolver = TestOptionsResolver.Create(
            baseOptions: new LatticeOptions { MaterialiserCheckpointInterval = TimeSpan.Zero },
            maxLeafKeys: 128,
            shardCount: 1,
            factory: grainFactory);

        var grain = new BPlusLeafGrain(
            context, state, grainFactory, optionsResolver,
            TestMutationObservers.NoObservers(),
            TestOriginClusterIdResolver.Default());

        // SUPERSEDED BY ISSUE #4450. This pinned the opposite: that a failed
        // load fell through to the cold WAL replay. Under coverage-gated trim
        // the snapshot may be the only durable copy of the prefix it covers, so
        // the replay now fails closed, touches neither the checkpoint nor the
        // WAL, and is retried by the barrier re-arm.
        Assert.ThrowsAsync<LeafSnapshotUnavailableException>(
            async () => await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None));

        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(5L));
        Assert.That(grain.EntriesForTest, Is.Empty);
        await coord.DidNotReceive().ReadSliceAsync(
            Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<CancellationToken>());
    }

    /// <summary>
    /// REGRESSION: pins the cache/checkpoint coherence invariant
    /// required because the leaf entry cache is per-activation only.
    /// Concretely: <c>LeafNodeState.ProjectionCheckpointOffset</c>
    /// is persisted and survives across activations, but the cache
    /// is rebuilt from the WAL on every activation. If activation
    /// trusted the persisted checkpoint when the cache is empty (no
    /// snapshot rehydrated), the WAL replay would read only
    /// <c>(checkpoint, head]</c> and silently drop every offset
    /// <c>&lt;= checkpoint</c>. The contract is therefore: when no
    /// snapshot populated the cache, activation MUST override the
    /// replay-start offset to -1 locally so the entire readable
    /// window is reapplied. The persisted slot is left untouched so
    /// that observers of the checkpoint (digest, snapshot capture
    /// guard, materialiser-lag math) continue to see the pre-restart
    /// value until the replay's normal checkpoint-flush path
    /// re-advances it.
    /// <para>
    /// This test guarantees that property at the activation seam by
    /// observing the head-and-slice read pattern: the coordinator
    /// must be asked for a slice starting from the -1 sentinel
    /// (i.e. fromExclusive=-1, covering offsets [0, head]), not
    /// from the stale persisted checkpoint of 42.
    /// </para>
    /// <para>
    /// EVERY partition is checkpointed at 42. With only the scalar slot set,
    /// partitions 1 to 7 start at the -1 sentinel anyway and the -1 slice
    /// request arrives whether or not the override fires, so the test passed
    /// with the override removed (issue #4433).
    /// </para>
    /// </summary>
    [Test]
    public async Task Activation_replays_from_minus_one_when_cache_starts_empty_and_no_snapshot_rehydrated()
    {
        // Pre-condition: persisted checkpoint claims many offsets
        // have been applied, but the per-activation cache is empty
        // (the post-restart steady state for a leaf with no snapshot).
        var (grain, state, _, coord) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: null,
            persistedCheckpoint: 42,
            walHead: 42);
        state.State.ProjectionCheckpointOffsetAssigned = true;
        state.State.ProjectionCheckpointOffsetsByPartition =
            Enumerable.Repeat(42L, LatticeOptions.DefaultWalPartitions).ToArray();

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        // The persisted slot is NOT mutated by activation - only the
        // local replay-start is overridden. External observers of the
        // checkpoint still see the pre-restart value.
        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(42L),
            "activation must not mutate the persisted checkpoint - the override is local to the replay loop only");

        // The replay loop must have asked the coordinator for a slice
        // starting from the -1 sentinel, covering the full (-1, 42]
        // window. If activation had trusted the persisted checkpoint
        // of 42, the slice request would have been (42, 42] = empty
        // and dropped silently. Every partition is asked for it.
        await coord.Received(LatticeOptions.DefaultWalPartitions).ReadSliceAsync(
            -1L,
            Arg.Any<long>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>());
    }

    /// <summary>
    /// COMPANION INVARIANT: the coherence reset must NOT clobber the
    /// checkpoint when the snapshot rehydrate populated the cache.
    /// In that case the cache and the checkpoint are by construction
    /// in sync at the snapshot offset, and the WAL replay should
    /// cover only the (snapshot, head] suffix.
    /// </summary>
    [Test]
    public async Task Activation_preserves_snapshot_anchored_checkpoint_when_rehydrate_populated_cache()
    {
        var blob = NewSnapshotBlob(
            offset: 50,
            ("a", new byte[] { 1 }),
            ("b", new byte[] { 2 }));
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: blob,
            persistedCheckpoint: 10,
            walHead: 80);

        await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

        // The snapshot anchored the checkpoint at 50; the coherence
        // reset must respect that anchor rather than wiping it back
        // to -1.
        Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(50L));
        Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "a", "b" }));
    }
}
