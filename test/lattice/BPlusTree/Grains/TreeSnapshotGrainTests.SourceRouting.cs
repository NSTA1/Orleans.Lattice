using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A standalone snapshot copies by one shard map from start to end (issue #6995): it waits for
/// migrations that can still change the map, takes over the map they leave, and fails when the
/// map changed under it all the same.
/// </summary>
public partial class TreeSnapshotGrainTests
{
    private static ShardMap MapOf(long version, params int[] owners)
    {
        var slots = new int[LatticeConstants.DefaultVirtualShardCount];
        for (var i = 0; i < slots.Length; i++) slots[i] = owners[i % owners.Length];
        return new ShardMap { Slots = slots, Version = version };
    }

    private static void SetSourceMap(IGrainFactory factory, ShardMap map, params ShardMap[] then) =>
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetEntryAsync(SourceTreeId)
            .Returns(Row(map), [.. then.Select(Row)]);

    private static Task<TreeRegistryEntry?> Row(ShardMap map) =>
        Task.FromResult<TreeRegistryEntry?>(new TreeRegistryEntry { ShardCount = ShardCount, ShardMap = map });

    private static IShardRootGrain SourceShard(IGrainFactory factory, int index) =>
        factory.GetGrain<IShardRootGrain>($"{SourceTreeId}/{index}");

    /// <summary>A standalone snapshot in its first phase that copies by <paramref name="saved"/>.</summary>
    private static (TreeSnapshotGrain Grain, FakePersistentState<TreeSnapshotState> State, IGrainFactory Factory)
        CreateStandaloneSnapshot(SnapshotMode mode, ShardMap saved)
    {
        var (grain, state, factory) = CreatePacedOfflineSnapshot(4);
        state.State.ShardCount = ShardCount;
        state.State.Mode = mode;
        state.State.Phase = mode == SnapshotMode.Online ? SnapshotPhase.ShadowBegin : SnapshotPhase.Lock;
        state.State.ReleasesShadowForwardOnCompletion = true;
        state.State.LogicalTreeId = SourceTreeId;
        state.State.SourceShardMap = saved;
        state.State.ShardIndices = RoutedShardIndices.Resolve(ShardCount, saved);
        SetSourceMap(factory, saved);
        return (grain, state, factory);
    }

    [TestCase(SnapshotMode.Online)]
    [TestCase(SnapshotMode.Offline)]
    public async Task A_snapshot_touches_no_shard_while_a_shard_its_map_routes_to_is_migrating(SnapshotMode mode)
    {
        var (grain, state, factory) = CreateStandaloneSnapshot(mode, MapOf(1, 0, 1));
        SourceShard(factory, 1).IsSplittingAsync().Returns(true);

        await grain.ProcessPhaseTickAsync();
        await grain.ProcessPhaseTickAsync();

        await SourceShard(factory, 0).DidNotReceiveWithAnyArgs().BeginShadowForwardAsync(default!, default!, default!);
        await SourceShard(factory, 0).DidNotReceive().MarkDeletedAsync();
        await factory.GetGrain<ITreeShardSplitGrain>($"{SourceTreeId}/1").Received().EnsureDrivenAsync();
        await factory.GetGrain<ITreeShardConsolidationGrain>($"{SourceTreeId}/1").Received().EnsureDrivenAsync();
        Assert.Multiple(() =>
        {
            Assert.That(state.State.InProgress, Is.True);
            Assert.That(state.State.FailedTicks, Is.Zero, "waiting is not a failed attempt");
            Assert.That(state.State.MigrationWaitStartedTicks, Is.Not.Null);
        });

        SourceShard(factory, 1).IsSplittingAsync().Returns(false);
        for (var i = 0; i < 5 && state.State.InProgress; i++) await grain.ProcessPhaseTickAsync();

        Assert.That(state.State.Complete, Is.True, state.State.FailureReason);
    }

    [Test]
    public async Task A_snapshot_does_not_wait_for_a_shard_a_fold_has_emptied()
    {
        // The fold keeps this record open until the snapshot ends, so waiting for it would never end.
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Online, MapOf(2, 0));
        SourceShard(factory, 1).IsSplittingAsync().Returns(true);

        for (var i = 0; i < 5 && state.State.InProgress; i++) await grain.ProcessPhaseTickAsync();

        Assert.That(state.State.Complete, Is.True, state.State.FailureReason);
    }

    [Test]
    public async Task A_snapshot_asks_the_shards_of_the_map_it_reads_after_a_change()
    {
        // The map gains shard 3 between the two reads of the first step, and shard 3 is migrating too.
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Online, MapOf(1, 0, 1));
        SetSourceMap(factory, MapOf(1, 0, 1), MapOf(2, 0, 3));
        SourceShard(factory, 3).IsSplittingAsync().Returns(true);

        await grain.ProcessPhaseTickAsync();

        await SourceShard(factory, 0).DidNotReceiveWithAnyArgs().BeginShadowForwardAsync(default!, default!, default!);
        Assert.That(state.State.MigrationWaitStartedTicks, Is.Not.Null);
    }

    [Test]
    public async Task A_snapshot_takes_over_the_map_a_migration_left_and_redirects_routers_of_the_destination()
    {
        var after = MapOf(2, 0, 3);
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Online, MapOf(1, 0, 1));
        SetSourceMap(factory, after);

        await grain.RunSnapshotPassAsync();

        var registry = factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var oldOwner = factory.GetGrain<IShardRootGrain>($"{DestTreeId}/1");
        var newOwner = SourceShard(factory, 3);
        Received.InOrder(() =>
        {
            oldOwner.FenceMovedSlotsAsync(
                Arg.Is<int[]>(slots => slots.Length == after.Slots.Length / 2),
                Arg.Is<int[]>(owners => owners.All(owner => owner == 3)), after.Slots.Length);
            registry.SetShardMapAsync(DestTreeId, Arg.Is<ShardMap>(m => m.Slots.SequenceEqual(after.Slots) && !ReferenceEquals(m, after)));
            newOwner.BeginShadowForwardAsync(DestTreeId, Arg.Any<string>(), Arg.Any<string>());
        });
        Assert.That(state.State.Complete, Is.True, state.State.FailureReason);
    }

    [Test]
    public async Task A_snapshot_that_waited_too_long_fails_and_says_what_to_do()
    {
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Online, MapOf(1, 0, 1));
        SourceShard(factory, 1).IsSplittingAsync().Returns(true);
        state.State.MigrationWaitStartedTicks = (DateTime.UtcNow - TreeSnapshotGrain.MaxMigrationWait - TimeSpan.FromMinutes(1)).Ticks;

        await grain.ProcessPhaseTickAsync();

        await SourceShard(factory, 0).DidNotReceiveWithAnyArgs().BeginShadowForwardAsync(default!, default!, default!);
        Assert.Multiple(() =>
        {
            Assert.That(state.State.InProgress, Is.False);
            Assert.That(state.State.Complete, Is.False);
            Assert.That(state.State.FailureReason, Does.Contain("shard 1").And.Contain("Delete and purge the destination tree"));
        });
    }

    [Test]
    public async Task An_online_snapshot_fails_when_the_map_changed_under_it()
    {
        // What a migration on a silo of an earlier version does: it asks no snapshot.
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Online, MapOf(1, 0, 1));
        state.State.Phase = SnapshotPhase.Copy;
        state.State.NextShardIndex = state.State.ShardIndices!.Length;
        var released = false;
        SourceShard(factory, 0).When(s => s.ClearShadowForwardAsync(Arg.Any<string>())).Do(_ => released = true);
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetEntryAsync(SourceTreeId)
            .Returns(_ => Row(released ? MapOf(2, 0, 3) : MapOf(1, 0, 1)));

        await grain.CompleteSnapshotAsync();

        Assert.Multiple(() =>
        {
            Assert.That(state.State.InProgress, Is.False);
            Assert.That(state.State.Complete, Is.False, "the map must be read after the mirroring has stopped");
            Assert.That(state.State.FailureReason, Does.Contain("may lack writes").And.Contain("Delete and purge the destination tree"));
        });
    }

    [Test]
    public async Task An_offline_snapshot_fails_when_a_shard_gave_up_slots_before_it_was_locked()
    {
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Offline, MapOf(1, 0, 1));
        state.State.Phase = SnapshotPhase.Copy;
        SetSourceMap(factory, MapOf(2, 3, 1));

        await grain.RunSnapshotPassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(state.State.Complete, Is.False);
            Assert.That(state.State.FailureReason, Does.Contain("may lack writes"));
        });
        await SourceShard(factory, 0).Received().UnmarkDeletedAsync();
        await SourceShard(factory, 1).Received().UnmarkDeletedAsync();
    }

    [Test]
    public async Task An_offline_snapshot_is_good_although_a_shard_gave_up_slots_after_it_was_unlocked()
    {
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Offline, MapOf(1, 0, 1));
        state.State.Phase = SnapshotPhase.Copy;
        var unlocked = false;
        SourceShard(factory, 0).When(s => s.UnmarkDeletedAsync()).Do(_ => unlocked = true);
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetEntryAsync(SourceTreeId)
            .Returns(_ => Row(unlocked ? MapOf(2, 3, 1) : MapOf(1, 0, 1)));

        await grain.RunSnapshotPassAsync();

        Assert.That(state.State.Complete, Is.True, state.State.FailureReason);
    }

    [Test]
    public async Task A_snapshot_that_a_resize_drives_neither_waits_nor_compares()
    {
        var (grain, state, factory) = CreateStandaloneSnapshot(SnapshotMode.Online, MapOf(1, 0, 1));
        state.State.ReleasesShadowForwardOnCompletion = false;
        SetSourceMap(factory, MapOf(2, 0, 3));
        SourceShard(factory, 1).IsSplittingAsync().Returns(true);

        await grain.RunSnapshotPassAsync();

        Assert.That(state.State.Complete, Is.True);
    }

    [Test]
    public async Task Asking_a_snapshot_that_nothing_drives_restarts_it()
    {
        var (grain, state, reminders, _, _) = CreateGrain();
        Assert.That(await grain.IsIdleAsync(), Is.True);
        await reminders.DidNotReceiveWithAnyArgs().RegisterOrUpdateReminder(default, default!, default, default);

        state.State.InProgress = true;
        Assert.That(await grain.IsIdleAsync(), Is.False);

        await reminders.Received(1).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(), "snapshot-keepalive", Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>());
    }
}