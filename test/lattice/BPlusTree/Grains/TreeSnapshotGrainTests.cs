using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeSnapshotGrainTests
{
    private const string SourceTreeId = "source-tree";
    private const string DestTreeId = "dest-tree";
    private const int ShardCount = 2;

    private static (TreeSnapshotGrain grain,
                     FakePersistentState<TreeSnapshotState> state,
                     IReminderRegistry reminderRegistry,
                     IGrainFactory grainFactory,
                     IOptionsMonitor<LatticeOptions> optionsMonitor) CreateGrain(
        LatticeOptions? options = null,
        FakePersistentState<TreeSnapshotState>? existingState = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("snapshot", SourceTreeId));
        var grainFactory = Substitute.For<IGrainFactory>();
        var reminderRegistry = Substitute.For<IReminderRegistry>();
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        options ??= new LatticeOptions();
        optionsMonitor.Get(Arg.Any<string>()).Returns(options);
        var state = existingState ?? new FakePersistentState<TreeSnapshotState>();

        // Setup default mocks.
        var compaction = Substitute.For<ITombstoneCompactionGrain>();
        grainFactory.GetGrain<ITombstoneCompactionGrain>(Arg.Any<string>()).Returns(compaction);

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.ExistsAsync(Arg.Any<string>()).Returns(false);
        registry.RegisterAndGetEntryAsync(Arg.Any<string>(), Arg.Any<TreeRegistryEntry?>())
            .Returns(c => Task.FromResult<(bool, TreeRegistryEntry?)>((true, c.ArgAt<TreeRegistryEntry?>(1))));
        registry.GetEntryAsync(Arg.Any<string>()).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = ShardCount,
            }));
        var optionsResolver = TestOptionsResolver.ForFactory(grainFactory, options);

        var grain = new TreeSnapshotGrain(
            context, grainFactory, reminderRegistry, optionsMonitor, optionsResolver,
            new LoggerFactory().CreateLogger<TreeSnapshotGrain>(), state);
        return (grain, state, reminderRegistry, grainFactory, optionsMonitor);
    }

    /// <summary>
    /// The key the bounded online copy resumes at when it parks before the
    /// source leaf at <paramref name="leafIndex"/>. Mirrors the rig's key
    /// layout: leaf <c>i</c> owns <c>[k{i}, k{i+1})</c>.
    /// </summary>
    private static string SnapshotLeafResumeKey(int leafIndex) => $"k{leafIndex:D4}";

    private static void SetupShardForSnapshot(
        IGrainFactory grainFactory,
        string treeId,
        int shardIndex,
        Dictionary<string, byte[]>? liveEntries = null,
        params GrainId[] leafIds)
    {
        var shardRoot = Substitute.For<IShardRootGrain>();
        grainFactory.GetGrain<IShardRootGrain>($"{treeId}/{shardIndex}")
            .Returns(shardRoot);

        if (leafIds.Length == 0)
        {
            shardRoot.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(null));
            shardRoot.GetLeafIdForKeyAsync(Arg.Any<string?>()).Returns(Task.FromResult<GrainId?>(null));
            return;
        }

        shardRoot.GetLeftmostLeafIdAsync()
            .Returns(Task.FromResult<GrainId?>(leafIds[0]));

        // The bounded online copy resumes by KEY, so the rig models the source's
        // key-routed descent alongside its sibling chain.
        shardRoot.GetLeafIdForKeyAsync(null).Returns(Task.FromResult<GrainId?>(leafIds[0]));

        var allEntries = liveEntries ?? new Dictionary<string, byte[]>();
        var entriesPerLeaf = SplitEntries(allEntries, leafIds.Length);

        for (int i = 0; i < leafIds.Length; i++)
        {
            var leafMock = LeafSubstituteCombinedCalls.CreateComposed();
            grainFactory.GetGrain<IBPlusLeafGrain>(leafIds[i]).Returns(leafMock);

            // snapshot TTL preservation: snapshot now drains raw LwwValue
            // entries via GetLiveRawEntriesAsync. Stub the raw method so tests
            // exercise the new snapshot path.
            var rawPerLeaf = new List<LwwEntry>(entriesPerLeaf[i].Count);
            foreach (var kvp in entriesPerLeaf[i])
            {
                var hlc = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks, Counter = 0 };
                rawPerLeaf.Add(new LwwEntry(kvp.Key, LwwValue<byte[]>.Create(kvp.Value, hlc)));
            }
            leafMock.Separate().GetLiveRawEntriesAsync().Returns(Task.FromResult(rawPerLeaf));
            leafMock.GetLiveEntriesAsync().Returns(Task.FromResult(entriesPerLeaf[i]));

            // An online snapshot sweeps each source leaf's prepared saga buckets
            // before it copies (issue #4455); a leaf with none answers empty.
            leafMock.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(Task.FromResult(new List<PendingMutationSnapshot>()));

            leafMock.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
            {
                LowKeyInclusive = SnapshotLeafResumeKey(i),
                HighKeyExclusive = i + 1 < leafIds.Length ? SnapshotLeafResumeKey(i + 1) : null,
            }));
            shardRoot.GetLeafIdForKeyAsync(SnapshotLeafResumeKey(i))
                .Returns(Task.FromResult<GrainId?>(leafIds[i]));

            var nextId = i + 1 < leafIds.Length ? (GrainId?)leafIds[i + 1] : null;
            leafMock.GetNextSiblingAsync().Returns(Task.FromResult(nextId));
        }
    }

    private static Dictionary<string, byte[]>[] SplitEntries(
        Dictionary<string, byte[]> entries, int count)
    {
        var result = new Dictionary<string, byte[]>[count];
        for (int i = 0; i < count; i++)
            result[i] = new Dictionary<string, byte[]>();

        int idx = 0;
        foreach (var kvp in entries)
        {
            result[idx % count][kvp.Key] = kvp.Value;
            idx++;
        }
        return result;
    }

    private static void SetupShardMocks(IGrainFactory grainFactory, string treeId)
    {
        for (int i = 0; i < ShardCount; i++)
        {
            var shard = Substitute.For<IShardRootGrain>();
            grainFactory.GetGrain<IShardRootGrain>($"{treeId}/{i}").Returns(shard);
        }
    }

    private static void SetupKeepalive(IReminderRegistry reminderRegistry)
    {
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "snapshot-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));
    }

    // --- SnapshotAsync validation ---

    [Test]
    public void SnapshotAsync_throws_when_destination_is_source()
    {
        var (grain, _, _, grainFactory, _) = CreateGrain();
        SetupShardMocks(grainFactory, SourceTreeId);

        Assert.ThrowsAsync<ArgumentException>(
            () => grain.SnapshotAsync(SourceTreeId, SnapshotMode.Offline));
    }

    [Test]
    public void SnapshotAsync_throws_when_destination_is_system_tree()
    {
        var (grain, _, _, grainFactory, _) = CreateGrain();

        Assert.ThrowsAsync<ArgumentException>(
            () => grain.SnapshotAsync("_lattice_reserved", SnapshotMode.Offline));
    }

    [Test]
    public async Task SnapshotAsync_throws_when_destination_exists()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var registry = grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        registry.RegisterAndGetEntryAsync(DestTreeId, Arg.Any<TreeRegistryEntry?>())
            .Returns(Task.FromResult<(bool, TreeRegistryEntry?)>((false, new TreeRegistryEntry())));

        var thrown = Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.SnapshotAsync(DestTreeId, SnapshotMode.Offline));

        Assert.That(thrown!.Message, Does.Contain("already exists"));
        Assert.That(state.State.InProgress, Is.False, "A refused destination must not mutate snapshot state.");
        Assert.That(state.WriteCount, Is.Zero);
        await registry.DidNotReceive().ExistsAsync(Arg.Any<string>());
        await registry.DidNotReceive().RegisterAsync(Arg.Any<string>(), Arg.Any<TreeRegistryEntry?>());
    }

    [Test]
    public async Task SnapshotAsync_idempotent_with_same_parameters()
    {
        var (grain, state, _, _, _) = CreateGrain();

        state.State.InProgress = true;
        state.State.DestinationTreeId = DestTreeId;
        state.State.Mode = SnapshotMode.Offline;

        await grain.SnapshotAsync(DestTreeId, SnapshotMode.Offline);

        // Idempotent call must leave the in-progress marker unchanged.
        Assert.That(state.State.InProgress, Is.True);
        Assert.That(state.State.DestinationTreeId, Is.EqualTo(DestTreeId));
        Assert.That(state.State.Mode, Is.EqualTo(SnapshotMode.Offline));
    }

    [Test]
    public void SnapshotAsync_throws_when_in_progress_with_different_parameters()
    {
        var (grain, state, _, _, _) = CreateGrain();

        state.State.InProgress = true;
        state.State.DestinationTreeId = "other-tree";
        state.State.Mode = SnapshotMode.Offline;

        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.SnapshotAsync(DestTreeId, SnapshotMode.Offline));
    }

    [Test]
    public void SnapshotAsync_throws_on_null_destination()
    {
        var (grain, _, _, _, _) = CreateGrain();
        Assert.ThrowsAsync<ArgumentNullException>(
            () => grain.SnapshotAsync(null!, SnapshotMode.Offline));
    }

    [Test]
    public void SnapshotAsync_throws_on_invalid_maxLeafKeys()
    {
        var (grain, _, _, _, _) = CreateGrain();
        Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => grain.SnapshotAsync(DestTreeId, SnapshotMode.Offline, maxLeafKeys: 1));
    }

    [Test]
    public void SnapshotAsync_throws_on_invalid_maxInternalChildren()
    {
        var (grain, _, _, _, _) = CreateGrain();
        Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => grain.SnapshotAsync(DestTreeId, SnapshotMode.Offline, maxInternalChildren: 2));
    }

    // --- Initiate ---

    [Test]
    public async Task Offline_snapshot_marks_source_shards_deleted()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SetupShardMocks(grainFactory, SourceTreeId);
        SetupShardMocks(grainFactory, DestTreeId);

        await grain.InitiateSnapshotStateAsync(DestTreeId, SnapshotMode.Offline, ShardCount);
        await grain.LockSourceShardsAsync();

        for (int i = 0; i < ShardCount; i++)
        {
            await grainFactory.GetGrain<IShardRootGrain>($"{SourceTreeId}/{i}")
                .Received(1).MarkDeletedAsync();
        }
    }

    [Test]
    public async Task Online_snapshot_does_not_mark_source_shards_deleted()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SetupShardMocks(grainFactory, SourceTreeId);
        SetupShardMocks(grainFactory, DestTreeId);

        await grain.InitiateSnapshotStateAsync(DestTreeId, SnapshotMode.Online, ShardCount);

        Assert.That(state.State.Phase, Is.EqualTo(SnapshotPhase.ShadowBegin));
        for (int i = 0; i < ShardCount; i++)
        {
            await grainFactory.GetGrain<IShardRootGrain>($"{SourceTreeId}/{i}")
                .DidNotReceive().MarkDeletedAsync();
        }
    }

    [Test]
    public async Task Initiate_persists_snapshot_intent()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SetupShardMocks(grainFactory, SourceTreeId);

        await grain.InitiateSnapshotStateAsync(DestTreeId, SnapshotMode.Online, ShardCount,
            maxLeafKeys: 256, maxInternalChildren: 64);

        Assert.That(state.State.InProgress, Is.True);
        Assert.That(state.State.DestinationTreeId, Is.EqualTo(DestTreeId));
        Assert.That(state.State.Mode, Is.EqualTo(SnapshotMode.Online));
        Assert.That(state.State.ShardCount, Is.EqualTo(ShardCount));
        Assert.That(state.State.OperationId, Is.Not.Null.And.Not.Empty);
        Assert.That(state.State.Phase, Is.EqualTo(SnapshotPhase.ShadowBegin));
        Assert.That(state.State.MaxLeafKeys, Is.EqualTo(256));
        Assert.That(state.State.MaxInternalChildren, Is.EqualTo(64));
    }

    [Test]
    public async Task Initiate_registers_destination_in_registry()
    {
        var (grain, _, _, grainFactory, _) = CreateGrain();
        SetupShardMocks(grainFactory, SourceTreeId);
        var registry = grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);

        await grain.InitiateSnapshotStateAsync(DestTreeId, SnapshotMode.Online, ShardCount, 256, 64);

        await registry.Received(1).RegisterAsync(DestTreeId, Arg.Is<TreeRegistryEntry>(e =>
            e.MaxLeafKeys == 256 && e.MaxInternalChildren == 64));
    }

}
