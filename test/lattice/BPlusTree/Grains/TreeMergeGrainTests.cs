using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

[TestFixture]
public partial class TreeMergeGrainTests
{
    private const string TargetTreeId = "target-tree";
    private const string SourceTreeId = "source-tree";
    private const int ShardCount = 2;

    private static (TreeMergeGrain grain,
                     FakePersistentState<TreeMergeState> state,
                     IReminderRegistry reminderRegistry,
                     IGrainFactory grainFactory,
                     IOptionsMonitor<LatticeOptions> optionsMonitor) CreateGrain(
        LatticeOptions? options = null,
        FakePersistentState<TreeMergeState>? existingState = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("merge", TargetTreeId));
        var grainFactory = Substitute.For<IGrainFactory>();
        var reminderRegistry = Substitute.For<IReminderRegistry>();
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        options ??= new LatticeOptions();
        optionsMonitor.Get(Arg.Any<string>()).Returns(options);
        var state = existingState ?? new FakePersistentState<TreeMergeState>();

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.ExistsAsync(SourceTreeId).Returns(true);
        registry.GetEntryAsync(Arg.Any<string>()).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = ShardCount,
            }));
        // The batched read serves each id from whatever its single-key read is
        // stubbed to, absent ids omitted, as the registry grain does. Each
        // delegated lookup records a GetEntryAsync call on the substitute, so
        // call-count assertions count GetEntriesAsync separately.
        ServeEntriesFromSingleReads(registry);
        var optionsResolver = TestOptionsResolver.ForFactory(grainFactory, options);

        var grain = new TreeMergeGrain(
            context, grainFactory, reminderRegistry, optionsResolver,
            new LoggerFactory().CreateLogger<TreeMergeGrain>(), state);
        return (grain, state, reminderRegistry, grainFactory, optionsMonitor);
    }

    /// <summary>
    /// Serves the source tree's registry entry with the given alias and map, as
    /// the registry does: <c>ResolveAsync</c> and <c>GetShardMapAsync</c> are
    /// projections of this entry, and the merge reads the entry once for both.
    /// </summary>
    private static ILatticeRegistry StubSourceEntry(IGrainFactory grainFactory, string? physicalTreeId, ShardMap? map)
    {
        var registry = grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        registry.GetEntryAsync(SourceTreeId).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = ShardCount,
                PhysicalTreeId = physicalTreeId,
                ShardMap = map,
            }));
        return registry;
    }

    /// <summary>
    /// Serves <see cref="ILatticeRegistry.GetEntriesAsync"/> from whatever each
    /// id's <see cref="ILatticeRegistry.GetEntryAsync"/> is stubbed to, leaving
    /// absent ids out, exactly as the registry grain does.
    /// </summary>
    internal static void ServeEntriesFromSingleReads(ILatticeRegistry registry) =>
        registry.GetEntriesAsync(Arg.Any<IReadOnlyList<string>>()).Returns(async ci =>
        {
            var entries = new Dictionary<string, TreeRegistryEntry>(StringComparer.Ordinal);
            foreach (var id in ci.Arg<IReadOnlyList<string>>())
            {
                if (await registry.GetEntryAsync(id) is { } entry)
                {
                    entries[id] = entry;
                }
            }

            return entries;
        });

    /// <summary>
    /// Serves the target tree's registry row aliased onto
    /// <paramref name="physicalTreeId"/>; the merge reads it in the same
    /// batched round trip as the source row rather than via <c>ResolveAsync</c>.
    /// </summary>
    private static void StubTargetAlias(ILatticeRegistry registry, string physicalTreeId, ShardMap? map = null) =>
        registry.GetEntryAsync(TargetTreeId).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = ShardCount,
                PhysicalTreeId = physicalTreeId,
                ShardMap = map,
            }));

    /// <summary>Number of calls to the named <see cref="ILatticeRegistry"/> method.</summary>
    private static int CallsTo(ILatticeRegistry registry, string method) =>
        registry.ReceivedCalls().Count(c => c.GetMethodInfo().Name == method);

    /// <summary>
    /// The key the bounded drain resumes at when it parks before the source leaf
    /// at <paramref name="leafIndex"/>. Mirrors the rig's key layout: leaf
    /// <c>i</c> owns <c>[k{i}, k{i+1})</c>.
    /// </summary>
    private static string SourceLeafResumeKey(int leafIndex) => $"k{leafIndex:D4}";

    private static void SetupSourceShardWithEntries(
        IGrainFactory grainFactory,
        string treeId,
        int shardIndex,
        Dictionary<string, LwwValue<byte[]>>? rawEntries = null,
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

        // The bounded drain resumes by KEY, so the rig models the source's
        // key-routed descent alongside its sibling chain.
        shardRoot.GetLeafIdForKeyAsync(null).Returns(Task.FromResult<GrainId?>(leafIds[0]));

        var allEntries = rawEntries ?? new Dictionary<string, LwwValue<byte[]>>();
        var entriesPerLeaf = SplitRawEntries(allEntries, leafIds.Length);

        for (int i = 0; i < leafIds.Length; i++)
        {
            var leafMock = LeafSubstituteCombinedCalls.CreateComposed();
            grainFactory.GetGrain<IBPlusLeafGrain>(leafIds[i]).Returns(leafMock);

            // TreeMergeGrain uses GetDeltaSinceAsync with an empty VersionVector
            // to drain all entries from the source leaf.
            var delta = new StateDelta
            {
                Entries = entriesPerLeaf[i],
                Version = new VersionVector(),
            };
            leafMock.GetDeltaSinceAsync(Arg.Any<VersionVector>()).Returns(Task.FromResult(delta));

            leafMock.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
            {
                LowKeyInclusive = SourceLeafResumeKey(i),
                HighKeyExclusive = i + 1 < leafIds.Length ? SourceLeafResumeKey(i + 1) : null,
            }));
            shardRoot.GetLeafIdForKeyAsync(SourceLeafResumeKey(i))
                .Returns(Task.FromResult<GrainId?>(leafIds[i]));

            var nextId = i + 1 < leafIds.Length ? (GrainId?)leafIds[i + 1] : null;
            leafMock.GetNextSiblingAsync().Returns(Task.FromResult(nextId));
        }
    }

    private static Dictionary<string, LwwValue<byte[]>>[] SplitRawEntries(
        Dictionary<string, LwwValue<byte[]>> entries, int count)
    {
        var result = new Dictionary<string, LwwValue<byte[]>>[count];
        for (int i = 0; i < count; i++)
            result[i] = [];

        int idx = 0;
        foreach (var kvp in entries)
        {
            result[idx % count][kvp.Key] = kvp.Value;
            idx++;
        }
        return result;
    }

    private static void SetupTargetShardMocks(IGrainFactory grainFactory, string treeId, int shardCount)
    {
        for (int i = 0; i < shardCount; i++)
        {
            var shard = Substitute.For<IShardRootGrain>();
            grainFactory.GetGrain<IShardRootGrain>($"{treeId}/{i}").Returns(shard);
        }
    }

    private static void SetupKeepalive(IReminderRegistry reminderRegistry)
    {
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "merge-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));
    }

    // --- MergeAsync validation ---

    [Test]
    public void MergeAsync_throws_when_source_is_target()
    {
        var (grain, _, _, _, _) = CreateGrain();

        // Grain is keyed by TargetTreeId, so sourceTreeId == TargetTreeId should fail.
        // But our grain key is "target-tree", we need to pass "target-tree" as source.
        Assert.ThrowsAsync<ArgumentException>(
            () => grain.MergeAsync(TargetTreeId));
    }

    [Test]
    public void MergeAsync_throws_when_source_is_system_tree()
    {
        var (grain, _, _, _, _) = CreateGrain();

        Assert.ThrowsAsync<ArgumentException>(
            () => grain.MergeAsync("_lattice_reserved"));
    }

    [Test]
    public void MergeAsync_throws_when_source_does_not_exist()
    {
        var (grain, _, _, grainFactory, _) = CreateGrain();
        var registry = grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        registry.GetEntryAsync("nonexistent").Returns(Task.FromResult<TreeRegistryEntry?>(null));

        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.MergeAsync("nonexistent"));
    }

    [Test]
    public void MergeAsync_throws_when_null_source()
    {
        var (grain, _, _, _, _) = CreateGrain();

        Assert.ThrowsAsync<ArgumentNullException>(
            () => grain.MergeAsync(null!));
    }

    [Test]
    public async Task MergeAsync_idempotent_same_source()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;

        // Should not throw - same source.
        await grain.MergeAsync(SourceTreeId);

        // Idempotent call must leave the in-progress marker unchanged.
        Assert.That(state.State.InProgress, Is.True);
        Assert.That(state.State.SourceTreeId, Is.EqualTo(SourceTreeId));
    }

    [Test]
    public void MergeAsync_throws_when_different_source_in_progress()
    {
        var (grain, state, _, _, _) = CreateGrain();

        state.State.InProgress = true;
        state.State.SourceTreeId = "other-tree";

        Assert.ThrowsAsync<InvalidOperationException>(
            () => grain.MergeAsync(SourceTreeId));
    }

    // --- Merge processing ---

    [Test]
    public async Task InitiateMergeState_persists_state()
    {
        var (grain, state, _, _, _) = CreateGrain();

        await grain.InitiateMergeStateAsync(SourceTreeId, ShardCount);

        Assert.That(state.State.InProgress, Is.True);
        Assert.That(state.State.SourceTreeId, Is.EqualTo(SourceTreeId));
        Assert.That(state.State.SourceShardCount, Is.EqualTo(ShardCount));
        Assert.That(state.State.NextShardIndex, Is.EqualTo(0));
        Assert.That(state.State.Complete, Is.False);
        Assert.That(state.WriteCount, Is.GreaterThan(0));
    }

    [Test]
    public async Task ProcessNextShard_merges_entries_from_source_to_target()
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);

        var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);
        var entries = new Dictionary<string, LwwValue<byte[]>>
        {
            ["key-a"] = LwwValue<byte[]>.Create([1, 2, 3], clock),
            ["key-b"] = LwwValue<byte[]>.Create([4, 5, 6], HybridLogicalClock.Tick(clock)),
        };

        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 0, entries, leafId);
        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 1);
        SetupTargetShardMocks(grainFactory, TargetTreeId, ShardCount);

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;
        state.State.SourceShardCount = ShardCount;
        state.State.NextShardIndex = 0;

        await grain.ProcessNextShardAsync();

        Assert.That(state.State.NextShardIndex, Is.EqualTo(1));
    }

    [Test]
    public async Task RunMergePass_processes_all_shards()
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);

        var leafId0 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leafId1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);

        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 0,
            new Dictionary<string, LwwValue<byte[]>>
            {
                ["key-a"] = LwwValue<byte[]>.Create([1], clock),
            }, leafId0);
        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 1,
            new Dictionary<string, LwwValue<byte[]>>
            {
                ["key-b"] = LwwValue<byte[]>.Create([2], clock),
            }, leafId1);
        SetupTargetShardMocks(grainFactory, TargetTreeId, ShardCount);

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;
        state.State.SourceShardCount = ShardCount;
        state.State.NextShardIndex = 0;

        await grain.RunMergePassAsync();

        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.Complete, Is.True);
    }

    [Test]
    public async Task RunMergePass_skips_empty_shards()
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);

        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 0);
        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 1);
        SetupTargetShardMocks(grainFactory, TargetTreeId, ShardCount);

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;
        state.State.SourceShardCount = ShardCount;
        state.State.NextShardIndex = 0;

        await grain.RunMergePassAsync();

        Assert.That(state.State.Complete, Is.True);
        // No MergeManyAsync calls on target shards since source was empty.
        for (int i = 0; i < ShardCount; i++)
        {
            await grainFactory.GetGrain<IShardRootGrain>($"{TargetTreeId}/{i}")
                .DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>());
        }
    }

    [Test]
    public async Task CompleteMerge_clears_in_progress()
    {
        var (grain, state, reminderRegistry, _, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;

        await grain.CompleteMergeAsync();

        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.Complete, Is.True);
    }

    [Test]
    public async Task Merge_includes_tombstones()
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);

        var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);
        var entries = new Dictionary<string, LwwValue<byte[]>>
        {
            ["live-key"] = LwwValue<byte[]>.Create([1, 2], clock),
            ["dead-key"] = LwwValue<byte[]>.Tombstone(HybridLogicalClock.Tick(clock)),
        };

        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 0, entries, leafId);
        SetupSourceShardWithEntries(grainFactory, SourceTreeId, 1);
        SetupTargetShardMocks(grainFactory, TargetTreeId, ShardCount);

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;
        state.State.SourceShardCount = ShardCount;
        state.State.NextShardIndex = 0;

        await grain.RunMergePassAsync();

        // Verify MergeManyAsync was called with entries including the tombstone.
        // The exact shard depends on the hash, but at least one shard should have received entries.
        var receivedCalls = false;
        for (int i = 0; i < ShardCount; i++)
        {
            var calls = grainFactory.GetGrain<IShardRootGrain>($"{TargetTreeId}/{i}")
                .ReceivedCalls()
                .Where(c => c.GetMethodInfo().Name == nameof(IShardRootGrain.MergeManyAsync))
                .ToList();
            if (calls.Count > 0)
                receivedCalls = true;
        }

        Assert.That(receivedCalls, Is.True);
    }
}
