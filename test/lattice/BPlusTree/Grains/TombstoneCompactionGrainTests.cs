using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TombstoneCompactionGrainTests
{
    private const string TreeId = "test-tree";
    private const int ShardCount = 2;

    private static (TombstoneCompactionGrain grain,
                     FakePersistentState<TombstoneCompactionState> state,
                     IReminderRegistry reminderRegistry,
                     IGrainFactory grainFactory,
                     IOptionsMonitor<LatticeOptions> optionsMonitor) CreateGrain(
        LatticeOptions? options = null,
        FakePersistentState<TombstoneCompactionState>? existingState = null,
        IServiceProvider? activationServices = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("compaction", TreeId));
        if (activationServices is not null)
        {
            context.ActivationServices.Returns(activationServices);
        }
        var grainFactory = Substitute.For<IGrainFactory>();
        var reminderRegistry = Substitute.For<IReminderRegistry>();

        // A fresh reminder table holds no compaction reminder. Left unstubbed,
        // NSubstitute would answer GetReminder with an auto-created reminder, and
        // EnsureReminderAsync registers only when the reminder is absent (issue
        // #3592), so every test would silently see a pre-existing schedule.
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "tombstone-compaction")
            .Returns(Task.FromResult<IGrainReminder?>(null));
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        options ??= new LatticeOptions
        {
            TombstoneGracePeriod = TimeSpan.FromHours(24)
        };
        optionsMonitor.Get(Arg.Any<string>()).Returns(options);
        var state = existingState ?? new FakePersistentState<TombstoneCompactionState>();

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.GetEntryAsync(Arg.Any<string>()).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = ShardCount,
            }));
        var optionsResolver = TestOptionsResolver.ForFactory(grainFactory, options);

        var grain = new TombstoneCompactionGrain(
            context, grainFactory, reminderRegistry, optionsMonitor, optionsResolver,
            new LoggerFactory().CreateLogger<TombstoneCompactionGrain>(), state);
        return (grain, state, reminderRegistry, grainFactory, optionsMonitor);
    }

    /// <summary>
    /// Replaces the registry with one serving the tree's entry carrying the given
    /// alias and map, as the registry does: <c>ResolveAsync</c> and
    /// <c>GetShardMapAsync</c> are projections of this entry, and compaction
    /// reads the entry once for both.
    /// </summary>
    private static ILatticeRegistry StubRegistryEntry(IGrainFactory grainFactory, string? physicalTreeId, ShardMap? map)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntryAsync(Arg.Any<string>()).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = ShardCount,
                PhysicalTreeId = physicalTreeId,
                ShardMap = map,
            }));
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        return registry;
    }

    /// <summary>
    /// The key the bounded chain walk resumes at when it parks before the leaf
    /// at <paramref name="leafIndex"/> in a shard set up by
    /// <see cref="SetupShardWithLeaves"/>. Mirrors the rig's key layout: leaf
    /// <c>i</c> owns <c>[k{i}, k{i+1})</c>, so the exclusive high bound of leaf
    /// <c>i-1</c> is exactly where leaf <c>i</c> begins.
    /// </summary>
    private static string LeafResumeKey(int leafIndex) => $"k{leafIndex:D4}";

    private static void SetupShardWithLeaves(
        IGrainFactory grainFactory,
        int shardIndex,
        params GrainId[] leafIds)
    {
        var shardRoot = Substitute.For<IShardRootGrain>();
        grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/{shardIndex}")
            .Returns(shardRoot);

        // Default to "no dirty signal" so the coordinator falls back to
        // the legacy chain walk in tests that pre-date the dirty-leaves
        // fast path. Tests exercising that fast path explicitly stub a
        // non-empty snapshot.
        shardRoot.GetDirtyLeavesSinceLastCompactionAsync()
            .Returns(Task.FromResult(new DirtyLeavesSnapshot
            {
                DirtyLeaves = [],
                ObservedAdvance = default,
            }));

        if (leafIds.Length == 0)
        {
            shardRoot.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(null));
            shardRoot.GetLeafIdForKeyAsync(Arg.Any<string?>()).Returns(Task.FromResult<GrainId?>(null));
            return;
        }

        shardRoot.GetLeftmostLeafIdAsync()
            .Returns(Task.FromResult<GrainId?>(leafIds[0]));

        // The bounded walk resumes by KEY, so the rig has to model the shard's
        // key-routed descent: a null cursor lands on the leftmost leaf, and a
        // resume key lands on whichever leaf owns it.
        shardRoot.GetLeafIdForKeyAsync(null).Returns(Task.FromResult<GrainId?>(leafIds[0]));

        for (int i = 0; i < leafIds.Length; i++)
        {
            var leafMock = LeafSubstituteCombinedCalls.CreateComposed();
            grainFactory.GetGrain<IBPlusLeafGrain>(leafIds[i]).Returns(leafMock);
            leafMock.CompactTombstonesAsync(Arg.Any<TimeSpan>()).Returns(Task.FromResult(LeafCompactionResult.Complete(0)));
            leafMock.GetTreeIdAsync().Returns(Task.FromResult<string?>(TreeId));

            // Leaf i owns [k{i}, k{i+1}); the last leaf has no high bound, which
            // is also what makes it a non-stopping point for the walk.
            leafMock.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
            {
                LowKeyInclusive = LeafResumeKey(i),
                HighKeyExclusive = i + 1 < leafIds.Length ? LeafResumeKey(i + 1) : null,
            }));

            var target = leafIds[i];
            shardRoot.GetLeafIdForKeyAsync(LeafResumeKey(i)).Returns(Task.FromResult<GrainId?>(target));

            var nextId = i + 1 < leafIds.Length ? (GrainId?)leafIds[i + 1] : null;
            leafMock.GetNextSiblingAsync().Returns(Task.FromResult(nextId));
        }
    }

    // --- EnsureReminderAsync ---

    [Test]
    public async Task EnsureReminder_registers_reminder_with_clamped_period()
    {
        var (grain, _, reminderRegistry, _, _) = CreateGrain();

        await grain.EnsureReminderAsync();

        await reminderRegistry.Received(1).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(),
            "tombstone-compaction",
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>());
    }

    [Test]
    public async Task EnsureReminder_clamps_period_to_one_minute_minimum()
    {
        var options = new LatticeOptions
        {
            TombstoneGracePeriod = TimeSpan.FromSeconds(10)
        };
        var (grain, _, reminderRegistry, _, _) = CreateGrain(options);

        await grain.EnsureReminderAsync();

        await reminderRegistry.Received(1).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(),
            "tombstone-compaction",
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(1));
    }

    [Test]
    public async Task EnsureReminder_skips_when_compaction_disabled()
    {
        var options = new LatticeOptions
        {
            TombstoneGracePeriod = Timeout.InfiniteTimeSpan
        };
        var (grain, _, reminderRegistry, _, _) = CreateGrain(options);

        await grain.EnsureReminderAsync();

        await reminderRegistry.DidNotReceiveWithAnyArgs()
            .RegisterOrUpdateReminder(default, default!, default, default);
    }

    // --- BeginCompactionStateAsync ---

    [Test]
    public async Task BeginCompaction_persists_InProgress_and_shard_index()
    {
        var (grain, state, _, _, _) = CreateGrain();

        await grain.BeginCompactionStateAsync(startFromShard: 3);

        Assert.That(state.State.InProgress, Is.True);
        Assert.That(state.State.NextShardIndex, Is.EqualTo(3));
        Assert.That(state.State.ShardRetries, Is.EqualTo(0));
    }

    [Test]
    public async Task BeginCompaction_registers_keepalive_reminder()
    {
        var (grain, _, reminderRegistry, _, _) = CreateGrain();

        await grain.BeginCompactionStateAsync(startFromShard: 0);

        await reminderRegistry.Received(1).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(),
            "compaction-keepalive",
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(1));
    }

    // --- ProcessNextShardAsync ---

    [Test]
    public async Task ProcessNextShard_compacts_leaves_and_advances_index()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leafId);

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.ProcessNextShardAsync();

        Assert.That(state.State.NextShardIndex, Is.EqualTo(1));
        Assert.That(state.State.ShardRetries, Is.EqualTo(0));

        var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(leafId);
        await leaf.Received(1).CompactTombstonesAsync(Arg.Any<TimeSpan>());
    }

    [Test]
    public async Task ProcessNextShard_walks_entire_leaf_chain()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var leaf0 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leaf1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leaf2 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leaf0, leaf1, leaf2);

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.ProcessNextShardAsync();

        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf0).Received(1)
            .CompactTombstonesAsync(Arg.Any<TimeSpan>());
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf1).Received(1)
            .CompactTombstonesAsync(Arg.Any<TimeSpan>());
        await grainFactory.GetGrain<IBPlusLeafGrain>(leaf2).Received(1)
            .CompactTombstonesAsync(Arg.Any<TimeSpan>());
    }

    [Test]
    public async Task ProcessNextShard_skips_empty_shard()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        SetupShardWithLeaves(grainFactory, 0); // no leaves

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.ProcessNextShardAsync();

        Assert.That(state.State.NextShardIndex, Is.EqualTo(1));
    }

    [Test]
    public async Task ProcessNextShard_retries_on_first_failure()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var shardRoot = Substitute.For<IShardRootGrain>();
        grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/0").Returns(shardRoot);
        shardRoot.GetLeftmostLeafIdAsync().Throws(new InvalidOperationException("transient"));

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.ProcessNextShardAsync();

        // Should have incremented retries, not shard index.
        Assert.That(state.State.NextShardIndex, Is.EqualTo(0));
        Assert.That(state.State.ShardRetries, Is.EqualTo(1));
    }

    [Test]
    public async Task ProcessNextShard_skips_shard_after_exhausting_retries()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var shardRoot = Substitute.For<IShardRootGrain>();
        grainFactory.GetGrain<IShardRootGrain>($"{TreeId}/0").Returns(shardRoot);
        shardRoot.GetLeftmostLeafIdAsync().Throws(new InvalidOperationException("persistent"));

        await grain.BeginCompactionStateAsync(startFromShard: 0);

        // First call: retry.
        await grain.ProcessNextShardAsync();
        Assert.That(state.State.NextShardIndex, Is.EqualTo(0));
        Assert.That(state.State.ShardRetries, Is.EqualTo(1));

        // Second call: skip.
        await grain.ProcessNextShardAsync();
        Assert.That(state.State.NextShardIndex, Is.EqualTo(1));
        Assert.That(state.State.ShardRetries, Is.EqualTo(0));
    }

    [Test]
    public async Task ProcessNextShard_processes_shards_sequentially()
    {
        var (grain, state, _, grainFactory, _) = CreateGrain();
        var leaf0 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leaf1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leaf0);
        SetupShardWithLeaves(grainFactory, 1, leaf1);

        await grain.BeginCompactionStateAsync(startFromShard: 0);

        await grain.ProcessNextShardAsync(); // shard 0
        Assert.That(state.State.NextShardIndex, Is.EqualTo(1));

        await grain.ProcessNextShardAsync(); // shard 1
        Assert.That(state.State.NextShardIndex, Is.EqualTo(2));
    }

    // --- CompleteCompactionAsync ---

    [Test]
    public async Task CompleteCompaction_resets_state()
    {
        var (grain, state, reminderRegistry, _, _) = CreateGrain();
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "compaction-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));

        await grain.BeginCompactionStateAsync(startFromShard: 5);
        await grain.CompleteCompactionAsync();

        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.NextShardIndex, Is.EqualTo(0));
        Assert.That(state.State.ShardRetries, Is.EqualTo(0));
    }

    [Test]
    public async Task CompleteCompaction_unregisters_keepalive_reminder()
    {
        var (grain, _, reminderRegistry, _, _) = CreateGrain();
        var mockReminder = Substitute.For<IGrainReminder>();
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "compaction-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(mockReminder));

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.CompleteCompactionAsync();

        await reminderRegistry.Received(1)
            .UnregisterReminder(Arg.Any<GrainId>(), mockReminder);
    }

    [Test]
    public async Task CompleteCompaction_tolerates_missing_keepalive_reminder()
    {
        var (grain, state, reminderRegistry, _, _) = CreateGrain();
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "compaction-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(null));

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.CompleteCompactionAsync();

        // Should not throw; state should still be cleaned up.
        Assert.That(state.State.InProgress, Is.False);
    }

    [Test]
    public async Task CompleteCompaction_tolerates_reminder_unregister_failure()
    {
        var (grain, state, reminderRegistry, _, _) = CreateGrain();
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "compaction-keepalive")
            .Throws(new InvalidOperationException("reminder service unavailable"));

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.CompleteCompactionAsync();

        // Should not throw; state should still be cleaned up.
        Assert.That(state.State.InProgress, Is.False);
    }

    // --- Full pass (begin → process all shards → complete) ---

    [Test]
    public async Task Full_pass_compacts_all_shards_and_completes()
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "compaction-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));
        var leaf0 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        var leaf1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leaf0);
        SetupShardWithLeaves(grainFactory, 1, leaf1);

        await grain.BeginCompactionStateAsync(startFromShard: 0);

        // Simulate timer ticks.
        await grain.ProcessNextShardAsync(); // shard 0
        await grain.ProcessNextShardAsync(); // shard 1
        await grain.ProcessNextShardAsync(); // triggers completion

        Assert.That(state.State.InProgress, Is.False);
        Assert.That(state.State.NextShardIndex, Is.EqualTo(0));
    }

    // --- Recovery (keepalive resume) ---

    [Test]
    public async Task Recovery_resumes_from_persisted_shard_index()
    {
        // Simulate a grain that was mid-compaction when silo restarted.
        var existingState = new FakePersistentState<TombstoneCompactionState>();
        existingState.State.InProgress = true;
        existingState.State.NextShardIndex = 1; // shard 0 already done
        existingState.State.ShardRetries = 0;

        var (grain, state, reminderRegistry, grainFactory, _) =
            CreateGrain(existingState: existingState);
        var leaf1 = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 1, leaf1);
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), "compaction-keepalive")
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));

        // Simulate: the keepalive fires, grain detects InProgress, resumes.
        await grain.BeginCompactionStateAsync(startFromShard: state.State.NextShardIndex);

        Assert.That(state.State.NextShardIndex, Is.EqualTo(1)); // still at shard 1

        await grain.ProcessNextShardAsync(); // process shard 1
        Assert.That(state.State.NextShardIndex, Is.EqualTo(2));

        await grain.ProcessNextShardAsync(); // all done → complete
        Assert.That(state.State.InProgress, Is.False);
    }

    // --- Passes grace period to leaves ---

    [Test]
    public async Task ProcessNextShard_passes_configured_grace_period_to_leaves()
    {
        var gracePeriod = TimeSpan.FromHours(12);
        var options = new LatticeOptions
        {
            TombstoneGracePeriod = gracePeriod
        };
        var (grain, _, _, grainFactory, _) = CreateGrain(options);
        var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
        SetupShardWithLeaves(grainFactory, 0, leafId);

        await grain.BeginCompactionStateAsync(startFromShard: 0);
        await grain.ProcessNextShardAsync();

        await grainFactory.GetGrain<IBPlusLeafGrain>(leafId).Received(1)
            .CompactTombstonesAsync(gracePeriod);
    }
}
