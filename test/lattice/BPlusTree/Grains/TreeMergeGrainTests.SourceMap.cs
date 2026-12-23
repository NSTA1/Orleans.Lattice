using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A merge copies a row only from the shard that owns it, and follows a source whose shards
/// split or fold while it runs (issue #6993).
/// </summary>
public partial class TreeMergeGrainTests
{
    private const int MapSlots = 16;

    /// <summary>Even slots on shard 0, odd slots on shard 1.</summary>
    private static readonly ShardMap TwoShards = SourceMap(version: 1);

    private static ShardMap SourceMap(long version, params (int Slot, int Shard)[] moved)
    {
        var slots = Enumerable.Range(0, MapSlots).Select(slot => slot % 2).ToArray();
        foreach (var (slot, shard) in moved)
        {
            slots[slot] = shard;
        }

        return new ShardMap { Slots = slots, Version = version };
    }

    private static string KeyIn(int slot) =>
        Enumerable.Range(0, 10_000).Select(i => $"key-{i}").First(key => ShardMap.GetVirtualSlot(key, MapSlots) == slot);

    private sealed class SourceMapRig
    {
        public required TreeMergeGrain Grain { get; init; }

        public required FakePersistentState<TreeMergeState> State { get; init; }

        public required IGrainFactory Factory { get; init; }

        /// <summary>Gives a source shard one leaf that holds <paramref name="keys"/> and has sealed <paramref name="sealedSlots"/>.</summary>
        public IBPlusLeafGrain Shard(int index, string[] keys, int[]? sealedSlots = null, string tree = SourceTreeId, byte value = 1)
        {
            var leafId = GrainId.Create("leaf", Guid.NewGuid().ToString());
            var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);
            var entries = keys.ToDictionary(key => key, _ => LwwValue<byte[]>.Create([value], clock));
            SetupSourceShardWithEntries(Factory, tree, index, entries, leafId);
            var leaf = Factory.GetGrain<IBPlusLeafGrain>(leafId);
            leaf.GetDeltaSinceAsync(Arg.Any<VersionVector>()).Returns(Task.FromResult(new StateDelta
            {
                Entries = entries,
                Version = new VersionVector(),
                MovedAwaySlots = sealedSlots,
                MovedAwayVsc = sealedSlots is null ? null : MapSlots,
            }));
            return leaf;
        }

        /// <summary>Every key copied to the target, with the value it was copied with.</summary>
        public string[] Copied() =>
            [.. Enumerable.Range(0, ShardCount)
                .SelectMany(i => Factory.GetGrain<IShardRootGrain>($"{TargetTreeId}/{i}").ReceivedCalls())
                .Where(call => call.GetMethodInfo().Name == nameof(IShardRootGrain.MergeManyAsync))
                .SelectMany(call => (Dictionary<string, LwwValue<byte[]>>)call.GetArguments()[0]!)
                .Select(row => $"{row.Key}={row.Value.Value![0]}")
                .Order(StringComparer.Ordinal)];
    }

    /// <summary>A merge that saved <paramref name="saved"/> when it began, over a source that now has <paramref name="current"/>.</summary>
    private static SourceMapRig CreateSourceMapRig(ShardMap? saved, ShardMap current, int swept = 0, string? physicalNow = null)
    {
        var (grain, state, reminderRegistry, grainFactory, _) = CreateGrain();
        SetupKeepalive(reminderRegistry);
        SetupTargetShardMocks(grainFactory, TargetTreeId, ShardCount);
        StubSourceEntry(grainFactory, physicalNow, current);
        for (var shard = 0; shard < 3; shard++)
        {
            SetupSourceShardWithEntries(grainFactory, SourceTreeId, shard);
        }

        state.State.InProgress = true;
        state.State.SourceTreeId = SourceTreeId;
        state.State.SourceShardCount = ShardCount;
        state.State.SourcePhysicalTreeId = SourceTreeId;
        state.State.TargetPhysicalTreeId = TargetTreeId;
        state.State.SourcePhysicalShards = [0, 1];
        state.State.NextShardIndex = swept;
        state.State.SourceShardMap = saved;
        return new SourceMapRig { Grain = grain, State = state, Factory = grainFactory };
    }

    private static string[] Rows(params (int Slot, byte Value)[] rows) =>
        [.. rows.Select(row => $"{KeyIn(row.Slot)}={row.Value}").Order(StringComparer.Ordinal)];

    [Test]
    public async Task A_merge_copies_a_row_only_from_the_shard_that_owns_it()
    {
        var rig = CreateSourceMapRig(TwoShards, TwoShards);
        rig.Shard(0, [KeyIn(0), KeyIn(1)], value: 1);
        rig.Shard(1, [KeyIn(3)], value: 2);

        await rig.Grain.RunMergePassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(rig.Copied(), Is.EqualTo(Rows((0, 1), (3, 2))), "shard 1 owns slot 1 and has no row for it");
            Assert.That(rig.State.State.SourcePhysicalShards, Is.EqualTo(new[] { 0, 1 }));
            Assert.That(rig.State.State.Complete, Is.True);
            Assert.That(rig.State.State.SourceShardMap, Is.Null, "a finished merge keeps no map");
        });
    }

    [Test]
    public async Task A_merge_that_an_older_build_started_copies_every_row_as_that_build_does()
    {
        var rig = CreateSourceMapRig(saved: null, TwoShards);
        rig.Shard(0, [KeyIn(0), KeyIn(1)]);

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Is.EqualTo(Rows((0, 1), (1, 1))));
    }

    [Test]
    public async Task A_leaf_that_has_sealed_slots_is_read_as_usual_until_the_map_changes()
    {
        var rig = CreateSourceMapRig(TwoShards, TwoShards);
        rig.Shard(0, [KeyIn(0), KeyIn(2)], sealedSlots: [0]);

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Is.EqualTo(Rows((0, 1), (2, 1))));
        Assert.That(rig.State.State.SourcePhysicalShards, Is.EqualTo(new[] { 0, 1 }));
    }

    [Test]
    public async Task After_a_split_a_moved_key_is_taken_from_its_new_owner_only()
    {
        var rig = CreateSourceMapRig(TwoShards, SourceMap(2, (0, 2)));
        rig.Shard(0, [KeyIn(0), KeyIn(2)], sealedSlots: [0], value: 1);
        rig.Shard(2, [KeyIn(0)], value: 2);

        await rig.Grain.RunMergePassAsync();

        Assert.Multiple(() =>
        {
            Assert.That(rig.Copied(), Is.EqualTo(Rows((0, 2), (2, 1))), "the old owner's row can be from before the merge began");
            Assert.That(rig.State.State.SourcePhysicalShards, Is.EqualTo(new[] { 0, 1, 2 }));
            Assert.That(rig.State.State.Complete, Is.True);
        });
    }

    /// <summary>The old owner was rebuilt without the moved rows, and its leaf was read before it was sealed.</summary>
    [Test]
    public async Task A_split_that_ends_after_the_last_leaf_was_read_is_noticed_when_the_sweep_ends()
    {
        var rig = CreateSourceMapRig(TwoShards, SourceMap(2, (0, 2)));
        rig.Shard(0, [KeyIn(2)]);
        rig.Shard(2, [KeyIn(0)], value: 2);

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Does.Contain(Rows((0, 2))[0]));
    }

    [Test]
    public async Task Slots_that_moved_away_and_back_are_read_again()
    {
        var rig = CreateSourceMapRig(TwoShards, SourceMap(version: 3));
        var leaf = rig.Shard(0, [KeyIn(0)], sealedSlots: [0]);

        await rig.Grain.ProcessNextShardAsync();

        Assert.That(rig.Copied(), Is.Empty, "the leaf was sealed when it answered, so its rows are in doubt");
        Assert.That(rig.State.State.SourceShardMap!.Version, Is.EqualTo(3));

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Is.EqualTo(Rows((0, 1))));
        await leaf.Received(2).GetDeltaSinceAsync(Arg.Any<VersionVector>());
    }

    [Test]
    public async Task A_split_does_not_send_the_merge_back_to_a_shard_it_has_swept()
    {
        var rig = CreateSourceMapRig(TwoShards, SourceMap(2, (1, 2)), swept: 1);
        var swept = rig.Shard(0, [KeyIn(0)]);
        rig.Shard(1, [KeyIn(3)], sealedSlots: [1]);
        rig.Shard(2, [KeyIn(1)], value: 2);

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Is.EqualTo(Rows((1, 2), (3, 1))));
        Assert.That(rig.State.State.SourcePhysicalShards, Is.EqualTo(new[] { 0, 1, 2 }));
        await swept.DidNotReceive().GetDeltaSinceAsync(Arg.Any<VersionVector>());
    }

    /// <summary>A shard that was folded away has no leaves left, or cannot be read at all.</summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task A_shard_that_was_folded_away_is_replaced_by_the_one_that_took_its_slots(bool unreadable)
    {
        var allOnShard0 = new ShardMap { Slots = new int[MapSlots], Version = 2 };
        var rig = CreateSourceMapRig(TwoShards, allOnShard0, swept: 1);
        rig.Shard(0, [KeyIn(0), KeyIn(1)]);
        if (unreadable)
        {
            rig.Factory.GetGrain<IShardRootGrain>($"{SourceTreeId}/1").GetLeftmostLeafIdAsync()
                .ThrowsAsync(new InvalidOperationException("gone"));
            rig.State.State.ShardRetries = 2;
        }

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Is.EqualTo(Rows((0, 1), (1, 1))));
        Assert.That(rig.State.State.SourcePhysicalShards, Is.EqualTo(new[] { 0, 0 }));
    }

    /// <summary>A resize or a restore gives the source another physical tree, which the new map describes.</summary>
    [Test]
    public async Task A_source_that_was_switched_to_another_tree_is_read_there()
    {
        const string Copy = "source-copy";
        var rig = CreateSourceMapRig(TwoShards, TwoShards, physicalNow: Copy);
        rig.Shard(0, [], tree: Copy);
        rig.Shard(1, [KeyIn(1)], tree: Copy, value: 3);

        await rig.Grain.RunMergePassAsync();

        Assert.That(rig.Copied(), Is.EqualTo(Rows((1, 3))));
        Assert.That(rig.State.State.SourcePhysicalTreeId, Is.EqualTo(Copy));
    }
}
