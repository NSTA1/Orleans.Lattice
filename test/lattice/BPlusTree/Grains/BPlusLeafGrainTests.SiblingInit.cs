using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Tests for the batched split fast-path RPCs:
/// <c>InitializeSiblingAsync</c> (one round-trip seeding of every
/// birth-time metadata slot on a freshly created split sibling) and
/// <c>SetCheckpointOffsetHintsAsync</c> (one round-trip applying a batch
/// of per-partition projection-checkpoint hints). Both replace per-slot /
/// per-partition fan-outs of individual gated setter RPCs in
/// <c>CompleteSplitAsync</c>.
/// </summary>
public sealed class BPlusLeafGrainSiblingInitTests
{
    private static BPlusLeafGrain CreateGrain(FakePersistentState<LeafNodeState> state)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("leaf", "sibling-init-leaf"));
        var grainFactory = Substitute.For<IGrainFactory>();
        var resolver = TestOptionsResolver.Create(
            maxLeafKeys: 16,
            shardCount: 1,
            factory: grainFactory);
        return new BPlusLeafGrain(
            context,
            state,
            grainFactory,
            resolver,
            TestMutationObservers.NoObservers(),
            TestOriginClusterIdResolver.Default());
    }

    [Test]
    public async Task InitializeSibling_seeds_every_slot_and_persists_once()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);
        var next = GrainId.Create("leaf", "next");
        var prev = GrainId.Create("leaf", "prev");

        await grain.InitializeSiblingAsync(new SiblingInitialization
        {
            TreeId = "tree-1",
            ShardIndex = 4,
            LowKeyInclusive = "m",
            HighKeyExclusive = "z",
            NextSibling = next,
            PrevSibling = prev,
            MovedAwaySlots = new[] { 3, 9 },
            MovedAwayVirtualShardCount = 16,
        });

        Assert.That(state.State.TreeId, Is.EqualTo("tree-1"));
        Assert.That(state.State.ShardIndex, Is.EqualTo(4));
        Assert.That(state.State.LowKeyInclusive, Is.EqualTo("m"));
        Assert.That(state.State.HighKeyExclusive, Is.EqualTo("z"));
        Assert.That(state.State.NextSibling, Is.EqualTo(next));
        Assert.That(state.State.PrevSibling, Is.EqualTo(prev));

        // The moved-away seal is a birth-time slot like any other, so "every
        // slot" has to include it or this fixture's name over-claims. Issue 3121.
        Assert.That(state.State.MovedAwaySlots, Is.EqualTo(new[] { 3, 9 }));
        Assert.That(state.State.MovedAwayVirtualShardCount, Is.EqualTo(16));

        // One write covers the whole batch, not five.
        Assert.That(state.WriteCount, Is.EqualTo(1));
    }

    [Test]
    public async Task InitializeSibling_is_idempotent_on_write_once_slots()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);

        await grain.InitializeSiblingAsync(new SiblingInitialization
        {
            TreeId = "tree-1",
            ShardIndex = 4,
            LowKeyInclusive = "m",
            HighKeyExclusive = "z",
            NextSibling = null,
            PrevSibling = null,
        });
        var writesAfterFirst = state.WriteCount;

        // A re-call with different write-once values must not overwrite
        // the seeded slots and must not pay a second persist.
        await grain.InitializeSiblingAsync(new SiblingInitialization
        {
            TreeId = "tree-2",
            ShardIndex = 9,
            LowKeyInclusive = "a",
            HighKeyExclusive = "b",
            NextSibling = null,
            PrevSibling = null,
        });

        Assert.That(state.State.TreeId, Is.EqualTo("tree-1"));
        Assert.That(state.State.ShardIndex, Is.EqualTo(4));
        Assert.That(state.State.LowKeyInclusive, Is.EqualTo("m"));
        Assert.That(state.State.HighKeyExclusive, Is.EqualTo("z"));
        Assert.That(state.WriteCount, Is.EqualTo(writesAfterFirst),
            "no-op re-call must not pay a second persist");
    }

    /// <summary>
    /// A resumed division seeds its new leaf again. When that leaf has divided meanwhile, its next
    /// leaf is its own new half: linking the older one again would take the half out of the chain.
    /// </summary>
    [Test]
    public async Task InitializeSibling_again_keeps_the_new_half_of_a_leaf_that_has_divided([Values] bool splitBirth)
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);
        var birth = new SiblingInitialization
        {
            SplitBirth = splitBirth,
            TreeId = "tree-1",
            LowKeyInclusive = "m",
            HighKeyExclusive = "z",
            NextSibling = GrainId.Create("leaf", "next"),
            PrevSibling = GrainId.Create("leaf", "prev"),
        };
        await grain.InitializeSiblingAsync(birth);
        var newHalf = GrainId.Create("leaf", "new-half");
        state.State.HighKeyExclusive = "t";
        state.State.SplitKey = "t";
        state.State.SplitSiblingId = newHalf;
        state.State.NextSibling = newHalf;

        await grain.InitializeSiblingAsync(birth);

        Assert.That(state.State.NextSibling, Is.EqualTo(newHalf));
        Assert.That(state.State.HighKeyExclusive, Is.EqualTo("t"));
    }

    /// <summary>A bulk append attaches a leaf behind the new half before the division that made it is resumed.</summary>
    [Test]
    public async Task InitializeSibling_again_by_a_division_keeps_a_leaf_attached_since()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);
        var birth = new SiblingInitialization { SplitBirth = true, TreeId = "tree-1", LowKeyInclusive = "m", PrevSibling = GrainId.Create("leaf", "prev") };
        await grain.InitializeSiblingAsync(birth);
        var attached = GrainId.Create("leaf", "attached");
        await grain.SetNextSiblingAsync(attached);

        await grain.InitializeSiblingAsync(birth);

        Assert.That(state.State.NextSibling, Is.EqualTo(attached));
    }

    [Test]
    public async Task InitializeSibling_leaves_shard_index_unseeded_when_null()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);

        await grain.InitializeSiblingAsync(new SiblingInitialization
        {
            TreeId = "tree-1",
            ShardIndex = null,
            LowKeyInclusive = "m",
            HighKeyExclusive = "z",
            NextSibling = null,
            PrevSibling = null,
        });

        Assert.That(state.State.ShardIndex, Is.Null);
        Assert.That(state.State.TreeId, Is.EqualTo("tree-1"));
    }

    [Test]
    public async Task SetCheckpointOffsetHints_skips_negative_entries()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);

        // A hint is one below a WAL head (issue #5760), so an empty WAL gives -1,
        // "nothing applied", which is skipped; 0 is "applied through offset 0" and
        // is stamped (A_checkpoint_hint_of_zero_is_stamped_as_applied_through_offset_zero).
        // A single-element array keeps the grain in its default single-partition
        // checkpoint shape.
        await grain.SetCheckpointOffsetHintsAsync([-1]);

        // The sentinel. A skipped hint assigns nothing, and since issue #2703 an
        // unassigned partition-0 checkpoint reports -1 rather than the born-0
        // scalar, so this assertion can tell "the negative entry was skipped" from
        // "a hint was applied".
        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(-1));
    }

    [Test]
    public async Task SetCheckpointOffsetHints_applies_partition_zero_hint()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);

        await grain.SetCheckpointOffsetHintsAsync([42]);

        Assert.That(grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(42));
    }

    [Test]
    public void SetCheckpointOffsetHints_throws_on_null()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);

        Assert.That(
            async () => await grain.SetCheckpointOffsetHintsAsync(null!),
            Throws.ArgumentNullException);
    }
}
