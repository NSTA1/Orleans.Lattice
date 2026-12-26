using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7090: the leaf a stored graft names has divided before the graft was attached.
/// </summary>
public sealed partial class ShardRootGrainBulkLoadGraftTests
{
    private static (GrainId Old, GrainId Half, GrainId Appended) SeedGraftOnDividedLeaf(Harness h, string halfFrom)
    {
        var old = SeedPendingGraft(h, "op", rootWasLeaf: false);
        var half = h.AddLeaf();
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink
        {
            KeyRange = new LeafKeyRange { HighKeyExclusive = halfFrom },
            NextSibling = half,
        });
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = new LeafKeyRange { LowKeyInclusive = halfFrom } });
        return (old, half, h.State.State.PendingBulkGraft!.NewLeaves[0].LeafId);
    }

    [Test]
    public async Task A_resumed_graft_goes_behind_the_new_half_of_a_leaf_that_has_divided([Values] bool seenOnlyByTheLeaf)
    {
        var h = CreateHarness();
        var (old, half, appended) = SeedGraftOnDividedLeaf(h, "j");
        if (seenOnlyByTheLeaf)
        {
            var divided = await h.Leaf(old).GetKeyRangeAndNextSiblingAsync();
            h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink(), divided);
            h.Leaf(old).NarrowHighKeyAsync("s00", appended, Arg.Is<List<GraftEntry>?>(targets => targets![0].AttachOnlyAtEnd))
                .Returns(new LeafNarrowResult { Successor = half });
        }

        _ = await h.Grain.GetAsync("k0000");

        await h.Leaf(half).Received(1).NarrowHighKeyAsync("s00", appended, Arg.Any<List<GraftEntry>?>());
        await h.Leaf(appended).Received(1).SetPrevSiblingAsync(half);
        await h.Leaf(old).DidNotReceive().SetNextSiblingAsync(Arg.Any<GrainId?>());
        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.PendingBulkGraft, Is.Null);
            Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"));
        });
    }

    [Test]
    public async Task An_append_follows_the_chain_past_new_halves_that_no_parent_names()
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var (old, half, last) = (h.AddLeaf(), h.AddLeaf(), h.AddLeaf());
        h.State.State.RootNodeId = h.AddInternal(childrenAreLeaves: true, old);
        h.State.State.RootIsLeaf = false;
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = half });
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = last });

        await h.Grain.BulkAppendAsync("op", Pairs(5)).WaitAsync(TimeSpan.FromSeconds(10));

        await h.Leaf(last).Received(1).NarrowHighKeyAsync(Arg.Any<string>(), Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>());
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"));
    }

    /// <summary>Issue #7084: the old half links the new one before it has given up the new one's keys.</summary>
    [Test]
    public async Task An_append_goes_past_a_leaf_only_once_its_division_has_ended([Values] bool endsInTime)
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var (old, half) = (h.AddLeaf(), h.AddLeaf());
        h.State.State.RootNodeId = h.AddInternal(childrenAreLeaves: true, old);
        h.State.State.RootIsLeaf = false;
        var dividing = new LeafChainLink { NextSibling = half };
        var ended = dividing with { KeyRange = new LeafKeyRange { HighKeyExclusive = "a" } };
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(dividing, dividing, endsInTime ? ended : dividing);
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = new LeafKeyRange { LowKeyInclusive = "a" } });

        var append = h.Grain.BulkAppendAsync("op", Pairs(5)).WaitAsync(TimeSpan.FromSeconds(10));

        if (!endsInTime)
        {
            Assert.That(async () => await append, Throws.InvalidOperationException);
            Assert.That(h.Leaves.Values.SelectMany(MergedKeySets), Is.Empty, "nothing is appended");
            return;
        }

        await append;
        await h.Leaf(half).Received(1).NarrowHighKeyAsync(Arg.Any<string>(), Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>());
    }

    /// <summary>A damaged chain must not block the shard: the walk runs in its turn.</summary>
    [Test]
    public async Task An_append_stops_at_a_chain_that_runs_in_a_circle([Values] bool turnsBack)
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var (old, half) = (h.AddLeaf(), h.AddLeaf());
        h.State.State.RootNodeId = h.AddInternal(childrenAreLeaves: true, old);
        h.State.State.RootIsLeaf = false;
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("a", "b", half));
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("b", "c", turnsBack ? old : half));

        Assert.That(async () => await h.Grain.BulkAppendAsync("op", Pairs(5)).WaitAsync(TimeSpan.FromSeconds(10)), Throws.InvalidOperationException);
        Assert.That(h.Leaves.Values.SelectMany(MergedKeySets), Is.Empty, "nothing is appended");
    }

    /// <summary>
    /// It is given up only for what does not change by itself: a leaf that begins inside its range, or a damaged chain. A
    /// division that has not ended may look different to another call that completes the graft at the same time.
    /// </summary>
    [Test]
    public async Task A_stored_graft_is_given_up_only_for_what_does_not_change([Values("inside", "circle", "keeps its keys")] string chain)
    {
        var h = CreateHarness();
        var (old, half, appended) = SeedGraftOnDividedLeaf(h, "j");
        var last = h.AddLeaf();
        if (chain == "keeps its keys")
        {
            h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = half });
        }
        else
        {
            var inside = chain == "inside";
            h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("j", inside ? "s05" : "k", last));
            h.Leaf(last).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink(inside ? "s05" : "k", "t", inside ? last : half));
        }

        async Task CallAsync() => _ = await h.Grain.GetAsync("k0000").WaitAsync(TimeSpan.FromSeconds(10));
        if (chain != "keeps its keys")
        {
            await CallAsync();
            Assert.That(h.State.State.PendingBulkGraft, Is.Null);
        }
        else
        {
            Assert.That(CallAsync, Throws.InvalidOperationException);
            h.Leaf(old).ClearReceivedCalls();
            Assert.That(CallAsync, Throws.InvalidOperationException);
            Assert.That(h.Leaf(old).ReceivedCalls(), Is.Empty, "the next call fails without asking the leaf again");
            Assert.That(h.State.State.PendingBulkGraft, Is.Not.Null);
        }

        await h.Leaf(appended).DidNotReceive().SetPrevSiblingAsync(Arg.Any<GrainId?>());
        await h.Leaf(appended).DidNotReceive().ClearGrainStateAsync();
    }

    /// <summary>
    /// An attempt that died has linked the graft behind the old last leaf, which then divided. The old leaf may still
    /// hold acknowledged rows of the graft's range, and it drops them once no append is pending.
    /// </summary>
    [Test]
    public async Task A_stored_graft_that_is_already_linked_is_never_given_up()
    {
        var h = CreateHarness();
        var (old, half, appended) = SeedGraftOnDividedLeaf(h, "j");
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = new LeafKeyRange { HighKeyExclusive = "s00" }, NextSibling = half });
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("j", "s00", appended));

        Assert.That(async () => await h.Grain.BulkAppendAsync("op", Pairs(3)).WaitAsync(TimeSpan.FromSeconds(10)), Throws.InvalidOperationException);
        h.Leaf(old).ClearReceivedCalls();
        Assert.That(async () => await h.Grain.GetAsync("k0000"), Throws.InvalidOperationException);

        Assert.That(h.Leaf(old).ReceivedCalls(), Is.Empty, "the next call fails without asking the leaf again");
        Assert.That(h.State.State.PendingBulkGraft?.OperationId, Is.EqualTo("op"));
        Assert.That(h.State.State.PendingLeafClears, Is.Empty);
        await h.Leaf(appended).DidNotReceive().ClearGrainStateAsync();
    }

    /// <summary>
    /// An attempt that died narrowed the leaf and left its rows there; then the leaf divided. While a silo joins, the gate
    /// is closed, and the rows must be moved all the same: no later call would look for them.
    /// </summary>
    [Test]
    public async Task Rows_a_dead_attempt_left_on_a_leaf_that_then_divided_are_moved_whether_or_not_the_gate_is_open([Values] bool gateOpen, [Values] bool leafAnswers)
    {
        var gate = Substitute.For<IWalAppendFenceGate>();
        gate.IsOpen.Returns(gateOpen);
        var h = CreateHarness(appendFenceGate: gate);
        var (old, half, appended) = SeedGraftOnDividedLeaf(h, "j");
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("a", "j", half));
        var stamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero);
        h.Leaf(old).NarrowHighKeyAsync("s00", Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>()).Returns(_ => leafAnswers
            ? Narrowed([new() { Key = "s1", Value = [1], Timestamp = stamp }])
            : Task.FromException<LeafNarrowResult?>(new TimeoutException("no answer")));

        if (!leafAnswers)
        {
            Assert.That(async () => await h.Grain.GetAsync("k0000"), Throws.Exception);
            Assert.That(h.State.State.PendingBulkGraft, Is.Not.Null, "the rows are still owed");
            return;
        }

        _ = await h.Grain.GetAsync("k0000");
        Assert.That(MergedKeySets(h.Leaf(appended)), Is.EqualTo(new[] { new[] { "s1" } }));
        Assert.That(h.State.State.PendingBulkGraft, Is.Null);
    }

    [Test]
    public async Task A_hold_for_one_append_does_not_refuse_the_next_one()
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var (old, half, _) = SeedGraftOnDividedLeaf(h, "j");
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = half });
        Assert.That(async () => await h.Grain.GetAsync("k0000"), Throws.InvalidOperationException);

        // Another call that was already past the check has completed it since.
        h.State.State.PendingBulkGraft = null;
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("a", "j", half));
        await h.Grain.BulkAppendAsync("next", Pairs(5)).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("next"));
    }

    /// <summary>A second call that starts further on would attach it there, so the first one must not give it up.</summary>
    [Test]
    public async Task A_stored_graft_goes_to_the_end_of_a_damaged_chain_that_turns_back()
    {
        var h = CreateHarness();
        var (_, half, appended) = SeedGraftOnDividedLeaf(h, "j");
        var last = h.AddLeaf();
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(ChainLink("j", "k", last));
        h.Leaf(last).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = new LeafKeyRange { LowKeyInclusive = "c" } });

        _ = await h.Grain.GetAsync("k0000").WaitAsync(TimeSpan.FromSeconds(10));

        await h.Leaf(last).Received(1).NarrowHighKeyAsync("s00", appended, Arg.Any<List<GraftEntry>?>());
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"));
    }

    /// <summary>Writes interleave, so a second one can still be completing a graft whose append has long ended.</summary>
    [Test]
    public async Task A_slow_second_completion_does_not_remove_the_stored_graft_of_a_later_append()
    {
        var h = CreateHarness();
        var old = SeedPendingGraft(h, "op", rootWasLeaf: false);
        var held = new TaskCompletionSource<LeafNarrowResult?>();
        h.Leaf(old).NarrowHighKeyAsync(Arg.Any<string>(), Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>())
            .Returns(_ => held.Task, _ => Task.FromResult<LeafNarrowResult?>(new LeafNarrowResult { ReadFrontier = UncappedFrontier }));

        var slow = h.Grain.SetAsync("k0000", [1]);
        await h.Grain.SetAsync("k0001", [1]).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"), "precondition: the second write completed it");
        var later = new PendingBulkGraft { OperationId = "later", ExistingRightmostLeafId = old, NewLeaves = [], RootWasLeaf = false };
        (h.State.State.PendingBulkGraft, h.State.State.LastCompletedBulkOperationId) = (later, "between");
        held.SetResult(new LeafNarrowResult { ReadFrontier = UncappedFrontier });
        try { await slow.WaitAsync(TimeSpan.FromSeconds(10)); } catch (ArgumentOutOfRangeException) { /* this harness's later graft has no leaves */ }

        Assert.That(h.State.State.PendingBulkGraft, Is.SameAs(later));
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("between"));
    }

    private static LeafChainLink ChainLink(string low, string high, GrainId next) =>
        new() { KeyRange = new LeafKeyRange { LowKeyInclusive = low, HighKeyExclusive = high }, NextSibling = next };

    [Test]
    public async Task A_graft_whose_leaf_keeps_an_interrupted_division_stays_pending_and_is_attached_by_a_later_operation()
    {
        var h = CreateHarness();
        var (old, half, appended) = SeedGraftOnDividedLeaf(h, "j");
        var divided = await h.Leaf(old).GetKeyRangeAndNextSiblingAsync();
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink());
        h.Leaf(old).NarrowHighKeyAsync("s00", appended, Arg.Any<List<GraftEntry>?>()).Returns(new LeafNarrowResult { Successor = half });
        h.Grain.HeldGraftPause = TimeSpan.Zero;

        Assert.That(async () => await h.Grain.GetAsync("k0000"), Throws.InvalidOperationException);
        Assert.That(h.State.State.PendingBulkGraft, Is.Not.Null);

        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(divided);
        _ = await h.Grain.GetAsync("k0000");

        await h.Leaf(half).Received(1).NarrowHighKeyAsync("s00", appended, Arg.Any<List<GraftEntry>?>());
        Assert.That(h.State.State.PendingBulkGraft, Is.Null);
    }

    [Test]
    public async Task A_graft_that_a_new_leaf_begins_inside_of_is_given_up_and_its_entries_are_merged()
    {
        var h = CreateHarness();
        var (_, half, appended) = SeedGraftOnDividedLeaf(h, "s05");

        await h.Grain.BulkAppendAsync("op", Pairs(3));

        await h.Leaf(half).DidNotReceive().NarrowHighKeyAsync(Arg.Any<string>(), Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>());
        await h.Leaf(appended).DidNotReceive().SetPrevSiblingAsync(Arg.Any<GrainId?>());
        Assert.Multiple(() =>
        {
            Assert.That(h.Internals.Values.SelectMany(i => i.ReceivedCalls()).Select(c => c.GetMethodInfo().Name),
                Does.Not.Contain(nameof(IBPlusInternalGrain.AcceptSplitAsync)));
            Assert.That(h.Leaves.Values.SelectMany(MergedKeySets).SelectMany(static keys => keys), Is.EquivalentTo(Pairs(3).Select(p => p.Key)));
            Assert.That(h.State.State.PendingBulkGraft, Is.Null);
            Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"));
            Assert.That(h.State.State.PendingLeafClears, Is.Empty);
        });
        await h.Leaf(appended).Received(1).ClearGrainStateAsync();
    }

    [Test]
    public async Task An_unused_leaf_that_cannot_be_cleared_stays_recorded_and_the_append_succeeds()
    {
        var h = CreateHarness();
        var (_, _, appended) = SeedGraftOnDividedLeaf(h, "s05");
        List<GrainId>? recordedWhenCleared = null;
        string? completedWhenCleared = null;
        h.Leaf(appended).ClearGrainStateAsync().Returns(_ =>
        {
            (recordedWhenCleared, completedWhenCleared) = ([.. h.State.State.PendingLeafClears], h.State.State.LastCompletedBulkOperationId);
            return Task.FromException(new IOException("the clear failed"));
        });

        await h.Grain.BulkAppendAsync("op", Pairs(3));

        Assert.Multiple(() =>
        {
            Assert.That(completedWhenCleared, Is.EqualTo("op"), "the append is complete before its leaves go");
            Assert.That(recordedWhenCleared, Is.EqualTo(new[] { appended }));
            Assert.That(h.State.State.PendingLeafClears, Is.EqualTo(new[] { appended }), "the next pass clears it");
        });
    }

    [Test]
    public async Task A_leaf_that_owes_a_clear_is_cleared_before_an_append_of_the_same_id_creates_it_again([Values] bool clearFails)
    {
        // The first append under this id only shows which leaves the id stands for.
        var h = CreateHarness(maxLeafKeys: 2);
        var last = h.AddLeaf();
        (h.State.State.RootNodeId, h.State.State.RootIsLeaf) = (last, true);
        h.Leaf(last).GetAppendTailAsync().Returns((2, "a"));
        GrainId? created = null;
        h.Leaf(last).NarrowHighKeyAsync(Arg.Any<string>(), Arg.Do<GrainId?>(id => created = id), Arg.Any<List<GraftEntry>?>())
            .Returns(_ => Task.FromResult<LeafNarrowResult?>(new LeafNarrowResult { ReadFrontier = UncappedFrontier }));
        await h.Grain.BulkAppendAsync("op", Pairs(2));

        var leaf = h.Leaf(created!.Value);
        leaf.ClearReceivedCalls();
        (h.State.State.RootNodeId, h.State.State.RootIsLeaf, h.State.State.LastCompletedBulkOperationId) = (last, true, "later");
        h.State.State.PendingLeafClears.Add(created.Value);
        if (clearFails)
            leaf.ClearGrainStateAsync().Returns(Task.FromException(new IOException("the clear failed")));

        var append = h.Grain.BulkAppendAsync("op", Pairs(2));

        if (clearFails)
        {
            Assert.That(async () => await append, Throws.InvalidOperationException);
            await leaf.DidNotReceive().InitializeSiblingAsync(Arg.Any<SiblingInitialization>());
            return;
        }

        await append;
        Received.InOrder(() =>
        {
            leaf.ClearGrainStateAsync();
            leaf.InitializeSiblingAsync(Arg.Any<SiblingInitialization>());
        });
        Assert.That(h.State.State.PendingLeafClears, Is.Empty);
    }

    [Test]
    public async Task Rows_moved_into_an_appended_leaf_that_has_divided_reach_the_half_that_declares_them()
    {
        var h = CreateHarness();
        var old = SeedPendingGraft(h, "op", rootWasLeaf: false);
        var appended = h.State.State.PendingBulkGraft!.NewLeaves[0].LeafId;
        var half = h.AddLeaf();
        h.Leaf(appended).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink
        {
            KeyRange = new LeafKeyRange { LowKeyInclusive = "s00", HighKeyExclusive = "t" },
            NextSibling = half,
        });
        var stamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero);
        h.Leaf(old).NarrowHighKeyAsync("s00", appended, Arg.Any<List<GraftEntry>?>()).Returns(Narrowed(
            [new() { Key = "s1", Value = [1], Timestamp = stamp }, new() { Key = "t1", Value = [2], Timestamp = stamp }]));

        _ = await h.Grain.GetAsync("k0000");

        Assert.Multiple(() =>
        {
            Assert.That(MergedKeySets(h.Leaf(appended)), Is.EqualTo(new[] { new[] { "s1" } }));
            Assert.That(MergedKeySets(h.Leaf(half)), Is.EqualTo(new[] { new[] { "t1" } }));
        });
    }
}