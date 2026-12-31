using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7076: the last leaf has divided, and its parent does not name the new half yet. An
/// append behind the old half would drop the new one from the leaf chain for good.
/// </summary>
public sealed partial class ShardRootGrainBulkLoadGraftTests
{
    /// <summary>A shard whose parent names only the old half; it names both once it has accepted the division.</summary>
    private static (Harness H, GrainId Old, GrainId New) DividedLastLeaf(bool parentAnswers = true)
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var (old, half) = (h.AddLeaf(), h.AddLeaf());
        var parent = h.AddInternal(childrenAreLeaves: true, old);
        h.State.State.RootNodeId = parent;
        h.State.State.RootIsLeaf = false;
        var node = h.Internal(parent);
        node.AcceptSplitAsync("j", half).Returns(_ =>
        {
            if (!parentAnswers)
            {
                return Task.FromException<SplitResult?>(new TimeoutException("the parent does not answer"));
            }

            var both = new RoutingTableSnapshot { SeparatorKeys = [null, "j"], ChildIds = [old, half], ChildrenAreLeaves = true };
            node.GetRoutingTableAsync().Returns(Task.FromResult(both));
            return Task.FromResult<SplitResult?>(null);
        });
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = half });
        return (h, old, half);
    }

    private static async Task AssertAppendedBehindAsync(Harness h, GrainId old, GrainId half)
    {
        await h.Leaf(half).Received(1).NarrowHighKeyAsync(Arg.Any<string>(), Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>());
        await h.Leaf(old).DidNotReceive().NarrowHighKeyAsync(Arg.Any<string>(), Arg.Any<GrainId?>(), Arg.Any<List<GraftEntry>?>());
        await h.Leaf(old).DidNotReceive().SetNextSiblingAsync(Arg.Any<GrainId?>());
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"));
    }

    [Test]
    public async Task An_append_carries_out_a_recorded_link_first_and_goes_behind_the_new_half()
    {
        var (h, old, half) = DividedLastLeaf();
        h.State.State.PendingChildLinks.Add(new PendingChildLink { PromotedKey = "j", ChildId = half, ChildIsLeaf = true, Ancestors = [] });

        await h.Grain.BulkAppendAsync("op", Pairs(5));

        Assert.That(h.State.State.PendingChildLinks, Is.Empty);
        await AssertAppendedBehindAsync(h, old, half);
    }

    /// <summary>
    /// A leaf that divides while it takes its snapshot does not wait for the link under way, which may wait for that leaf. It only
    /// records its own.
    /// </summary>
    [Test]
    public async Task An_append_carries_out_a_link_too_that_is_recorded_while_it_carries_out_another()
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var (old, half, last) = (h.AddLeaf(), h.AddLeaf(), h.AddLeaf());
        var parent = h.AddInternal(childrenAreLeaves: true, old);
        h.State.State.RootNodeId = parent;
        h.State.State.RootIsLeaf = false;
        var node = h.Internal(parent);
        Task<RoutingTableSnapshot> Names(string?[] keys, GrainId[] leaves) =>
            Task.FromResult(new RoutingTableSnapshot { SeparatorKeys = keys, ChildIds = leaves, ChildrenAreLeaves = true });
        node.AcceptSplitAsync("j", half).Returns(async _ =>
        {
            node.GetRoutingTableAsync().Returns(Names([null, "j"], [old, half]));
            await h.Grain.LinkLeafSplitFromCaptureAsync(new SplitResult { PromotedKey = "k", NewSiblingId = last, ChildIsLeaf = true, Donor = half });
            return null;
        });
        node.AcceptSplitAsync("k", last).Returns(_ =>
        {
            node.GetRoutingTableAsync().Returns(Names([null, "j", "k"], [old, half, last]));
            return Task.FromResult<SplitResult?>(null);
        });
        h.Leaf(old).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = half });
        h.Leaf(half).GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { NextSibling = last });
        h.State.State.PendingChildLinks.Add(new PendingChildLink { PromotedKey = "j", ChildId = half, ChildIsLeaf = true, Ancestors = [] });

        await h.Grain.BulkAppendAsync("op", Pairs(5));

        Assert.That(h.State.State.PendingChildLinks, Is.Empty);
        await AssertAppendedBehindAsync(h, half, last);
    }

    [Test]
    public async Task An_append_asks_the_last_leaf_for_a_division_it_never_reported([Values] bool leafOnAnOlderBuild)
    {
        var (h, old, half) = DividedLastLeaf();
        var owed = Task.FromResult<SplitResult?>(new SplitResult { PromotedKey = "j", NewSiblingId = half, ChildIsLeaf = true, Donor = old });
        h.Leaf(old).CompleteRequestedDivisionAsync()
            .Returns(leafOnAnOlderBuild ? Task.FromException<SplitResult?>(ShardBulkLoadCompletionTests.MethodUnknown()) : owed);
        h.Leaf(old).MergeManyAsync(Arg.Is<Dictionary<string, LwwValue<byte[]>>>(rows => rows.Count == 0), Arg.Any<bool>())
            .Returns(leafOnAnOlderBuild ? owed : Task.FromResult<SplitResult?>(null));

        await h.Grain.BulkAppendAsync("op", Pairs(5));

        await h.Leaf(old).Received(1).AcknowledgeSplitLinkRecordedAsync(half);
        await AssertAppendedBehindAsync(h, old, half);
    }

    [Test]
    public void An_append_whose_recorded_link_cannot_be_carried_out_fails_and_appends_nothing()
    {
        var (h, _, half) = DividedLastLeaf(parentAnswers: false);
        h.State.State.PendingChildLinks.Add(new PendingChildLink { PromotedKey = "j", ChildId = half, ChildIsLeaf = true, Ancestors = [] });

        Assert.That(async () => await h.Grain.BulkAppendAsync("op", Pairs(5)), Throws.InvalidOperationException);

        Assert.Multiple(() =>
        {
            Assert.That(h.State.State.LastCompletedBulkOperationId, Is.Null);
            Assert.That(h.State.State.PendingBulkGraft, Is.Null);
            Assert.That(h.State.State.PendingChildLinks, Has.Count.EqualTo(1), "a retry finds the link again");
            Assert.That(h.Leaves.Values.SelectMany(MergedKeySets), Is.Empty);
        });
    }

    [Test]
    public async Task An_append_behind_a_last_leaf_that_owes_nothing_only_looks_at_it_twice()
    {
        var h = CreateHarness(maxLeafKeys: 2);
        var last = h.AddLeaf();
        h.State.State.RootNodeId = h.AddInternal(childrenAreLeaves: true, last);
        h.State.State.RootIsLeaf = false;

        await h.Grain.BulkAppendAsync("op", Pairs(5));

        await h.Leaf(last).Received(2).GetKeyRangeAndNextSiblingAsync();
        await h.Leaf(last).DidNotReceive().CompleteRequestedDivisionAsync();
        await h.Leaf(last).DidNotReceive().MergeManyAsync(Arg.Is<Dictionary<string, LwwValue<byte[]>>>(rows => rows.Count == 0), Arg.Any<bool>());
    }
}