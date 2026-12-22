using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The link of a split sibling persists the sibling's digest with the link itself (#6944).
/// The pull that makes this possible is best effort: the seed that follows the write is
/// still what guarantees the digest is fresh.
/// </summary>
public partial class BPlusInternalGrainTests
{
    private static readonly ChildDigestSnapshot LinkedChildDigest = new()
    {
        Hash = Bytes16(3),
        EntryCount = 30,
        CheckpointOffset = 300,
        PublishSequence = 10,
        LowKeyInclusive = "monkey",
        LiveCount = 30,
        SubtreeDepth = 1,
    };

    /// <summary>A node owning two folded children, and the leaf stub about to be linked under it.</summary>
    private static async Task<(BPlusInternalGrain Grain, FakePersistentState<InternalNodeState> State, IBPlusLeafGrain Child)>
        CreateLinkingNodeAsync()
    {
        var (grain, state, factory) = CreateDigestGrain();
        foreach (var (id, fill) in new[] { (Child0, (byte)1), (Child1, (byte)2) })
        {
            var leaf = Substitute.For<IBPlusLeafGrain>();
            leaf.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(
                new ChildDigestSnapshot { Hash = Bytes16(fill), EntryCount = fill, PublishSequence = 1 });
            factory.GetGrain<IBPlusLeafGrain>(id).Returns(leaf);
        }

        await grain.InitializeAsync("fox", Child0, Child1, childrenAreLeaves: true);
        var child = Substitute.For<IBPlusLeafGrain>();
        factory.GetGrain<IBPlusLeafGrain>(Child2).Returns(child);
        return (grain, state, child);
    }

    private static void AssertFoldsLinkedChild(FakePersistentState<InternalNodeState> state, ChildDigestSnapshot expected)
    {
        Assert.Multiple(() =>
        {
            Assert.That(state.State.Children.Select(c => c.ChildId), Does.Contain(Child2), "the child is linked");
            Assert.That(state.State.ChildDigests[Child2], Is.EqualTo(expected));
            Assert.That(state.State.SubtreeEntryCount, Is.EqualTo(3 + expected.EntryCount));
            Assert.That(state.State.SubtreeProjectionHash, Is.EqualTo(Bytes16((byte)(1 ^ 2 ^ expected.Hash![0]))));
        });
    }

    [Test]
    public async Task AcceptSplit_persists_the_link_and_the_child_digest_in_one_write()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>())
            .Returns(LinkedChildDigest with { PublishSequence = 11 });
        ChildDigestSnapshot? persisted = null;
        state.OnWriteState = s => persisted = s.ChildDigests.TryGetValue(Child2, out var d) ? d : null;
        var writes = state.WriteCount;

        await grain.AcceptSplitAsync("monkey", Child2);

        Assert.That(state.WriteCount - writes, Is.EqualTo(1));
        Assert.That(persisted, Is.EqualTo(LinkedChildDigest), "the one write carries the digest");
        AssertFoldsLinkedChild(state, LinkedChildDigest with { PublishSequence = 11 });
        await child.Received(1).SetParentAndGetChildDigestSnapshotAsync(GrainId.Create("internal", "digest-self"));
    }

    [Test]
    public async Task AcceptSplit_folds_a_child_write_that_landed_between_the_pull_and_the_link()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        var fresh = LinkedChildDigest with { Hash = Bytes16(7), EntryCount = 31, PublishSequence = 12 };
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(fresh);

        await grain.AcceptSplitAsync("monkey", Child2);

        AssertFoldsLinkedChild(state, fresh);
    }

    [Test]
    public async Task AcceptSplit_folds_a_child_write_whose_publish_the_ownership_guard_dropped()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        var fresh = LinkedChildDigest with { Hash = Bytes16(7), EntryCount = 31, PublishSequence = 12 };
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(fresh with { PublishSequence = 13 });

        await grain.OnChildDigestPublishedAsync(Child2, fresh);
        Assert.That(state.State.ChildDigests, Does.Not.ContainKey(Child2), "a node does not fold a child it does not own");
        await grain.AcceptSplitAsync("monkey", Child2);

        AssertFoldsLinkedChild(state, fresh with { PublishSequence = 13 });
    }

    [Test]
    public async Task AcceptSplit_folds_a_child_publish_parked_while_the_link_held_the_gate()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        var parked = LinkedChildDigest with { Hash = Bytes16(7), EntryCount = 31, PublishSequence = 12 };
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(async _ =>
        {
            await grain.OnChildDigestPublishedAsync(Child2, parked);
            return LinkedChildDigest with { PublishSequence = 11 };
        });

        await grain.AcceptSplitAsync("monkey", Child2);

        AssertFoldsLinkedChild(state, parked);
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task AcceptSplit_links_a_child_whose_digest_pull_faults_or_never_answers(bool hangs)
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        child.GetChildDigestSnapshotAsync().Returns(hangs
            ? new TaskCompletionSource<ChildDigestSnapshot>().Task
            : Task.FromException<ChildDigestSnapshot>(new TimeoutException("sibling unavailable")));
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(LinkedChildDigest);

        await grain.AcceptSplitAsync("monkey", Child2).WaitAsync(TimeSpan.FromSeconds(20));

        AssertFoldsLinkedChild(state, LinkedChildDigest);
    }

    [Test]
    public async Task AcceptSplit_that_divides_the_node_does_not_pull_and_leaves_the_new_child_to_its_owner()
    {
        var state = new FakePersistentState<InternalNodeState>();
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("internal", "digest-self"));
        var factory = Substitute.For<IGrainFactory>();
        var child = Substitute.For<IBPlusLeafGrain>();
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(child);
        var siblingContext = Substitute.For<IGrainContext>();
        siblingContext.GrainId.Returns(GrainId.Create("internal", Guid.NewGuid().ToString("N")));
        var sibling = Substitute.For<IBPlusInternalGrain, IGrainBase>();
        ((IGrainBase)sibling).GrainContext.Returns(siblingContext);
        factory.GetGrain<IBPlusInternalGrain>(Arg.Any<Guid>()).Returns(sibling);
        factory.GetGrain<IBPlusInternalGrain>(Arg.Any<Guid>(), Arg.Any<string?>()).Returns(sibling);
        factory.GetGrain<IBPlusInternalGrain>(Arg.Any<GrainId>()).Returns(sibling);
        var grain = new BPlusInternalGrain(context, state, factory, TestOptionsResolver.Create(maxInternalChildren: 3, factory: factory));
        await grain.InitializeForTreeAsync("divide-tree", "fox", Child0, Child1, childrenAreLeaves: true);
        await grain.AcceptSplitAsync("monkey", Child2);
        child.ClearReceivedCalls();

        var result = await grain.AcceptSplitAsync("rabbit", Child3);

        Assert.That(result, Is.Not.Null);
        Assert.That(state.State.ChildDigests, Does.Not.ContainKey(Child2).And.Not.ContainKey(Child3));
        await child.DidNotReceive().GetChildDigestSnapshotAsync();
        await child.DidNotReceiveWithAnyArgs().SetParentAndGetChildDigestSnapshotAsync(default);
        await sibling.Received(1).InitializeWithChildrenForTreeAsync(
            "divide-tree",
            Arg.Any<List<string?>>(),
            Arg.Is<List<GrainId>>(ids => ids.SequenceEqual(new[] { Child2, Child3 })),
            true);
    }

    [Test]
    public async Task AcceptSplit_redelivered_after_a_crash_before_the_seed_leaves_a_fresh_digest()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>())
            .Returns(Task.FromException<ChildDigestSnapshot>(new TimeoutException("activation lost")));
        Assert.ThrowsAsync<TimeoutException>(() => grain.AcceptSplitAsync("monkey", Child2));

        var fresh = LinkedChildDigest with { Hash = Bytes16(7), EntryCount = 31, PublishSequence = 12 };
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(fresh);
        await grain.AcceptSplitAsync("monkey", Child2);

        AssertFoldsLinkedChild(state, fresh);
        child.ClearReceivedCalls();
        await grain.AcceptSplitAsync("monkey", Child2);
        await child.DidNotReceiveWithAnyArgs().SetParentAndGetChildDigestSnapshotAsync(default);
    }

    [Test]
    public async Task AcceptSplit_redelivery_succeeds_while_the_linked_child_is_unavailable()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>())
            .Returns(Task.FromException<ChildDigestSnapshot>(new TimeoutException("sibling unavailable")));
        Assert.ThrowsAsync<TimeoutException>(() => grain.AcceptSplitAsync("monkey", Child2));

        Assert.That(await grain.AcceptSplitAsync("monkey", Child2), Is.Null, "the link is durable and owes nothing more");
        AssertFoldsLinkedChild(state, LinkedChildDigest);
    }

    [Test]
    public async Task AcceptSplit_whose_write_fails_drops_the_pulled_digest_with_the_link()
    {
        var (grain, state, child) = await CreateLinkingNodeAsync();
        child.GetChildDigestSnapshotAsync().Returns(LinkedChildDigest);
        child.SetParentAndGetChildDigestSnapshotAsync(Arg.Any<GrainId?>()).Returns(LinkedChildDigest);
        state.ThrowOnWrite = new IOException("link write failed");

        Assert.ThrowsAsync<IOException>(() => grain.AcceptSplitAsync("monkey", Child2));

        Assert.Multiple(() =>
        {
            Assert.That(state.State.Children, Has.Count.EqualTo(2));
            Assert.That(state.State.ChildDigests, Does.Not.ContainKey(Child2));
            Assert.That(state.State.SubtreeEntryCount, Is.EqualTo(3));
            Assert.That(state.State.SubtreeProjectionHash, Is.EqualTo(Bytes16(3)));
        });
    }

    [Test]
    public async Task OnChildDigestPublished_with_unchanged_content_writes_nothing_and_keeps_the_newer_sequence()
    {
        var (grain, state, _) = await CreateLinkingNodeAsync();
        var writes = state.WriteCount;
        var stored = state.State.ChildDigests[Child0];

        await grain.OnChildDigestPublishedAsync(Child0, stored with { PublishSequence = 9 });
        Assert.That(state.WriteCount, Is.EqualTo(writes));
        await grain.OnChildDigestPublishedAsync(Child0, stored with { PublishSequence = 5, EntryCount = 99 });

        Assert.That(state.State.ChildDigests[Child0], Is.EqualTo(stored with { PublishSequence = 9 }),
            "a publish older than the skipped one is still stale");
    }

    [Test]
    public async Task OnChildDigestPublished_repeated_after_a_failed_write_is_written()
    {
        var (grain, state, _) = await CreateLinkingNodeAsync();
        var changed = state.State.ChildDigests[Child0] with { EntryCount = 50, PublishSequence = 2 };
        state.ThrowOnWrite = new IOException("fold write failed");
        Assert.ThrowsAsync<IOException>(() => grain.OnChildDigestPublishedAsync(Child0, changed));
        var writes = state.WriteCount;

        await grain.OnChildDigestPublishedAsync(Child0, changed with { PublishSequence = 3 });

        Assert.That(state.WriteCount, Is.EqualTo(writes + 1));
    }
}