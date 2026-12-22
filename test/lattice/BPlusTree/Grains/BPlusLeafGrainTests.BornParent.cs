using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A split sibling is born knowing its donor's parent (#6944), so the link that re-parents
/// it to that node has nothing to write.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static SiblingInitialization BornUnder(GrainId? parentId) => new()
    {
        TreeId = "born-tree",
        LowKeyInclusive = "m",
        SplitBirth = true,
        ParentId = parentId,
    };

    [Test]
    public async Task Split_sends_the_sibling_the_donor_s_parent()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var sibling = CreateSplitSiblingStub();
        var grain = CreateGrain(state, siblingStub: sibling);
        await grain.SetAsync("a", Encoding.UTF8.GetBytes("1"));
        await grain.SetAsync("z", Encoding.UTF8.GetBytes("2"));
        state.State.ParentId = LeafTestParentId;

        ArmInterruptedSplit(state, sibling, splitKey: "m");
        await grain.SetAsync("b", Encoding.UTF8.GetBytes("3"));

        Assert.That(SiblingInitializationsOn(sibling).Single().ParentId, Is.EqualTo(LeafTestParentId));
    }

    [Test]
    public async Task A_sibling_born_under_its_parent_is_linked_by_it_without_a_write()
    {
        var (grain, state, _) = CreateGrainWithParent();
        await grain.InitializeSiblingAsync(BornUnder(LeafTestParentId));
        Assert.That(state.State.ParentId, Is.EqualTo(LeafTestParentId));
        var writes = state.WriteCount;

        await grain.SetParentAndGetChildDigestSnapshotAsync(LeafTestParentId);

        Assert.That(state.WriteCount, Is.EqualTo(writes));
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task A_sibling_born_under_a_stale_or_unsent_parent_is_re_parented_at_the_link(bool stale)
    {
        var (grain, state, _) = CreateGrainWithParent();
        await grain.InitializeSiblingAsync(BornUnder(stale ? GrainId.Create("internal", "earlier-parent") : null));

        await grain.SetParentAndGetChildDigestSnapshotAsync(LeafTestParentId);

        Assert.That(state.State.ParentId, Is.EqualTo(LeafTestParentId));
    }

    [Test]
    public async Task A_resumed_birth_does_not_undo_a_re_parent()
    {
        var (grain, state, _) = CreateGrainWithParent();
        await grain.InitializeSiblingAsync(BornUnder(GrainId.Create("internal", "earlier-parent")));
        await grain.SetParentAsync(LeafTestParentId);

        await grain.InitializeSiblingAsync(BornUnder(GrainId.Create("internal", "earlier-parent")));

        Assert.That(state.State.ParentId, Is.EqualTo(LeafTestParentId));
    }

    [Test]
    public async Task A_sibling_publishes_no_digest_until_its_parent_links_it()
    {
        var (grain, _, parent) = CreateGrainWithParent();
        await grain.InitializeSiblingAsync(BornUnder(LeafTestParentId));
        await grain.SetAsync("n", Encoding.UTF8.GetBytes("1"));
        await parent.DidNotReceiveWithAnyArgs().OnChildDigestPublishedAsync(default, default);

        var seed = await grain.SetParentAndGetChildDigestSnapshotAsync(LeafTestParentId);
        Assert.That(seed.EntryCount, Is.EqualTo(1), "the link reads what the sibling did not publish");
        await grain.SetAsync("o", Encoding.UTF8.GetBytes("2"));

        await parent.Received(1).OnChildDigestPublishedAsync(
            Arg.Any<GrainId>(), Arg.Is<ChildDigestSnapshot>(s => s.EntryCount == 2));
    }

    [Test]
    public async Task A_birth_whose_write_fails_leaves_no_parent()
    {
        var (grain, state, _) = CreateGrainWithParent();
        state.ThrowOnWrite = new IOException("birth write failed");

        Assert.ThrowsAsync<IOException>(() => grain.InitializeSiblingAsync(BornUnder(LeafTestParentId)));

        Assert.That(state.State.ParentId, Is.Null);
    }
}