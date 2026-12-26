using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7122: a projection rebuild had to open a new leaf of the stored graft, which may lack entries of the append since.
/// </summary>
public sealed partial class ShardRootGrainBulkLoadGraftTests
{
    [Test]
    public async Task An_append_whose_new_leaf_was_rebuilt_writes_its_entries_again_when_it_is_repeated([Values] bool anotherCallFirst)
    {
        var h = CreateHarness();
        SeedPendingGraft(h, "op", rootWasLeaf: false);
        var graft = h.State.State.PendingBulkGraft! with { EntriesMayBeMissing = true };
        h.State.State.PendingBulkGraft = graft;
        if (anotherCallFirst)
        {
            _ = await h.Grain.GetAsync("k0000");
            Assert.Multiple(() =>
            {
                Assert.That(h.State.State.PendingBulkGraft, Is.Null, "the graft is completed");
                Assert.That(h.State.State.LastCompletedBulkOperationId, Is.Null, "the operation is not");
            });
        }

        await h.Grain.BulkAppendAsync("op", Pairs(2));

        Assert.That(h.Leaves.Values.SelectMany(MergedKeySets).SelectMany(keys => keys), Is.SupersetOf(new[] { "k0000", "k0001" }));
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.EqualTo("op"));
        Assert.That(h.State.State.PendingLeafClears, Is.Empty);
        await h.Leaf(graft.NewLeaves[0].LeafId).DidNotReceive().ClearGrainStateAsync();
    }

    [Test]
    public async Task A_graft_that_goes_behind_a_new_half_keeps_what_a_rebuild_has_noted()
    {
        var h = CreateHarness();
        SeedGraftOnDividedLeaf(h, "j");
        h.State.State.PendingBulkGraft = h.State.State.PendingBulkGraft! with { EntriesMayBeMissing = true };

        _ = await h.Grain.GetAsync("k0000");

        Assert.That(h.State.State.PendingBulkGraft, Is.Null, "precondition: the graft is completed");
        Assert.That(h.State.State.LastCompletedBulkOperationId, Is.Null);
    }

    /// <summary>
    /// Issue #7121: a slow call goes by the graft it has read, which another call has given up since. An append made again
    /// after a clear can give its leaves other separators.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task Leaves_are_not_cleared_while_a_call_still_completes_their_append()
    {
        ShardRootGrain.AbandonedAppendAgeForTest = TimeSpan.Zero;
        try
        {
            var rig = CreateHintRig();
            var h = rig.H;
            var existing = SeedAppendTail(h);
            h.Factory.When(f => f.GetGrain<IBPlusLeafGrain>(Arg.Any<Guid>())).Do(call =>
            {
                if (call.ArgAt<Guid>(0) != existing.GetGuidKey())
                    ResolveLeaf(h.Leaves, call.ArgAt<Guid>(0)).SetPrevSiblingAsync(Arg.Any<GrainId?>()).Returns(Task.FromException(new IOException()));
            });
            Assert.That(async () => await h.Grain.BulkAppendAsync("op", Pairs(2)), Throws.InstanceOf<IOException>(), "precondition: the append breaks off");
            var appended = h.Leaf(h.State.State.PendingBulkGraft!.NewLeaves[0].LeafId);
            appended.GetKeyRangeAndNextSiblingAsync().Returns(new LeafChainLink { KeyRange = new LeafKeyRange { LowKeyInclusive = "k0000" } });

            var slow = new TaskCompletionSource<LeafChainLink>();
            h.Leaf(existing).GetKeyRangeAndNextSiblingAsync().Returns(slow.Task, Task.FromResult(new LeafChainLink()));
            var slowCall = h.Grain.GetAsync("a");
            Assert.That(slowCall.IsCompleted, Is.False, "precondition: a call is completing the append");
            h.State.State.PendingBulkGraft = null; // as another call leaves it that gave the append up

            await h.Grain.CloseBulkSwitchesForTestingAsync();

            await appended.DidNotReceive().ClearGrainStateAsync();
            Assert.That((await ShardMarkerAsync(rig)).BulkLeafCounts, Contains.Key("op"), "it looks again later");

            slow.SetException(new IOException());
            Assert.That(async () => await slowCall, Throws.InstanceOf<IOException>());
            await h.Grain.CloseBulkSwitchesForTestingAsync();

            await appended.Received().ClearGrainStateAsync();
        }
        finally
        {
            ShardRootGrain.AbandonedAppendAgeForTest = null;
        }
    }
}
