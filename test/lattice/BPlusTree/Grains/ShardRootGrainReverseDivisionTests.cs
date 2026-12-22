using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// What a reverse scan page hands back when it cannot find out whether the leaf it ended on
/// was still being filled by the leaf to its left (#6966).
/// </summary>
[TestFixture]
public sealed class ShardRootGrainReverseDivisionTests
{
    private const string ShardKey = "reverse-division/0";

    /// <summary>Three leaves, a to h, h to p and p on; a walk starts at the last.</summary>
    private static (ShardRootGrain Grain, IBPlusLeafGrain[] Leaves) Create(params string[][] rows)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", ShardKey));
        var bounds = new[] { "a", "h", "p", null };
        var ids = Enumerable.Range(0, 3).Select(i => GrainId.Create("leaf", $"leaf{i}")).ToArray();
        var state = new FakePersistentState<ShardRootState>();
        state.State.RootNodeId = ids[2];
        state.State.RootIsLeaf = true;
        var factory = Substitute.For<IGrainFactory>();
        var leaves = new IBPlusLeafGrain[3];
        for (var i = 0; i < 3; i++)
        {
            var leaf = LeafSubstituteCombinedCalls.CreateComposed();
            var keys = rows[i];
            leaf.GetKeysAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<LatticePredicateNode?>())
                .Returns(_ => keys.ToList());
            leaf.Separate().GetKeyRangeAsync().Returns(new LeafKeyRange { LowKeyInclusive = bounds[i], HighKeyExclusive = bounds[i + 1] });
            leaf.GetNextSiblingAsync().Returns(i < 2 ? ids[i + 1] : null);
            leaf.GetPrevSiblingAsync().Returns(i > 0 ? ids[i - 1] : null);
            factory.GetGrain<IBPlusLeafGrain>(ids[i]).Returns(leaf);
            leaves[i] = leaf;
        }

        var options = TestOptionsResolver.Create(
            baseOptions: new LatticeOptions
            {
                MaxScanPageDuration = TimeSpan.Zero,
                MaxScanPageStallDuration = TimeSpan.FromMilliseconds(500),
            },
            shardCount: 1,
            factory: factory);
        return (new ShardRootGrain(context, state, factory, options,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ShardRootGrain>.Instance,
            TestMutationObservers.NoObservers()), leaves);
    }

    private static void Park(IBPlusLeafGrain leaf) =>
        leaf.GetKeysAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<LatticePredicateNode?>())
            .Returns(new TaskCompletionSource<List<string>>().Task);

    [Test]
    public async Task A_page_ends_as_before_when_the_leaf_to_the_left_has_lost_its_row()
    {
        var (grain, leaves) = Create(["b"], ["i"], ["q"]);
        leaves[0].Separate().GetKeyRangeAsync().Returns(
            Task.FromException<LeafKeyRange>(new LeafStateRowLostException("leaf0", null, "test", null)));

        var page = await grain.GetSortedKeysBatchReverseAsync(null, null, pageSize: 2);

        Assert.That(page.Keys, Is.EqualTo(new[] { "q", "i" }));
        Assert.That(page.HasMore, Is.True, "the next page starts at that leaf and meets the fault");
    }

    [Test]
    public async Task A_page_cut_off_by_its_ceiling_leaves_out_a_leaf_it_has_not_checked()
    {
        var (grain, leaves) = Create(["b"], ["i"], ["q"]);
        Park(leaves[0]);

        var page = await grain.GetSortedKeysBatchReverseAsync(null, null, pageSize: 100);

        Assert.That(page.Keys, Is.EqualTo(new[] { "q" }));
        Assert.That(page.HasMore, Is.True);
    }

    [Test]
    public async Task A_page_cut_off_by_its_ceiling_still_gets_further_than_the_one_before()
    {
        // The leaf the page starts on was returned already, so it adds nothing.
        var (grain, leaves) = Create(["b"], ["i"], []);
        Park(leaves[0]);

        var page = await grain.GetSortedKeysBatchReverseAsync(null, null, pageSize: 100);

        Assert.That(page.Keys, Is.EqualTo(new[] { "i" }));
        Assert.That(page.HasMore, Is.True);
    }
}
