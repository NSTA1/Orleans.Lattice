using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6900: <see cref="ShardRootGrain.SetManyPreparedAsync"/> writes a saga's
/// prepared batch as <see cref="ShardRootGrain.SetManyAsync"/> does and passes back
/// the stamps its leaf bucketed - or nothing, whenever the leaf could not vouch for
/// every key, a leaf call was retried, or the leaf's silo predates the method, so
/// the saga reads the stamps back instead.
/// </summary>
public class ShardRootGrainSetManyPreparedTests
{
    private const string TreeId = "tree";
    private const int ShardIndex = 0;
    private static readonly HybridLogicalClock StampP = new() { WallClockTicks = 7_000, Counter = 3 };

    private static (ShardRootGrain Grain, IBPlusLeafGrain Leaf) CreateHarness()
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", $"{TreeId}/{ShardIndex}"));

        var state = new FakePersistentState<ShardRootState>();
        state.State.RootNodeId = GrainId.Create("leaf", "root-leaf");
        state.State.RootIsLeaf = true;

        var factory = Substitute.For<IGrainFactory>();
        var optionsResolver = TestOptionsResolver.Create(baseOptions: new LatticeOptions(), factory: factory);

        var leaf = Substitute.For<IBPlusLeafGrain>();
        leaf.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(Task.FromResult<SplitResult?>(null));
        leaf.SetManyStampedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<WalRoutingStamp>())
            .Returns(Task.FromResult<SplitResult?>(null));
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(leaf);

        var grain = new ShardRootGrain(
            context, state, factory, optionsResolver,
            NullLogger<ShardRootGrain>.Instance, TestMutationObservers.NoObservers());
        return (grain, leaf);
    }

    private static List<KeyValuePair<string, byte[]>> Batch(params string[] keys) =>
        keys.Select(k => new KeyValuePair<string, byte[]>(k, [1])).ToList();

    private static int PlainBatchCalls(IBPlusLeafGrain leaf) =>
        leaf.ReceivedCalls().Count(c => c.GetMethodInfo().Name is nameof(IBPlusLeafGrain.SetManyAsync) or nameof(IBPlusLeafGrain.SetManyStampedAsync));

    [Test]
    public async Task The_stamps_the_leaf_bucketed_are_returned()
    {
        var (grain, leaf) = CreateHarness();
        leaf.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<WalRoutingStamp>())
            .Returns(new PreparedSetManyResult { Stamps = new() { ["a"] = StampP, ["b"] = null } });

        var stamps = await grain.SetManyPreparedAsync(Batch("a", "b"));

        Assert.That(stamps, Is.EquivalentTo(new Dictionary<string, HybridLogicalClock?> { ["a"] = StampP, ["b"] = null }));
        Assert.That(PlainBatchCalls(leaf), Is.Zero, "the batch is written once, by the prepared call");
    }

    [Test]
    public async Task Nothing_is_returned_when_the_leaf_could_not_vouch_for_every_key()
    {
        var (grain, leaf) = CreateHarness();
        leaf.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<WalRoutingStamp>())
            .Returns(new PreparedSetManyResult { Stamps = null });

        Assert.That(await grain.SetManyPreparedAsync(Batch("a")), Is.Null);
    }

    [Test]
    public async Task A_leaf_that_predates_the_method_takes_the_plain_batch_and_nothing_is_returned()
    {
        var (grain, leaf) = CreateHarness();
        leaf.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<WalRoutingStamp>())
            .ThrowsAsync(new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " 'ol.leaf.setmanyprepared'"));

        var stamps = await grain.SetManyPreparedAsync(Batch("a"));

        Assert.That(stamps, Is.Null, "an older leaf reports nothing");
        Assert.That(PlainBatchCalls(leaf), Is.EqualTo(1), "the batch is still written, through the method the leaf knows");
    }

    [Test]
    public async Task A_retried_leaf_call_returns_nothing()
    {
        // The attempt before a retry may have bucketed keys the retry does not report.
        var (grain, leaf) = CreateHarness();
        leaf.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<WalRoutingStamp>())
            .Returns(
                _ => Task.FromException<PreparedSetManyResult>(new TimeoutException("leaf timed out")),
                _ => Task.FromResult(new PreparedSetManyResult { Stamps = new() { ["a"] = StampP } }));

        var stamps = await grain.SetManyPreparedAsync(Batch("a"));

        Assert.That(stamps, Is.Null);
        Assert.That(PlainBatchCalls(leaf), Is.EqualTo(1), "the retry writes the plain batch once the report is given up");
    }

    [Test]
    public async Task SetManyAsync_never_asks_the_leaf_for_stamps()
    {
        var (grain, leaf) = CreateHarness();

        await grain.SetManyAsync(Batch("a"));

        await leaf.DidNotReceiveWithAnyArgs().SetManyPreparedAsync(default!, default);
        Assert.That(PlainBatchCalls(leaf), Is.EqualTo(1));
    }
}
