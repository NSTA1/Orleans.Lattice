using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Range reads of a leaf while a division moves its upper half to a new sibling (#6966).</summary>
public partial class BPlusLeafGrainTests
{
    private static readonly GrainId MovingTo = GrainId.Create("leaf", "moving-to");

    /// <summary>
    /// A leaf over [a, z) that is moving the keys from "m" on. Both leaves hold "m" and "p";
    /// the leaf itself has deleted "m" and overwritten "p" since they were copied.
    /// </summary>
    private static (BPlusLeafGrain Leaf, IBPlusLeafGrain Sibling) DividingLeaf(
        GrainId? next = null, string siblingHigh = "z", (GrainId Id, IBPlusLeafGrain Leaf)? beyond = null)
    {
        static KeyValuePair<string, byte[]> Old(string key) => KeyValuePair.Create(key, "old"u8.ToArray());
        var sibling = Substitute.For<IBPlusLeafGrain>();
        sibling.GetKeysAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<LatticePredicateNode?>())
            .Returns(_ => ["m", "p", "q"]);
        sibling.GetEntriesAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<LatticePredicateNode?>())
            .Returns(_ => [Old("m"), Old("p"), Old("q")]);
        var siblingLink = new LeafChainLink
        {
            KeyRange = new LeafKeyRange { LowKeyInclusive = "m", HighKeyExclusive = siblingHigh },
            NextSibling = beyond?.Id,
        };
        sibling.GetKeyRangeAndNextSiblingAsync().Returns(siblingLink);
        sibling.GetKeysAndNextSiblingAsync(Arg.Any<string?>(), Arg.Any<string?>()).Returns(_ => (["m", "p", "q"], siblingLink));

        var state = new FakePersistentState<LeafNodeState>();
        state.State.LowKeyInclusive = "a";
        state.State.HighKeyExclusive = "z";
        state.State.SplitInFlight = true;
        state.State.SplitKey = "m";
        state.State.SplitSiblingId = MovingTo;
        state.State.NextSibling = next ?? MovingTo;
        var stubs = new Dictionary<GrainId, IBPlusLeafGrain> { [MovingTo] = sibling };
        if (beyond is { } further)
        {
            stubs[further.Id] = further.Leaf;
        }

        var leaf = CreateGrain(state, leafStubs: stubs);
        var stamp = new HybridLogicalClock { WallClockTicks = 5 };
        leaf.CacheForTest.StoreRow("b", LwwValue<byte[]>.Create("own"u8.ToArray(), stamp));
        leaf.CacheForTest.StoreRow("m", LwwValue<byte[]>.Tombstone(stamp));
        leaf.CacheForTest.StoreRow("p", LwwValue<byte[]>.Create("own"u8.ToArray(), stamp));
        return (leaf, sibling);
    }

    [Test]
    public async Task A_dividing_leaf_answers_for_the_moving_half_and_its_own_rows_decide()
    {
        using var understood = LatticeDividingReadContext.BeginScope();
        var (leaf, _) = DividingLeaf();

        var entries = await leaf.GetEntriesAsync();
        var (keys, link) = await leaf.GetKeysAndNextSiblingAsync(null, null);
        var count = await leaf.CountAndNextSiblingAsync(null, null);

        Assert.Multiple(() =>
        {
            Assert.That(entries.Select(entry => $"{entry.Key}={Encoding.UTF8.GetString(entry.Value)}"),
                Is.EqualTo(new[] { "b=own", "p=own", "q=old" }), "m is deleted here, and p is newer here");
            Assert.That(keys, Is.EqualTo(new[] { "b", "p", "q" }));
            Assert.That(count.Count, Is.EqualTo(3));
            Assert.That(link, Is.EqualTo(count.Link));
            Assert.That(link.Dividing, Is.True);
            Assert.That(link.KeyRange.HighKeyExclusive, Is.EqualTo("z"));
        });
    }

    [Test]
    public async Task A_dividing_leaf_gives_a_caller_that_does_not_say_it_understands_its_own_rows_only()
    {
        // As v10.6.0 answers, whose shard root would misread anything more.
        var (leaf, sibling) = DividingLeaf();

        var entries = await leaf.GetEntriesAsync();
        var (keys, link) = await leaf.GetKeysAndNextSiblingAsync(null, null);
        var count = await leaf.CountAndNextSiblingAsync(null, null);

        Assert.Multiple(() =>
        {
            Assert.That(entries.Select(entry => entry.Key), Is.EqualTo(new[] { "b", "p" }));
            Assert.That(keys, Is.EqualTo(new[] { "b", "p" }));
            Assert.That(count.Count, Is.EqualTo(2));
            Assert.That(link.Dividing, Is.False);
            Assert.That(count.Link.Dividing, Is.False);
            Assert.That(sibling.ReceivedCalls(), Is.Empty);
        });
    }

    [Test]
    public async Task A_dividing_leaf_passes_the_bounds_and_the_predicate_on_and_asks_nothing_below_the_moving_half()
    {
        using var understood = LatticeDividingReadContext.BeginScope();
        var (leaf, sibling) = DividingLeaf();
        LatticePredicateNode predicate = default;

        await leaf.GetKeysAsync("n", "y", "o", "x", predicate);
        await sibling.Received(1).GetKeysAsync("o", "y", "o", "x", predicate);

        sibling.ClearReceivedCalls();
        Assert.That(await leaf.GetKeysAsync("a", "m"), Is.EqualTo(new[] { "b" }));
        Assert.That(sibling.ReceivedCalls(), Is.Empty);
    }

    [Test]
    public async Task A_dividing_leaf_does_not_call_a_sibling_the_chain_does_not_name_yet()
    {
        using var understood = LatticeDividingReadContext.BeginScope();
        var (leaf, sibling) = DividingLeaf(next: GrainId.Create("leaf", "old-successor"));

        Assert.That(await leaf.GetKeysAsync(), Is.EqualTo(new[] { "b", "p" }));
        Assert.That(sibling.ReceivedCalls(), Is.Empty);
    }

    [Test]
    public async Task A_dividing_leaf_whose_sibling_has_divided_in_turn_asks_the_next_one_too()
    {
        using var understood = LatticeDividingReadContext.BeginScope();
        var beyond = Substitute.For<IBPlusLeafGrain>();
        beyond.GetKeysAndNextSiblingAsync(Arg.Any<string?>(), Arg.Any<string?>()).Returns(_ => (["s"], default));
        var (leaf, _) = DividingLeaf(siblingHigh: "r", beyond: (GrainId.Create("leaf", "beyond"), beyond));

        Assert.That(await leaf.GetKeysAsync(), Is.EqualTo(new[] { "b", "p", "q", "s" }));
    }

    /// <summary>
    /// A walk that met the sibling as well would ask it three times for one answer, and
    /// each time wait for the rows it is taking in.
    /// </summary>
    [Test]
    public async Task A_dividing_leaf_asks_its_sibling_once_and_sends_a_count_on_past_it()
    {
        using var understood = LatticeDividingReadContext.BeginScope();
        var successor = GrainId.Create("leaf", "old-successor");
        var (leaf, sibling) = DividingLeaf(beyond: (successor, Substitute.For<IBPlusLeafGrain>()));

        var count = await leaf.CountAndNextSiblingAsync(null, null);

        Assert.Multiple(() =>
        {
            Assert.That(count.Count, Is.EqualTo(3));
            Assert.That(count.Link.NextSibling, Is.EqualTo(successor));
            Assert.That(sibling.ReceivedCalls().Count(), Is.EqualTo(1));
        });
    }

    [Test]
    public async Task A_leaf_says_which_sibling_its_last_division_made_and_whether_it_is_still_moving_rows()
    {
        var (leaf, _) = DividingLeaf();
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var link = await leaf.GetKeyRangeAndPrevSiblingAsync();

        Assert.Multiple(() =>
        {
            Assert.That(link.DividedInto, Is.EqualTo(MovingTo));
            Assert.That(link.Dividing, Is.True);
            Assert.That(link.DividedSince(started), Is.True);
            Assert.That((link with { Dividing = false, SinceDivision = TimeSpan.FromHours(1) }).DividedSince(started), Is.False);
            Assert.That(new LeafPrevChainLink().DividedSince(0), Is.False, "an older leaf says nothing, and nothing is taken back");
        });
    }
}
