using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>The order in which leaves that opened with divisions owed divide, and what holds them up.</summary>
public sealed class OpenedLeafDivisionQueueTests
{
    private static bool[] Turns(IEnumerable<OpenedLeafDivisionQueue.Place> places) => [.. places.Select(p => p.IsTurn)];

    private static OpenedLeafDivisionQueue.Place[] Enter(OpenedLeafDivisionQueue queue, int leaves) =>
        [.. Enumerable.Range(0, leaves).Select(_ => queue.Enter())];

    [Test]
    public async Task Leaves_have_their_turn_in_order_a_few_at_a_time()
    {
        var queue = new OpenedLeafDivisionQueue(() => false, new ManualTimeProvider());
        var leaves = Enter(queue, OpenedLeafDivisionQueue.Places + 3);
        Assert.That(Turns(leaves), Is.EqualTo(new[] { true, true, false, false, false }));

        leaves[1].Dispose();
        leaves[1].Dispose();
        Assert.That(Turns(leaves), Is.EqualTo(new[] { true, false, true, false, false }), "one place passes to one leaf");

        // A leaf that closes before its turn takes no place.
        leaves[3].Dispose();
        Assert.That(await leaves[3].Turn, Is.False);
        leaves[0].Dispose();
        Assert.That(Turns(leaves), Is.EqualTo(new[] { false, false, true, false, true }));
        Assert.That(queue.Waiting, Is.Zero);
    }

    [Test]
    public void No_division_begins_while_an_opening_waits_for_its_permit_and_all_have_their_turn_afterwards()
    {
        var waits = true;
        var time = new ManualTimeProvider();
        var queue = new OpenedLeafDivisionQueue(() => waits, time);
        var leaves = Enter(queue, OpenedLeafDivisionQueue.Places + 1);
        time.Advance(3 * OpenedLeafDivisionQueue.PermitPoll);
        Assert.That(Turns(leaves), Is.All.False);

        waits = false;
        time.Advance(OpenedLeafDivisionQueue.PermitPoll);
        Assert.That(Turns(leaves), Is.EqualTo(new[] { true, true, false }), "with no further call");
        leaves[0].Dispose();
        Assert.That(leaves[2].IsTurn, Is.True);
    }

    [Test]
    public void A_leaf_that_never_gives_its_place_back_loses_it()
    {
        var time = new ManualTimeProvider();
        var queue = new OpenedLeafDivisionQueue(() => false, time);
        var leaves = Enter(queue, OpenedLeafDivisionQueue.Places * 2);

        time.Advance(OpenedLeafDivisionQueue.PlaceLimit);
        Assert.That(Turns(leaves), Is.EqualTo(new[] { false, false, true, true }));

        // It gives back late what it no longer has.
        leaves[0].Dispose();
        Assert.That(queue.Enter().IsTurn, Is.False);
    }
}
