using NSubstitute;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Replication.Tests.Grains;

// The backlog of an outage: failed calls have brought the batch size down to one, and one tick sends
// all that has gathered meanwhile (epic #7131).
public partial class ReplicationShipperGrainTests
{
    /// <summary>
    /// The size grows with every acknowledged batch, and the next batch of the same tick has it. Taken once
    /// for the tick, it stayed at one for the whole backlog.
    /// </summary>
    [Test]
    public async Task After_an_outage_the_batches_of_one_tick_grow([Values(1, 4)] int window)
    {
        var sizes = await SendAfterAnOutageAsync(window, 100, static _ => null);

        Assert.That(sizes.Sum(), Is.EqualTo(100), "everything is sent");
        Assert.That(sizes[0], Is.EqualTo(1), "precondition: the failures have brought the size down to one");
        Assert.That(sizes.Max(), Is.GreaterThan(16));
        Assert.That(sizes, Has.Count.LessThan(15), string.Join(',', sizes));
    }

    /// <summary>
    /// A receiver that asks for small batches ends the tick, and gets them in the next one. Once it no longer
    /// asks, the batches of that same tick have their full size again.
    /// </summary>
    [Test]
    public async Task A_receivers_wish_for_small_batches_holds_until_it_is_taken_back([Values(1, 4)] int window)
    {
        var opts = OutageOptions(window);
        opts.AdaptiveBatchSizingEnabled = false;
        opts.ShipBatchSize = 10;
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        var sizes = new List<int>();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            sizes.Add(call.Arg<ReplicationBatch>().EncodedEnvelope!.Value.EncodedEntries.Length);
            return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero, SuggestedBatchSize = sizes.Count == 1 ? 2 : null };
        });
        feed.Append(MakeEntry("k0", ticks: 1));
        await grain.PumpForTestingAsync(CancellationToken.None);
        for (var i = 1; i <= 42; i++)
        {
            feed.Append(MakeEntry($"k{i}", ticks: i + 1));
        }

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(sizes.Take(3), Is.EqualTo(new[] { 1, 2, 10 }), string.Join(',', sizes));
        Assert.That(sizes.Sum(), Is.EqualTo(43));
    }

    /// <summary>A wish that comes in the middle of the backlog ends the tick at once, however far the size has grown.</summary>
    [Test]
    public async Task A_receivers_wish_in_the_middle_of_a_backlog_ends_the_tick([Values(1, 4)] int window)
    {
        var sizes = await SendAfterAnOutageAsync(window, 200, static sent => sent == 4 ? 3 : null);

        Assert.That(sizes, Has.Count.InRange(4, 4 + window), string.Join(',', sizes));
        Assert.That(sizes.Sum(), Is.LessThan(200));
    }

    /// <summary>Eight calls fail, then the link is back: the sizes of the batches one tick sends.</summary>
    private static async Task<List<int>> SendAfterAnOutageAsync(int window, int entries, Func<int, int?> wish)
    {
        var (grain, _, feed, transport, _, _, _) = Create(OutageOptions(window));
        var (down, sizes) = (true, new List<int>());
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            if (down)
            {
                throw new IOException("the link is down");
            }

            sizes.Add(call.Arg<ReplicationBatch>().EncodedEnvelope!.Value.EncodedEntries.Length);
            return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero, SuggestedBatchSize = wish(sizes.Count) };
        });
        for (var i = 1; i <= entries; i++)
        {
            feed.Append(MakeEntry($"k{i}", ticks: i));
        }

        for (var failed = 0; failed < 8; failed++)
        {
            await grain.PumpForTestingAsync(CancellationToken.None);
            await Task.Delay(20);
        }

        down = false;
        await grain.PumpForTestingAsync(CancellationToken.None);
        return sizes;
    }

    private static LatticeReplicationOptions OutageOptions(int window) => new()
    {
        ClusterId = LocalCluster,
        ShipCursorWriteInterval = 1,
        ReplogPartitions = 1,
        ShipBatchSize = 64,
        ShipMaxInFlight = window,
        AdaptiveBatchLatencyThreshold = TimeSpan.FromSeconds(30),
        ShipBackoffInitial = TimeSpan.FromMilliseconds(1),
        ShipBackoffMax = TimeSpan.FromMilliseconds(1),
        ShipBackoffJitter = 0.0,
    };
}
