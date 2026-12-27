using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>What a bulk call sends again to another copy of the tree (issue #7153).</summary>
[TestFixture]
public sealed class BulkPartsTests
{
    /// <summary>
    /// It carries the time at which a silo named the routing that the first stored part went by. The call can run in a
    /// client, whose clock may be ahead and would then let the entries replace newer writes.
    /// </summary>
    [Test]
    public async Task What_is_sent_again_carries_the_time_of_a_silo([Values] bool firstAttemptStoresSomething)
    {
        var map = ShardMap.CreateDefault(2, 2);
        List<KeyValuePair<string, byte[]>> In(int shard) =>
            [new(Enumerable.Range(0, 100).Select(static i => $"k{i}").First(key => map.Resolve(key) == shard), [1])];
        RoutingInfo At(string copy, int second) => new(copy, map) { AnsweredAt = Second(second) };
        var lattice = Substitute.For<ILattice>();
        lattice.GetRoutingAsync(true, Arg.Any<CancellationToken>()).Returns(
            new ValueTask<RoutingInfo>(At(firstAttemptStoresSomething ? "new" : "old", 2)), new ValueTask<RoutingInfo>(At("new", 3)));
        var factory = Substitute.For<IGrainFactory>();
        var stamps = new List<object?>();
        var attempts = 0;
        factory.GetGrain<IShardRootGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(shards =>
        {
            var key = shards.ArgAt<string>(0);
            var shard = Substitute.For<IShardRootGrain>();
            shard.BulkAppendAsync(Arg.Any<string>(), Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ =>
            {
                if (key == "new/0")
                    stamps.Add(RequestContext.Get(LatticeEventConstants.BulkSentAgainRequestContextKey));
                var isRefused = key == "old/1" || (key == "old/0" && !firstAttemptStoresSomething && ++attempts == 1);
                return isRefused ? Task.FromException(new StaleTreeRoutingException("t", "old", "new")) : Task.CompletedTask;
            });
            return shard;
        });

        await BulkParts.SendAsync(lattice, "t", factory, At("old", 1), "op", [(0, In(0)), (1, In(1))], intoEmpty: false, CancellationToken.None);

        Assert.That(stamps, Is.EqualTo(new object[] { Second(firstAttemptStoresSomething ? 1 : 2) }));

        static HybridLogicalClock Second(int second) => new() { WallClockTicks = second * TimeSpan.TicksPerSecond };
    }
}
