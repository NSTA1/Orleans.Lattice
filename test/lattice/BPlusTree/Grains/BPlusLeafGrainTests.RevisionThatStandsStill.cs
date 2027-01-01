using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// An activation that Orleans gives up while it is stuck in a call leaves its revision behind, and no hook
    /// takes it out. So a cache does not trust a number that stands still for ever.
    /// </summary>
    [Test]
    public async Task Cache_asks_again_after_a_second_although_the_revision_stands_still()
    {
        var stuck = CreateGrain(replicaId: $"stuck-{Guid.NewGuid():N}");
        var id = ((IGrainBase)stuck).GrainContext.GrainId;
        await ((IGrainBase)stuck).OnActivateAsync(CancellationToken.None);
        var (elsewhere, rows) = LeafElsewhere();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var cache = CacheBefore(id, elsewhere);
        cache.Clock = clock;
        Assert.That(await cache.GetAsync("key"), Is.Null, "precondition: there is no such row yet");

        rows["key"] = LwwValue<byte[]>.Create([1], HybridLogicalClock.Tick(HybridLogicalClock.Zero));
        clock.Advance(LeafCacheGrain.RevisionTrustedFor - TimeSpan.FromMilliseconds(1));
        Assert.That(await cache.GetAsync("key"), Is.Null, "the cache asks although the revision is young and has not moved");

        clock.Advance(TimeSpan.FromMilliseconds(1));
        Assert.That(await cache.GetAsync("key"), Is.Not.Null, "the cache did not ask the leaf again");
    }
}
