using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class LeafCacheGrainTests
{
    /// <summary>
    /// Another cluster's change of a counter goes just above the row, or keeps the stamp it was made at. Either can be far below what the leaf has published
    /// since for other keys (issue #7131). A cache that is up to date, and a copy that reads the leaf again, get the row all the same.
    /// </summary>
    [TestCase(10, Description = "older than the row, so it goes just above it")]
    [TestCase(30, Description = "newer than the row, and older than the leaf's other write")]
    public async Task A_change_that_lands_below_the_leafs_published_clock_reaches_the_cache_and_a_copy(long madeAt)
    {
        var (cache, leaf, _) = CreateCacheOverRealLeaf(nameof(A_change_that_lands_below_the_leafs_published_clock_reaches_the_cache_and_a_copy), holdsCounters: true);
        await ChangeAsync("k", "here", 3, at: 20, origin: null);
        await ChangeAsync("l", "here", 1, at: null, origin: null);
        Assert.That((await ReadAsync("k"), await ReadAsync("l")), Is.EqualTo((3, 1)));
        Assert.That(await CopiedAsync("k"), Is.EqualTo(3), "precondition: the first page of the copy");

        await ChangeAsync("k", "west", 5, madeAt, "west");

        var published = (await leaf.GetRawEntryAsync("l"))!.Value.Timestamp;
        Assert.That((await leaf.GetRawEntryAsync("k"))!.Value.Timestamp, Is.LessThan(published), "precondition: the row is below what the leaf has published");
        Assert.That(await ReadAsync("k"), Is.EqualTo(8), "through the cache");
        Assert.That(await CopiedAsync("k"), Is.EqualTo(8), "the copy reads once more");

        async Task ChangeAsync(string key, string replica, long amount, long? at, string? origin)
        {
            using var from = LatticeOriginContext.With(origin);
            using var stamp = LatticeHlcOverrideContext.With(at is { } ticks ? new HybridLogicalClock { WallClockTicks = ticks } : null);
            await leaf.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter,
                JsonLatticeSerializer<GCounterDelta>.Default.Serialize(new GCounterDelta { Increments = new Dictionary<string, long> { [replica] = amount } }));
        }

        async Task<long> ReadAsync(string key) => Amount(await cache.GetAsync(key));

        async Task<long> CopiedAsync(string key) =>
            Amount((await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 16)], 16)).Delta.Entries[key].Value);

        static long Amount(byte[]? value) => value is null ? 0 : JsonLatticeSerializer<GCounter>.Default.Deserialize(value).Value;
    }
}
