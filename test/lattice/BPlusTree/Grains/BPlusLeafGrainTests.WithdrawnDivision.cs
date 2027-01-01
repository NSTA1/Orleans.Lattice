using System.Text;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A cache drops the rows a division is to move as soon as it learns of the division. If the
/// division is then withdrawn, the rows never left the leaf, and the cache must not say that they
/// do not exist.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static LeafCacheGrain CacheBefore(GrainId leafId, IBPlusLeafGrain leaf)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("cache", leafId.ToString()));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(leaf);
        var options = new LatticeOptions { CacheTtl = TimeSpan.Zero };
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(options);
        return new LeafCacheGrain(context, factory, monitor, TestOptionsResolver.Create(options, factory: factory), TestOriginClusterIdResolver.Default());
    }

    /// <param name="divided">Where the leaf had divided before, if it had.</param>
    [Test]
    public async Task Cache_still_finds_the_rows_of_a_division_that_was_withdrawn([Values(null, "z")] string? divided)
    {
        var rig = new LiveAdvanceRig();
        rig.FenceGate.IsPreArmOpen = true;
        var state = new FakePersistentState<LeafNodeState>();
        state.State.SplitKey = state.State.HighKeyExclusive = divided;
        var born = Substitute.For<IBPlusLeafGrain, IGrainBase>();
        var bornContext = Substitute.For<IGrainContext>();
        bornContext.GrainId.Returns(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        ((IGrainBase)born).GrainContext.Returns(bornContext);
        var leaf = CreateGrain(
            state,
            siblingStub: born,
            liveAdvance: rig,
            configureGrainFactory: f => f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard));
        await SetStampedAsync(leaf, "a", "v");
        var clock = HybridLogicalClock.Zero;
        for (var i = 0; i < 127; i++)
        {
            clock = HybridLogicalClock.Tick(clock);
            leaf.EntriesForTest[$"key-{i:D4}"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes($"v-{i}"), clock);
        }

        var cache = CacheBefore(((IGrainBase)leaf).GrainContext.GrainId, leaf);
        Assert.That(await cache.GetAsync("key-0100"), Is.Not.Null, "precondition: the cache has the row");

        byte[]? during = null;
        var withdrawn = false;
        state.BeforeWrite = async () =>
        {
            if (withdrawn || !state.State.SplitInFlight)
                return;
            withdrawn = true;
            during = await cache.GetAsync("key-0100");
            throw new IOException("the storage is busy");
        };
        clock = HybridLogicalClock.Tick(clock);
        try
        {
            await leaf.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
            {
                ["key-0000a"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("new"), clock),
            });
        }
        catch (IOException)
        {
        }

        Assert.That(withdrawn && !state.State.SplitInFlight && state.State.SplitKey == divided, Is.True, "precondition: a division began and was withdrawn");
        Assert.That(during, Is.Not.Null, "the row was away while the division was being recorded");

        // Any later change of the leaf makes the cache ask for news. This one does not divide the leaf.
        var used = Enumerable.Range(0, 127).Select(static i => ShardMap.GetVirtualSlot($"key-{i:D4}", 4096)).ToHashSet();
        await leaf.MarkSlotsMovedAwayAsync([Enumerable.Range(0, 4096).First(slot => !used.Contains(slot))], 4096);
        Assert.That(state.State.SplitKey, Is.EqualTo(divided), "precondition: no other division began");
        Assert.Multiple(async () =>
        {
            Assert.That(await leaf.GetAsync("key-0100"), Is.Not.Null, "precondition: the leaf has the row");
            Assert.That(await cache.GetAsync("key-0100"), Is.Not.Null, "the cache says that the row does not exist");
            Assert.That(await cache.ExistsAsync("key-0101"), Is.True, "the cache says that the key does not exist");
            Assert.That((await cache.GetManyAsync(["key-0001", "key-0102"])).Keys, Is.EquivalentTo(new[] { "key-0001", "key-0102" }), "the cache left a key out");
        });
    }
}
