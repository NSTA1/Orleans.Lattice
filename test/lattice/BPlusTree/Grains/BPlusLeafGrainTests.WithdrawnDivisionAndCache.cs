using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A division starts with a row write. If that fails, the leaf takes the division back and owns all its keys again. A read cache that asked in between has dropped the upper half,
/// and has to get it once more: it answers "not there" for a key that it does not hold, without asking the leaf.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_read_cache_has_every_key_again_after_a_division_was_taken_back(
        [Values] bool isOnTheSameSilo, [Values] bool deletesAfterwards)
    {
        var rig = PreArmRig();
        rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new WalSplitCut(Head: 2, ForeignHigh: -1, UnstampedWatermark: -1)));
        var siblingContext = Substitute.For<IGrainContext>();
        siblingContext.GrainId.Returns(_ => GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
        var sibling = Substitute.For<IBPlusLeafGrain, IGrainBase>();
        ((IGrainBase)sibling).GrainContext.Returns(siblingContext);
        sibling.MergeEntriesAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>()).Returns(Task.FromResult<SplitResult?>(null));
        sibling.GetAsync(Arg.Any<string>()).Returns("the sibling's"u8.ToArray());
        var coordinator = Substitute.For<ILeafReplayCoordinatorGrain>();
        coordinator.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(2L));
        var state = new FakePersistentState<LeafNodeState>();
        var leaf = CreateGrain(state, siblingStub: sibling, maxLeafKeys: 3, liveAdvance: rig, configureGrainFactory: f =>
        {
            f.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(rig.Shard);
            f.GetGrain<ILeafReplayCoordinatorGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(coordinator);
        });
        await InitialiseOwnMarkerAsync(rig);

        foreach (var key in new[] { "a0", "a1", "a2", "a3", "a00" })
            await SetStampedAsync(leaf, key, key);
        Assert.That(state.State.SplitKey, Is.EqualTo("a2"), "precondition: an older division");

        var cache = CacheOver(leaf, isOnTheSameSilo);
        foreach (var key in new[] { "a0", "a00" })
            Assert.That(await cache.GetAsync(key), Is.EqualTo(Utf8(key)), "precondition: the cache holds it");

        // The fourth key. While the row write of the division is on its way, the cache is asked; then the write fails.
        var asked = false;
        state.BeforeWrite = async () =>
        {
            if (asked || !state.State.SplitInFlight)
                return;
            asked = true;
            Assert.That(await cache.GetAsync("a0"), Is.EqualTo("a0"u8.ToArray()));
            Assert.That(await cache.GetAsync("a01"), Is.Not.Null, "while it divides the leaf is asked");
            throw new IOException("the row store is away for a moment");
        };
        Assert.That(async () => await SetStampedAsync(leaf, "a01", "a01"), Throws.InstanceOf<IOException>());
        Assert.That((asked, state.State.SplitInFlight, state.State.SplitKey), Is.EqualTo((true, false, "a2")), "precondition: the division was taken back");

        // A delete moves the revision of the leaf, and divides nothing.
        if (deletesAfterwards)
            await leaf.DeleteAsync("a0");
        string[] keys = ["a00", "a01", "a1"];
        foreach (var round in new[] { 1, 2 })
        {
            foreach (var key in keys)
            {
                Assert.That(await leaf.GetAsync(key), Is.EqualTo(Utf8(key)), $"the leaf has {key}");
                Assert.That(await cache.GetAsync(key), Is.EqualTo(Utf8(key)), $"{key}, round {round}");
                Assert.That(await cache.ExistsAsync(key), Is.True, $"{key} exists, round {round}");
            }

            Assert.That((await cache.GetManyAsync([.. keys])).Keys, Is.EquivalentTo(keys), $"all at once, round {round}");
        }

        Assert.That(await cache.GetAsync("a0"), deletesAfterwards ? Is.Null : Is.EqualTo("a0"u8.ToArray()));
        Assert.That(await cache.GetAsync("a000"), Is.Null, "a key that nobody wrote");
    }

    /// <summary>On another silo the cache does not see the leaf's revision, and asks each time here.</summary>
    private static LeafCacheGrain CacheOver(BPlusLeafGrain leaf, bool isOnTheSameSilo) =>
        CacheBefore(isOnTheSameSilo ? LeafIdOf(leaf) : GrainId.Create("leaf", $"elsewhere-{Guid.NewGuid():N}"), leaf);
}
