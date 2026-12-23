using NSubstitute;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using System.Text;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class LeafCacheGrainTests
{
    private static readonly GrainId LeafGrainId = GrainId.Create("leaf", "primary-leaf");

    private static (LeafCacheGrain grain, IBPlusLeafGrain leaf) CreateGrain(LatticeOptions? options = null)
        => CreateGrain(options, registryOverrideMaxCacheValueBytes: null);

    private static (LeafCacheGrain grain, IBPlusLeafGrain leaf) CreateGrain(
        LatticeOptions? options,
        long? registryOverrideMaxCacheValueBytes)
    {
        var leafMock = LeafSubstituteCombinedCalls.CreateCacheRefreshComposed();
        leafMock.GetTreeIdAsync().Returns("test-tree");
        // Default the saga pending-key probe to "no pending keys" so cache
        // tests that don't explicitly exercise saga isolation aren't
        // perturbed by the cache's per-refresh pending-key snapshot.
        leafMock.Separate().GetPendingKeysAsync().Returns(new List<string>());

        var context = Substitute.For<IGrainContext>();
        // The cache grain key is the string form of the primary leaf's GrainId.
        context.GrainId.Returns(GrainId.Create("cache", LeafGrainId.ToString()));

        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(leafMock);

        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.Get(Arg.Any<string>()).Returns(options ?? new LatticeOptions());

        // The cache grain now resolves its payload budget through the
        // LatticeOptionsResolver so it honours a per-tree runtime override. Wire
        // a stubbed registry: by default it reports no entry (no override), so
        // the resolved cap falls back to the static option - byte-for-byte the
        // pre-override behaviour. A test may pin an override via the parameter.
        var resolver = CreateResolver(grainFactory, optionsMonitor, registryOverrideMaxCacheValueBytes);

        var grain = new LeafCacheGrain(context, grainFactory, optionsMonitor, resolver, TestOriginClusterIdResolver.Default());
        return (grain, leafMock);
    }

    /// <summary>
    /// Builds a <see cref="LatticeOptionsResolver"/> over the supplied grain
    /// factory and options monitor, wiring a stubbed <see cref="ILatticeRegistry"/>
    /// that reports either no entry (no per-tree override) or an entry pinning
    /// <paramref name="registryOverrideMaxCacheValueBytes"/>. Shared by every
    /// <see cref="LeafCacheGrain"/> harness so the cache's budget-resolution path
    /// has a registry to consult.
    /// </summary>
    private static LatticeOptionsResolver CreateResolver(
        IGrainFactory grainFactory,
        IOptionsMonitor<LatticeOptions> optionsMonitor,
        long? registryOverrideMaxCacheValueBytes = null)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.GetEntryAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<TreeRegistryEntry?>(
            registryOverrideMaxCacheValueBytes is null
                ? null
                : new TreeRegistryEntry { MaxCacheValueBytes = registryOverrideMaxCacheValueBytes }));
        return new LatticeOptionsResolver(grainFactory, optionsMonitor);
    }

    private static StateDelta EmptyDelta() => new()
    {
        Entries = new Dictionary<string, LwwValue<byte[]>>(),
        Version = new VersionVector()
    };

    private static StateDelta DeltaWith(params (string key, byte[] value)[] entries)
    {
        var clock = new HybridLogicalClock();
        var version = new VersionVector();
        var dict = new Dictionary<string, LwwValue<byte[]>>();

        foreach (var (key, value) in entries)
        {
            clock = HybridLogicalClock.Tick(clock);
            version.Tick("primary");
            dict[key] = LwwValue<byte[]>.Create(value, clock);
        }

        return new StateDelta { Entries = dict, Version = version };
    }

    private static StateDelta TombstoneDelta(string key, HybridLogicalClock clock)
    {
        var version = new VersionVector();
        version.Tick("primary");
        return new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                [key] = LwwValue<byte[]>.Tombstone(clock)
            },
            Version = version
        };
    }

    // --- Basic reads ---

    [Test]
    public async Task Get_returns_null_when_primary_has_no_data()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        var result = await grain.GetAsync("k1");
        Assert.That(result, Is.Null);
    }

    [Test]
    public async Task Get_returns_value_from_primary_delta()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(("k1", Encoding.UTF8.GetBytes("v1"))));

        var result = await grain.GetAsync("k1");
        Assert.That(result, Is.Not.Null);
        Assert.That(Encoding.UTF8.GetString(result!), Is.EqualTo("v1"));
    }

    [Test]
    public async Task Get_returns_null_for_key_not_in_delta()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(("k1", Encoding.UTF8.GetBytes("v1"))));

        var result = await grain.GetAsync("missing");
        Assert.That(result, Is.Null);
    }

    // --- Tombstone handling ---

    [Test]
    public async Task Get_returns_null_for_tombstoned_entry()
    {
        var (grain, leaf) = CreateGrain();

        // First call returns a live entry.
        var clock = HybridLogicalClock.Tick(default);
        var liveDelta = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("v1"), clock)
            },
            Version = new VersionVector()
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(liveDelta);
        Assert.That(await grain.GetAsync("k1"), Is.Not.Null);

        // Second call returns a tombstone with higher timestamp.
        var tombClock = HybridLogicalClock.Tick(clock);
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(TombstoneDelta("k1", tombClock));

        var result = await grain.GetAsync("k1");
        Assert.That(result, Is.Null);
    }

    // --- TTL filtering on cached reads ---

    [Test]
    public async Task Get_returns_null_for_expired_cached_entry()
    {
        var (grain, leaf) = CreateGrain();

        // Primary replicates a live entry whose TTL has already elapsed.
        var clock = HybridLogicalClock.Tick(default);
        var expiredTicks = DateTimeOffset.UtcNow.Ticks - TimeSpan.FromMinutes(1).Ticks;
        var expiredDelta = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.CreateWithExpiry(
                    Encoding.UTF8.GetBytes("v1"), clock, expiredTicks)
            },
            Version = new VersionVector()
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(expiredDelta);

        // Cache must filter the expired entry on read even though it was
        // merged into the local cache during refresh.
        var result = await grain.GetAsync("k1");
        Assert.That(result, Is.Null);
    }

    [Test]
    public async Task Exists_returns_false_for_expired_cached_entry()
    {
        var (grain, leaf) = CreateGrain();

        var clock = HybridLogicalClock.Tick(default);
        var expiredTicks = DateTimeOffset.UtcNow.Ticks - TimeSpan.FromMinutes(1).Ticks;
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.CreateWithExpiry(
                    Encoding.UTF8.GetBytes("v1"), clock, expiredTicks)
            },
            Version = new VersionVector()
        });

        Assert.That(await grain.ExistsAsync("k1"), Is.False);
    }

    [Test]
    public async Task GetMany_omits_expired_cached_entries()
    {
        var (grain, leaf) = CreateGrain();

        var clock = HybridLogicalClock.Tick(default);
        var clock2 = HybridLogicalClock.Tick(clock);
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        var expiredTicks = nowTicks - TimeSpan.FromMinutes(1).Ticks;
        var futureTicks = nowTicks + TimeSpan.FromHours(1).Ticks;

        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["expired"] = LwwValue<byte[]>.CreateWithExpiry(
                    Encoding.UTF8.GetBytes("x"), clock, expiredTicks),
                ["live"] = LwwValue<byte[]>.CreateWithExpiry(
                    Encoding.UTF8.GetBytes("v"), clock2, futureTicks)
            },
            Version = new VersionVector()
        });

        var result = await grain.GetManyAsync(new List<string> { "expired", "live" });
        Assert.That(result.ContainsKey("expired"), Is.False,
            "Expired entry must be hidden from GetMany results.");
        Assert.That(result.ContainsKey("live"), Is.True);
        Assert.That(Encoding.UTF8.GetString(result["live"]), Is.EqualTo("v"));
    }

    // --- Delta refresh ---

    [Test]
    public async Task Get_always_calls_delta_on_primary()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        await grain.GetAsync("k1");
        await grain.GetAsync("k2");
        await grain.GetAsync("k3");

        await leaf.Separate().Received(3).GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>());
    }

    [Test]
    public async Task Get_skips_merge_when_delta_is_empty()
    {
        var (grain, leaf) = CreateGrain();

        // First call populates cache.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(("k1", Encoding.UTF8.GetBytes("v1"))));
        await grain.GetAsync("k1");

        // Second call returns empty delta - cached value should still be there.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        var result = await grain.GetAsync("k1");
        Assert.That(Encoding.UTF8.GetString(result!), Is.EqualTo("v1"));
    }

    // --- LWW merge ---

    [Test]
    public async Task Cache_merges_updates_with_LWW_semantics()
    {
        var (grain, leaf) = CreateGrain();

        // First delta: k1 = v1.
        var clock1 = HybridLogicalClock.Tick(default);
        var delta1 = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("v1"), clock1)
            },
            Version = new VersionVector()
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(delta1);
        await grain.GetAsync("k1");

        // Second delta: k1 = v2 with higher clock.
        var clock2 = HybridLogicalClock.Tick(clock1);
        var delta2 = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("v2"), clock2)
            },
            Version = new VersionVector()
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(delta2);

        var result = await grain.GetAsync("k1");
        Assert.That(Encoding.UTF8.GetString(result!), Is.EqualTo("v2"));
    }

    [Test]
    public async Task Cache_ignores_stale_updates()
    {
        var (grain, leaf) = CreateGrain();

        // Construct two clocks with guaranteed ordering: low < high.
        var lowClock = HybridLogicalClock.Tick(default);
        // Merge ensures highClock is strictly greater than lowClock.
        var highClock = HybridLogicalClock.Merge(lowClock, lowClock);

        // First delta: k1 = "newer" with high clock.
        var delta1 = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("newer"), highClock)
            },
            Version = new VersionVector()
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(delta1);
        await grain.GetAsync("k1");

        // Second delta: k1 = "older" with lower clock - should be ignored by LWW merge.
        var delta2 = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("older"), lowClock)
            },
            Version = new VersionVector()
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(delta2);

        var result = await grain.GetAsync("k1");
        Assert.That(Encoding.UTF8.GetString(result!), Is.EqualTo("newer"));
    }

    // --- Multiple keys ---

    [Test]
    public async Task Cache_handles_multiple_keys_independently()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(
                ("a", Encoding.UTF8.GetBytes("1")),
                ("b", Encoding.UTF8.GetBytes("2")),
                ("c", Encoding.UTF8.GetBytes("3"))));

        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("a"))!), Is.EqualTo("1"));

        // Subsequent reads return empty delta, but cache retains all keys.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("b"))!), Is.EqualTo("2"));
        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("c"))!), Is.EqualTo("3"));
    }

    // --- Split key pruning ---

    [Test]
    public async Task Cache_prunes_entries_above_split_key()
    {
        var (grain, leaf) = CreateGrain();

        // Populate cache with three entries: a, m, z.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(
                ("a", Encoding.UTF8.GetBytes("1")),
                ("m", Encoding.UTF8.GetBytes("2")),
                ("z", Encoding.UTF8.GetBytes("3"))));
        await grain.GetAsync("a"); // triggers refresh

        // Now the primary reports a split at "m" - entries >= "m" belong to the sibling.
        var splitDelta = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>(),
            Version = new VersionVector(),
            SplitKey = "m"
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(splitDelta);
        await grain.GetAsync("a"); // triggers refresh with split key

        // "a" should still be cached; "m" and "z" should be pruned.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());
        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("a"))!), Is.EqualTo("1"));
        Assert.That(await grain.GetAsync("m"), Is.Null);
        Assert.That(await grain.GetAsync("z"), Is.Null);
    }

    /// <summary>
    /// A miss is final only below both limits the leaf published: its split key and its upper
    /// bound (issue #6977). A leaf that publishes neither, as one from an older build does
    /// until it divides, is answered for as before.
    /// </summary>
    [TestCase(null, "m", true)]
    [TestCase("t", "m", true)]
    [TestCase("m", "t", true)]
    [TestCase(null, "t", false)]
    [TestCase(null, null, false)]
    public async Task A_miss_is_passed_on_only_past_a_limit_the_leaf_published(string? splitKey, string? highKey, bool passedOn)
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(new StateDelta
        {
            Entries = [],
            Version = new VersionVector(),
            SplitKey = splitKey,
            HighKeyExclusive = highKey,
        });
        leaf.GetAsync("p").Returns([1]);
        leaf.ExistsAsync("p").Returns(true);
        leaf.GetManyAsync(Arg.Any<List<string>>()).Returns(new Dictionary<string, byte[]> { ["p"] = [1] });

        Assert.Multiple(async () =>
        {
            Assert.That(await grain.GetAsync("p"), passedOn ? Is.EqualTo(new byte[] { 1 }) : Is.Null);
            Assert.That(await grain.ExistsAsync("p"), Is.EqualTo(passedOn));
            Assert.That(await grain.GetManyAsync(["p"]), Has.Count.EqualTo(passedOn ? 1 : 0));
        });
    }

    [Test]
    public async Task Cache_pruning_is_idempotent()
    {
        var (grain, leaf) = CreateGrain();

        // Populate cache.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(("a", Encoding.UTF8.GetBytes("1")), ("z", Encoding.UTF8.GetBytes("2"))));
        await grain.GetAsync("a");

        // Report split key multiple times - should not crash or remove "a".
        var splitDelta = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["m"] = LwwValue<byte[]>.Tombstone(HybridLogicalClock.Tick(default))
            },
            Version = new VersionVector(),
            SplitKey = "m"
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(splitDelta);
        await grain.GetAsync("a");
        await grain.GetAsync("a");

        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());
        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("a"))!), Is.EqualTo("1"));
        Assert.That(await grain.GetAsync("z"), Is.Null);
    }

    [Test]
    public async Task Cache_does_not_prune_when_split_key_is_null()
    {
        var (grain, leaf) = CreateGrain();

        // Populate cache.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(("a", Encoding.UTF8.GetBytes("1")), ("z", Encoding.UTF8.GetBytes("2"))));
        await grain.GetAsync("a");

        // Delta with no split key - nothing pruned.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("a"))!), Is.EqualTo("1"));
        Assert.That(Encoding.UTF8.GetString((await grain.GetAsync("z"))!), Is.EqualTo("2"));
    }

    // --- Sibling leaf after split (MergeEntriesAsync scenario) ---

    [Test]
    public async Task Cache_populates_from_sibling_leaf_after_split()
    {
        // Simulates a sibling leaf that received entries via MergeEntriesAsync
        // during a split. The sibling's version vector must be non-empty so that
        // the cache's delta check doesn't short-circuit on empty-dominates-empty.
        var (grain, leaf) = CreateGrain();

        // The sibling has entries (transferred during split) and a ticked version.
        // This mirrors the fix in MergeEntriesAsync which now ticks the version.
        var clock = HybridLogicalClock.Tick(default);
        var siblingVersion = new VersionVector();
        siblingVersion.Tick("sibling-replica");

        var siblingDelta = new StateDelta
        {
            Entries = new Dictionary<string, LwwValue<byte[]>>
            {
                ["k1"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("v1"), clock),
                ["k2"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("v2"), HybridLogicalClock.Tick(clock))
            },
            Version = siblingVersion
        };
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(siblingDelta);

        var result = await grain.GetAsync("k1");
        Assert.That(result, Is.Not.Null);
        Assert.That(Encoding.UTF8.GetString(result!), Is.EqualTo("v1"));

        var result2 = await grain.GetAsync("k2");
        Assert.That(result2, Is.Not.Null);
        Assert.That(Encoding.UTF8.GetString(result2!), Is.EqualTo("v2"));
    }

    [Test]
    public async Task Cache_fails_when_sibling_version_is_empty()
    {
        // Demonstrates the bug scenario: if MergeEntriesAsync did NOT tick the
        // version, the sibling's version would be empty. The cache's delta check
        // (empty.DominatesOrEquals(empty) → true) would short-circuit, returning
        // an empty delta, and the cache would never populate.
        var (grain, leaf) = CreateGrain();

        // Sibling has entries but empty version (the bug scenario).
        var clock = HybridLogicalClock.Tick(default);
        var emptyVersion = new VersionVector();

        // First call: cache version is empty, sibling version is empty.
        // DominatesOrEquals(empty) → true → empty delta returned.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(new StateDelta
            {
                Entries = new Dictionary<string, LwwValue<byte[]>>(),
                Version = emptyVersion
            });

        // Key exists in the leaf but the cache can't see it.
        var result = await grain.GetAsync("k1");
        Assert.That(result, Is.Null);
    }

    // --- GetManyAsync tests ---

    [Test]
    public async Task GetManyAsync_returns_existing_keys_from_cache()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(
                ("a", Encoding.UTF8.GetBytes("1")),
                ("b", Encoding.UTF8.GetBytes("2")),
                ("c", Encoding.UTF8.GetBytes("3"))));

        var result = await grain.GetManyAsync(["a", "b", "c"]);

        Assert.That(result.Count, Is.EqualTo(3));
        Assert.That(Encoding.UTF8.GetString(result["a"]), Is.EqualTo("1"));
        Assert.That(Encoding.UTF8.GetString(result["b"]), Is.EqualTo("2"));
        Assert.That(Encoding.UTF8.GetString(result["c"]), Is.EqualTo("3"));
    }

    [Test]
    public async Task GetManyAsync_omits_missing_and_tombstoned_keys()
    {
        var (grain, leaf) = CreateGrain();

        var clock = HybridLogicalClock.Tick(default);
        var version = new VersionVector();
        version.Tick("primary");
        var tombClock = HybridLogicalClock.Tick(clock);

        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(new StateDelta
            {
                Entries = new Dictionary<string, LwwValue<byte[]>>
                {
                    ["a"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("1"), clock),
                    ["b"] = LwwValue<byte[]>.Tombstone(tombClock)
                },
                Version = version
            });

        var result = await grain.GetManyAsync(["a", "b", "missing"]);

        Assert.That(result, Has.Count.EqualTo(1));
        Assert.That(result.ContainsKey("a"), Is.True);
    }

    [Test]
    public async Task GetManyAsync_returns_empty_for_empty_input()
    {
        var (grain, leaf) = CreateGrain();
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        var result = await grain.GetManyAsync([]);

        Assert.That(result, Is.Empty);
    }

    // --- CacheTtl tests ---

    [Test]
    public async Task Cache_skips_refresh_when_within_ttl()
    {
        var (grain, leaf) = CreateGrain(new LatticeOptions { CacheTtl = TimeSpan.FromSeconds(30) });

        // First call populates cache.
        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>())
            .Returns(DeltaWith(("k1", Encoding.UTF8.GetBytes("v1"))));
        await grain.GetAsync("k1");

        // Second call should use cached value without calling delta again.
        // (TTL is 30s, so within window)
        var result = await grain.GetAsync("k1");

        Assert.That(Encoding.UTF8.GetString(result!), Is.EqualTo("v1"));
        // Only 1 delta call - the second was skipped due to TTL.
        await leaf.Separate().Received(1).GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>());
    }

    [Test]
    public async Task Cache_refreshes_on_every_read_when_ttl_is_zero()
    {
        var (grain, leaf) = CreateGrain(new LatticeOptions { CacheTtl = TimeSpan.Zero });

        leaf.Separate().GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>()).Returns(EmptyDelta());

        await grain.GetAsync("k1");
        await grain.GetAsync("k2");
        await grain.GetAsync("k3");

        await leaf.Separate().Received(3).GetDeltaSinceCursorAsync(Arg.Any<LeafDeliveryCursor>());
    }
}
