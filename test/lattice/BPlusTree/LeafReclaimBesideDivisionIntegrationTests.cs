using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// The clean-up of empty leaves behind a leaf whose division has not ended, or whose new leaf is not
/// linked yet (issue #7100). Such a leaf still names the leaf behind it: a division sets the old next
/// leaf's link back, and the shard root links the new leaf later. Neither may be cleared before that.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class LeafReclaimBesideDivisionIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        HeldCalls.Release();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void Release() => HeldCalls.Release();

    [Test]
    public async Task The_old_next_leaf_stays_until_the_division_before_it_has_ended()
    {
        var (router, shard, keys) = await CreateTreeAsync("old-next");
        var dividing = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var oldNext = (await Leaf(dividing).GetNextSiblingAsync())!.Value;
        var emptied = await Leaf(oldNext).GetKeysAsync();
        foreach (var key in emptied)
        {
            await router.DeleteAsync(key);
            keys.Remove(key);
        }

        // Stops the division after its first stored step: the chain does not name the new leaf yet.
        HeldCalls.Hold("InitializeSiblingAsync");
        for (var i = 0; i < 32 && !HeldCalls.HasRefused; i++)
        {
            try
            {
                await Leaf(dividing).SetAsync($"!{i:D2}", Value($"!{i:D2}"));
            }
            catch (TimeoutException)
            {
            }

            keys.Add($"!{i:D2}");
        }

        var probe = await Leaf(dividing).GetReclaimProbeAsync();
        Assert.Multiple(() =>
        {
            Assert.That(emptied, Is.Not.Empty, "precondition: the next leaf had rows");
            Assert.That(probe.SplitTargetSiblingId, Is.Not.Null, "precondition: the division has not ended");
            Assert.That(probe.NextSibling, Is.EqualTo(oldNext), "precondition: the chain does not name the new leaf");
        });

        var duringDivision = await shard.ReclaimEmptyLeavesAsync(16);
        var nextDuringDivision = await Leaf(dividing).GetNextSiblingAsync();
        HeldCalls.Release();

        await AssertUsableAsync(router, keys, "!zz");
        Assert.Multiple(() =>
        {
            Assert.That(duringDivision, Is.Zero);
            Assert.That(nextDuringDivision, Is.EqualTo(oldNext));
        });
        await AssertReclaimedLaterAsync(router, shard, keys, oldNext, emptied[0]);
    }

    [Test]
    public async Task A_new_leaf_stays_until_the_parent_has_linked_it()
    {
        var (router, shard, keys) = await CreateTreeAsync("unlinked");
        var before = (await shard.GetLeftmostLeafIdAsync())!.Value;

        // Written to the leaf directly, so that nobody passes the report of the division on, as when
        // the silo of the shard root stops. The leaf's own requests for the link are held back.
        HeldCalls.Hold("RequestLeafDivisionAsync", "LinkLeafSplitFromCaptureAsync");
        var division = await WriteUntilDividedAsync(before, static i => $"!{i:D2}", keys);
        var born = division.NewSiblingId;
        var emptied = await Leaf(born).GetKeysAsync();
        foreach (var key in emptied)
        {
            await Leaf(born).DeleteAsync(key);
            keys.Remove(key);
        }

        Assert.Multiple(async () =>
        {
            Assert.That(emptied, Is.Not.Empty, "precondition: the new leaf had rows");
            Assert.That((await Leaf(before).GetReclaimProbeAsync()).SplitTargetSiblingId, Is.Null, "precondition: the division has ended");
        });

        var whileOwed = await shard.ReclaimEmptyLeavesAsync(16);
        var nextWhileOwed = await Leaf(before).GetNextSiblingAsync();
        HeldCalls.Release();

        await AssertUsableAsync(router, keys, emptied[0]);
        Assert.Multiple(() =>
        {
            Assert.That(whileOwed, Is.Zero);
            Assert.That(nextWhileOwed, Is.EqualTo(born));
        });
        await AssertReclaimedLaterAsync(router, shard, keys, born, emptied[0]);
    }

    [Test]
    public async Task An_empty_leaf_that_owes_the_link_of_its_own_new_leaf_stays()
    {
        var (router, shard, keys) = await CreateTreeAsync("owing");
        var before = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var owing = (await Leaf(before).GetNextSiblingAsync())!.Value;
        var low = (await Leaf(owing).GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive!;

        HeldCalls.Hold("RequestLeafDivisionAsync", "LinkLeafSplitFromCaptureAsync");
        var division = await WriteUntilDividedAsync(owing, i => $"{low}-{i:D2}", keys);
        var emptied = await Leaf(owing).GetKeysAsync();
        foreach (var key in emptied)
        {
            await Leaf(owing).DeleteAsync(key);
            keys.Remove(key);
        }

        var moved = await Leaf(division.NewSiblingId).GetKeysAsync();
        Assert.Multiple(() =>
        {
            Assert.That(emptied, Is.Not.Empty, "precondition: the leaf had rows");
            Assert.That(moved, Is.Not.Empty, "precondition: the new leaf has rows");
        });

        var whileOwed = await shard.ReclaimEmptyLeavesAsync(16);
        HeldCalls.Release();

        await AssertUsableAsync(router, keys, low);
        await router.SetAsync(moved[0], Value(moved[0]));
        var orphans = (await shard.RepairOrphanedLeavesAsync(null, dryRun: true)).Findings;
        Assert.Multiple(() =>
        {
            Assert.That(orphans, Is.Empty, "the new leaf is linked");
            Assert.That(whileOwed, Is.Zero);
        });
        await AssertReclaimedLaterAsync(router, shard, keys, owing, low);
    }

    /// <summary>
    /// Writes to a leaf until a write reports its division. A leaf that has to read its log first divides only after
    /// that (issue #7042), so it gets up to 32 keys and then the last one again.
    /// </summary>
    private async Task<SplitResult> WriteUntilDividedAsync(GrainId leaf, Func<int, string> keyAt, List<string> keys)
    {
        SplitResult? division = null;
        var next = 0;
        await TestPoll.UntilAsync(
            async () =>
            {
                var key = keyAt(Math.Min(next++, 31));
                division = await Leaf(leaf).SetAsync(key, Value(key));
                if (!keys.Contains(key))
                {
                    keys.Add(key);
                }

                return division is not null;
            },
            "a write to report the leaf's division",
            timeout: TimeSpan.FromMinutes(1));
        return division!;
    }

    /// <summary>Writes in front of and behind the division, reads every key, and scans the tree.</summary>
    private static async Task AssertUsableAsync(ILattice router, List<string> keys, string newKey)
    {
        foreach (var key in new[] { "!00", newKey })
        {
            await router.SetAsync(key, Value(key));
            if (!keys.Contains(key))
            {
                keys.Add(key);
            }
        }

        foreach (var key in keys)
        {
            Assert.That(await router.GetAsync(key), Is.EqualTo(Value(key)), key);
        }

        var scanned = new List<string>();
        await foreach (var key in router.ScanKeysAsync())
        {
            scanned.Add(key);
        }

        Assert.That(scanned, Is.EqualTo(keys.Order(StringComparer.Ordinal)));
    }

    /// <summary>The refusal is for a time only: with the division ended and linked, the same leaf goes once it is empty.</summary>
    private async Task AssertReclaimedLaterAsync(
        ILattice router, IShardRootGrain shard, List<string> keys, GrainId leaf, string writable)
    {
        await router.SetAsync(writable, Value(writable));
        Assert.That(await Leaf(leaf).GetKeysAsync(), Does.Contain(writable), "the leaf takes writes again");
        foreach (var key in await Leaf(leaf).GetKeysAsync())
        {
            await router.DeleteAsync(key);
            keys.Remove(key);
        }

        Assert.That(await shard.ReclaimEmptyLeavesAsync(16), Is.GreaterThan(0));
        var chain = new List<GrainId>();
        for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } id; next = await Leaf(id).GetNextSiblingAsync())
        {
            chain.Add(id);
        }

        Assert.That(chain, Does.Not.Contain(leaf));
        await AssertUsableAsync(router, keys, writable);
    }

    private async Task<(ILattice Router, IShardRootGrain Shard, List<string> Keys)> CreateTreeAsync(string name)
    {
        var id = $"reclaim-beside-{name}-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var router = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 24).Select(static i => $"k{i:D2}").ToList();
        foreach (var key in keys)
        {
            await router.SetAsync(key, Value(key));
        }

        return (router, _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0"), keys);
    }

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private static byte[] Value(string key) => Encoding.UTF8.GetBytes(key);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(static options => options.TombstoneGracePeriod = TimeSpan.Zero);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IIncomingGrainCallFilter, HeldCalls>();
        }
    }

    /// <summary>Refuses the named calls until the test releases them, however often they are repeated.</summary>
    private sealed class HeldCalls : IIncomingGrainCallFilter
    {
        private static volatile string[] _held = [];
        private static volatile bool _hasRefused;

        internal static bool HasRefused => _hasRefused;

        internal static void Hold(params string[] methods)
        {
            _hasRefused = false;
            _held = methods;
        }

        internal static void Release() => _held = [];

        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (!_held.Contains(context.InterfaceMethod?.Name))
            {
                return context.Invoke();
            }

            _hasRefused = true;
            throw new TimeoutException($"The test holds {context.InterfaceMethod?.Name} back.");
        }
    }
}
