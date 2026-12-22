using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A range delete must reach every shard that owns a key of its range when it is
/// acknowledged, even though no shard refuses it: a router whose map predates an adaptive
/// split, or a split that completes while the delete runs, must not leave the moved keys
/// alive (#6962).
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class RangeDeleteStaleMapIntegrationTests
{
    private const int KeyCount = 32;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private TestCluster _cluster = null!;

    /// <summary>The forms a range delete takes.</summary>
    public enum Form
    {
        /// <summary><c>DeleteRangeAsync</c>.</summary>
        Plain,

        /// <summary><c>DeleteRangeWherePredicateAsync</c>.</summary>
        Predicate,

        /// <summary>The stepped delete cursor.</summary>
        Cursor,

        /// <summary>The replication receiver's <c>ApplyDeleteRangeAsync</c>.</summary>
        Receiver,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => RangeDeleteWalkHook.Disarm();

    [Test]
    public async Task A_delete_through_a_router_that_missed_a_split_reaches_the_moved_keys(
        [Values(Form.Plain, Form.Predicate, Form.Receiver)] Form form)
    {
        var (tree, id, keys) = await CreateAsync();
        var moved = await SplitAsync(id, keys);

        await DeleteAsync(form, tree, id);

        await AssertAllDeletedAsync(tree, keys, moved);
    }

    [Test]
    public async Task A_split_that_completes_before_the_walk_starts_leaves_no_moved_key_alive([Values] Form form)
    {
        var (tree, id, keys) = await CreateAsync();
        string[] moved = [];
        RangeDeleteWalkHook.Arm(id, async () => moved = await SplitAsync(id, keys));

        await DeleteAsync(form, tree, id);

        Assert.That(moved, Is.Not.Empty, "precondition: the split ran during the delete");
        await AssertAllDeletedAsync(tree, keys, moved);
    }

    [Test]
    public async Task A_stale_router_reports_the_same_count_as_one_with_a_current_map([Values(Form.Plain, Form.Predicate)] Form form)
    {
        var (current, currentId, currentKeys) = await CreateAsync();
        await SplitAsync(currentId, currentKeys);
        await current.GetRoutingAsync(forceRefresh: true);
        var expected = await DeleteAsync(form, current, currentId);
        var (stale, staleId, staleKeys) = await CreateAsync();
        await SplitAsync(staleId, staleKeys);

        Assert.That(await DeleteAsync(form, stale, staleId), Is.EqualTo(expected));
    }

    [Test]
    public async Task A_later_pass_keeps_a_write_made_after_the_delete_took_effect(
        [Values(Form.Plain, Form.Predicate)] Form form)
    {
        var (tree, id, keys) = await CreateAsync();
        var rewritten = "";
        RangeDeleteWalkHook.ArmAfter(id, async () =>
        {
            // The split's drains carry the delete's tombstones to the new shard, so a client
            // sees the key gone there and writes it again before the delete's next pass.
            var moved = await SplitAsync(id, keys);
            rewritten = moved[0];
            var other = _cluster.Client.GetGrain<ILattice>(id);
            Assert.That(await other.GetAsync(rewritten), Is.Null, "precondition: the delete had taken effect");
            await other.SetAsync(rewritten, Encoding.UTF8.GetBytes("""{"n":1}"""));
        });

        await DeleteAsync(form, tree, id);

        Assert.That(rewritten, Is.Not.Empty, "precondition: the split ran after the first walk");
        Assert.That(await tree.GetAsync(rewritten), Is.Not.Null, "the write is newer than the delete");
        foreach (var key in keys.Where(k => k != rewritten))
        {
            Assert.That(await tree.GetAsync(key), Is.Null, key);
        }
    }

    [Test]
    public async Task A_stale_router_deletes_an_older_row_dated_ahead_on_the_shard_it_did_not_know(
        [Values(Form.Plain, Form.Predicate)] Form form)
    {
        var (tree, id, keys) = await CreateAsync();
        var moved = await SplitAsync(id, keys);
        var map = await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id);
        await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{map!.Resolve(moved[0])}").MergeManyAsync(
            new Dictionary<string, LwwValue<byte[]>>
            {
                [moved[0]] = LwwValue<byte[]>.Create(
                    Encoding.UTF8.GetBytes("""{"n":1}"""),
                    new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddHours(1).Ticks }),
            });

        await DeleteAsync(form, tree, id);

        await AssertAllDeletedAsync(tree, keys, moved);
    }

    private async Task<(ILattice Tree, string Id, string[] Keys)> CreateAsync()
    {
        var id = $"stale-map-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, KeyCount).Select(i => $"k-{i:D2}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes("""{"n":1}"""));
        }

        return (tree, id, keys);
    }

    private async Task<string[]> SplitAsync(string id, string[] keys)
    {
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(0).WaitAsync(Limit);
        await split.RunSplitPassAsync().WaitAsync(Limit);
        var map = await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id);
        var moved = keys.Where(k => map!.Resolve(k) != 0).ToArray();
        Assert.That(moved, Is.Not.Empty, "precondition: the split moved keys");
        return moved;
    }

    private async Task<int> DeleteAsync(Form form, ILattice tree, string id)
    {
        switch (form)
        {
            case Form.Plain:
                return await tree.DeleteRangeAsync("k-00", "k-99").WaitAsync(Limit);
            case Form.Predicate:
                return await tree.DeleteRangeWherePredicateAsync(MatchAll, "k-00", "k-99").WaitAsync(Limit);
            case Form.Cursor:
                var cursor = await tree.OpenDeleteRangeCursorAsync("k-00", "k-99");
                while (true)
                {
                    var step = await tree.DeleteRangeStepAsync(cursor, 100).WaitAsync(Limit);
                    if (step.IsComplete)
                    {
                        return step.DeletedTotal;
                    }
                }

            default:
                await _cluster.Client.GetGrain<IReplicationApplyGrain>(id).ApplyDeleteRangeAsync(
                    "k-00",
                    "k-99",
                    new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddSeconds(1).Ticks },
                    "site-x",
                    sourceVectorClock: null).WaitAsync(Limit);
                return 0;
        }
    }

    private static async Task AssertAllDeletedAsync(ILattice tree, string[] keys, string[] moved)
    {
        var alive = new List<string>();
        foreach (var key in keys)
        {
            if (await tree.GetAsync(key) is not null)
            {
                alive.Add(key);
            }
        }

        Assert.That(alive, Is.Empty, $"acknowledged, yet {alive.Count} keys are alive; {moved.Length} keys had moved");
    }

    private static readonly LatticePredicateNode MatchAll = LatticePredicateTranslator.Translate<Row>(r => r.n == 1);

    /// <summary>The value shape the predicate form filters on.</summary>
    private sealed class Row
    {
        /// <summary>The filtered member.</summary>
        public int n { get; set; }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<RangeDeleteWalkHook>();
        }
    }
}
