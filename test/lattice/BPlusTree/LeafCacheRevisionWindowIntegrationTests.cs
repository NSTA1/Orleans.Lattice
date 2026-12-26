using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.TestingHost;
using System.Text;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6975. A leaf cache on its leaf's silo skips its refresh while the leaf's revision has not
/// moved. So the revision may move only once the rows it stands for can be read: a cache
/// that refreshed earlier would otherwise hold the new revision without the rows, and
/// answer from its old copy after the write was acknowledged.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class LeafCacheRevisionWindowIntegrationTests
{
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(20);

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        AppendHold.Release();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => AppendHold.Release();

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static string Text(byte[]? value) => value is null ? "absent" : Encoding.UTF8.GetString(value);

    private static async Task<string> ScanAsync(ILattice tree)
    {
        var scanned = new List<string>();
        await foreach (var entry in tree.ScanEntriesAsync())
        {
            scanned.Add($"{entry.Key}={Text(entry.Value)}");
        }

        return string.Join(" ", scanned);
    }

    private async Task<(ILattice Tree, IShardRootGrain Shard)> CreateTreeAsync(string name)
    {
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(name, new TreeRegistryEntry { ShardCount = 1 });
        return (_cluster.Client.GetGrain<ILattice>(name), _cluster.Client.GetGrain<IShardRootGrain>($"{name}/0"));
    }

    [Test]
    public async Task A_batch_read_during_a_batch_writes_append_does_not_hide_the_write_once_it_is_acknowledged()
    {
        var name = $"cache-revision-{Guid.NewGuid():N}";
        var (tree, shard) = await CreateTreeAsync(name);
        await tree.SetAsync("old", Bytes("v1"));
        Assert.That(Text((await tree.GetManyAsync(["old"])).GetValueOrDefault("old")), Is.EqualTo("v1"), "precondition: the leaf's cache is filled");

        AppendHold.Arm(name);
        var write = tree.SetManyAsync([new("old", Bytes("v2")), new("new", Bytes("v2"))]);
        await AppendHold.Entered.WaitAsync(Budget);
        var during = await tree.GetManyAsync(["old", "new"]).WaitAsync(Budget);
        var scanDuring = await ScanAsync(tree).WaitAsync(Budget);
        Assert.That(write.IsCompleted, Is.False, "precondition: the read ran while the write was being appended");
        AppendHold.Release();
        await write.WaitAsync(Budget);

        async Task<string> ReadAllAsync()
        {
            var many = await tree.GetManyAsync(["old", "new"]);
            var scanned = await ScanAsync(tree);

            // The first serial point read may answer from the leaf itself; the second uses the cache.
            await shard.GetAsync("new");
            return $"GetManyAsync old={Text(many.GetValueOrDefault("old"))} new={Text(many.GetValueOrDefault("new"))}; "
                + $"ExistsAsync new={await tree.ExistsAsync("new")}; "
                + $"GetAsync old={Text(await tree.GetAsync("old"))} new={Text(await tree.GetAsync("new"))}; "
                + $"serial GetAsync old={Text(await shard.GetAsync("old"))} new={Text(await shard.GetAsync("new"))}; "
                + $"GetWithVersionAsync new={Text((await tree.GetWithVersionAsync("new")).Value)}; "
                + $"scan {scanned}; count {await tree.CountAsync()}";
        }

        var first = await ReadAllAsync();
        await Task.Delay(TimeSpan.FromSeconds(3));
        var later = await ReadAllAsync();
        await tree.SetAsync("other", Bytes("v1"));
        var healed = Text((await tree.GetManyAsync(["new"])).GetValueOrDefault("new"));
        TestContext.Out.WriteLine($"during the append: old={Text(during.GetValueOrDefault("old"))} new={Text(during.GetValueOrDefault("new"))}; scan {scanDuring}");
        TestContext.Out.WriteLine($"after the acknowledgement: {first}");
        TestContext.Out.WriteLine($"three seconds later: {later}");
        TestContext.Out.WriteLine($"after another write to the leaf: GetManyAsync new={healed}");

        const string Right = "GetManyAsync old=v2 new=v2; ExistsAsync new=True; GetAsync old=v2 new=v2; "
            + "serial GetAsync old=v2 new=v2; GetWithVersionAsync new=v2; scan new=v2 old=v2; count 2";
        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(Right), "once the write is acknowledged every read returns it");
            Assert.That(later, Is.EqualTo(Right), "and goes on doing so");
        });
    }

    /// <summary>A write that stores or removes rows after a log append.</summary>
    public enum LeafWrite
    {
        Set,
        BatchSet,
        Delete,
        DeleteRange,
        CrdtDelta,
        CrdtDeltaBatch,
    }

    /// <summary>
    /// Every write path, asked at the leaf's cache itself. The shard root keeps its own reads
    /// apart from most of these writes, but the leaf must not rely on that.
    /// </summary>
    [Test]
    public async Task A_cache_refreshed_during_a_writes_append_agrees_with_the_leaf_afterwards([Values] LeafWrite write)
    {
        var name = $"cache-write-{write}-{Guid.NewGuid():N}".ToLowerInvariant();
        var (tree, shard) = await CreateTreeAsync(name);
        var delta = JsonLatticeSerializer<GCounterDelta>.Default.Serialize(new GCounterDelta { Increments = new() { ["b"] = 1 } });
        await (write is LeafWrite.CrdtDelta or LeafWrite.CrdtDeltaBatch
            ? tree.GCounter("k").IncrementAsync("a", 5)
            : tree.SetAsync("k", Bytes("v1")));
        var leafId = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
        var cache = _cluster.Client.GetGrain<ILeafCacheGrain>(leafId.ToString());
        var before = Text(await cache.GetAsync("k"));

        AppendHold.Arm(name);
        Task pending = write switch
        {
            LeafWrite.Set => tree.SetAsync("k", Bytes("v2")),
            LeafWrite.BatchSet => tree.SetManyAsync([new("k", Bytes("v2"))]),
            LeafWrite.Delete => tree.DeleteAsync("k"),
            LeafWrite.DeleteRange => tree.DeleteRangeAsync("a", "z"),
            LeafWrite.CrdtDelta => tree.GCounter("k").IncrementAsync("b", 1),
            _ => tree.ApplyCrdtDeltaManyAsync([new("k", delta)], LatticeMergeMode.GCounter),
        };
        await AppendHold.Entered.WaitAsync(Budget);

        // The leaf runs some of these writes on their own, so the refresh may have to wait.
        var during = cache.GetManyAsync(["k"]);
        await Task.WhenAny(during, Task.Delay(TimeSpan.FromSeconds(1)));
        AppendHold.Release();
        await pending.WaitAsync(Budget);
        await during.WaitAsync(Budget);

        var expected = Text(await leaf.GetAsync("k"));
        Assert.That(expected, Is.Not.EqualTo(before), "precondition: the write changed what the leaf answers");
        Assert.Multiple(async () =>
        {
            Assert.That(Text((await cache.GetManyAsync(["k"])).GetValueOrDefault("k")), Is.EqualTo(expected), "GetManyAsync");
            Assert.That(Text(await cache.GetAsync("k")), Is.EqualTo(expected), "GetAsync");
            Assert.That(await cache.ExistsAsync("k"), Is.EqualTo(expected != "absent"), "ExistsAsync");
        });
    }

    /// <summary>
    /// The race the other way round: a write that lands after the leaf has answered a refresh
    /// and before the cache has taken the answer in. The cache must record the revision it saw
    /// before it asked, or it would count that write as seen.
    /// </summary>
    [Test]
    public async Task A_write_that_lands_while_a_refresh_is_on_its_way_back_is_seen_by_the_next_read()
    {
        var name = $"cache-reply-{Guid.NewGuid():N}";
        var (tree, shard) = await CreateTreeAsync(name);
        await tree.SetAsync("k", Bytes("v1"));
        var leafId = (await shard.GetLeftmostLeafIdAsync())!.Value;
        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
        var cache = _cluster.Client.GetGrain<ILeafCacheGrain>(leafId.ToString());

        ReplyHold.Arm(leafId);
        try
        {
            var refreshing = cache.GetAsync("k");
            await ReplyHold.Entered.WaitAsync(Budget);
            await leaf.SetAsync("k", Bytes("v2")).WaitAsync(Budget);
            ReplyHold.Release();
            Assert.That(Text(await refreshing.WaitAsync(Budget)), Is.EqualTo("v1"), "precondition: the refresh carried the older row");
        }
        finally
        {
            ReplyHold.Release();
        }

        Assert.That(Text(await cache.GetAsync("k")), Is.EqualTo("v2"));
    }

    /// <summary>
    /// What a stale answer did for good: an atomic action records the values it would restore
    /// with a batch read, so rolling it back undid an acknowledged write.
    /// </summary>
    [Test]
    public async Task Rolling_back_an_atomic_action_restores_the_acknowledged_values()
    {
        var name = $"cache-rollback-{Guid.NewGuid():N}";
        var (tree, _) = await CreateTreeAsync(name);
        await tree.SetAsync("old", Bytes("v1"));
        await tree.GetManyAsync(["old"]);

        AppendHold.Arm(name);
        var write = tree.SetManyAsync([new("old", Bytes("v2")), new("new", Bytes("v2"))]);
        await AppendHold.Entered.WaitAsync(Budget);
        await tree.GetManyAsync(["old", "new"]).WaitAsync(Budget);
        AppendHold.Release();
        await write.WaitAsync(Budget);

        var plan = new AtomicActionPlanBuilder()
            .TreeWrite(name, w => w.Upsert("old", Bytes("forward")).Upsert("new", Bytes("forward")))
            .Step(FailingHandler)
            .Build();
        var outcome = await _cluster.Client.GetGrain<IAtomicActionGrain>($"action-{name}").ExecuteAsync(plan);

        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated), "precondition: the action was rolled back");
        Assert.That((Text(await tree.GetAsync("old")), Text(await tree.GetAsync("new"))), Is.EqualTo(("v2", "v2")));
    }

    private const string FailingHandler = "test.fail-forward";

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddLatticeAtomicAction(handlers => handlers.AddHandler(
                FailingHandler, "v1", _ => throw new InvalidOperationException("test forward fault"), _ => Task.CompletedTask));
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, HoldFilter>();
        }
    }

    /// <summary>Holds the next write-ahead log append of one tree. Static because the silo runs in-process.</summary>
    private static class AppendHold
    {
        private static TaskCompletionSource _entered = NewSignal();
        private static TaskCompletionSource _released = NewSignal();
        private static string? _tree;

        internal static Task Entered => _entered.Task;

        internal static void Arm(string tree)
        {
            _entered = NewSignal();
            _released = NewSignal();
            Volatile.Write(ref _tree, tree);
        }

        internal static void Release()
        {
            Volatile.Write(ref _tree, null);
            _released.TrySetResult();
        }

        internal static Task WaitAsync(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _tree) is not { } tree
                || context.InterfaceMethod is not { } method
                || !method.Name.StartsWith("Append", StringComparison.Ordinal)
                || method.DeclaringType?.Name != "IWalShardGrain"
                || !context.TargetId.ToString().Contains(tree, StringComparison.Ordinal))
            {
                return Task.CompletedTask;
            }

            _entered.TrySetResult();
            return _released.Task;
        }

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>Holds a leaf's answer to its cache after the leaf has given it. Static as above.</summary>
    private static class ReplyHold
    {
        private static TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private static TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private static GrainId? _leaf;

        internal static Task Entered => _entered.Task;

        internal static void Arm(GrainId leaf)
        {
            _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _leaf = leaf;
        }

        internal static void Release()
        {
            _leaf = null;
            _released.TrySetResult();
        }

        internal static Task WaitAsync(IOutgoingGrainCallContext context)
        {
            if (_leaf is not { } leaf || context.TargetId != leaf || context.InterfaceMethod?.Name != "GetCacheRefreshAsync")
            {
                return Task.CompletedTask;
            }

            _entered.TrySetResult();
            return _released.Task;
        }
    }

    private sealed class HoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            await AppendHold.WaitAsync(context);
            await context.Invoke();
            await ReplyHold.WaitAsync(context);
        }
    }
}
