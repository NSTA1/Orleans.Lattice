using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7090: a shard's last leaf divides while a bulk append is under way. The append's leaves
/// must go behind the new half, or that half drops out of the leaf chain with its keys.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BulkAppendDividedTailIntegrationTests
{
    /// <summary>What happens to the last leaf while the append works with it.</summary>
    public enum Beside
    {
        /// <summary>It divides after the shard root looked at it and before the append fills its free space.</summary>
        DividesBeforeTheFill,

        /// <summary>It divides right after it linked the append's leaves.</summary>
        AttachesAndDivides,

        /// <summary>It divides below the append's first key.</summary>
        DividesBelow,

        /// <summary>It divides among keys above the append's first key, written beside the append.</summary>
        DividesAbove,

        /// <summary>It divides, and the shard root's call fails, so the append is resumed.</summary>
        DividesBelowAndCallFails,

        /// <summary>The leaves are attached, but the answer is lost; then it divides and the append is resumed.</summary>
        AttachesAndDividesAndAnswerIsLost,
    }

    private static IClusterClient? s_client;
    private static Beside? s_beside;
    private static bool s_leavesCannotRefuse;
    private static List<string> s_written = [];
    private static EnumerableMemoryGrainStorage s_storage = new();
    private static GrainId? s_cannotOpen;
    private static bool s_breakOffAtTheAttachment;
    private static bool s_divideAtTheAttachment;
    private static volatile bool s_divisionsCannotEnd;

    [SetUp]
    public void SetUp() => (s_beside, s_leavesCannotRefuse, s_written, s_storage, s_cannotOpen, s_breakOffAtTheAttachment, s_divideAtTheAttachment, s_divisionsCannotEnd) = (null, false, [], new(), null, false, false, false);

    [Test]
    public async Task Appends_of_large_values_that_divide_the_last_leaf_lose_no_key([Values] bool leavesCannotRefuse)
    {
        await using var cluster = await DeployAsync<ByteLimit>();
        s_leavesCannotRefuse = leavesCannotRefuse;
        var value = new byte[1024];
        for (var t = 0; t < 4; t++)
        {
            var (tree, shard) = await CreateTreeAsync(cluster, $"large-{t}", maxLeafKeys: 64);
            await tree.SetAsync("a", value);
            List<string> expected = ["a"];
            for (var append = 0; append < 4; append++)
            {
                var keys = Enumerable.Range(append * 100, 100).Select(static i => $"k{i:D4}").ToList();
                await shard.BulkAppendAsync($"append-{append}", keys.ConvertAll(k => new KeyValuePair<string, byte[]>(k, value)));
                expected.AddRange(keys);
            }

            await AssertHoldsAsync(tree, expected);
        }
    }

    /// <summary>How entries reach the shard's append besides one append after the other.</summary>
    public enum Way
    {
        /// <summary>The streaming bulk load, which sends one append per chunk.</summary>
        Streamed,

        /// <summary>Two appenders at once, one in the range above the other's.</summary>
        TwoAppenders,
    }

    [Test]
    public async Task Large_values_that_divide_the_last_leaf_lose_no_key_by_other_ways_of_appending([Values] Way way)
    {
        await using var cluster = await DeployAsync<ByteLimit>();
        var (tree, shard) = await CreateTreeAsync(cluster, "way", maxLeafKeys: 64);
        var value = new byte[1024];
        List<KeyValuePair<string, byte[]>> Entries(string prefix, int from, int count) =>
            [.. Enumerable.Range(from, count).Select(i => new KeyValuePair<string, byte[]>($"{prefix}{i:D4}", value))];
        await tree.SetAsync("a", value);
        if (way == Way.Streamed)
        {
            await tree.BulkLoadAsync(StreamAsync(Entries("k", 0, 400)), cluster.Client, chunkSize: 100);
        }
        else
        {
            await Task.WhenAll(new[] { "k", "m" }.Select(async prefix =>
            {
                for (var append = 0; append < 4; append++)
                {
                    await shard.BulkAppendAsync($"{prefix}-{append}", Entries(prefix, append * 50, 50));
                }
            }));
        }

        await AssertHoldsAsync(tree, ["a", .. (way == Way.Streamed ? Entries("k", 0, 400) : [.. Entries("k", 0, 200), .. Entries("m", 0, 200)]).Select(static e => e.Key)]);
    }

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> StreamAsync(IEnumerable<KeyValuePair<string, byte[]>> entries)
    {
        foreach (var entry in entries)
        {
            yield return entry;
            await Task.Yield();
        }
    }

    [Test]
    public async Task An_append_whose_last_leaf_divides_beside_it_loses_no_key([Values] Beside beside)
    {
        await using var cluster = await DeployAsync<KeyLimit>();
        var (tree, shard) = await CreateTreeAsync(cluster, "beside", maxLeafKeys: 8);
        string[] before = ["k0", "k1", "k2", "k3"];
        foreach (var key in before)
        {
            await tree.SetAsync(key, "x"u8.ToArray());
        }

        var appended = Enumerable.Range(0, 24).Select(static i => $"z{i:D2}").ToList();
        var entries = appended.ConvertAll(static k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray()));
        s_beside = beside;
        if (beside is Beside.DividesBelowAndCallFails or Beside.AttachesAndDividesAndAnswerIsLost)
        {
            Assert.That(async () => await shard.BulkAppendAsync("append", entries), Throws.InstanceOf<IOException>());
        }

        await shard.BulkAppendAsync("append", entries);

        Assert.That(s_beside, Is.Null, "precondition: the leaf divided");
        await AssertHoldsAsync(tree, [.. before, .. s_written, .. appended]);

        var chain = new List<GrainId>();
        for (var leaf = await shard.GetLeftmostLeafIdAsync(); leaf is { } id; leaf = await cluster.Client.GetGrain<IBPlusLeafGrain>(id).GetNextSiblingAsync())
        {
            chain.Add(id);
        }

        var stored = new List<GrainId>();
        foreach (var id in s_storage.GrainIds(TopologySeedPersist.LeafStateName))
        {
            var row = new GrainState<LeafNodeState>();
            await s_storage.ReadStateAsync(TopologySeedPersist.LeafStateName, id, row);
            if (row.State?.TreeId == "beside")
            {
                stored.Add(id);
            }
        }

        Assert.That(stored, Is.EquivalentTo(chain), "a stored leaf outside the tree would hold its log back");
    }

    /// <summary>
    /// The last leaf begins to divide while the append attaches its leaves, and the division does not end for a while. A
    /// write works on the same stored append then. Neither may give it up: the leaf holds a confirmed key of its range.
    /// </summary>
    [Test]
    public async Task A_stored_append_waits_for_a_division_that_stays_open_and_loses_no_key_beside_a_write()
    {
        await using var cluster = await DeployAsync<KeyLimit>();
        var (tree, shard) = await CreateTreeAsync(cluster, "open", maxLeafKeys: 8);
        string[] before = ["k0", "k1", "k2", "k3"];
        foreach (var key in before) await tree.SetAsync(key, "x"u8.ToArray());
        var appended = Enumerable.Range(0, 24).Select(static i => $"z{i:D2}").ToList();
        var entries = appended.ConvertAll(static k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray()));
        (s_divideAtTheAttachment, s_divisionsCannotEnd) = (true, true);

        Assert.That(async () => await shard.BulkAppendAsync("append", entries), Throws.Exception);
        Assert.That(s_divideAtTheAttachment, Is.False, "precondition: the leaf began to divide");
        Assert.That(async () => await shard.SetAsync("k5", "x"u8.ToArray()), Throws.Exception, "precondition: the append is still stored");

        s_divisionsCannotEnd = false;
        static Task UntilItSucceedsAsync(string what, Func<Task> call) => TestPoll.UntilAsync(
            async () =>
            {
                try
                {
                    await call();
                    return true;
                }
                catch (Exception refused)
                {
                    TestContext.Out.WriteLine($"{what}: {refused.GetType().Name} {refused.Message}");
                    return false;
                }
            },
            $"{what} to succeed once the division can end",
            timeout: TimeSpan.FromSeconds(30),
            cadence: TimeSpan.FromMilliseconds(100));

        await Task.WhenAll(
            UntilItSucceedsAsync("the write", () => shard.SetAsync("k5", "x"u8.ToArray())),
            UntilItSucceedsAsync("the append", () => shard.BulkAppendAsync("append", entries)),
            UntilItSucceedsAsync("the batch write", () => shard.SetManyAsync(s_written.ConvertAll(static k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray())))));
        await AssertHoldsAsync(tree, [.. before, "k5", "zz0", .. s_written, .. appended]);
    }

    /// <summary>
    /// Every call completes a stored append first. A last leaf that cannot open keeps that from ending, and only the
    /// rebuild opens it, so the rebuild must not be refused as well (issue #7090).
    /// </summary>
    [Test]
    public async Task A_rebuild_opens_the_last_leaf_a_stored_append_waits_for_and_the_append_completes([Values] bool alreadyAttachedToTheLeaf)
    {
        await using var cluster = await DeployAsync<KeyLimit>();
        var (tree, shard) = await CreateTreeAsync(cluster, "rebuild", maxLeafKeys: 8);
        var before = Enumerable.Range(0, 20).Select(static i => $"k{i:D2}").ToList();
        foreach (var key in before) await tree.SetAsync(key, "x"u8.ToArray());
        var last = (await shard.GetLeafIdForKeyAsync("z"))!.Value;
        var appended = Enumerable.Range(0, 24).Select(static i => $"z{i:D2}").ToList();
        var entries = appended.ConvertAll(static k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray()));
        s_breakOffAtTheAttachment = !alreadyAttachedToTheLeaf;
        s_beside = alreadyAttachedToTheLeaf ? Beside.AttachesAndDividesAndAnswerIsLost : null;
        Assert.That(async () => await shard.BulkAppendAsync("append", entries), Throws.InstanceOf<IOException>());
        s_cannotOpen = last;

        Assert.That(async () => await tree.GetAsync("k00"), Throws.Exception, "precondition: the stored append refuses calls");
        await tree.RebuildLeafProjectionAsync(0);

        Assert.That(s_cannotOpen, Is.Null, "the rebuild reached the leaf");
        await shard.BulkAppendAsync("append", entries);
        await AssertHoldsAsync(tree, [.. before, .. s_written, .. appended]);
    }

    private static async Task AssertHoldsAsync(ILattice tree, List<string> expected)
    {
        expected = [.. expected.Distinct().Order(StringComparer.Ordinal)];
        foreach (var restarted in new[] { false, true })
        {
            if (restarted)
            {
                var shard = s_client!.GetGrain<IShardRootGrain>($"{tree.GetPrimaryKeyString()}/0");
                for (var leaf = await shard.GetLeftmostLeafIdAsync(); leaf is { } id;)
                {
                    var grain = s_client.GetGrain<IBPlusLeafGrain>(id);
                    leaf = await grain.GetNextSiblingAsync();
                    await grain.ForceDeactivateAsync();
                }
            }

            var scanned = new List<string>();
            await foreach (var key in tree.ScanKeysAsync())
            {
                scanned.Add(key);
            }

            var absent = new List<string>();
            foreach (var key in expected)
            {
                if (await tree.GetAsync(key) is null)
                {
                    absent.Add(key);
                }
            }

            var count = await tree.CountAsync();
            Assert.Multiple(() =>
            {
                Assert.That(absent, Is.Empty, $"keys single reads miss, leaves restarted: {restarted}");
                Assert.That(scanned, Is.EqualTo(expected), $"the scan, leaves restarted: {restarted}");
                Assert.That(count, Is.EqualTo(expected.Count), $"the count, leaves restarted: {restarted}");
            });
        }
    }

    private static async Task<(ILattice Tree, IShardRootGrain Shard)> CreateTreeAsync(TestCluster cluster, string id, int maxLeafKeys)
    {
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = maxLeafKeys });
        return (cluster.Client.GetGrain<ILattice>(id), cluster.Client.GetGrain<IShardRootGrain>($"{id}/0"));
    }

    private static async Task<TestCluster> DeployAsync<TSilo>() where TSilo : ISiloConfigurator, new()
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<TSilo>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.WaitForAppendFenceGateAsync();
        s_client = cluster.Client;
        return cluster;
    }

    /// <summary>The way from the shard root to its last leaf.</summary>
    private sealed class WayToTheLeaf : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (s_cannotOpen is { } closed && context.TargetId == closed)
            {
                if (context.MethodName == nameof(IBPlusLeafGrain.RebuildProjectionAndNextSiblingAsync))
                    s_cannotOpen = null;
                else if (context.MethodName is not (nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync) or nameof(IBPlusLeafGrain.GetNextSiblingAsync)))
                    throw new IOException("the leaf cannot open");
            }

            if (s_divisionsCannotEnd && context.MethodName.StartsWith("MergeEntries", StringComparison.Ordinal))
                throw new IOException("the rows did not reach the new half");

            var fills = context.MethodName is nameof(IBPlusLeafGrain.MergeManyStampedAsync) or nameof(IBPlusLeafGrain.MergeEntriesStampedAsync);
            var attaches = context.MethodName == nameof(IBPlusLeafGrain.NarrowHighKeyAsync);
            if (context.InterfaceMethod.DeclaringType != typeof(IBPlusLeafGrain)
                || !(s_beside == Beside.DividesBeforeTheFill ? fills : attaches))
            {
                await context.Invoke();
                return;
            }

            if (s_leavesCannotRefuse && context.Request.GetArgument(2) is List<GraftEntry> { Count: > 0 } targets)
            {
                context.Request.SetArgument(2, targets.ConvertAll(static t => t with { AttachOnlyAtEnd = false }));
            }

            if (s_beside is not { } beside)
            {
                if (s_divideAtTheAttachment && attaches)
                {
                    s_divideAtTheAttachment = false;
                    s_written = [.. Enumerable.Range(0, 9).Select(static i => $"k0{i}")];
                    var leaf = s_client!.GetGrain<IBPlusLeafGrain>(context.TargetId);
                    await leaf.SetManyAsync([new("zz0", "x"u8.ToArray())]);
                    try { await leaf.SetManyAsync(s_written.ConvertAll(static k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray()))); }
                    catch (IOException) { /* the division it began does not end; the test repeats these writes */ }
                }

                if (s_breakOffAtTheAttachment && attaches)
                {
                    s_breakOffAtTheAttachment = false;
                    throw new IOException("the call to the leaf failed");
                }

                await context.Invoke();
                return;
            }

            s_beside = null;
            if (beside is Beside.AttachesAndDivides or Beside.AttachesAndDividesAndAnswerIsLost)
            {
                await context.Invoke();
            }

            s_written = [.. Enumerable.Range(0, 9).Select(i => beside == Beside.DividesAbove ? $"zz{i}" : $"k0{i}")];
            await s_client!.GetGrain<IBPlusLeafGrain>(context.TargetId).SetManyAsync(
                s_written.ConvertAll(static k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray())));
            if (beside is Beside.DividesBelowAndCallFails or Beside.AttachesAndDividesAndAnswerIsLost)
            {
                throw new IOException("the call to the leaf failed");
            }

            if (beside != Beside.AttachesAndDivides)
            {
                await context.Invoke();
            }
        }
    }

    private class KeyLimit : ISiloConfigurator
    {
        public virtual void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddOutgoingGrainCallFilter<WayToTheLeaf>();
            siloBuilder.UseInMemoryReminderService();
        }
    }

    private sealed class ByteLimit : KeyLimit
    {
        public override void Configure(ISiloBuilder siloBuilder)
        {
            base.Configure(siloBuilder);
            siloBuilder.ConfigureLattice(static o => o.MaxLeafBytes = 8 * 1024);
        }
    }
}