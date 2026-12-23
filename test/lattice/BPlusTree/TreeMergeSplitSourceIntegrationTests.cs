using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Merging a tree that has split. The shard that gave slots up still holds the rows it moved, and
/// the merge must not copy them (issue #6993).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class TreeMergeSplitSourceIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private TestCluster _cluster = null!;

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
    public void TearDown() => MergeHook.Disarm();

    [Test]
    public async Task A_key_that_has_gone_since_the_source_split_does_not_come_back([Values] bool expired)
    {
        var (source, id, keys) = await CreateAsync();
        await SplitAsync(id);
        var map = (await source.GetRoutingAsync(forceRefresh: true)).Map;
        var moved = keys.Where(key => map.Resolve(key) == 1).ToArray();
        var added = Enumerable.Range(0, 1000).Select(i => $"n-{i:D3}").First(key => map.Resolve(key) == 1);
        var gone = moved[0];
        if (expired)
        {
            await source.SetAsync(gone, "v1"u8.ToArray(), TimeSpan.FromMilliseconds(100));
        }
        else
        {
            await source.DeleteAsync(gone);
        }

        await source.SetAsync(moved[1], "v2"u8.ToArray());
        await source.SetAsync(added, "v3"u8.ToArray());
        await Task.Delay(300);
        await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
        Assert.That(await RowAsync(id, 1, gone), Is.Null, "precondition: nothing is left of the key on the shard that owns it");
        Assert.That((await RowAsync(id, 0, gone))?.IsTombstone, Is.False, "precondition: the old shard still has its row");
        var expected = await ReadAllAsync(source);

        var target = await MergeAsync(id);

        await Assert.MultipleAsync(async () =>
        {
            Assert.That(await target.GetAsync(gone), Is.Null);
            Assert.That(await ReadAllAsync(target), Is.EqualTo(expected));
        });
        Assert.That(expected, Has.Count.EqualTo(keys.Length).And.ContainKey(added), "precondition: every other key is in the source");
    }

    /// <summary>
    /// The commit of an atomic batch can leave rows on a shard that never owned their keys, and
    /// which has therefore sealed nothing (issue #6991).
    /// </summary>
    [Test]
    public async Task A_row_on_a_shard_that_never_owned_its_key_is_left_out()
    {
        var (source, id, keys) = await CreateAsync();
        await SplitAsync(id);
        var map = (await source.GetRoutingAsync(forceRefresh: true)).Map;
        var stray = keys.First(key => map.Resolve(key) == 0);
        var row = await RowAsync(id, 0, stray);
        await source.DeleteAsync(stray);
        await Task.Delay(50);
        await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
        await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/1")
            .MergeManyAsync(new Dictionary<string, LwwValue<byte[]>> { [stray] = row!.Value.ToLwwValue() });
        Assert.That(await RowAsync(id, 0, stray), Is.Null, "precondition: nothing is left of the key on the shard that owns it");
        Assert.That((await RowAsync(id, 1, stray))?.IsTombstone, Is.False, "precondition: the other shard holds a row for it");

        var target = await MergeAsync(id);

        Assert.That(await target.GetAsync(stray), Is.Null);
        Assert.That((await ReadAllAsync(target)).Keys, Is.EquivalentTo(keys.Where(key => key != stray)));
    }

    /// <summary>
    /// The source splits between two leaf reads of the merge, and the old shard's leaves are
    /// rebuilt from the log, as after a crash that no snapshot covers. They replay it by the new
    /// map and drop the rows that moved.
    /// </summary>
    [Test]
    public async Task No_key_is_missed_when_the_source_splits_while_it_is_merged()
    {
        var (source, id, keys) = await CreateAsync();
        foreach (var key in keys.Where((_, i) => i % 8 == 0))
        {
            await source.DeleteAsync(key);
        }

        var expected = await ReadAllAsync(source);
        var lost = 0;
        MergeHook.BeforeLeafRead(occurrence: 2, async () =>
        {
            await SplitAsync(id);
            await source.RebuildLeafProjectionAsync(0);
            var map = (await source.GetRoutingAsync(forceRefresh: true)).Map;
            foreach (var key in expected.Keys.Where(key => map.Resolve(key) == 1))
            {
                lost += await RowAsync(id, 0, key) is null ? 1 : 0;
            }
        });

        var target = await MergeAsync(id);

        Assert.That(lost, Is.GreaterThan(0), "precondition: the source split, and the old shard lost rows that had moved");
        Assert.That(await ReadAllAsync(target), Is.EqualTo(expected));
    }

    /// <summary>A tree of one shard with 64 keys.</summary>
    private async Task<(ILattice Tree, string Id, string[] Keys)> CreateAsync()
    {
        var id = $"merge-split-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 16 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 64).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, "v0"u8.ToArray());
        }

        return (tree, id, keys);
    }

    private async Task SplitAsync(string id)
    {
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True, "precondition: the split completed");
    }

    /// <summary>Merges the tree into a new one, and returns that.</summary>
    private async Task<ILattice> MergeAsync(string sourceId)
    {
        var id = $"{sourceId}-target";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 16 });
        var merge = _cluster.Client.GetGrain<ITreeMergeGrain>(id);
        await merge.MergeAsync(sourceId);
        await MergeHook.Finished.WaitAsync(Limit);
        for (var pass = 0; pass < 50 && !await merge.IsCompleteAsync(); pass++)
        {
            await merge.RunMergePassAsync();
        }

        Assert.That(await merge.IsCompleteAsync(), Is.True, "the merge completed");
        return _cluster.Client.GetGrain<ILattice>(id);
    }

    private async Task<LwwEntry?> RowAsync(string id, int shard, string key)
    {
        var leafId = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}").GetLeafIdForKeyAsync(key);
        return await _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value).GetRawEntryAsync(key);
    }

    /// <summary>Every key a scan returns, checked against a read by key.</summary>
    private static async Task<Dictionary<string, string>> ReadAllAsync(ILattice tree)
    {
        var rows = new Dictionary<string, string>();
        await foreach (var entry in tree.ScanEntriesAsync())
        {
            rows[entry.Key] = Encoding.UTF8.GetString(entry.Value);
            Assert.That(await tree.GetAsync(entry.Key), Is.EqualTo(entry.Value), entry.Key);
        }

        return rows;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.TombstoneGracePeriod = TimeSpan.FromMilliseconds(1));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<MergeHook>();
        }
    }

    /// <summary>
    /// Runs one action before a merge's read of a source leaf. Static because the silo runs in
    /// this process.
    /// </summary>
    private sealed class MergeHook : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _action;
        private static int _left;
        private static TaskCompletionSource _finished = Completed();

        /// <summary>Ends once the armed action has run; ended already when none is armed.</summary>
        public static Task Finished => _finished.Task;

        public static void BeforeLeafRead(int occurrence, Func<Task> action)
        {
            _finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _left = occurrence;
            Volatile.Write(ref _action, action);
        }

        public static void Disarm()
        {
            Volatile.Write(ref _action, null);
            _finished = Completed();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _action) is { } action
                && context.SourceContext?.GrainInstance is TreeMergeGrain
                && context.MethodName == nameof(IBPlusLeafGrain.GetDeltaSinceAndNextSiblingAsync)
                && Interlocked.Decrement(ref _left) == 0)
            {
                try
                {
                    Task run;
                    using (ExecutionContext.SuppressFlow())
                    {
                        run = Task.Run(action);
                    }

                    await run.WaitAsync(Limit);
                    _finished.TrySetResult();
                }
                catch (Exception ex)
                {
                    _finished.TrySetException(ex);
                    throw;
                }
            }

            await context.Invoke();
        }

        private static TaskCompletionSource Completed()
        {
            var source = new TaskCompletionSource();
            source.SetResult();
            return source;
        }
    }
}
