using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A shard fold that is cancelled leaves the rows it has already copied on the receiving shard.
/// The tree must read as if the fold had never started. So must one whose fold backed out by
/// itself, which reaches the same state.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class CancelledFoldLeftoverIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(25);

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

    [Test]
    public async Task A_key_deleted_after_a_fold_was_cancelled_stays_deleted([Values] bool cancelled, [Values] bool range)
    {
        var id = $"cancelled-fold-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 160).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, "v0"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var donated = keys.Where(key => map.Resolve(key) == 1).ToArray();
        var (deleted, updated) = (donated[0], donated[1]);
        if (cancelled)
        {
            var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");
            await fold.StartAsync(0);
            await tree.SetAsync(deleted, "v1"u8.ToArray());
            await tree.SetAsync(updated, "v1"u8.ToArray());
            Assert.That(await fold.CancelAsync(), Is.True, "precondition: the fold can still be cancelled");
            for (var pass = 0; pass < 50 && !await fold.IsIdleAsync(); pass++)
            {
                await fold.RunConsolidationPassAsync();
            }

            Assert.That((await fold.GetProgressAsync()).Cancelled, Is.True, "precondition: the fold was cancelled");
        }

        await (range ? (Task)tree.DeleteRangeAsync(deleted, deleted + "\0") : tree.DeleteAsync(deleted));
        await tree.SetAsync(updated, "v2"u8.ToArray());

        var scanned = new Dictionary<string, string>();
        await foreach (var entry in tree.ScanEntriesAsync())
        {
            scanned[entry.Key] = Encoding.UTF8.GetString(entry.Value);
        }

        var backwards = new List<string>();
        await foreach (var key in tree.ScanKeysAsync(reverse: true))
        {
            backwards.Add(key);
        }

        var count = await tree.CountAsync();
        var many = await tree.GetManyAsync([deleted, updated]);
        TestContext.Out.WriteLine(
            $"cancelled {cancelled}, range {range}: get {(await tree.GetAsync(deleted) is null ? "absent" : "PRESENT")}, many {(many.ContainsKey(deleted) ? "PRESENT" : "absent")}, "
            + $"scan {(scanned.TryGetValue(deleted, out var value) ? "PRESENT " + value : "absent")}, reverse {(backwards.Contains(deleted) ? "PRESENT" : "absent")}, "
            + $"count {count} of {keys.Length - 1}; updated {scanned.GetValueOrDefault(updated)}");
        Assert.Multiple(() =>
        {
            Assert.That(scanned.Keys, Does.Not.Contain(deleted), "a scan");
            Assert.That(backwards, Does.Not.Contain(deleted), "a reverse scan");
            Assert.That(count, Is.EqualTo(keys.Length - 1), "a count");
            Assert.That(scanned.GetValueOrDefault(updated), Is.EqualTo("v2"), "an updated key");
        });
    }

    [TearDown]
    public void TearDown()
    {
        CallHook.Disarm();
        RangeDeleteWalkHook.Disarm();
    }

    /// <summary>
    /// The route production can take: a resize gets in while the fold starts, after the donor
    /// has begun to mirror its writes.
    /// </summary>
    [Test]
    public async Task A_key_deleted_after_a_fold_backed_out_of_its_start_stays_deleted()
    {
        var (tree, id, donated) = await CreateAsync();
        var mirrored = false;
        CallHook.Before(nameof(ITreeResizeGrain.HoldsShardMigrationsAsync), occurrence: 2, async () =>
        {
            await tree.SetAsync(donated[0], "v1"u8.ToArray());
            mirrored = await SurvivorRowAsync(id, donated[0]) is not null;
        }, instead: true);

        Assert.ThrowsAsync<InvalidOperationException>(() => Fold(id).StartAsync(0));
        Assert.That(mirrored, Is.True, "precondition: the write was mirrored before the fold backed out");

        await tree.DeleteAsync(donated[0]);

        Assert.That(await ScanAsync(tree), Does.Not.Contain(donated[0]));
    }

    /// <summary>
    /// The survivor of a running fold is in the shard map, so scans read the rows the fold has
    /// already copied to it. The delete lands before the fold's copy of the row or after it.
    /// </summary>
    [Test]
    public async Task A_key_deleted_while_a_fold_is_running_stays_deleted([Values] bool overtakesTheCopy)
    {
        var (tree, id, donated) = await CreateAsync();
        await Fold(id).StartAsync(0);
        if (overtakesTheCopy)
        {
            // The coordinator has read the live row and has not sent it yet.
            CallHook.Before(nameof(IShardRootGrain.MergeManyAsync), occurrence: 1, () => tree.DeleteAsync(donated[0]));
            await Fold(id).RunConsolidationPassAsync();
        }
        else
        {
            for (var pass = 0; pass < 50 && await SurvivorRowAsync(id, donated[0]) is null; pass++)
            {
                await Fold(id).RunConsolidationPassAsync();
            }

            Assert.That(await SurvivorRowAsync(id, donated[0]), Is.Not.Null, "precondition: the fold has copied the key");
            await tree.DeleteAsync(donated[0]);
        }

        Assert.That(await tree.GetAsync(donated[0]), Is.Null, "precondition: the key was deleted");
        Assert.That(await Fold(id).IsIdleAsync(), Is.False, "precondition: the fold is still running");
        Assert.That(await ScanAsync(tree), Does.Not.Contain(donated[0]));
        Assert.That(await tree.CountAsync(), Is.EqualTo(159));
        var donor = await RowAsync(id, 1, donated[0]);
        var survivor = await SurvivorRowAsync(id, donated[0]);
        Assert.That(survivor?.IsTombstone, Is.True);
        Assert.That(survivor?.Timestamp, Is.EqualTo(donor?.Timestamp), "the mirrored tombstone is the donor's own, not a second delete");
        Assert.That(DeleteLog.Count(id, donated[0]), Is.EqualTo(1), "observers are told of the client's delete only");

        await DriveAsync(id);

        Assert.That(await ScanAsync(tree), Does.Not.Contain(donated[0]).And.Count.EqualTo(159));
    }

    /// <summary>
    /// A range delete walks the survivor too, but the fold can copy a live row there after that
    /// walk and before the donor's.
    /// </summary>
    [Test]
    public async Task A_range_delete_that_walks_the_survivor_before_the_fold_copies_a_key_hides_it_from_scans([Values] bool predicate)
    {
        var (tree, id, donated) = await CreateAsync();

        // The fold copies a leaf at a time from the lowest key, also between this test's own passes.
        var key = donated[donated.Length / 2];
        await tree.SetAsync(key, "{\"n\":1}"u8.ToArray());
        await Fold(id).StartAsync(0);
        Assert.That(await SurvivorRowAsync(id, key), Is.Null, "precondition: the fold has not copied the key yet");
        var survivorWalked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var copied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        RangeDeleteWalkHook.Arm(id, static () => Task.CompletedTask, shard => shard == 0 ? Task.CompletedTask : copied.Task.WaitAsync(Limit));
        RangeDeleteWalkHook.ArmAfter(id, () =>
        {
            survivorWalked.TrySetResult();
            return Task.CompletedTask;
        });
        var (low, high) = (key, key + "\0");
        var delete = predicate
            ? tree.DeleteRangeWherePredicateAsync(LatticePredicateTranslator.Translate<Row>(r => r.n == 1), low, high)
            : tree.DeleteRangeAsync(low, high);
        await survivorWalked.Task.WaitAsync(Limit);
        for (var pass = 0; pass < 50 && await SurvivorRowAsync(id, key) is null; pass++)
        {
            await Fold(id).RunConsolidationPassAsync();
        }

        Assert.That((await SurvivorRowAsync(id, key))?.IsTombstone, Is.False, "precondition: the fold has copied the live row");
        copied.TrySetResult();
        await delete.WaitAsync(Limit);

        Assert.That(await Fold(id).IsIdleAsync(), Is.False, "precondition: the fold is still running");
        Assert.That(await ScanAsync(tree), Does.Not.Contain(key));
        var donor = await RowAsync(id, 1, key);
        var survivor = await SurvivorRowAsync(id, key);
        Assert.That(survivor?.IsTombstone, Is.True);
        Assert.That(survivor?.Timestamp, Is.EqualTo(donor?.Timestamp));

        await DriveAsync(id);

        Assert.That(await ScanAsync(tree), Does.Not.Contain(key).And.Count.EqualTo(159));
    }

    [Test]
    public async Task A_mirrored_write_that_arrives_after_the_fold_was_cancelled_stays_invisible()
    {
        var (tree, id, donated) = await CreateAsync();
        await Fold(id).StartAsync(0);
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        CallHook.Before(nameof(IShardRootGrain.MergeManyAsync), occurrence: 1, async () =>
        {
            held.TrySetResult();
            await release.Task.WaitAsync(Limit);
        }, caller: typeof(ShardRootGrain));
        var write = tree.SetAsync(donated[0], "v1"u8.ToArray());
        await held.Task.WaitAsync(Limit);
        await CancelAsync(id);
        release.TrySetResult();
        await write.WaitAsync(Limit);
        Assert.That(async () => await SurvivorRowAsync(id, donated[0]), Is.Not.Null.After(10_000, 50), "precondition: the mirrored row arrived");

        Assert.That((await ScanAsync(tree)).Count(key => key == donated[0]), Is.EqualTo(1), "once, from the donor");
        await tree.DeleteAsync(donated[0]);

        Assert.That(await ScanAsync(tree), Does.Not.Contain(donated[0]));
    }

    [Test]
    public async Task A_deleted_and_compacted_key_does_not_return_when_the_same_shards_are_folded_again()
    {
        var (tree, id, donated) = await CreateAsync();
        await Fold(id).StartAsync(0);
        await tree.SetAsync(donated[0], "v1"u8.ToArray());
        await CancelAsync(id);
        await tree.DeleteAsync(donated[0]);
        await Task.Delay(50);
        await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);

        await Fold(id).StartAsync(0);
        await DriveAsync(id);

        Assert.That((await Fold(id).GetProgressAsync()).Cancelled, Is.False);
        Assert.Multiple(async () =>
        {
            Assert.That(await tree.GetAsync(donated[0]), Is.Null);
            Assert.That(await ScanAsync(tree), Does.Not.Contain(donated[0]));
            foreach (var key in donated.Skip(1))
            {
                Assert.That(await tree.GetAsync(key), Is.Not.Null, $"{key} is served by the survivor now");
            }
        });
    }

    [Test]
    public async Task A_range_delete_after_a_cancelled_fold_does_not_wait_for_the_map_to_change()
    {
        var (tree, id, donated) = await CreateAsync();
        await Fold(id).StartAsync(0);
        await tree.SetAsync(donated[0], "v1"u8.ToArray());
        await CancelAsync(id);

        var deleted = await tree.DeleteRangeAsync("k-000", "k-999").WaitAsync(TimeSpan.FromSeconds(5));

        Assert.That(deleted, Is.EqualTo(160));
        Assert.That(await ScanAsync(tree), Is.Empty);
    }

    /// <summary>The value shape the predicate form filters on.</summary>
    private sealed record Row(int n);

    private ITreeShardConsolidationGrain Fold(string id) => _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");

    private async Task CancelAsync(string id)
    {
        Assert.That(await Fold(id).CancelAsync(), Is.True, "precondition: the fold can still be cancelled");
        await DriveAsync(id);
        Assert.That((await Fold(id).GetProgressAsync()).Cancelled, Is.True, "precondition: the fold was cancelled");
    }

    private async Task DriveAsync(string id)
    {
        for (var pass = 0; pass < 200 && !await Fold(id).IsIdleAsync(); pass++)
        {
            await Fold(id).RunConsolidationPassAsync();
        }

        Assert.That(await Fold(id).IsIdleAsync(), Is.True, "precondition: the fold has ended");
    }

    private Task<LwwEntry?> SurvivorRowAsync(string id, string key) => RowAsync(id, 0, key);

    private async Task<LwwEntry?> RowAsync(string id, int shard, string key)
    {
        var leafId = await _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}").GetLeafIdForKeyAsync(key);
        return await _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value).GetRawEntryAsync(key);
    }

    private static async Task<List<string>> ScanAsync(ILattice tree)
    {
        var keys = new List<string>();
        await foreach (var key in tree.ScanKeysAsync())
        {
            keys.Add(key);
        }

        return keys;
    }

    /// <summary>A tree of two shards, and the keys that shard 1 owns.</summary>
    private async Task<(ILattice Tree, string Id, string[] Donated)> CreateAsync()
    {
        var id = $"cancelled-fold-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 160).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, "v0"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        return (tree, id, [.. keys.Where(key => map.Resolve(key) == 1)]);
    }

    /// <summary>
    /// Runs an action once before the given occurrence of a grain call, and can answer a
    /// yes-or-no call with yes instead of making it. Static because the silo runs in this process.
    /// </summary>
    private sealed class CallHook : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _action;
        private static string? _method;
        private static Type? _caller;
        private static bool _instead;
        private static int _left;

        public static void Before(string method, int occurrence, Func<Task> action, Type? caller = null, bool instead = false)
        {
            _left = occurrence;
            _caller = caller ?? typeof(TreeShardConsolidationGrain);
            _instead = instead;
            _action = action;
            Volatile.Write(ref _method, method);
        }

        public static void Disarm() => Volatile.Write(ref _method, null);

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _method) is { } method
                && context.MethodName == method
                && context.SourceContext?.GrainInstance?.GetType() == _caller
                && Interlocked.Decrement(ref _left) == 0)
            {
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(_action!);
                }

                await run;
                if (_instead)
                {
                    context.Result = true;
                    return;
                }
            }

            await context.Invoke();
        }
    }

    /// <summary>Records every delete that observers are told about.</summary>
    private sealed class DeleteLog : IMutationObserver
    {
        private static readonly ConcurrentQueue<(string Tree, string Key)> Deletes = new();

        public static int Count(string tree, string key) => Deletes.Count(entry => entry == (tree, key));

        public Task OnMutationAsync(LatticeMutation mutation, CancellationToken cancellationToken)
        {
            if (mutation.Kind == MutationKind.Delete)
            {
                Deletes.Enqueue((mutation.TreeId, mutation.Key));
            }

            return Task.CompletedTask;
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options =>
            {
                options.ConsolidationDrainLeavesPerPass = 1;
                options.TombstoneGracePeriod = TimeSpan.FromMilliseconds(1);
            });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<CallHook>();
            siloBuilder.AddOutgoingGrainCallFilter<RangeDeleteWalkHook>();
            siloBuilder.Services.AddSingleton<IMutationObserver, DeleteLog>();
        }
    }
}
