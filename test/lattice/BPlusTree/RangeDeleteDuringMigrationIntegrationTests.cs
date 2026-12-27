using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A range delete that walks a migration's source after the source's last drain and before the
/// shard map changes (#6963). The source is the only shard that then holds the tombstones, so
/// the delete must not be acknowledged until the new owner holds them too, and a tombstone the
/// migration carries across later must reach the slot's owner of that time.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class RangeDeleteDuringMigrationIntegrationTests
{
    private const string Low = "k-000";
    private const string High = "k-999";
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

    [TearDown]
    public void TearDown()
    {
        RangeDeleteWalkHook.Disarm();
        MigrationFlipHook.Disarm();
    }

    [Test]
    public async Task A_delete_between_a_splits_last_drain_and_the_flip_leaves_no_key_alive_once_acknowledged(
        [Values("plain", "predicate", "receiver")] string form)
    {
        var (tree, id, keys) = await CreateAsync();
        var delete = Task.FromResult(0);
        string[]? alive = null;
        MigrationFlipHook.Arm(
            id,
            beforeFlip: async () =>
            {
                var walked = new TaskCompletionSource();
                RangeDeleteWalkHook.ArmAfter(id, () =>
                {
                    walked.TrySetResult();
                    return Task.CompletedTask;
                });
                delete = DeleteAsync(form, tree, id);
                await walked.Task.WaitAsync(Limit);

                // Long enough for a delete that does not wait for the flip to return.
                await Task.WhenAny(delete, Task.Delay(500));
            },
            afterFlip: async () =>
            {
                await delete.WaitAsync(Limit);
                alive = await AliveAsync(tree, keys);
            });

        await SplitAsync(id, 0);

        Assert.That(alive, Is.Not.Null, "precondition: the delete ran inside the migration");
        Assert.That(alive, Is.Empty, "acknowledged, yet keys are alive on their new owner");
        Assert.That(await AliveAsync(tree, keys), Is.Empty);
        if (form != "receiver")
        {
            Assert.That(await delete, Is.EqualTo(keys.Length), "each key counts once, on whichever shard it was found");
        }
    }

    [Test]
    public async Task A_delete_that_walks_a_folds_survivor_before_its_last_drain_and_the_donor_after_it_leaves_no_key_alive()
    {
        var (tree, id, keys) = await CreateAsync();
        await SplitAsync(id, 0);

        // Written after the split, so that the survivor holds no older copy of them.
        var late = Enumerable.Range(100, 64).Select(i => $"k-{i:D3}").ToArray();
        await tree.GetRoutingAsync(forceRefresh: true);
        foreach (var key in late)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes("v"));
        }

        string[] all = [.. keys, .. late];
        var survivorWalks = new TaskCompletionSource();
        var drained = new TaskCompletionSource();
        RangeDeleteWalkHook.Arm(id, static () => Task.CompletedTask, async shard =>
        {
            if (shard == 0)
            {
                survivorWalks.TrySetResult();
                return;
            }

            await drained.Task.WaitAsync(Limit);
        });
        var delete = tree.DeleteRangeAsync(Low, High);
        await survivorWalks.Task.WaitAsync(Limit);
        await Task.Delay(200);
        string[]? alive = null;
        MigrationFlipHook.Arm(
            id,
            beforeFlip: async () =>
            {
                drained.TrySetResult();
                await Task.WhenAny(delete, Task.Delay(500));
            },
            afterFlip: async () =>
            {
                await delete.WaitAsync(Limit);
                alive = await AliveAsync(tree, all);
            });

        await FoldAsync(id, 1, 0);

        Assert.That(alive, Is.Not.Null, "precondition: the delete ran inside the fold");
        Assert.That(alive, Is.Empty, "acknowledged, yet keys are alive on the survivor");
        Assert.That(await AliveAsync(tree, all), Is.Empty);
    }

    [Test]
    public async Task A_delete_after_a_split_counts_only_the_keys_that_were_live([Values("plain", "predicate", "cursor")] string form)
    {
        var (tree, id, keys) = await CreateAsync();
        await SplitAsync(id, 0);
        await tree.GetRoutingAsync(forceRefresh: true);

        Assert.That(await DeleteAsync(form, tree, id), Is.EqualTo(keys.Length), "the source's leaves keep copies of the moved rows");
        Assert.That(await DeleteAsync(form, tree, id), Is.Zero);
    }

    [Test]
    public async Task A_tombstone_carried_across_late_follows_a_slot_its_new_owner_has_handed_on(
        [Values("current router", "older router")] string router)
    {
        var (tree, id, keys) = await CreateAsync();
        var delete = Task.CompletedTask;
        MigrationFlipHook.Arm(
            id,
            beforeFlip: async () =>
            {
                if (router == "older router")
                {
                    // An older build's router walks the source and acknowledges.
                    await Shard(id, 0).DeleteRangeBoundedAsync(Low, High).WaitAsync(Limit);
                    return;
                }

                delete = tree.DeleteRangeAsync(Low, High);
                await Task.WhenAny(delete, Task.Delay(500));
            },
            afterFlip: async () =>
            {
                await delete.WaitAsync(Limit);
                await SplitAsync(id, 1);
            });

        await SplitAsync(id, 0);

        Assert.That((await MapAsync(id)).GetPhysicalShardIndices(), Has.Count.EqualTo(3), "precondition: the new owner was split in turn");
        Assert.That(await AliveAsync(tree, keys), Is.Empty, "the tombstones stopped at a shard that no longer owns the keys");
    }

    /// <summary>
    /// A range delete reaches a shard after its split's last drain and fails before it gets further. The keys are
    /// written again on their new owner, whose clock is behind, and that shard is split in turn. The first split
    /// then carries its tombstones across: they are older than the acknowledged writes, whatever their stamps say.
    /// </summary>
    [Test]
    public async Task A_tombstone_carried_across_late_leaves_a_key_alone_that_its_new_owner_wrote_and_handed_on([Values] bool handedOn)
    {
        var (tree, id, keys) = await CreateAsync();
        var written = Array.Empty<string>();
        MigrationFlipHook.Arm(
            id,
            beforeFlip: async () =>
            {
                using var ahead = LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks });
                await Shard(id, 0).DeleteRangeBoundedAsync(Low, High).WaitAsync(Limit);
            },
            afterFlip: async () =>
            {
                var map = await MapAsync(id);
                await tree.GetRoutingAsync(forceRefresh: true);
                written = [.. keys.Where(key => map.Resolve(key) == 1)];
                foreach (var key in written)
                    await tree.SetAsync(key, "again"u8.ToArray());
                if (handedOn)
                    await SplitAsync(id, 1);
            });

        await SplitAsync(id, 0);

        Assert.That(written, Is.Not.Empty, "precondition: the split moved keys");
        await tree.GetRoutingAsync(forceRefresh: true);
        Assert.That(await AliveAsync(tree, written), Is.EquivalentTo(written));
    }

    [Test]
    public async Task A_delete_survives_compaction_reaping_its_tombstones_before_they_are_carried_across()
    {
        var (tree, id, keys) = await CreateAsync();
        var delete = Task.CompletedTask;
        MigrationFlipHook.Arm(
            id,
            beforeFlip: async () =>
            {
                delete = tree.DeleteRangeAsync(Low, High);
                await Task.WhenAny(delete, Task.Delay(500));
            },
            afterFlip: async () =>
            {
                await delete.WaitAsync(Limit);
                await Task.Delay(50);
                await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
            });

        await SplitAsync(id, 0);

        Assert.That(await AliveAsync(tree, keys), Is.Empty);
    }

    [Test]
    public async Task A_live_row_carried_across_again_never_returns_to_an_owner_that_deleted_and_compacted_it([Values(1, 2)] int owner)
    {
        // The source's copy of a moved row stays live, and its last drain sends it once more.
        var (tree, id, _) = await CreateAsync();
        var victim = "";
        MigrationFlipHook.Arm(
            id,
            beforeFlip: static () => Task.CompletedTask,
            afterFlip: async () =>
            {
                await SplitAsync(id, 1);
                var map = await MapAsync(id);
                victim = Enumerable.Range(0, 64).Select(i => $"k-{i:D3}").First(key => map.Resolve(key) == owner);
                Assert.That(await tree.DeleteAsync(victim), Is.True);
                await Task.Delay(50);
                await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
            });

        await SplitAsync(id, 0);

        Assert.That(victim, Is.Not.Empty);
        Assert.That(await tree.GetAsync(victim), Is.Null);
    }

    [Test]
    public async Task A_live_row_carried_across_again_never_returns_to_a_survivor_that_deleted_and_compacted_it(
        [Values] bool range)
    {
        // The donor has left the map, so nothing but the survivor holds the delete.
        var (tree, id, _) = await CreateAsync();
        await SplitAsync(id, 0);
        var map = await MapAsync(id);
        var victims = Enumerable.Range(0, 64).Select(i => $"k-{i:D3}").Where(key => map.Resolve(key) == 0).ToArray();
        MigrationFlipHook.Arm(
            id,
            beforeFlip: static () => Task.CompletedTask,
            afterFlip: async () =>
            {
                if (range)
                {
                    await tree.DeleteRangeAsync(Low, High);
                }
                else
                {
                    foreach (var key in victims)
                    {
                        await tree.DeleteAsync(key);
                    }
                }

                await Task.Delay(50);
                await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
            });

        await FoldAsync(id, 0, 1);

        Assert.That(await AliveAsync(tree, victims), Is.Empty);

        // The hold ends with the fold.
        var leafId = await Shard(id, 1).GetLeafIdForKeyAsync(victims[0]);
        var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value);
        Assert.That((await leaf.GetRawEntryAsync(victims[0]))?.IsTombstone, Is.True, "kept for the last drain");
        await Task.Delay(50);
        await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
        Assert.That(await leaf.GetRawEntryAsync(victims[0]), Is.Null, "compacted once the fold has finished");
    }

    [Test]
    public async Task Deleted_keys_never_return_when_two_folds_in_a_row_have_the_same_survivor()
    {
        var (tree, id, keys) = await CreateAsync();
        await SplitAsync(id, 0);
        await SplitAsync(id, 0);
        foreach (var donor in new[] { 0, 2 })
        {
            var map = await MapAsync(id);
            var victims = keys.Where(key => map.Resolve(key) == donor).ToArray();
            Assert.That(victims, Is.Not.Empty, "precondition: the donor owns keys");
            MigrationFlipHook.Arm(
                id,
                beforeFlip: static () => Task.CompletedTask,
                afterFlip: async () =>
                {
                    foreach (var key in victims)
                    {
                        await tree.DeleteAsync(key);
                    }

                    await Task.Delay(50);
                    await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync().WaitAsync(Limit);
                });

            await FoldAsync(id, donor, 1);

            Assert.That(await AliveAsync(tree, victims), Is.Empty, $"after the fold of shard {donor}");
        }
    }

    /// <summary>
    /// A resize that starts between a fold's flip and its last drain leaves the fold unable to
    /// finish: the tree it drains into redirects every call to the resized copy.
    /// </summary>
    [Test]
    public async Task A_resize_waits_for_a_fold_whose_donor_has_left_the_map()
    {
        // A donor that a split allocated: the tree's pinned shard count does not cover it.
        var (tree, id, keys) = await CreateAsync();
        await SplitAsync(id, 0);
        var map = await MapAsync(id);
        var victims = keys.Where(key => map.Resolve(key) == 1).ToArray();
        var resize = _cluster.Client.GetGrain<ITreeResizeGrain>(id);
        var refused = false;
        MigrationFlipHook.Arm(
            id,
            beforeFlip: static () => Task.CompletedTask,
            afterFlip: async () =>
            {
                foreach (var key in victims)
                {
                    await tree.DeleteAsync(key);
                }

                try
                {
                    await resize.ResizeAsync(64, 64);
                    for (var wait = 0; wait < 200 && !await resize.IsIdleAsync(); wait++)
                    {
                        await Task.Delay(50);
                    }
                }
                catch (InvalidOperationException)
                {
                    refused = true;
                }
            });

        await FoldAsync(id, 1, 0);

        Assert.Multiple(async () =>
        {
            Assert.That(await AliveAsync(tree, victims), Is.Empty);
            Assert.That(refused, Is.True, "the fold still owed its last drain");
        });

        await resize.ResizeAsync(64, 64);
        for (var wait = 0; wait < 200 && !await resize.IsIdleAsync(); wait++)
        {
            await Task.Delay(50);
        }

        Assert.That(await resize.IsIdleAsync(), Is.True, "the resize runs once the fold has finished");
        Assert.That(await AliveAsync(tree, keys), Is.EquivalentTo(keys.Except(victims)));
    }

    /// <summary>
    /// A batch's prepare reaches both shards of a running split, and the old shard's leaf reads both
    /// records when it opens again. A delete it took before that must still be known to it, or the
    /// split's next drain sends the deleted value to the new shard (#7006).
    /// </summary>
    [Test]
    public async Task What_was_deleted_after_a_batch_stays_deleted_in_both_shards_when_the_old_ones_leaf_opens_again(
        [Values("range", "predicate", "single", "written after")] string change)
    {
        var (tree, id, keys) = await CreateAsync();

        // A leaf reads another shard's records only once the tree has a stored map.
        await SplitAsync(id, 0);
        await tree.GetRoutingAsync(forceRefresh: true);
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        var batch = Encoding.UTF8.GetBytes("""{"n":2}""");
        var before = await MapAsync(id);
        // New keys: over an older row an opening finds something to delete in any case.
        var victims = keys.Select(key => key + "x").Where(key => before.Resolve(key) == 0).ToArray();
        TreeShardSplitGrain.HoldBackgroundDrainForTest(id);
        SnapshotRefusal.On = true;
        try
        {
            await split.SplitAsync(0);
            await tree.SetManyAtomicAsync([.. victims.Select(key => new KeyValuePair<string, byte[]>(key, batch))]);
            foreach (var key in victims)
            {
                _ = change switch
                {
                    "predicate" => await tree.DeleteRangeWherePredicateAsync(LatticePredicateTranslator.Translate<Row>(r => r.n == 2), key, key + "\0"),
                    "single" => await tree.DeleteAsync(key) ? 1 : 0,
                    _ => await tree.DeleteRangeAsync(key, key + "\0"),
                };
                if (change == "written after")
                    await tree.SetAsync(key, "later"u8.ToArray());
            }

            var closing = new List<IBPlusLeafGrain>();
            for (var next = await Shard(id, 0).GetLeftmostLeafIdAsync(); next is { } leafId;)
            {
                var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
                next = await leaf.GetNextSiblingAsync();
                await leaf.ForceDeactivateAsync();
                closing.Add(leaf);
            }

            var management = _cluster.Client.GetGrain<IManagementGrain>(0);
            foreach (var leaf in closing)
                await TestPoll.UntilAsync(async () => await management.GetActivationAddress(leaf) is null, "the leaf to close", timeout: Limit);
            await split.RunSplitPassAsync().WaitAsync(Limit);
        }
        finally
        {
            TreeShardSplitGrain.ReleaseBackgroundDrainForTest(id);
            SnapshotRefusal.On = false;
        }

        var map = await MapAsync(id);
        Assert.That(victims.Select(map.Resolve).Distinct().Count(), Is.EqualTo(2), "precondition: some keys moved");
        Assert.That(SnapshotRefusal.Count, Is.Positive, "precondition: the leaf had no snapshot to open from");
        var wrong = new List<string>();
        foreach (var key in victims)
        {
            foreach (var shard in new[] { 0, map.Resolve(key) }.Distinct())
            {
                var leafId = await Shard(id, shard).GetLeafIdForKeyAsync(key);
                var row = leafId is { } holder ? await _cluster.Client.GetGrain<IBPlusLeafGrain>(holder).GetRawEntryAsync(key) : null;
                var held = row is { IsTombstone: false } live ? Encoding.UTF8.GetString(live.Value!) : null;
                if (held != (change == "written after" ? "later" : null))
                    wrong.Add($"{key} in shard {shard} of {map.Resolve(key)}: {held ?? "nothing"}");
            }
        }

        Assert.That(wrong, Is.Empty);
    }

    private IShardRootGrain Shard(string id, int shard) => _cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}");

    private async Task<ShardMap> MapAsync(string id) =>
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(id)
            ?? throw new InvalidOperationException("The tree has no stored map.");

    private async Task<(ILattice Tree, string Id, string[] Keys)> CreateAsync()
    {
        var id = $"migrating-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 64).Select(i => $"k-{i:D3}").ToArray();
        foreach (var key in keys)
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes("""{"n":1}"""));
        }

        return (tree, id, keys);
    }

    private async Task SplitAsync(string id, int source)
    {
        var split = _cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/{source}");
        await split.SplitAsync(source);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True, "the split completed");
    }

    private async Task FoldAsync(string id, int donor, int survivor)
    {
        var fold = _cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{donor}");
        await fold.StartAsync(survivor);
        for (var pass = 0; pass < 50 && !await fold.IsIdleAsync(); pass++)
        {
            await fold.RunConsolidationPassAsync();
        }

        Assert.That(await fold.IsIdleAsync(), Is.True, "the fold completed");
    }

    private async Task<int> DeleteAsync(string form, ILattice tree, string id)
    {
        switch (form)
        {
            case "plain":
                return await tree.DeleteRangeAsync(Low, High);
            case "predicate":
                return await tree.DeleteRangeWherePredicateAsync(LatticePredicateTranslator.Translate<Row>(r => r.n == 1), Low, High);
            case "cursor":
                var cursor = await tree.OpenDeleteRangeCursorAsync(Low, High);
                while (true)
                {
                    var step = await tree.DeleteRangeStepAsync(cursor, 10);
                    if (step.IsComplete)
                    {
                        return step.DeletedTotal;
                    }
                }

            default:
                await _cluster.Client.GetGrain<IReplicationApplyGrain>(id).ApplyDeleteRangeAsync(
                    Low, High, new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddSeconds(1).Ticks }, "site-x", sourceVectorClock: null);
                return 0;
        }
    }

    private static async Task<string[]> AliveAsync(ILattice tree, string[] keys)
    {
        var alive = new List<string>();
        foreach (var key in keys)
        {
            if (await tree.GetAsync(key) is not null)
            {
                alive.Add(key);
            }
        }

        return [.. alive];
    }

    /// <summary>The value shape the predicate form filters on.</summary>
    private sealed class Row
    {
        /// <summary>The filtered member.</summary>
        public int n { get; set; }
    }

    /// <summary>No leaf can store a snapshot while this is on.</summary>
    private sealed class SnapshotRefusal : IIncomingGrainCallFilter
    {
        private static int _count;

        public static bool On { get; set; }

        public static int Count => _count;

        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (On && context.InterfaceMethod.DeclaringType == typeof(ILeafSnapshotStorageGrain)
                && context.InterfaceMethod.Name == nameof(ILeafSnapshotStorageGrain.SaveAsync))
            {
                Interlocked.Increment(ref _count);
                throw new IOException("the snapshot store is not available");
            }

            return context.Invoke();
        }
    }

    /// <summary>
    /// Holds a migration at the two sides of its flip: before the coordinator's registry call
    /// that changes the map, when its last drain has finished, and before the first shard or
    /// leaf call it makes after that, when its finalise drain has not begun.
    /// </summary>
    private sealed class MigrationFlipHook : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static Func<Task>? _beforeFlip;
        private static Func<Task>? _afterFlip;
        private static object? _coordinator;

        public static void Arm(string tree, Func<Task> beforeFlip, Func<Task> afterFlip)
        {
            _coordinator = null;
            _afterFlip = afterFlip;
            _beforeFlip = beforeFlip;
            _tree = tree;
        }

        public static void Disarm()
        {
            _tree = null;
            _beforeFlip = _afterFlip = null;
            _coordinator = null;
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var caller = context.SourceContext?.GrainInstance;
            if (_tree is { } tree && caller is TreeShardSplitGrain or TreeShardConsolidationGrain)
            {
                if (context.MethodName == nameof(ILatticeRegistry.ReassignSlotsAsync)
                    && Equals(context.Request.GetArgument(0), tree)
                    && context.Request.GetArgument(1) is int[] { Length: > 0 }
                    && Interlocked.Exchange(ref _beforeFlip, null) is { } before)
                {
                    await RunAsync(before);
                    await context.Invoke();
                    _coordinator = caller;
                    return;
                }

                if (ReferenceEquals(_coordinator, caller)
                    && context.InterfaceMethod.DeclaringType is { } target
                    && (target == typeof(IShardRootGrain) || target == typeof(IBPlusLeafGrain))
                    && Interlocked.Exchange(ref _afterFlip, null) is { } after)
                {
                    await RunAsync(after);
                }
            }

            await context.Invoke();
        }

        private static async Task RunAsync(Func<Task> action)
        {
            Task run;
            using (ExecutionContext.SuppressFlow())
            {
                run = Task.Run(action);
            }

            await run;
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.TombstoneGracePeriod = TimeSpan.FromMilliseconds(1));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<RangeDeleteWalkHook>();
            siloBuilder.AddOutgoingGrainCallFilter<MigrationFlipHook>();
            siloBuilder.AddIncomingGrainCallFilter<SnapshotRefusal>();
        }
    }
}
