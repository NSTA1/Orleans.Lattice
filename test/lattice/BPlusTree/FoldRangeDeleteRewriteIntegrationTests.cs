using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A key is written again after a range delete that ran inside a shard fold. In a fold both
/// shards are in the map, so the delete also tombstones the row the drain has already copied to
/// the survivor, which does not own the slot yet. A later write to the donor must still replace
/// that tombstone when the fold carries it across.
/// </summary>
/// <remarks>
/// The survivor never held the folding slots, as when a reshard shrinks. When it once gave them
/// away, its leaves hold them sealed, and imports are then ordered by stamp.
/// </remarks>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class FoldRangeDeleteRewriteIntegrationTests
{
    private const int Survivor = 0;
    private const int Donor = 1;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static readonly InMemoryWalStorageProvider SharedWal = new();

    /// <summary>Where the fold is held while the key is deleted and written again.</summary>
    public enum HeldAt
    {
        /// <summary>Before the coordinator's first import into the survivor.</summary>
        Drain,

        /// <summary>After the last background drain, before the donor is frozen.</summary>
        Freeze,

        /// <summary>After the last copy, before the survivor's rows are read and compared.</summary>
        Compare,

        /// <summary>Behind the freeze, before the survivor may serve the slots.</summary>
        Reclaim,

        /// <summary>Before the map moves the slots to the survivor.</summary>
        Flip,

        /// <summary>After the map has moved them.</summary>
        Flipped,
    }

    [OneTimeSetUp]
    public void OneTimeSetUp() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void OneTimeTearDown() => ProcessScopeMemoryGrainStorage.Reset();

    [TearDown]
    public void TearDown()
    {
        FoldHold.Disarm();
        DonorWalkHold.Release();
        BatchHold.Release();
    }

    [TestCase(HeldAt.Drain, false)]
    [TestCase(HeldAt.Freeze, false)]
    [TestCase(HeldAt.Drain, true)]
    [TestCase(HeldAt.Freeze, true)]
    public async Task A_key_written_again_after_a_range_delete_inside_a_fold_survives_the_fold(HeldAt at, bool atomic)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        var ran = false;
        FoldHold.Arm(at, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic);
            ran = true;
        });

        await FoldAsync(cluster, id);

        Assert.That(ran, Is.True, "precondition: the delete and the rewrite ran inside the fold");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("v2"), "acknowledged, then lost when the map flipped");
        if (!atomic)
        {
            Assert.That(keys.Select(key => WriteLog.Count(id, key, "v2")), Is.All.EqualTo(1), "observers see the client's write only");
        }

        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// A batch prepared before the later write commits on the survivor after the last copy, which
    /// its own tombstone refused, and before the comparison reads it. Its value, or its delete,
    /// then hides that tombstone (issue #7071).
    /// </summary>
    [Test]
    public async Task A_key_written_again_after_a_range_delete_survives_a_batch_that_commits_behind_the_last_copy([Values] bool batchDeletes)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        Task? batch = null;
        var committed = false;
        string[] served = [];
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            batch = await PrepareBatchAsync(tree, keys, batchDeletes);
            await WriteAsync(tree, keys, atomic: false);
            FoldHold.Arm(HeldAt.Compare, async () =>
            {
                var leafId = await cluster.Client.GetGrain<IShardRootGrain>($"{id}/{Survivor}").GetLeftmostLeafIdAsync();
                var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value);
                var refused = await StampsAsync();
                Assert.That((await leaf.GetRawEntryAsync(keys[0]))?.IsTombstone, Is.True, "precondition: the last copy was refused");
                BatchHold.Release();
                for (var tries = 0; tries < 200 && !committed; tries++)
                {
                    await Task.Delay(25);
                    committed = (await StampsAsync()).Zip(refused).All(stamps => stamps.First > stamps.Second);
                }

                // The fold copies once more after the map change, which hides the fault from a later read.
                FoldHold.Arm(HeldAt.Flipped, async () =>
                {
                    await tree.GetRoutingAsync(forceRefresh: true);
                    served = await ReadAsync(tree, keys);
                });

                async Task<List<HybridLogicalClock>> StampsAsync()
                {
                    var stamps = new List<HybridLogicalClock>();
                    foreach (var key in keys)
                    {
                        stamps.Add((await leaf.GetRawEntryAsync(key))!.Value.Timestamp);
                    }

                    return stamps;
                }
            });
        });

        await FoldAsync(cluster, id);
        await batch!.WaitAsync(Limit);

        Assert.That(committed, Is.True, "precondition: the batch replaced the survivor's tombstones before the comparison");
        Assert.That(served, Is.EqualTo(keys.Select(_ => "v2")), "acknowledged after the batch was prepared, then not served once the map had flipped");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("v2"), "once the fold has finished");
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The keys are written again and deleted by key, while a batch prepared in between is open. The
    /// survivor's own tombstone refuses that delete, so the batch must not find the older one when
    /// it commits, at the latest after the whole fold, when no copy follows (issue #7069).
    /// </summary>
    [Test]
    public async Task A_key_deleted_after_a_batch_was_prepared_stays_deleted_when_the_batch_commits_late(
        [Values(HeldAt.Compare, HeldAt.Flipped, null)] HeldAt? commits)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        Task? batch = null;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic: false);
            batch = await PrepareBatchAsync(tree, keys, deletes: false);
            foreach (var key in keys)
            {
                Assert.That(await tree.DeleteAsync(key), Is.True, "precondition: there is a value to delete");
            }

            if (commits is { } at)
            {
                FoldHold.Arm(at, () =>
                {
                    BatchHold.Release();
                    return Task.CompletedTask;
                });
            }
        });

        await FoldAsync(cluster, id);
        BatchHold.Release();
        await batch!.WaitAsync(Limit);

        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("absent"), "deleted after the batch was prepared");
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// A batch has prepared the keys, they are deleted by key inside the fold, and the batch commits before the fold
    /// has copied that. A scan reads both shards, so the survivor must not show the batch's value (issue #7069).
    /// </summary>
    /// <param name="rangeDeleted">Whether the survivor has a tombstone of its own under the later delete.</param>
    /// <param name="replicated">Whether another cluster has sent the batch.</param>
    [Test]
    public async Task A_scan_inside_a_fold_does_not_show_a_key_deleted_after_a_batch_prepared_it([Values] bool rangeDeleted, [Values] bool replicated)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        var shown = "the fold was not held";
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            if (rangeDeleted)
            {
                await DeleteCopiedRowsAsync(cluster, tree, id, keys);
                await WriteAsync(tree, keys, atomic: false);
            }

            var commit = replicated ? await PrepareReplicatedBatchAsync(cluster, id, keys) : await PrepareLocalBatchAsync(tree, keys);
            foreach (var key in keys)
            {
                Assert.That(await tree.DeleteAsync(key), Is.True, "precondition: there is a value to delete");
            }

            await commit();
            shown = await ScanAsync(tree, keys);
        });

        await FoldAsync(cluster, id);

        Assert.That(shown, Is.Empty, "in a scan inside the fold");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("absent"), "after the fold");
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The keys are prepared and deleted before the fold begins, and the batch commits before the first row is copied.
    /// The fold must not have passed the open prepare on (issue #7069).
    /// </summary>
    /// <param name="replicated">Whether another cluster has sent the batch.</param>
    [Test]
    public async Task A_scan_inside_a_fold_does_not_show_a_key_deleted_before_it_over_an_open_batch([Values] bool replicated)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        var commit = replicated ? await PrepareReplicatedBatchAsync(cluster, id, keys) : await PrepareLocalBatchAsync(tree, keys);
        foreach (var key in keys)
        {
            Assert.That(await tree.DeleteAsync(key), Is.True, "precondition: there is a value to delete");
        }

        var shown = "the fold was not held";
        FoldHold.Arm(HeldAt.Drain, async () =>
        {
            await commit();
            shown = await ScanAsync(tree, keys);
        });

        await FoldAsync(cluster, id);

        Assert.That(shown, Is.Empty, "in a scan inside the fold");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("absent"), "after the fold");
        await cluster.StopAllSilosAsync();
    }
    /// <summary>
    /// The batch is prepared after the later delete. The donor's delete is then given back to the
    /// survivor as well, and must not take the batch's value.
    /// </summary>
    [Test]
    public async Task A_batch_prepared_after_a_delete_keeps_its_value_when_it_commits_late(
        [Values(HeldAt.Compare, HeldAt.Flipped, null)] HeldAt? commits)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        Task? batch = null;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic: false);
            foreach (var key in keys)
            {
                await tree.DeleteAsync(key);
            }

            batch = await PrepareBatchAsync(tree, keys, deletes: false);
            if (commits is { } at)
            {
                FoldHold.Arm(at, () =>
                {
                    BatchHold.Release();
                    return Task.CompletedTask;
                });
            }
        });

        await FoldAsync(cluster, id);
        BatchHold.Release();
        await batch!.WaitAsync(Limit);

        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("batch"));
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// A write that is only allowed while the key is absent must not replace the acknowledged
    /// value once the fold is over, or that value is lost for good (issue #7007).
    /// </summary>
    [Test]
    public async Task A_write_for_absent_keys_only_does_not_replace_a_key_that_was_rewritten_inside_the_fold()
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        var ran = false;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic: false);
            ran = true;
        });
        await FoldAsync(cluster, id);
        Assert.That(ran, Is.True, "precondition: the delete and the rewrite ran inside the fold");

        var held = await tree.GetOrSetAsync(keys[0], "v3"u8.ToArray());
        var created = await tree.SetIfVersionAsync(keys[1], "v3"u8.ToArray(), HybridLogicalClock.Zero);

        Assert.Multiple(async () =>
        {
            Assert.That(held is null ? "absent" : Encoding.UTF8.GetString(held), Is.EqualTo("v2"), "GetOrSetAsync");
            Assert.That(created, Is.False, "SetIfVersionAsync for an absent key");
            Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("v2"), "neither may have written");
        });
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The survivor's leaves reactivate after the fold has given the later write back to them,
    /// and replay that before the map names their shard (issue #6978).
    /// </summary>
    [Test]
    public async Task A_key_written_again_after_a_range_delete_survives_a_reactivation_of_the_survivor_before_the_flip()
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        string[] served = [];
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic: false);
            FoldHold.Arm(HeldAt.Flip, async () =>
            {
                var leafId = await cluster.Client.GetGrain<IShardRootGrain>($"{id}/{Survivor}").GetLeftmostLeafIdAsync();
                var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value);
                await leaf.ForceDeactivateAsync();
                await Task.Delay(500);
                await leaf.GetRawEntryAsync(keys[0]);
                FoldHold.Arm(HeldAt.Flipped, async () =>
                {
                    await tree.GetRoutingAsync(forceRefresh: true);
                    served = await ReadAsync(tree, keys);
                });
            });
        });

        await FoldAsync(cluster, id);

        Assert.That(served, Has.Length.EqualTo(keys.Length), "precondition: the keys were read before the finalise drain");
        Assert.That(served, Is.All.EqualTo("v2"), "served by the survivor, before the finalise drain");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("v2"), "once the fold has finished");
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// A delete issued after the rewrite wins, whether it walks the survivor before the fold
    /// gives the row back or after that. The donor's walk is held until the map has flipped, so
    /// only the survivor has seen the delete by then.
    /// </summary>
    [Test]
    public async Task A_range_delete_issued_after_the_rewrite_still_deletes_the_keys(
        [Values(HeldAt.Reclaim, HeldAt.Flip)] HeldAt at)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        Task? delete = null;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic: false);
            FoldHold.Arm(at, async () =>
            {
                DonorWalkHold.Arm(id);
                delete = tree.DeleteRangeAsync("k-000", "k-999");
                await DonorWalkHold.SurvivorWalked.WaitAsync(Limit);
                FoldHold.Arm(HeldAt.Flipped, async () =>
                {
                    DonorWalkHold.Release();
                    await delete.WaitAsync(Limit);
                });
            });
        });

        await FoldAsync(cluster, id);

        Assert.That(delete?.IsCompletedSuccessfully, Is.True, "precondition: the second delete ran inside the fold");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("absent"));
        await cluster.StopAllSilosAsync();
    }

    [Test]
    public async Task A_key_written_again_after_a_range_delete_survives_a_fold_that_fails_just_before_the_flip()
    {
        await using var cluster = await DeployAsync();
        var (tree, id, keys) = await CreateAsync(cluster);
        var failed = false;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await DeleteCopiedRowsAsync(cluster, tree, id, keys);
            await WriteAsync(tree, keys, atomic: false);
            FoldHold.Arm(HeldAt.Flip, () =>
            {
                failed = true;
                throw new TimeoutException("injected");
            });
        });
        await cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}").StartAsync(Survivor);
        try
        {
            await DriveAsync(cluster, id);
        }
        catch (TimeoutException)
        {
        }

        await DriveAsync(cluster, id);

        Assert.That(failed, Is.True, "precondition: the first swap failed");
        Assert.That(await ReadAsync(tree, keys), Is.All.EqualTo("v2"));
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The keys are counters, and are deleted by key after the range delete. What the fold gives
    /// back must not bring a deleted amount back, nor count one twice, although the swap fails
    /// before the map change and runs again. A batch open across the delete counts as it does in
    /// a tree that is not folded.
    /// </summary>
    [Test]
    public async Task A_counter_deleted_inside_a_fold_holds_only_what_was_added_since([Values] bool increasedAfter, [Values] bool openBatch)
    {
        await using var cluster = await DeployAsync();
        var (tree, id, _) = await CreateAsync(cluster);
        var (unfolded, unfoldedId, _) = await CreateAsync(cluster);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var keys = Enumerable.Range(0, 24).Select(i => $"c-{i:D3}").Where(key => map.Resolve(key) == Donor).Take(4).ToArray();
        var expectedBatch = await ChangeCountersAsync(cluster, unfolded, unfoldedId, keys, increasedAfter, openBatch);
        BatchHold.Release();
        await expectedBatch.WaitAsync(Limit);
        var expected = await ReadCountersAsync(unfolded, keys);
        Task? batch = null;
        var failed = false;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            batch = await ChangeCountersAsync(cluster, tree, id, keys, increasedAfter, openBatch);
            FoldHold.Arm(HeldAt.Compare, async () =>
            {
                BatchHold.Release();
                await Task.Delay(500);
                FoldHold.Arm(HeldAt.Flip, () =>
                {
                    failed = true;
                    throw new TimeoutException("injected");
                });
            });
        });

        await cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}").StartAsync(Survivor);
        try
        {
            await DriveAsync(cluster, id);
        }
        catch (TimeoutException)
        {
        }

        await DriveAsync(cluster, id);
        await batch!.WaitAsync(Limit);

        Assert.That(failed, Is.True, "precondition: the first swap failed after it had given the rows back");
        if (!openBatch)
        {
            Assert.That(expected, Is.All.EqualTo(increasedAfter ? 3 : 0), "without a fold");
        }

        Assert.That(await ReadCountersAsync(tree, keys), Is.EqualTo(expected));
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// The survivor is lost after the delete. It replays only the slots the map gives it, so it
    /// comes back with neither the copied rows nor their tombstones, and the last drain must
    /// bring the later write across.
    /// </summary>
    [Test]
    public async Task A_key_written_again_after_the_survivor_was_lost_survives_the_fold()
    {
        string id;
        string[] keys;
        await using (var first = await DeployAsync())
        {
            (var tree, id, keys) = await CreateAsync(first);
            var deleted = new TaskCompletionSource();
            FoldHold.Arm(HeldAt.Drain, async () =>
            {
                try
                {
                    await DeleteCopiedRowsAsync(first, tree, id, keys);
                    deleted.TrySetResult();
                }
                catch (Exception fault)
                {
                    deleted.TrySetException(fault);
                }

                await Task.Delay(Timeout.Infinite);
            });
            var fold = first.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}");
            await fold.StartAsync(Survivor);
            _ = fold.RunConsolidationPassAsync();
            await deleted.Task.WaitAsync(Limit);
            await first.KillSiloAsync(first.Primary!);
        }

        await using var second = await DeployAsync();
        var again = second.Client.GetGrain<ILattice>(id);
        var ran = false;
        FoldHold.Arm(HeldAt.Freeze, async () =>
        {
            await WriteAsync(again, keys, atomic: false);
            ran = true;
        });

        await DriveAsync(second, id);

        Assert.That(ran, Is.True, "precondition: the rewrite ran inside the fold");
        Assert.That(await ReadAsync(again, keys), Is.All.EqualTo("v2"), "acknowledged, then lost when the map flipped");
        await second.StopAllSilosAsync();
    }

    /// <summary>
    /// Writes the keys, which mirrors them to the survivor, and deletes them there and on the
    /// donor with one range delete.
    /// </summary>
    private static async Task DeleteCopiedRowsAsync(TestCluster cluster, ILattice tree, string id, string[] keys)
    {
        foreach (var key in keys)
        {
            await tree.SetAsync(key, "v1"u8.ToArray());
        }

        var leafId = await cluster.Client.GetGrain<IShardRootGrain>($"{id}/{Survivor}").GetLeftmostLeafIdAsync();
        var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(leafId!.Value);
        Assert.That(await leaf.GetRawEntryAsync(keys[0]), Is.Not.Null, "precondition: the survivor holds a copy");

        await tree.DeleteRangeAsync("k-000", "k-999");
        Assert.That((await leaf.GetRawEntryAsync(keys[0]))?.IsTombstone, Is.True, "precondition: the delete walked the survivor");
        Assert.That(await tree.GetAsync(keys[0]), Is.Null);
    }

    private static async Task WriteAsync(ILattice tree, string[] keys, bool atomic)
    {
        var value = "v2"u8.ToArray();
        if (atomic)
        {
            await tree.SetManyAtomicAsync([.. keys.Select(key => KeyValuePair.Create(key, value))]);
            return;
        }

        foreach (var key in keys)
        {
            await tree.SetAsync(key, value);
        }
    }

    /// <summary>Starts a batch over the keys that is prepared on every shard and stays open until <see cref="BatchHold.Release"/>.</summary>
    private static async Task<Task> PrepareBatchAsync(ILattice tree, string[] keys, bool deletes)
    {
        BatchHold.Arm();
        var batch = tree.SetManyAtomicAsync(
            deletes ? [] : [.. keys.Select(key => KeyValuePair.Create(key, "batch"u8.ToArray()))],
            deletes ? keys : [],
            $"batch-{Guid.NewGuid():N}");
        await (await Task.WhenAny(BatchHold.Prepared, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");
        return batch;
    }

    /// <summary>
    /// Adds to counters, deletes them with a range, adds again, deletes them by key, and may add
    /// once more. Returns a batch that was prepared before the second delete, or a finished task.
    /// </summary>
    private static async Task<Task> ChangeCountersAsync(
        TestCluster cluster, ILattice tree, string id, string[] keys, bool increasedAfter, bool openBatch)
    {
        await AddAsync(100);
        await tree.DeleteRangeAsync("c-000", "c-999");
        await AddAsync(7);
        Task batch = Task.CompletedTask;
        if (openBatch)
        {
            BatchHold.Arm();
            var legs = cluster.GrainFactory.BeginAtomicWrite($"batch-{Guid.NewGuid():N}").ForTree(id);
            foreach (var key in keys)
            {
                legs.Set(await tree.GCounter(key).StageIncrementAsync("batch", 1000));
            }

            batch = legs.CommitAsync();
            await (await Task.WhenAny(BatchHold.Prepared, batch)).WaitAsync(Limit);
            Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");
        }

        foreach (var key in keys)
        {
            await tree.DeleteAsync(key);
        }

        if (increasedAfter)
        {
            await AddAsync(3);
        }

        return batch;

        async Task AddAsync(long amount)
        {
            foreach (var key in keys)
            {
                await tree.GCounter(key).IncrementAsync("r1", amount);
            }
        }
    }

    private static async Task<long[]> ReadCountersAsync(ILattice tree, string[] keys)
    {
        var amounts = new List<long>();
        foreach (var key in keys)
        {
            amounts.Add(await tree.GCounter(key).ValueAsync());
        }

        return [.. amounts];
    }

    /// <summary>Prepares a batch of this cluster over the keys. The result commits it and returns once that has arrived.</summary>
    private static async Task<Func<Task>> PrepareLocalBatchAsync(ILattice tree, string[] keys)
    {
        var batch = await PrepareBatchAsync(tree, keys, deletes: false);
        return async () =>
        {
            BatchHold.Release();
            await batch.WaitAsync(Limit);
        };
    }

    /// <summary>The same with a batch that another cluster has sent.</summary>
    private static async Task<Func<Task>> PrepareReplicatedBatchAsync(TestCluster cluster, string id, string[] keys)
    {
        const string Origin = "cluster-remote";
        var apply = cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id);
        var (transaction, stamp) = (Guid.NewGuid(), new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.Ticks });
        for (var i = 0; i < keys.Length; i++)
        {
            await apply.ApplyPreparedSetAsync(keys[i], "batch"u8.ToArray(), stamp, Origin, sourceVectorClock: null, expiresAtTicks: 0,
                transaction, atomicBatchSize: keys.Length, atomicBatchIndex: i);
        }

        return () => apply.ApplyTxTerminalAsync(transaction, committed: true, shardIndex: Donor, stamp with { Counter = 1 }, Origin, atomicShardCount: 1).WaitAsync(Limit);
    }

    /// <summary>What a scan shows of the keys.</summary>
    private static async Task<string> ScanAsync(ILattice tree, string[] keys)
    {
        var rows = new List<string>();
        await foreach (var row in tree.ScanEntriesAsync())
        {
            if (keys.Contains(row.Key))
            {
                rows.Add($"{row.Key}={Encoding.UTF8.GetString(row.Value)}");
            }
        }

        return string.Join(", ", rows);
    }
    private static async Task<string[]> ReadAsync(ILattice tree, string[] keys)
    {
        var values = new List<string>();
        foreach (var key in keys)
        {
            values.Add(await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        }

        return [.. values];
    }

    /// <summary>A tree of two shards, and some keys that the donor owns.</summary>
    private static async Task<(ILattice Tree, string Id, string[] Keys)> CreateAsync(TestCluster cluster)
    {
        var id = $"fold-rewrite-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        for (var i = 0; i < 24; i++)
        {
            await tree.SetAsync($"k-{i:D3}", "v0"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var keys = Enumerable.Range(0, 24).Select(i => $"k-{i:D3}").Where(key => map.Resolve(key) == Donor).Take(4).ToArray();
        Assert.That(keys, Has.Length.EqualTo(4), "precondition: the donor owns some of the keys");
        return (tree, id, keys);
    }

    private static async Task FoldAsync(TestCluster cluster, string id)
    {
        await cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}").StartAsync(Survivor);
        await DriveAsync(cluster, id);
    }

    private static async Task DriveAsync(TestCluster cluster, string id)
    {
        var fold = cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/{Donor}");
        for (var pass = 0; pass < 50 && !await fold.IsIdleAsync(); pass++)
        {
            await fold.RunConsolidationPassAsync();
        }

        Assert.That(await fold.IsIdleAsync(), Is.True, "the fold completed");
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<Orleans.Storage.IGrainStorage>(name, (_, _) => new ProcessScopeMemoryGrainStorage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<FoldHold>();
            siloBuilder.AddOutgoingGrainCallFilter<DonorWalkHold>();
            siloBuilder.AddOutgoingGrainCallFilter<BatchHold>();
            siloBuilder.Services.AddSingleton<IMutationObserver, WriteLog>();
        }
    }

    /// <summary>Records every client write that observers are told about.</summary>
    private sealed class WriteLog : IMutationObserver
    {
        private static readonly ConcurrentQueue<(string Tree, string Key, string Value)> Writes = new();

        public static int Count(string tree, string key, string value) => Writes.Count(write => write == (tree, key, value));

        public Task OnMutationAsync(LatticeMutation mutation, CancellationToken cancellationToken)
        {
            if (mutation.Kind == MutationKind.Set && mutation.Category == MutationCategory.User)
            {
                Writes.Enqueue((mutation.TreeId, mutation.Key, Encoding.UTF8.GetString(mutation.Value!)));
            }

            return Task.CompletedTask;
        }
    }

    /// <summary>Holds a range delete's walks of the donor until they are released.</summary>
    private sealed class DonorWalkHold : IOutgoingGrainCallFilter
    {
        private static string? _tree;
        private static TaskCompletionSource _released = new();
        private static TaskCompletionSource _survivorWalked = new();

        public static Task SurvivorWalked => _survivorWalked.Task;

        public static void Arm(string tree)
        {
            _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _survivorWalked = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _tree = tree;
        }

        public static void Release()
        {
            _tree = null;
            _released.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var isWalk = _tree is not null
                && context.InterfaceMethod.DeclaringType == typeof(IShardRootGrain)
                && context.MethodName.StartsWith("DeleteRange", StringComparison.Ordinal);
            var target = context.TargetId.Key.ToString();
            if (isWalk && target == $"{_tree}/{Donor}")
            {
                await _released.Task.WaitAsync(Limit);
            }

            await context.Invoke();
            if (isWalk && target == $"{_tree}/{Survivor}")
            {
                _survivorWalked.TrySetResult();
            }
        }
    }

    /// <summary>
    /// Holds an atomic batch before it is decided, when every shard has prepared it. If it can span several trees, that is
    /// before the coordinator hears that a tree has: it decides then, and tells the registry of it afterwards.
    /// </summary>
    private sealed class BatchHold : IOutgoingGrainCallFilter
    {
        private static bool _armed;
        private static TaskCompletionSource _released = new();
        private static TaskCompletionSource _prepared = new();

        public static Task Prepared => _prepared.Task;

        public static void Arm()
        {
            _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _prepared = new(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _armed, true);
        }

        public static void Release()
        {
            Volatile.Write(ref _armed, false);
            _released.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var holdsAnswer = context.MethodName == nameof(IAtomicWriteGrain.PrepareForCoordinatorAsync);
            if (holdsAnswer)
                await context.Invoke();

            if (Volatile.Read(ref _armed) && (holdsAnswer || context.MethodName == nameof(ITxRegistryGrain.MarkCommittedAsync)))
            {
                _prepared.TrySetResult();
                await _released.Task.WaitAsync(Limit);
            }

            if (!holdsAnswer)
                await context.Invoke();
        }
    }

    /// <summary>
    /// Runs an action once inside a fold, before the coordinator's next call of the step it is
    /// armed for. Static because the silos run in this process.
    /// </summary>
    private sealed class FoldHold : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _action;
        private static HeldAt _at;

        public static void Arm(HeldAt at, Func<Task> action)
        {
            _at = at;
            Volatile.Write(ref _action, action);
        }

        public static void Disarm() => Volatile.Write(ref _action, null);

        private static string Step(HeldAt at) => at switch
        {
            HeldAt.Drain => nameof(IShardRootGrain.MergeManyAsync),
            HeldAt.Freeze => nameof(IShardRootGrain.SealMovedSlotsAndEnterRejectAsync),
            HeldAt.Compare => nameof(IShardRootGrain.GetLeftmostLeafIdAsync),
            HeldAt.Reclaim => nameof(IShardRootGrain.ReclaimSlotsAsync),
            HeldAt.Flip => nameof(ILatticeRegistry.ReassignSlotsAsync),
            _ => nameof(IShardRootGrain.EnterRejectPhaseAsync),
        };

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.SourceContext?.GrainInstance is TreeShardConsolidationGrain
                && context.MethodName == Step(_at)
                && (_at != HeldAt.Compare || context.TargetId.Key.ToString()!.EndsWith($"/{Survivor}", StringComparison.Ordinal))
                && Interlocked.Exchange(ref _action, null) is { } action)
            {
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(action);
                }

                await run;
            }

            await context.Invoke();
        }
    }
}
