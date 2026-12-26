using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A leaf opens on a silo whose clock is behind what the leaf had seen before a crash. All silos of a test
/// share one clock, so a write of another cluster whose clock is ten minutes ahead stands for the time before.
/// </summary>
public sealed partial class TrimBeforeSnapshotIntegrationTests
{
    private static HybridLogicalClock Ahead => new() { WallClockTicks = DateTime.UtcNow.AddMinutes(10).Ticks };

    /// <summary>
    /// A snapshot was saved that claims more of the log than the leaf's row, and the silo is lost (issue #7060).
    /// The next opening skips those records, and with them their stamps.
    /// </summary>
    [Test]
    public async Task Writes_to_existing_keys_count_after_a_crash_behind_a_snapshot_that_is_ahead_of_the_row()
    {
        (s_storage, s_wal, s_heldPartition, s_refusedPartition) = (new(), new(), -1, -1);
        var treeId = $"clock-at-opening-{Guid.NewGuid():N}";
        string[] kinds = ["set", "batch", "conditional", "delete", "atomic"];
        await using (var first = await DeployAsync())
        {
            await first.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
                .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1 });
            await first.Client.GetGrain<ILattice>(treeId).SetAsync("a", "a"u8.ToArray());
            var leafId = (await first.Client.GetGrain<IShardRootGrain>($"{treeId}/0").GetLeftmostLeafIdAsync())!.Value;
            var leaf = first.Client.GetGrain<IBPlusLeafGrain>(leafId);
            await UntilAsync(() => Task.FromResult(StoredClock(leafId) > HybridLogicalClock.Zero), "the leaf's row is stored with a clock");

            s_storage.FailsRowOf = leafId.Key.ToString();
            foreach (var kind in kinds)
                await first.Client.GetGrain<IReplicationApplyGrain>(treeId).ApplySetAsync(kind, "old"u8.ToArray(), Ahead, "elsewhere", null, 0);
            await UntilAsync(
                async () =>
                {
                    try
                    {
                        await leaf.DriveStarvedCheckpointAsync();
                        await leaf.CaptureSnapshotAsync();
                    }
                    catch (Exception)
                    {
                        // The row is not stored, and the snapshot is.
                    }

                    return kinds.All(k => StoredKeys(leafId).Contains(k));
                },
                "a snapshot holds the rows");
            Assert.That(StoredClock(leafId), Is.LessThan(new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(5).Ticks }), "precondition: the row has the older clock");
            await first.KillSiloAsync(first.Primary!);
        }

        s_storage.FailsRowOf = null;
        await using var second = await DeployAsync();
        var tree = second.Client.GetGrain<ILattice>(treeId);
        var version = (await tree.GetWithVersionAsync("conditional")).Version;
        await tree.SetAsync("set", "new"u8.ToArray());
        await tree.SetManyAsync([KeyValuePair.Create("batch", "new"u8.ToArray())]);
        Assert.That(await tree.SetIfVersionAsync("conditional", "new"u8.ToArray(), version), Is.True);
        await tree.DeleteAsync("delete");
        await tree.SetManyAtomicAsync([KeyValuePair.Create("atomic", "new"u8.ToArray())]);

        var read = new List<string>();
        foreach (var kind in kinds)
            read.Add($"{kind} {(await tree.GetAsync(kind) is { } value ? Encoding.UTF8.GetString(value) : "absent")}");
        Assert.That(read, Is.EqualTo(new[] { "set new", "batch new", "conditional new", "delete absent", "atomic new" }));
        await second.StopAllSilosAsync();
    }

    /// <summary>
    /// The appends of writes fail after the leaf's clock has moved, and the leaf reports that it holds nothing in the
    /// other partition (issue #7059). After a crash nothing stored knows that clock, and a new write is not above it.
    /// </summary>
    [Test]
    public async Task Acknowledged_write_survives_when_the_leaf_had_reported_a_clock_that_nothing_stored()
    {
        (s_storage, s_wal, s_heldPartition, s_refusedPartition) = (new(), new(), -1, -1);
        var treeId = $"clock-at-opening-{Guid.NewGuid():N}";
        string leaf;
        string[] elsewhere, own, others;
        bool claimsTooMuch;
        await using (var first = await DeployAsync())
        {
            await first.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
                .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 2, WalPartitions = Partitions });
            var tree = first.Client.GetGrain<ILattice>(treeId);
            var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
            string[] Keys(int shard, int partition, string name) => [.. Enumerable.Range(0, 100_000).Select(i => $"{name}{i:D5}")
                .Where(k => map.Resolve(k) == shard && WalPartitionHash.Compute(k, Partitions) == partition).Take(20)];
            (elsewhere, own, others) = (Keys(1, 0, "a"), Keys(1, 1, "own"), Keys(0, 1, "b"));

            await tree.SetAsync(elsewhere[0], "a"u8.ToArray());
            leaf = (await first.Client.GetGrain<IShardRootGrain>($"{treeId}/1").GetLeftmostLeafIdAsync())!.Value.Key.ToString()!;
            var services = ((InProcessSiloHandle)first.Primary!).SiloHost.Services;
            await UntilAsync(async () => await EmptyPinAsync(services, treeId, leaf), "its pin says that it holds nothing in partition 1");

            // The leaf takes a stamp of a cluster whose clock is ahead. From then on its clock only counts up by one.
            // Between the storing of that row and the next report, writes fail: a save of the snapshot waits.
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var ahead = Ahead;
            s_storage.Gate = (leaf, ahead, gate);
            await first.Client.GetGrain<IReplicationApplyGrain>(treeId).ApplySetAsync(elsewhere[1], [1], ahead, "elsewhere", null, 0);
            await s_storage.Waiting.Task.WaitAsync(Limit);
            s_refusedPartition = 0;
            for (var i = 0; i < 5; i++)
                Assert.That(async () => await tree.SetAsync(elsewhere[2], [2]), Throws.Exception, "precondition: the append fails");
            s_refusedPartition = -1;
            var stored = s_storage.StoredRows[leaf];
            s_storage.FailsRowOf = leaf;
            gate.SetResult();

            var claimed = HybridLogicalClock.Zero;
            claimsTooMuch = await TestPoll.TryUntilAsync(
                async () => (claimed = (await PinsAsync(services, treeId)).Single(p => p.Consumer.Contains(leaf, StringComparison.Ordinal)).Clock) > stored,
                TimeSpan.FromSeconds(10),
                TimeSpan.FromMilliseconds(100));
            TestContext.Out.WriteLine($"the row has {stored}, the empty pin claims {claimed}");
            await first.KillSiloAsync(first.Primary!);
        }

        (s_storage.FailsRowOf, s_storage.Fails, s_storage.HoldsBack) = (null, true, leaf);
        await using (var second = await DeployAsync())
        {
            var services = ((InProcessSiloHandle)second.Primary!).SiloHost.Services;
            var tree = second.Client.GetGrain<ILattice>(treeId);
            await tree.SetAsync(own[0], "acknowledged"u8.ToArray());
            var (offset, stamp) = (-1L, HybridLogicalClock.Zero);
            await foreach (var entry in s_wal.ReadAsync(treeId, 1, -1, 1000, CancellationToken.None))
            {
                if (entry.Mutation.Key == own[0])
                    (offset, stamp) = (entry.Offset, entry.Mutation.Timestamp);
            }

            Assert.That(offset, Is.GreaterThanOrEqualTo(0), "precondition: the write is in the log");

            // Another leaf, which knows the other cluster's clock too, writes on there until it has passed the write.
            await second.Client.GetGrain<IReplicationApplyGrain>(treeId).ApplySetAsync(others[0], [1], Ahead, "elsewhere", null, 0);
            var written = 0;
            await UntilAsync(
                async () =>
                {
                    await tree.SetAsync(others[written++ % others.Length], "b"u8.ToArray());
                    await tree.SetAsync(elsewhere[3], "a"u8.ToArray());
                    var cursors = await services.GetRequiredService<IWalCursorRegistry>().SnapshotAsync(treeId, CancellationToken.None);
                    return await PositionAsync(services, treeId, leaf) >= offset && cursors.All(c => c.Cursor >= stamp);
                },
                "the other leaf passed the write, and every leaf reported a clock at or above it");
            await services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(treeId);
            var kept = false;
            await foreach (var entry in s_wal.ReadAsync(treeId, 1, -1, 1000, CancellationToken.None))
                kept |= entry.Offset == offset;
            TestContext.Out.WriteLine($"the log still has the write after the trim: {kept}");
            await second.KillSiloAsync(second.Primary!);
        }

        s_storage.HoldsBack = null;
        await using var third = await DeployAsync();
        Assert.That(
            await third.Client.GetGrain<ILattice>(treeId).GetAsync(own[0]) is { } value ? Encoding.UTF8.GetString(value) : "absent",
            Is.EqualTo("acknowledged"));
        Assert.That(claimsTooMuch, Is.False, "the empty pin claimed a clock that no row had");
        await third.StopAllSilosAsync();
    }

    private static HybridLogicalClock StoredClock(GrainId leaf) =>
        s_storage.StoredRows.TryGetValue(leaf.Key.ToString()!, out var clock) ? clock : HybridLogicalClock.Zero;

    private static string[] StoredKeys(GrainId leaf) =>
        s_storage.StoredSnapshots.TryGetValue(leaf.Key.ToString()!, out var keys) ? keys : [];
}