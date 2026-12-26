using Orleans.Lattice.BPlusTree;
using System.Text;
using Microsoft.Extensions.Options;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class AtomicWriteBackstopOriginalStampIntegrationTests
{
    /// <summary>How a saga's commit reaches the tree.</summary>
    public enum CommitDelivery
    {
        /// <summary>By its own coordinator, which sends the committed values.</summary>
        WithValues,

        /// <summary>Without values, as to a copy whose alias moved since the decision.</summary>
        WithoutValues,

        /// <summary>By the replication receiver, which staged the prepares and has no values either.</summary>
        ByReceiver,
    }

    /// <summary>What happens to the leaf between its division and the commit.</summary>
    public enum BeforeCommit { Nothing, Snapshot, Restart }

    /// <summary>
    /// Issue #6972. A leaf holds the prepares of an undecided saga and divides, and may store a
    /// snapshot or restart before the commit. A key the division keeps and a key it moves must both survive.
    /// </summary>
    [Test]
    public Task Prepared_key_survives_a_division_and_a_restart_of_its_leaf(
        [Values] bool moved, [Values] BeforeCommit step, [Values] CommitDelivery delivery) =>
        DivideOverPrepareAsync("prepare-division", moved, step, delivery);

    /// <summary>The same where a write divides its leaf itself, and where the replay-work ledger is off.</summary>
    [Test]
    public Task Prepared_key_survives_a_division_and_a_restart_under_another_setting(
        [Values(InlineDivisionPrefix, LedgerOffPrefix)] string setting, [Values] bool moved) =>
        DivideOverPrepareAsync(setting, moved, BeforeCommit.Restart, CommitDelivery.WithoutValues);

    private const string InlineDivisionPrefix = "prepare-inline-division";
    private const string LedgerOffPrefix = "prepare-ledger-off";
    private const string SlowFoldPrefix = "backstop-delete-fold";

    /// <summary>Sets one option on the trees whose names start with the prefix that stands for it.</summary>
    private sealed class PrefixedTreeOptions : IConfigureNamedOptions<LatticeOptions>
    {
        public void Configure(LatticeOptions options) => Configure(Options.DefaultName, options);

        public void Configure(string? name, LatticeOptions options)
        {
            if (name?.StartsWith(InlineDivisionPrefix, StringComparison.Ordinal) == true)
                options.AsyncLeafSplitCompletion = false;
            if (name?.StartsWith(LedgerOffPrefix, StringComparison.Ordinal) == true)
                options.MaxDurableUnresolvedReplayWork = 0;
            if (name?.StartsWith(SlowFoldPrefix, StringComparison.Ordinal) == true)
                options.ConsolidationDrainLeavesPerPass = 1;
        }
    }

    private async Task DivideOverPrepareAsync(string prefix, bool moved, BeforeCommit step, CommitDelivery delivery)
    {
        const string Origin = "cluster-remote";
        var (key, filler) = moved ? ("m", "a") : ("a", "m");
        var (tree, router, shard) = await CreateTreeAsync(prefix, maxLeafKeys: 4);
        var apply = _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(tree);
        var stamp = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.Ticks };
        var tx = Guid.NewGuid();
        Task? write = null;
        if (delivery == CommitDelivery.ByReceiver)
        {
            await apply.ApplyPreparedSetAsync(key, Encoding.UTF8.GetBytes($"saga-{key}"), stamp, Origin,
                sourceVectorClock: null, expiresAtTicks: 0, tx, atomicBatchSize: 1, atomicBatchIndex: 0);
        }
        else
        {
            write = await StartHeldAtomicBatchAsync(router, [key]);
            tx = (await PendingAsync(shard)).Select(p => p.TransactionId).Distinct().Single();
        }

        try
        {
            var donor = (await shard.GetLeafIdForKeyAsync(key))!.Value;
            for (var i = 0; i < 12; i++)
                await router.SetAsync($"{filler}-{i:D2}", Encoding.UTF8.GetBytes("filler")).WaitAsync(TimeSpan.FromSeconds(30));
            Assert.That((await shard.GetLeafIdForKeyAsync(key))!.Value != donor, Is.EqualTo(moved), "PRECONDITION: which leaf owns the key");
            Assert.That((await shard.GetLeafIdForKeyAsync("z"))!.Value, Is.Not.EqualTo(donor), "PRECONDITION: the leaf divided");

            if (step == BeforeCommit.Snapshot)
            {
                await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(donor).CaptureSnapshotAsync();
            }
            else if (step == BeforeCommit.Restart)
            {
                await RestartAsync(donor);
            }

            if (delivery == CommitDelivery.WithoutValues)
                await shard.AppendTxTerminalAsync(tx, committed: true, committedValues: null).WaitAsync(TimeSpan.FromSeconds(60));
            else if (delivery == CommitDelivery.ByReceiver)
                await apply.ApplyTxTerminalAsync(tx, committed: true, shardIndex: 0, stamp with { WallClockTicks = stamp.WallClockTicks + 1 }, Origin)
                    .WaitAsync(TimeSpan.FromSeconds(60));

            if (delivery == CommitDelivery.WithoutValues)
                Assert.That(await ReadAsync(router, key), Is.EqualTo($"saga-{key}"), "after the commit without values");
        }
        finally
        {
            CoordinatorHold.Release();
        }

        if (write is not null)
            await write.WaitAsync(TimeSpan.FromSeconds(60));
        Assert.That(await ReadAsync(router, key), Is.EqualTo($"saga-{key}"), "after the commit");
        await RestartAsync((await shard.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(await ReadAsync(router, key), Is.EqualTo($"saga-{key}"), "after the owner restarted");
    }

    /// <summary>A commit delivered again, to either leaf, changes nothing: a later write stands.</summary>
    [Test]
    public async Task Commit_redelivered_after_a_division_does_not_undo_a_later_write([Values] bool moved)
    {
        var (key, filler) = moved ? ("m", "a") : ("a", "m");
        var (_, router, shard) = await CreateTreeAsync("prepare-redelivery", maxLeafKeys: 4);
        var write = await StartHeldAtomicBatchAsync(router, [key]);
        try
        {
            var tx = (await PendingAsync(shard)).Select(p => p.TransactionId).Distinct().Single();
            var donor = (await shard.GetLeafIdForKeyAsync(key))!.Value;
            for (var i = 0; i < 12; i++)
                await router.SetAsync($"{filler}-{i:D2}", Encoding.UTF8.GetBytes("filler")).WaitAsync(TimeSpan.FromSeconds(30));
            await RestartAsync(donor);
            await shard.AppendTxTerminalAsync(tx, committed: true, committedValues: null).WaitAsync(TimeSpan.FromSeconds(60));
            await router.SetAsync(key, Encoding.UTF8.GetBytes("later")).WaitAsync(TimeSpan.FromSeconds(30));

            await shard.AppendTxTerminalAsync(tx, committed: true, committedValues: null).WaitAsync(TimeSpan.FromSeconds(60));
            await RestartAsync(donor);
            await shard.AppendTxTerminalAsync(tx, committed: true, committedValues: null).WaitAsync(TimeSpan.FromSeconds(60));
            await RestartAsync((await shard.GetLeafIdForKeyAsync(key))!.Value);
            Assert.That(await ReadAsync(router, key), Is.EqualTo("later"));
        }
        finally
        {
            CoordinatorHold.Release();
        }

        await write.WaitAsync(TimeSpan.FromSeconds(60));
        Assert.That(await ReadAsync(router, key), Is.EqualTo("later"));
    }

    private async Task RestartAsync(Orleans.Runtime.GrainId leaf)
    {
        await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf).ForceDeactivateAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(500));
    }
}