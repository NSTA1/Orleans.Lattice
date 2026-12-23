using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6982. A cap on how far a replay reads belongs to that replay alone. The coverage-lag
/// timer starts drives beside the activation's replay, and when the two shared the cap the leaf
/// opened with one partition's records unread. Since issue #6985 a drive waits for the leaf to
/// open before it reads, which alone also protects the first case.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const long ReplayCapOwedTo = 5;

    /// <summary>
    /// The drive owes partition 0 a read and marks partition 1 as none of its business. The
    /// activation must read partition 1 all the same.
    /// </summary>
    [Test]
    [NonParallelizable]
    public Task Activation_reads_a_partition_that_a_catch_up_drive_beside_it_leaves_out() => OneTurnAtATimeAsync(async () =>
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var leaf = await StopWithUnreadRecordsAsync(new DeferredWorkLeaf { WritesLog = true, MaxConcurrentReplays = TimerAdmissionCeiling });
            var probe = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            leaf.Wal[1].Coordinator.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(async _ =>
            {
                await probe.Task;
                return leaf.Wal[1].Head;
            });
            var (first, second) = (new HeldRead(), new HeldRead());
            var reads = 0;
            leaf.Wal[0].OnRead = () => ++reads switch { 1 => first.HoldAsync(), 2 => second.HoldAsync(), _ => Task.CompletedTask };
            try
            {
                var activation = leaf.ActivateAsync();
                leaf.Grain.NoteReportedBoundCatchUp(0, DeferredWorkPartitions, ReplayCapOwedTo);
                Assert.That(leaf.Grain.TakeReportedBoundCatchUp(), Is.True, "precondition: only partition 0 owes a read");
                var drive = leaf.Grain.DispatchTimerDriveAsync(DeferredWorkPartitions, BPlusLeafGrain.ReportedBoundCatchUpArm);
                await SettleAsync(first.Entered);
                probe.SetResult();
                await SettleAsync(second.Entered);
                first.Release();
                await SettleAsync(drive);
                second.Release();
                await activation;
                await AssertOpenedCompleteAsync(leaf, DeferredWorkKey(1, (int)leaf.Wal[1].NewestOffset));
                await drive;
            }
            finally
            {
                probe.TrySetResult();
                first.Release();
                second.Release();
            }
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    });

    /// <summary>
    /// The activation's first pass reads partition 0 only as far as its cut asks, and a second
    /// pass reads the rest: a record the log took after the first cut lies above the cap. A drive
    /// that is refused meanwhile must not cancel the second pass.
    /// </summary>
    [Test]
    [NonParallelizable]
    public Task Activation_reads_past_its_own_cap_after_a_drive_ended_beside_its_first_pass() => OneTurnAtATimeAsync(async () =>
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        try
        {
            var rig = new LiveAdvanceRig(DeferredWorkPartitions);
            rig.FenceGate.IsPreArmOpen = true;
            await InitialiseOwnMarkerAsync(rig);
            var leaf = new DeferredWorkLeaf(rig) { MaxConcurrentReplays = 1 };
            var cuts = 0;
            rig.Shard.GetSplitCutAsync(Arg.Any<WalAppendStamp>(), Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<CancellationToken>())
                .Returns(_ => Task.FromResult(cuts++ % DeferredWorkPartitions == 0
                    ? new WalSplitCut(leaf.Wal[0].Head, ForeignHigh: cuts <= DeferredWorkPartitions ? ReplayCapOwedTo : leaf.Wal[0].NewestOffset, UnstampedWatermark: -1)
                    : new WalSplitCut(leaf.Wal[1].Head, ForeignHigh: leaf.Wal[1].NewestOffset, UnstampedWatermark: -1)));
            await StopWithUnreadRecordsAsync(leaf);
            cuts = 0;
            var firstPass = new HeldRead();
            var reads = 0;
            leaf.Wal[0].OnRead = () => ++reads == 1 ? firstPass.HoldAsync() : Task.CompletedTask;
            leaf.Wal[0].Coordinator.ClearReceivedCalls();
            try
            {
                var activation = leaf.ActivateAsync();
                await firstPass.Entered;
                Assert.That(SliceReadUpperBounds(leaf.Wal[0].Coordinator), Is.EqualTo(new[] { ReplayCapOwedTo }), "precondition: the first pass is capped");
                var drive = leaf.Grain.DispatchTimerDriveAsync(DeferredWorkPartitions, "arm=test");
                await SettleAsync(drive);
                firstPass.Release();
                await activation;
                await AssertOpenedCompleteAsync(leaf, DeferredWorkKey(0, (int)leaf.Wal[0].NewestOffset));
                await drive;
            }
            finally
            {
                firstPass.Release();
            }
        }
        finally
        {
            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    });

    /// <summary>Waits for <paramref name="step"/>, or until it is clear that it will not happen here.</summary>
    private static Task SettleAsync(Task step) => Task.WhenAny(step, Task.Delay(TimeSpan.FromMilliseconds(300)));

    /// <summary>
    /// Leaves both partitions behind their logs, partition 0 by more, so a replay reads it last.
    /// </summary>
    private static async Task<DeferredWorkLeaf> StopWithUnreadRecordsAsync(DeferredWorkLeaf leaf)
    {
        for (var p = 0; p < DeferredWorkPartitions; p++)
            leaf.Wal[p].GrowTo(1, o => Row(p, o));
        await leaf.ActivateAsync();
        Assert.That(leaf.Stored, Is.Not.Null, "precondition: the next activation is warm");
        leaf.Wal[0].GrowTo(20, o => Row(0, o));
        leaf.Wal[1].GrowTo(2, o => Row(1, o));
        return leaf;

        static LatticeMutation Row(int partition, long offset) =>
            BuildCommittedSet(DeferredWorkKey(partition, (int)offset), DeferredWorkValue("acknowledged"), hlcPhysical: 100 + offset) with { ShardIndex = 0 };
    }

    /// <summary>
    /// The rule: a leaf opens only once it has read every partition to its head. Otherwise it
    /// misses acknowledged values, and a GetOrSet replaces them.
    /// </summary>
    private static async Task AssertOpenedCompleteAsync(DeferredWorkLeaf leaf, string key)
    {
        var readTo = Enumerable.Range(0, DeferredWorkPartitions).Select(leaf.Grain.GetCurrentCheckpointForPartition).ToArray();
        var value = await leaf.Grain.GetAsync(key);
        var kept = (await leaf.Grain.GetOrSetAsync(key, DeferredWorkValue("overwritten"))).ExistingValue;
        Assert.Multiple(() =>
        {
            Assert.That(readTo, Is.EqualTo(leaf.Wal.Select(wal => wal.NewestOffset).ToArray()), "each partition is read to its head when the leaf opens");
            Assert.That(value, Is.EqualTo(DeferredWorkValue("acknowledged")), "read");
            Assert.That(kept, Is.EqualTo(DeferredWorkValue("acknowledged")), "GetOrSet");
        });
    }
}
