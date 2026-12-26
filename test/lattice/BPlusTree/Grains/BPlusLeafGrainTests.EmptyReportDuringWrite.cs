using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf that holds nothing in a log partition reports its clock there, and the trim may then remove
/// everything stamped up to that clock. A write under way already has its stamp, but its row is not in
/// the cache yet, so the reported clock must be below it (issue #7051).
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task An_empty_report_during_a_write_stays_below_the_writes_stamp(
        [Values("set", "batch", "end of a batch")] string kind)
    {
        var log = new FakeCommitLogWriter();
        var (grain, _, lastFlush, _) = CreateResidualLeaf(walPartitions: 2, commitLog: log);
        var (own, partition) = FirstKeyInNonZeroPartition(2);
        var elsewhere = Enumerable.Range(0, 100).Select(i => $"e{i}").First(k => WalPartitionHash.Compute(k, 2) == 0);
        await grain.SetAsync(elsewhere, [1]);

        var append = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        log.HoldNextAppend = append;
        var write = kind switch
        {
            "set" => (Task)grain.SetAsync(own, [1]),
            "batch" => grain.SetManyAsync([KeyValuePair.Create(own, new byte[] { 1 })]),
            _ => grain.ApplyTxTerminalAsync(Guid.NewGuid(), committed: true, new Dictionary<string, byte[]> { [own] = [1] }),
        };
        await log.AppendHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await grain.SetAsync(elsewhere, [2]);
        await grain.FlushDurableMaterialiserFrontierAsync();
        var reported = lastFlush()![partition];
        append.SetResult();
        await write;

        Assert.Multiple(() =>
        {
            Assert.That(reported.CheckpointOffset, Is.EqualTo(-1), "the leaf held nothing there");
            Assert.That(reported.Frontier, Is.GreaterThan(HybridLogicalClock.Zero));
            Assert.That(reported.Frontier, Is.LessThan(log.Appended.Single(r => r.Key == own).Timestamp));
        });
    }

    [Test]
    public async Task An_empty_report_follows_the_clock_of_a_leaf_that_is_never_idle()
    {
        var log = new FakeCommitLogWriter();
        var (grain, _, lastFlush, _) = CreateResidualLeaf(walPartitions: 2, commitLog: log);
        var (_, partition) = FirstKeyInNonZeroPartition(2);
        var keys = Enumerable.Range(0, 100).Select(i => $"e{i}").Where(k => WalPartitionHash.Compute(k, 2) == 0).Take(4).ToArray();
        await grain.SetAsync(keys[3], [1]);

        async Task<(TaskCompletionSource Append, Task Write)> BeginAsync(string key)
        {
            var append = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            log.HoldNextAppend = append;
            var write = grain.SetAsync(key, [1]);
            for (var i = 0; log.HoldNextAppend is not null && i < 1000; i++)
                await Task.Delay(10);
            return (append, write);
        }

        async Task EndAsync((TaskCompletionSource Append, Task Write) held)
        {
            held.Append.SetResult();
            await held.Write;
        }

        // As in production, the leaf reports once it has stored its row.
        var position = 0;
        async Task ReportAsync()
        {
            await AsProjection(grain).SetCheckpointOffsetAsync(++position, default);
            await grain.FlushDurableMaterialiserFrontierAsync();
        }

        // At every moment at least one write is under way.
        var first = await BeginAsync(keys[0]);
        await ReportAsync();
        var second = await BeginAsync(keys[1]);
        await EndAsync(first);
        await ReportAsync();
        var third = await BeginAsync(keys[2]);
        await EndAsync(second);
        await ReportAsync();
        var reported = lastFlush()![partition].Frontier;
        await EndAsync(third);

        HybridLogicalClock StampOf(string key) => log.Appended.Single(r => r.Key == key).Timestamp;
        Assert.That(reported, Is.GreaterThanOrEqualTo(StampOf(keys[1])).And.LessThan(StampOf(keys[2])));
    }
}