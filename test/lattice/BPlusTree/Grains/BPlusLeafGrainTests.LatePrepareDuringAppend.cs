using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6996. A leaf checks whether an atomic batch is decided before it logs a prepare. The
/// batch's outcome can reach the leaf while the log append is under way. No second outcome
/// follows, so a prepare kept after that would stay for good.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>The three ways in which a prepare reaches a leaf.</summary>
    public enum PrepareCall
    {
        /// <summary>One value.</summary>
        Set,

        /// <summary>Several values in one call.</summary>
        SetMany,

        /// <summary>A delete.</summary>
        Delete,
    }

    [Test]
    public async Task A_prepare_whose_batch_aborts_while_it_is_logged_is_not_kept([Values] PrepareCall call)
    {
        var grain = await LogAPrepareAsync(call, (leaf, txid) => leaf.ApplyTxTerminalAsync(txid, committed: false, committedValues: null));

        Assert.That(grain.PendingTransactionCount, Is.Zero);
        Assert.That(await grain.GetAsync("k"), Is.EqualTo(new byte[] { 1 }));
    }

    [Test]
    public async Task A_prepare_whose_batch_commits_while_it_is_logged_leaves_the_committed_value([Values(PrepareCall.Set, PrepareCall.SetMany)] PrepareCall call)
    {
        var grain = await LogAPrepareAsync(
            call, (leaf, txid) => leaf.ApplyTxTerminalAsync(txid, committed: true, new Dictionary<string, byte[]> { ["k"] = [2] }));

        Assert.That(grain.PendingTransactionCount, Is.Zero);
        Assert.That(await grain.GetAsync("k"), Is.EqualTo(new byte[] { 2 }));
    }

    [Test]
    public async Task A_prepare_is_kept_when_another_batch_ends_while_it_is_logged([Values] PrepareCall call)
    {
        var grain = await LogAPrepareAsync(call, (leaf, _) => leaf.ApplyTxTerminalAsync(Guid.NewGuid(), committed: false, committedValues: null));

        Assert.That(grain.PendingTransactionCount, Is.EqualTo(1));
    }

    /// <summary>Prepares "k" over a stored value, and runs <paramref name="meanwhile"/> during the log append.</summary>
    private static async Task<BPlusLeafGrain> LogAPrepareAsync(PrepareCall call, Func<BPlusLeafGrain, Guid, Task> meanwhile)
    {
        var log = new FakeCommitLogWriter();
        var grain = CreateGrain(commitLog: log);
        await grain.SetAsync("k", [1]);
        var txid = Guid.NewGuid();
        var append = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        log.HoldNextAppend = append;

        var prepare = PrepareAsync();
        await log.AppendHeld.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await meanwhile(grain, txid);
        append.SetResult();
        await prepare;

        return grain;

        async Task PrepareAsync()
        {
            LatticeTransactionContext.Set(txid);
            using (LatticePreparedContext.BeginScope())
            {
                await (call switch
                {
                    PrepareCall.Set => (Task)grain.SetAsync("k", [2]),
                    PrepareCall.SetMany => grain.SetManyAsync([new("k", [2]), new("l", [3])]),
                    _ => grain.DeleteAsync("k"),
                });
            }
        }
    }
}
