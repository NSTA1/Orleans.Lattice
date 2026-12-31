namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch write that a shard refuses is sent again (issue #7093). A leaf stamps a write when it
/// arrives, so a branch of the refused attempt that arrives after the repeated one was acknowledged
/// would undo writes and deletes acknowledged since. The batch is therefore sent again only once
/// every branch of the attempt has ended, and only if none ended with a fault that reaches the caller.
/// A saga's prepares are no exception: the leaf takes its own prepares to be over when the saga decides.
/// </summary>
internal sealed partial class LatticeGrain
{
    /// <summary>
    /// Whether <see cref="RetryOnStaleRoutingAsync{TResult, TState}(TState, Func{TState, Task{TResult}}, CancellationToken, bool)"/>
    /// answers <paramref name="fault"/> by running the operation again. The same conditions as its catch
    /// clauses, without its deadline: a fault it no longer repeats is only reported later.
    /// </summary>
    private static bool IsRepeatedAfterRefusal(Exception fault) =>
        fault is StaleShardRoutingException or StaleTreeRoutingException or ShardActivationTimeoutException
        || ShardActivationRetry.IsTransientSiloChurn(fault)
        || (fault is InvalidOperationException && IsStaleAliasFault(fault));

    /// <summary>
    /// Whether a shard had too many batch writes open. The caller must see it: a repeat by the library
    /// would keep the batch in memory, which the limit is there to prevent (issue #7068).
    /// </summary>
    private static bool IsFullShard(Exception fault) =>
        fault is LatticeSaturatedException { SaturationSource: LatticeSaturationSource.ShardBatchWrites };

    /// <summary>
    /// What to await of a fan-out that has ended without success: the first branch whose fault the caller
    /// must see, or <paramref name="all"/> when every fault is one the batch is sent again for. A refusal
    /// beside a call that timed out must not repeat the batch, because that call may still arrive.
    /// </summary>
    private static Task FaultForCaller(Task all, IReadOnlyList<Task> branches)
    {
        foreach (var branch in branches)
        {
            if (branch.IsCanceled || (branch.Exception is { } fault && !IsRepeatedAfterRefusal(fault.InnerException!)))
            {
                _ = all.Exception; // Observed here, because only the branch is awaited.
                return branch;
            }
        }

        return all;
    }

    /// <summary>What is left of <paramref name="wait"/> for a fan-out that began at <paramref name="startedTicks"/>.</summary>
    private static TimeSpan RemainingFanOutWait(FanOutWait wait, long startedTicks)
    {
        if (!wait.IsArmed)
        {
            return wait.Duration;
        }

        var remaining = wait.Duration - System.Diagnostics.Stopwatch.GetElapsedTime(startedTicks);
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    /// <summary>The refusal of a batch whose fan-out has not ended within its bound; its branches run on.</summary>
    private LatticeSaturatedException RefuseUnsettledFanOut(
        WriteEnvelopeBudget? envelope,
        FanOutWait fanOutWait,
        Task all,
        ShardFanoutBuckets<KeyValuePair<string, byte[]>> buckets,
        List<Task> branches,
        int batchCount,
        string? boundPhysicalTreeId)
    {
        var outstanding = DescribeOutstandingFanOutShards(buckets, branches);
        var timedOut = CreateFanOutRefusal(envelope, fanOutWait, buckets.Count, outstanding);
        ReportAbandonedFanOutSettlement(all, buckets, branches, fanOutWait.Duration);
        return AttributeFanOutRefusal(timedOut, buckets, branches, batchCount, boundPhysicalTreeId) ?? timedOut;
    }
}