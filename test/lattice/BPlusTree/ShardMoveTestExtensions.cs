using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Runs the passes of a shard split or merge. Bounded by time and not by a number of passes: how many it takes depends on how
/// busy the host is, and a move that stopped half way would fail a test somewhere else.
/// </summary>
internal static class ShardMoveTestExtensions
{
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(2);

    internal static Task RunToEndAsync(this ITreeShardConsolidationGrain merge) => merge.RunUntilAsync(merge.IsIdleAsync, "the merge to end");

    internal static Task RunToEndAsync(this ITreeShardSplitGrain split) => RunAsync(split.RunSplitPassAsync, split.IsIdleAsync, "the split to end");

    internal static Task RunUntilAsync(this ITreeShardConsolidationGrain merge, Func<Task<bool>> isReached, string what) =>
        RunAsync(merge.RunConsolidationPassAsync, isReached, what);

    private static Task RunAsync(Func<Task> pass, Func<Task<bool>> isReached, string what) => TestPoll.UntilAsync(
        async () =>
        {
            if (await isReached())
                return true;
            await pass();
            return false;
        },
        what,
        timeout: Limit);
}