using Microsoft.Extensions.DependencyInjection;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Reads of given keys, and writes of one key, that meet a leaf which is still reading its log (issue #7015). After one
/// full wait the leaf refuses at once, so that its shard can serve the other leaves. A caller who only waited before must
/// not see that refusal, so the router waits for him: nobody queues behind it, up to <see cref="OpeningLeafWaiters.MaxPerTree"/> calls.
/// </summary>
internal sealed partial class LatticeGrain
{
    private OpeningLeafWaiters? _openingLeafWaiters;

    /// <summary>The wait of a call that began at <paramref name="startedTicks"/>. It ends before the caller's request times out.</summary>
    private OpeningLeafWait WaitForOpeningLeaf(long startedTicks) =>
        new(_openingLeafWaiters ??= services.GetService<OpeningLeafWaiters>(), TreeId, StaleRoutingReadRetryBudget, startedTicks);

    /// <summary>
    /// One shard's part of a read of many keys: as <see cref="ShardActivationRetry.RunAsync{T}(Func{Task{T}}, CancellationToken, bool)"/>,
    /// but with <paramref name="wait"/> for a leaf that is opening.
    /// </summary>
    private static async Task<T> ReadShardAsync<T>(Func<Task<T>> read, OpeningLeafWait wait, CancellationToken cancellationToken)
    {
        for (var pauses = 0; ; pauses++)
        {
            try
            {
                return await ShardActivationRetry.RunAsync(read, cancellationToken, repeatSaturation: false);
            }
            catch (Exception refused) when (ShardActivationRetry.IsRetryableSaturation(refused))
            {
                if (!await wait.PauseAsync(pauses, cancellationToken)) throw;
            }

            LatticeOpeningLeafContext.MarkRepeated();
        }
    }

    /// <summary>
    /// Whether a write of one key may be sent again because its leaf is opening. A shard may have applied the write and been
    /// refused while it sent it on: a second try would then find its own value, or undo what another caller wrote since.
    /// </summary>
    private static bool IsRefusedAtTheDoor(LatticeSaturatedException refused) =>
        refused.NothingApplied && ShardActivationRetry.IsRetryableSaturation(refused);

    /// <summary>
    /// <see cref="RetryOnStaleRoutingAsync{TResult, TState}(TState, Func{TState, Task{TResult}}, CancellationToken)"/> for a
    /// write of one key, which also waits for a leaf that is opening.
    /// </summary>
    private async Task<TResult> WriteKeyAsync<TResult, TState>(
        TState state, Func<TState, Task<TResult>> write, CancellationToken cancellationToken)
    {
        var startedTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        OpeningLeafWait? openingWait = null;
        try
        {
            for (var pauses = 0; ; pauses++)
            {
                try
                {
                    return await RetryOnStaleRoutingAsync(state, write, cancellationToken);
                }
                catch (LatticeSaturatedException refused) when (IsRefusedAtTheDoor(refused))
                {
                    openingWait ??= WaitForOpeningLeaf(startedTicks);
                    if (!await openingWait.PauseAsync(pauses, cancellationToken)) throw;
                }

                LatticeOpeningLeafContext.MarkRepeated();
            }
        }
        finally
        {
            openingWait?.Dispose();
        }
    }
}
