namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// How a count waits for a resize, a split or a merge that is just switching over (issue #7024).
/// </summary>
internal sealed partial class LatticeGrain
{
    /// <summary>
    /// Runs <paramref name="count"/> and runs it again while shards refuse it because the tree is being switched
    /// to a new copy or their slots to another shard. A resize closes the old copy before the tree's name points to
    /// the new one, and if its silo stops in between, the copy stays closed until the resize is resumed.
    /// </summary>
    /// <remarks>
    /// It waits as long as a point read does, so the caller gets an answer before its call times out, but with the
    /// longer pauses of a scan: every attempt counts the shards that still answer in full.
    /// </remarks>
    /// <exception cref="TimeoutException">The switch did not end in that time.</exception>
    private async Task<TCount> CountAcrossSwitchAsync<TCount>(Func<Task<TCount>> count, CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + StaleRoutingReadRetryBudget;
        var refused = new RefusedCallRetry();
        var refreshedAlias = false;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (tree, map) = (_physicalTreeId, _shardMap?.Version);
            TimeSpan pause;
            try
            {
                return await count();
            }
            catch (StaleTreeRoutingException refusal)
            {
                pause = refused.NextPause(refusal.StalePhysicalTreeId, BudgetLeft(refusal));

                // Reads interleave, so one of them may have cleared the routing already.
                TryInvalidateStaleAlias();
            }
            catch (StaleShardRoutingException refusal)
            {
                pause = refused.NextPause(tree, map, refusal.IsForwardRefusal, BudgetLeft(refusal));
                InvalidateShardMap();
            }
            catch (InvalidOperationException ex) when (!refreshedAlias && TryInvalidateStaleAlias(ex))
            {
                refreshedAlias = true;
                continue;
            }

            await Task.Delay(pause, cancellationToken);
        }

        TimeSpan BudgetLeft(Exception refusal)
        {
            var left = deadline - DateTime.UtcNow;
            return left > TimeSpan.Zero
                ? left
                : throw new TimeoutException(
                    $"The keys of tree '{TreeId}' could not be counted: a resize, a split or a merge of the tree has been switching over for longer than the call can wait. Count again later.",
                    refusal);
        }
    }
}
