using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice;

/// <summary>
/// What one scan or count spends on waiting for committed values that have not come to their leaf yet
/// (issue #7117). All its pages and shards share it. Once it is used up, the scan takes the leaves' own rows,
/// as a caller of an older build does, so a value that never comes delays it and does not fail it.
/// Used within one grain call, so by one thread at a time.
/// </summary>
internal sealed class MissingValueWait(TimeSpan budget, string treeId, ILogger logger)
{
    private readonly Stopwatch _waited = new();
    private int _waiting;
    private bool _givenUp;

    /// <summary>
    /// Runs <paramref name="page"/> and repeats it while a leaf refuses it for that reason. The page is read
    /// again under the same view of the batches' decisions, so the pages before it stay right.
    /// </summary>
    public async Task<T> RunAsync<T>(Func<Task<T>> page)
    {
        var waits = false;
        try
        {
            for (var retry = 0; !_givenUp; retry++)
            {
                try
                {
                    // Set in this method's own flow, so it ends with it.
                    LatticeMissingValueContext.Mark();
                    return await page();
                }
                catch (StaleShardRoutingException refusal) when (refusal.VirtualSlot < 0)
                {
                }

                if (!waits)
                {
                    waits = true;
                    if (_waiting++ == 0)
                        _waited.Start();
                }

                if (_waited.Elapsed < budget)
                {
                    await Task.Delay(StaleRoutingReadRetry.Backoff(retry));
                }
                else if (!_givenUp)
                {
                    _givenUp = true;
                    logger.LogWarning(
                        "A scan or count of tree {TreeId} waited {Waited} for committed values of an atomic batch and goes on without "
                        + "them. It may show such a key with its value from before the batch, or not at all.",
                        treeId, _waited.Elapsed);
                }
            }
        }
        finally
        {
            if (waits && --_waiting == 0)
                _waited.Stop();
        }

        LatticeMissingValueContext.Unmark();
        return await page();
    }
}
