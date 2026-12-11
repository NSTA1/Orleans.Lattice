using System.Diagnostics;
using Grpc.Core;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

/// <summary>
/// A bulk seed judged by the entries it has landed rather than by one fixed deadline per chunk
/// (#6634). A seed that runs straight after a heavy establish (U1 after A12) meets a browned-out
/// estate: WAL flushes and phase-2 commits overrun their timeouts, shards latch sticky failures
/// and resync, and a chunk spanning every shard keeps meeting a shard that is mid-resync, so it
/// fails with Internal, ResourceExhausted or a sub-second DeadlineExceeded although most of its
/// entries have landed. Each pass therefore writes only the entries not yet confirmed, confirms
/// a failed chunk by reading it back, and the seed fails only when no new entry has been
/// confirmed for the stall window. The product residual behind the refusals (a reissued offset
/// colliding after an abandoned window) is tracked by #6543 and #6537.
/// </summary>
public static class ContractSeed
{
    /// <summary>How long a seed may go without confirming one more entry.</summary>
    public static readonly TimeSpan DefaultStall = TimeSpan.FromMinutes(3);

    /// <summary>The absolute deadline of a seed, however steadily it lands entries.</summary>
    public static readonly TimeSpan DefaultCeiling = TimeSpan.FromMinutes(12);

    /// <summary>
    /// Writes <paramref name="entries"/> in chunks of <paramref name="chunkSize"/> until every one
    /// is confirmed: a chunk whose write returns is confirmed whole, and a chunk whose write fails
    /// transiently is read back through <paramref name="confirm"/>, which confirms the entries that
    /// already hold their value. The writes must be idempotent upserts, since an unconfirmed entry
    /// is written again on the next pass.
    /// </summary>
    /// <param name="what">What is seeded, for retries and the timeout's message.</param>
    /// <param name="entries">The entries; each key once.</param>
    /// <param name="chunkSize">How many entries one write carries.</param>
    /// <param name="write">Upserts one chunk, in key order.</param>
    /// <param name="confirm">Reads one chunk back and returns the keys that hold their value.</param>
    /// <param name="stall">How long the seed may go without confirming an entry.</param>
    /// <param name="ceiling">The absolute deadline.</param>
    /// <exception cref="TimeoutException">The seed stalled, or ran past the ceiling.</exception>
    public static async Task WhileAdvancingAsync(
        string what,
        IEnumerable<StoryEntry> entries,
        int chunkSize,
        Func<StoryEntry[], Task> write,
        Func<StoryEntry[], Task<IEnumerable<string>>> confirm,
        TimeSpan stall,
        TimeSpan ceiling)
    {
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentNullException.ThrowIfNull(write);
        ArgumentNullException.ThrowIfNull(confirm);
        ArgumentOutOfRangeException.ThrowIfLessThan(chunkSize, 1);
        var pending = new SortedDictionary<string, StoryEntry>(StringComparer.Ordinal);
        foreach (var entry in entries)
        {
            pending.Add(entry.Key, entry);
        }

        var total = pending.Count;
        await ContractWait.UntilAdvancingAsync(
            what,
            async () =>
            {
                foreach (var chunk in pending.Values.Chunk(chunkSize).ToArray())
                {
                    var attempt = Stopwatch.StartNew();
                    try
                    {
                        await write(chunk);
                        Confirm(pending, chunk.Select(entry => entry.Key));
                    }
                    catch (RpcException ex) when (ContractWait.IsTransient(ex.StatusCode))
                    {
                        ContractRetries.Record($"{what} ({chunk.Length} entries)", attempt.Elapsed, $"{ex.StatusCode}: {ex.Status.Detail}");
                        Confirm(pending, await confirm(chunk));
                    }
                }

                return pending.Count == 0;
            },
            () => total - pending.Count,
            stall,
            ceiling,
            () => $"{total - pending.Count} of {total} entries confirmed");
    }

    private static void Confirm(SortedDictionary<string, StoryEntry> pending, IEnumerable<string> keys)
    {
        foreach (var key in keys)
        {
            pending.Remove(key);
        }
    }
}
