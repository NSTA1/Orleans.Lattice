using System.Collections.Concurrent;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Asks for many keys in small groups, so that leaves which do not open hide no more than their own
/// keys. A group that is not answered is asked for again key by key, after all others: one leaf that
/// stays closed fails every group it has a key in, and most groups have one (#7011).
/// </summary>
internal static class OracleGroupReader
{
    /// <summary>The number of keys that are asked for in one call at first.</summary>
    public const int GroupSize = 16;

    /// <summary>
    /// Calls <paramref name="read"/> for every key, at most <paramref name="parallel"/> calls at once,
    /// until all were answered or <paramref name="patience"/> is spent. Returns the keys that were not.
    /// </summary>
    /// <param name="keys">The keys, in the order in which they are asked for.</param>
    /// <param name="read">Reads one group and deals with the answer. It throws when there is none.</param>
    /// <param name="parallel">The most calls under way at once.</param>
    /// <param name="patience">No call starts after this time.</param>
    /// <param name="pause">How long to wait after a call without an answer.</param>
    public static async Task<IReadOnlyCollection<TKey>> ReadAsync<TKey>(
        IEnumerable<TKey> keys, Func<TKey[], Task> read, int parallel, TimeSpan patience, TimeSpan pause)
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(read);
        var deadline = DateTime.UtcNow + patience;
        var waiting = new ConcurrentQueue<TKey[]>(keys.Chunk(GroupSize));
        await Task.WhenAll(Enumerable.Range(0, parallel).Select(async _ =>
        {
            while (DateTime.UtcNow < deadline && waiting.TryDequeue(out var group))
            {
                try
                {
                    await read(group).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    foreach (var key in group)
                    {
                        waiting.Enqueue([key]);
                    }

                    await Task.Delay(pause).ConfigureAwait(false);
                }
            }
        })).ConfigureAwait(false);
        return [.. waiting.SelectMany(static group => group)];
    }
}
