using System.Collections.Concurrent;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Api.State;

/// <summary>
/// Single-flight coalescing of concurrent, identical registry enumerations
/// (<see cref="ILatticeRegistry.GetAllTreeIdsAsync(string?)"/>) issued by the
/// state facade's catalog verbs.
/// </summary>
/// <remarks>
/// <para>
/// The registry is one non-reentrant singleton grain, and its enumeration is
/// deliberately not interleaved: each call holds the grain's only turn for a
/// full multi-hop scan of the backing tree. Every catalog request the facade
/// serves (the Explorer's catalog panels, tag-index lookups and connection
/// probes, from every connected circuit) used to issue its own scan, so N
/// concurrent identical requests queued N serial scans on that one turn. Under
/// load that queue grew past the call timeout, starving tree registration and
/// every other registry caller on the silo (issue #6740).
/// </para>
/// <para>
/// A caller that arrives while an identical scan is in flight now awaits that
/// scan instead of queueing another. The scan's result depends only on the
/// prefix - the registry applies no caller-specific filtering, and the facade's
/// visibility and tenant filters still run per caller on the shared result - so
/// sharing it cannot widen what any caller sees. A joiner can miss a tree
/// registered after the shared scan began, which is the same staleness a scan
/// that had merely been queued behind it a moment earlier would have had. An
/// entry is removed as soon as its scan completes, faulted or not, so nothing is
/// cached beyond the in-flight window and a failure is never replayed to a later
/// caller.
/// </para>
/// </remarks>
internal sealed class RegistryEnumerationCoalescer
{
    // The registry treats a null and an empty prefix identically (an unscoped
    // scan), so both map onto the empty-string key.
    private readonly ConcurrentDictionary<string, Task<IReadOnlyList<string>>> _inFlight =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Returns the registry's tree ids under <paramref name="prefix"/>, joining an
    /// identical enumeration already in flight rather than issuing another.
    /// </summary>
    /// <param name="registry">The registry to enumerate.</param>
    /// <param name="prefix">The prefix to scope the scan to; <c>null</c> or empty for an unscoped scan.</param>
    /// <returns>The shared enumeration result. Callers must not mutate it.</returns>
    public Task<IReadOnlyList<string>> GetAllTreeIdsAsync(ILatticeRegistry registry, string? prefix)
    {
        ArgumentNullException.ThrowIfNull(registry);
        var key = prefix ?? string.Empty;

        while (true)
        {
            if (_inFlight.TryGetValue(key, out var existing))
            {
                return existing;
            }

            var owner = new TaskCompletionSource<IReadOnlyList<string>>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            if (!_inFlight.TryAdd(key, owner.Task))
            {
                continue;
            }

            _ = RunAsync(registry, prefix, key, owner);
            return owner.Task;
        }
    }

    private async Task RunAsync(
        ILatticeRegistry registry,
        string? prefix,
        string key,
        TaskCompletionSource<IReadOnlyList<string>> owner)
    {
        try
        {
            var ids = await registry.GetAllTreeIdsAsync(prefix).ConfigureAwait(false);
            _inFlight.TryRemove(new KeyValuePair<string, Task<IReadOnlyList<string>>>(key, owner.Task));
            owner.TrySetResult(ids);
        }
        catch (Exception ex)
        {
            _inFlight.TryRemove(new KeyValuePair<string, Task<IReadOnlyList<string>>>(key, owner.Task));
            owner.TrySetException(ex);
        }
    }
}
