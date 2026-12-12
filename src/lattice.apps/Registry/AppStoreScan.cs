using System.Runtime.CompilerServices;

namespace Orleans.Lattice.Apps;

/// <summary>
/// The system-origin entry scan the app control-plane stores share. It resumes after a cold
/// leaf's replay-permit admission refusal instead of failing the whole read (issue #6551).
/// <para>
/// The resilient <c>ScanEntriesAsync</c> wrapper already reopens after an aborted enumeration,
/// and the shard activation envelope beneath it retries a replay-permit refusal a bounded number
/// of times. Under a correlated replay storm both budgets can be exhausted inside one scan, and a
/// control-plane scan that fails there fails the activation run that issued it - an uninstall
/// then reports <c>Saturated</c> and stays failed, although the refusal states that nothing was
/// done and that the caller should retry with backoff. This loop is that retry: it reopens the
/// scan just past the last key it yielded, so the caller sees one enumeration with no
/// duplicates or gaps.
/// </para>
/// <para>
/// Only <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> is retried, matching the
/// contract documented on that member. Every other saturation source is deliberate load
/// shedding, and retrying it would re-fan the work the refusal shed (issue #3348).
/// </para>
/// </summary>
internal static class AppStoreScan
{
    /// <summary>
    /// Nominal backoff before each reopen, before jitter. Its length is the reopen budget. The
    /// ladder spans the 1-10 second recovery the replay-permit queue documents.
    /// </summary>
    internal static readonly TimeSpan[] ReopenBackoff =
    [
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(4),
        TimeSpan.FromSeconds(8),
    ];

    /// <summary>Proportional jitter on <see cref="ReopenBackoff"/> (0.25 = +/-25%).</summary>
    private const double BackoffJitter = 0.25;

    /// <summary>The production delay.</summary>
    internal static readonly Func<TimeSpan, CancellationToken, Task> SystemDelay = Task.Delay;

    /// <summary>
    /// Scans <paramref name="tree"/> over <c>[startInclusive, endExclusive)</c> under system
    /// origin, reopening after a replay-permit admission refusal.
    /// </summary>
    /// <param name="tree">The reserved tree to scan.</param>
    /// <param name="startInclusive">Inclusive lower bound, or <c>null</c>.</param>
    /// <param name="endExclusive">Exclusive upper bound, or <c>null</c>.</param>
    /// <param name="delay">The backoff delay; injectable so tests do not sleep.</param>
    /// <param name="cancellationToken">Honoured by the scan and the backoff.</param>
    internal static async IAsyncEnumerable<KeyValuePair<string, byte[]>> ScanEntriesAsync(
        ILattice tree,
        string? startInclusive,
        string? endExclusive,
        Func<TimeSpan, CancellationToken, Task> delay,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string? lastKey = null;
        var reopens = 0;
        while (true)
        {
            var start = lastKey is null ? startInclusive : lastKey + "\0";
            IAsyncEnumerator<KeyValuePair<string, byte[]>> enumerator;
            using (LatticeSystemOrigin.Enter())
            {
                enumerator = tree.ScanEntriesAsync(start, endExclusive, cancellationToken: cancellationToken)
                    .GetAsyncEnumerator(cancellationToken);
            }

            try
            {
                while (true)
                {
                    bool hasNext;
                    try
                    {
                        // Re-asserted on every step: an async iterator resumes on its consumer's
                        // execution context, so the scope entered above does not survive a yield.
                        using (LatticeSystemOrigin.Enter())
                        {
                            hasNext = await enumerator.MoveNextAsync().ConfigureAwait(false);
                        }
                    }
                    catch (Exception ex) when (reopens < ReopenBackoff.Length && IsReplayPermitRefusal(ex))
                    {
                        break;
                    }

                    if (!hasNext)
                    {
                        yield break;
                    }

                    reopens = 0;
                    lastKey = enumerator.Current.Key;
                    yield return enumerator.Current;
                }
            }
            finally
            {
                await enumerator.DisposeAsync().ConfigureAwait(false);
            }

            var factor = 1.0 + ((Random.Shared.NextDouble() * 2.0 - 1.0) * BackoffJitter);
            await delay(ReopenBackoff[reopens] * factor, cancellationToken).ConfigureAwait(false);
            reopens++;
        }
    }

    /// <summary>
    /// <c>true</c> when the first <see cref="LatticeSaturatedException"/> in the chain is a
    /// replay-permit admission refusal. The walk stops at the outermost saturation because that
    /// is the refusal describing what happened; a nested retryable one must not license a retry
    /// of an outer refusal that forbids it.
    /// </summary>
    internal static bool IsReplayPermitRefusal(Exception ex)
    {
        for (var e = ex; e is not null; e = e.InnerException)
        {
            if (e is LatticeSaturatedException saturated)
            {
                return saturated.SaturationSource == LatticeSaturationSource.ReplayPermitAdmission;
            }
        }

        return false;
    }
}
