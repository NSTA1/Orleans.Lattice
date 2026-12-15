using System.Runtime.CompilerServices;
using Azure;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Read-path translation of the saturation short-circuit (issue #6477).
/// </summary>
/// <remarks>
/// <see cref="SaturationAwareRetryPolicy"/> answers a retry with a synthetic 503
/// while the WAL is saturated. On the write paths the silo's saturation
/// classifier turns that into back-pressure, but a read surfaced it as a raw
/// <see cref="RequestFailedException"/>, which every caller up to the public
/// surface reported as a server fault - the data API's <c>Internal</c>. The read
/// seams therefore report it as the <see cref="LatticeSaturatedException"/> it
/// is. A real 503 from the service is not translated: only the synthetic
/// response is known to mean "the silo declined to retry".
/// </remarks>
public sealed partial class AzureTableWalStorageProvider
{
    /// <summary>
    /// Builds the refusal a read reports when the saturation short-circuit
    /// declined its retry. The source is
    /// <see cref="LatticeSaturationSource.Unspecified"/> because no admission seam
    /// refused the read: the storage call itself was abandoned. The Azure exception
    /// is not nested, so the refusal stays serialisable across grain calls.
    /// </summary>
    private static LatticeSaturatedException SaturatedRead(string treeId) =>
        new(
            "A WAL storage read was abandoned because the WAL is saturated and its retry was short-circuited. Retry after a short backoff.",
            treeId,
            LatticeSaturationSource.Unspecified);

    /// <summary>
    /// Re-yields <paramref name="source"/>, translating a saturation short-circuit
    /// raised while advancing it. The advance is the only step inside the
    /// <c>try</c>, because an iterator cannot yield from a block with a
    /// <c>catch</c>.
    /// </summary>
    private static async IAsyncEnumerable<WalEntry> TranslateSaturatedReads(
        IAsyncEnumerable<WalEntry> source,
        string treeId,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var enumerator = source.GetAsyncEnumerator(cancellationToken);
        await using (enumerator.ConfigureAwait(false))
        {
            while (true)
            {
                bool advanced;
                try
                {
                    advanced = await enumerator.MoveNextAsync().ConfigureAwait(false);
                }
                catch (RequestFailedException ex) when (SaturationAwareRetryPolicy.IsShortCircuit(ex))
                {
                    throw SaturatedRead(treeId);
                }

                if (!advanced)
                {
                    yield break;
                }

                yield return enumerator.Current;
            }
        }
    }
}
