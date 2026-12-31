using System.Globalization;
using System.Runtime.CompilerServices;
using Azure.Data.Tables;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// The windowed batch-row reader shared by <see cref="ReadAsync"/> and
/// <see cref="ReadFilteredAsync"/> (issue #5877).
/// </summary>
public sealed partial class AzureTableWalStorageProvider
{
    /// <summary>
    /// Streams the entry rows of a read window in offset order, fetching up to
    /// <see cref="AzureTableWalStorageOptions.ReadBatchFetchConcurrency"/> batches
    /// concurrently.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Rows are consumed strictly in manifest order, which is offset order because
    /// batches never overlap. The entry cap and the upper bound are applied only as
    /// rows are consumed, so a batch fetched ahead contributes nothing past the point
    /// the serial read would have stopped.
    /// </para>
    /// <para>
    /// Another batch is started only while the batches already in flight cannot
    /// fill the window by their manifest extents. An extent may exceed the rows
    /// present (a window starting mid-batch, a trimmed prefix, a partial phase-1
    /// batch), never the reverse, so no batch is queried that the serial read would
    /// not have queried. When the extents over-state the rows, the window is filled
    /// by later rounds.
    /// </para>
    /// <para>
    /// The look-ahead starts at one batch and doubles, up to the configured
    /// concurrency, each time a batch is consumed in full (issue #6779). A reader
    /// that stops on its first rows - a watermark probe, or a trim scan that breaks
    /// on its first retained entry - therefore pays for one batch query rather than
    /// for every batch the window could have fetched ahead.
    /// </para>
    /// <para>
    /// A fault or cancellation in one batch surfaces when that batch is reached, and
    /// nothing from a later batch is yielded. Batches still in flight are cancelled
    /// and observed when the enumeration ends, whether by completion, fault or
    /// disposal.
    /// </para>
    /// </remarks>
    /// <param name="table">The WAL table.</param>
    /// <param name="treeId">The WAL's tree id.</param>
    /// <param name="shardIndex">The WAL partition index.</param>
    /// <param name="manifestPartitionKey">The shard's manifest partition.</param>
    /// <param name="firstWantedOffset">The first offset the window wants, already clamped to the trim watermark.</param>
    /// <param name="toOffsetInclusive">The window's last offset, or <see cref="long.MaxValue"/> for an open window.</param>
    /// <param name="maxEntries">The most rows to yield.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    private async IAsyncEnumerable<AzureTableWalEntity> ReadWindowRowsAsync(
        TableClient table,
        string treeId,
        int shardIndex,
        string manifestPartitionKey,
        long firstWantedOffset,
        long toOffsetInclusive,
        int maxEntries,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var concurrency = Math.Max(1, _options.ReadBatchFetchConcurrency);
        using var fetchCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var inFlight = new Queue<(Task<List<AzureTableWalEntity>> Rows, long Extent)>();
        var manifest = QueryManifestRowsAsync(table, manifestPartitionKey, firstWantedOffset, maxEntries, cancellationToken)
            .GetAsyncEnumerator(cancellationToken);
        var manifestDone = false;
        var consumed = 0;
        var plannedExtent = 0L;

        // Issue #6779: the look-ahead ramps from one batch, so a read its caller
        // stops early does not pay for batches it never consumes.
        var window = 1;

        try
        {
            while (true)
            {
                while (!manifestDone
                    && consumed < maxEntries
                    && (inFlight.Count == 0
                        || (inFlight.Count < window && consumed + plannedExtent < maxEntries)))
                {
                    if (!await manifest.MoveNextAsync().ConfigureAwait(false))
                    {
                        manifestDone = true;
                        break;
                    }

                    var manifestRow = manifest.Current;
                    var startOffset = ParseManifestRowKey(manifestRow.RowKey, out var packed);

                    // Manifest rows ascend by start offset, so the first batch that
                    // starts past the window ends the scan.
                    if (startOffset > toOffsetInclusive)
                    {
                        manifestDone = true;
                        break;
                    }

                    if (packed)
                    {
                        firstWantedOffset = await ClampToStoredTrimWatermarkAsync(table, manifestPartitionKey, firstWantedOffset, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    // The manifest row's Offset column is the batch's last offset, and the rows
                    // after it are of no batch: a trim that has deleted the batch's rows and not yet
                    // its manifest row leaves a place in which a refused batch can store more.
                    // A candidate row of another silo's shorter batch does the same: v10.6.0 commits its end.
                    var lower = Math.Max(firstWantedOffset, startOffset);
                    var upper = Math.Min(manifestRow.Offset, toOffsetInclusive);
                    var extent = upper >= lower ? upper - lower + 1 : 0;

                    inFlight.Enqueue((
                        packed
                            ? Task.FromResult(Unpack(manifestRow, startOffset, lower, maxEntries - consumed))
                            : FetchBatchRowsAsync(
                                table,
                                BuildBatchPartitionKey(treeId, shardIndex, startOffset),
                                BuildEntryRowKey(lower),
                                BuildEntryRowKey(upper),
                                maxEntries - consumed,
                                fetchCancellation.Token),
                        extent));
                    plannedExtent += extent;
                }

                if (inFlight.Count == 0)
                {
                    yield break;
                }

                // Where the serial read would issue its next batch query with the
                // caller's token, so a cancelled read stops at the same boundary
                // even when that batch was already fetched ahead.
                cancellationToken.ThrowIfCancellationRequested();
                var (next, nextExtent) = inFlight.Dequeue();
                plannedExtent -= nextExtent;
                var rows = await next.ConfigureAwait(false);
                foreach (var entity in rows)
                {
                    if (consumed >= maxEntries || entity.Offset > toOffsetInclusive)
                    {
                        yield break;
                    }

                    consumed++;
                    yield return entity;
                }

                if (consumed >= maxEntries)
                {
                    yield break;
                }

                window = Math.Min(concurrency, window * 2);
            }
        }
        finally
        {
            // Runs on completion, on a fault and when the caller disposes the
            // enumerator early. The look-ahead fetches run on their own linked
            // token rather than the caller's, because ending the read must stop
            // them even when the caller never cancels: an early break or a fault
            // in an earlier batch would otherwise leave queries running against
            // the table after the read has returned. Each is then awaited, so no
            // fetch outlives the read and none faults unobserved.
            fetchCancellation.Cancel();
            while (inFlight.Count > 0)
            {
                try
                {
                    await inFlight.Dequeue().Rows.ConfigureAwait(false);
                }
                catch
                {
                    // Abandoned look-ahead: its result, fault or cancellation is
                    // not part of this read, but it is observed so it cannot
                    // surface as an unobserved task exception.
                }
            }

            await manifest.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>The manifest rows a read asks for in its first page (issue #6166).</summary>
    internal const int MinManifestPage = 8;

    /// <summary>The most manifest rows one page asks for: the service's own page limit.</summary>
    internal const int MaxManifestPage = 1000;

    /// <summary>
    /// The manifest columns a read uses: the batch start in the row key, its last offset, and the
    /// entries of a packed batch, which another query for them would cost more than it saves.
    /// </summary>
    private static readonly string[] ManifestReadColumns =
        [nameof(AzureTableWalEntity.RowKey), nameof(AzureTableWalEntity.Offset), nameof(AzureTableWalEntity.Payload)];

    /// <summary>
    /// The manifest rows a read of <paramref name="maxEntries"/> asks for first: enough
    /// full batches to hold the window when it starts part-way into one, and at least
    /// <see cref="MinManifestPage"/>.
    /// </summary>
    internal static int FirstManifestPage(int maxEntries) =>
        (int)Math.Clamp(((long)maxEntries + (2L * MaxEntriesPerBatch) - 2) / MaxEntriesPerBatch, MinManifestPage, MaxManifestPage);

    /// <summary>
    /// Streams the manifest rows a read from <paramref name="firstWantedOffset"/> walks, in
    /// start-offset order, a page at a time (issue #6166). An unbounded query returned up
    /// to <see cref="MaxManifestPage"/> rows to a reader far behind the tail, which
    /// needed a handful: a batch holds up to <see cref="MaxEntriesPerBatch"/> entries, so a
    /// replay page fill paid for hundreds of rows it never used. The first page is sized
    /// for the read, each later one is four times larger up to the service limit, and
    /// each starts after the last row key the previous one returned, so a read of many
    /// small batches still needs few round trips.
    /// </summary>
    internal static async IAsyncEnumerable<AzureTableWalEntity> QueryManifestRowsAsync(
        TableClient table,
        string manifestPartitionKey,
        long firstWantedOffset,
        int maxEntries,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string? after = null;
        var page = FirstManifestPage(maxEntries);
        while (true)
        {
            if (AwaitDiagnostics.Enabled)
                AwaitDiagnostics.Count("wal.azure.manifest.query");

            var taken = 0;
            await foreach (var row in table
                .QueryAsync<AzureTableWalEntity>(
                    BuildManifestReadFilter(manifestPartitionKey, firstWantedOffset, after),
                    maxPerPage: page,
                    select: ManifestReadColumns,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false))
            {
                if (AwaitDiagnostics.Enabled)
                    AwaitDiagnostics.Count("wal.azure.manifest.rows");
                after = row.RowKey;
                taken++;
                yield return row;

                // Stop before the query asks the service for its next page.
                if (taken == page)
                    break;
            }

            // The query ended short of the page, so the manifest holds nothing further.
            if (taken < page)
                yield break;

            page = Math.Min(page * 4, MaxManifestPage);
        }
    }

    /// <summary>
    /// Reads at most <paramref name="cap"/> entry rows of one batch partition from
    /// <paramref name="lowerRowKey"/> to <paramref name="upperRowKey"/>, both included, in row-key order.
    /// </summary>
    private static async Task<List<AzureTableWalEntity>> FetchBatchRowsAsync(
        TableClient table,
        string batchPartitionKey,
        string lowerRowKey,
        string upperRowKey,
        int cap,
        CancellationToken cancellationToken)
    {
        var filter =
            $"PartitionKey eq '{Escape(batchPartitionKey)}' and RowKey ge '{lowerRowKey}' and RowKey le '{upperRowKey}'";
        var rows = new List<AzureTableWalEntity>();
        await foreach (var entity in table
            .QueryAsync<AzureTableWalEntity>(filter, maxPerPage: Math.Min(cap, 1000), cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            rows.Add(entity);
            if (rows.Count >= cap)
            {
                break;
            }
        }

        return rows;
    }
}
