using System.Globalization;
using Azure;
using Azure.Data.Tables;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Overlap rejection for <see cref="AppendBatchAsync"/> and
/// <see cref="AppendEncodedBatchAsync"/>.
/// <para>
/// Each batch lands in its own partition keyed by its start offset, so
/// storage alone never stops a batch from overlapping one written at a
/// different start offset; the <see cref="IWalStorageProvider"/>
/// contract requires that overlap to be rejected. The shard's
/// <see cref="WalShardOverlapGuard"/> admits an append starting above
/// every written batch with no I/O. Anything else is checked against the
/// batches in motion on this instance and then with one query for an
/// entry row in <c>[start, end]</c> belonging to a batch partition with
/// a different start offset. A batch holds at most
/// <see cref="MaxEntriesPerBatch"/> entries, so only partitions starting
/// in <c>[start - MaxEntriesPerBatch + 1, end]</c> can hold one, which
/// bounds the query's partition-key range. Same-start re-appends are left
/// to the phase-1 idempotent-replay proof.
/// </para>
/// </summary>
public sealed partial class AzureTableWalStorageProvider
{
    /// <summary>
    /// Claims <c>[startOffset, endOffsetInclusive]</c> on the overlap
    /// guard of <paramref name="activity"/> after proving it overlaps no batch
    /// written or in motion at a different start offset. Throws
    /// <see cref="InvalidOperationException"/> on overlap with a committed
    /// batch, and a retryable <see cref="TimeoutException"/> on overlap with
    /// one that has no manifest row. The
    /// claim is held only when the method returns normally, and returns the
    /// commit fence generation it was made under (issue #5810), and which form the
    /// batch has to take. Only one that starts above everything written may choose:
    /// any other could meet a batch at its own start, and one start must never carry
    /// both forms, so it is packed exactly when a packed batch is there.
    /// <para>
    /// A batch still in motion on this instance is not
    /// an error: it is an append the shard's writer abandoned on its deadline
    /// or after an unknown outcome, whose provider call has not unwound yet,
    /// and the writer has since resynced and reissued the offsets, or one of another
    /// activation of the shard on this silo. The claim
    /// waits for that call to release and then claims again, bounded only by
    /// <paramref name="cancellationToken"/> - the caller's own deadline - so
    /// no wait is added beyond it. If the abandoned batch then has rows but no
    /// manifest row, the append is refused and nothing is deleted: the shard's
    /// resync commits those rows or moves TAIL past them, and the retry gets a
    /// free offset (issues #6677, #7017). If it committed, the overlap is real
    /// and is thrown.
    /// </para>
    /// <para>
    /// A free place at or below the <c>TAIL</c> this instance has read is refused in the same
    /// retryable way, unless a batch is committed at that start (a repeated append): another
    /// writer has moved <c>TAIL</c> past the place, and readers with it (issue #7107).
    /// </para>
    /// </summary>
    private async Task<(long Generation, bool? Packed)> ClaimOverlapFreeAsync(
        TableClient table,
        WalShardActivity activity,
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        long startOffset,
        long endOffsetInclusive,
        CancellationToken cancellationToken)
    {
        var guard = activity.Overlap;
        long generation;
        while (true)
        {
            if (!activity.Fence.TryGetGeneration(out generation) || !guard.IsBounded)
            {
                // The bound and the fence are filled from the same read of TAIL, so the
                // guard's bound covers the TAIL value the fence's ETag was observed with.
                var (bound, tail, tailETag) = await ReadWrittenUpperBoundAsync(
                    table, manifestPartitionKey, treeId, shardIndex, cancellationToken).ConfigureAwait(false);
                generation = activity.Fence.Fill(guard, tailETag, tail, bound);
            }

            var outcome = guard.Claim(startOffset, endOffsetInclusive, out _, out var releaseSignal);
            if (outcome == WalShardOverlapGuard.ClaimOutcome.AboveWritten)
            {
                return (generation, null);
            }

            if (outcome == WalShardOverlapGuard.ClaimOutcome.Conflict)
            {
                // No claim is held here, so a cancelled wait leaves the guard untouched.
                await releaseSignal!.WaitAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }

            break;
        }

        try
        {
            var (packedStart, packedHere) = await FindPackedBatchesAsync(
                table, manifestPartitionKey, startOffset, endOffsetInclusive, cancellationToken).ConfigureAwait(false);
            if (packedStart >= 0L)
            {
                throw CreateOverlapException(treeId, shardIndex, startOffset, endOffsetInclusive, packedStart, inMotion: false);
            }

            if (packedHere)
            {
                return (generation, true);
            }

            var writtenStart = await FindOverlappingWrittenBatchAsync(
                table, treeId, shardIndex, startOffset, endOffsetInclusive, cancellationToken).ConfigureAwait(false);
            if (writtenStart < 0L)
            {
                if (!activity.Fence.StartsAtOrBelowFilledTail(startOffset)
                    || await TryReadEntityAsync(table, manifestPartitionKey, BuildManifestRowKey(startOffset), cancellationToken)
                        .ConfigureAwait(false) is not null)
                {
                    return (generation, false);
                }

                throw new TimeoutException(
                    $"Append batch for '{treeId}/{shardIndex}' at offset {startOffset} starts at or below the TAIL another writer has "
                    + "stored, so nothing was written: readers may have passed that place. The shard resyncs from storage; the write "
                    + "may be retried (issue #7107).");
            }

            var overlap = CreateOverlapException(treeId, shardIndex, startOffset, endOffsetInclusive, writtenStart, inMotion: false);
            throw await TryReadEntityAsync(table, manifestPartitionKey, BuildManifestRowKey(writtenStart), cancellationToken)
                .ConfigureAwait(false) is null
                ? new TimeoutException(
                    $"{overlap.Message} That batch is not committed, so nothing was written. The shard resyncs from "
                    + "storage, which decides its outcome; the write may be retried (issue #6689).",
                    overlap)
                : overlap;
        }
        catch
        {
            guard.Release(startOffset, endOffsetInclusive);
            throw;
        }
    }

    /// <summary>
    /// Reads an upper bound on the end offset of every batch written for
    /// the shard: the persisted <c>TAIL</c>, raised by any batch
    /// partition above it that phase 2 has not committed. Also returns
    /// the <c>TAIL</c> value and ETag it was read with.
    /// </summary>
    private async Task<(long Bound, long Tail, ETag? TailETag)> ReadWrittenUpperBoundAsync(
        TableClient table,
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        var (tail, tailETag) = await ReadTailAsync(table, manifestPartitionKey, cancellationToken).ConfigureAwait(false);
        var bound = tail;
        var aboveTail = await ReadOutstandingBatchPartitionsAboveTailAsync(
            table, treeId, shardIndex, tail, cancellationToken).ConfigureAwait(false);
        foreach (var batch in aboveTail)
        {
            if (batch.EndOffsetInclusive > bound)
            {
                bound = batch.EndOffsetInclusive;
            }
        }

        return (bound, tail, tailETag);
    }

    /// <summary>
    /// Returns the start offset of a written batch, other than one
    /// starting at <paramref name="startOffset"/>, that holds an entry in
    /// <c>[startOffset, endOffsetInclusive]</c>, or <c>-1</c> when there
    /// is none.
    /// </summary>
    private static async Task<long> FindOverlappingWrittenBatchAsync(
        TableClient table,
        string treeId,
        int shardIndex,
        long startOffset,
        long endOffsetInclusive,
        CancellationToken cancellationToken)
    {
        var lowestStart = Math.Max(0L, startOffset - MaxEntriesPerBatch + 1L);
        var filter =
            $"PartitionKey ge '{Escape(BuildBatchPartitionKey(treeId, shardIndex, lowestStart))}'"
            + $" and PartitionKey le '{Escape(BuildBatchPartitionKey(treeId, shardIndex, endOffsetInclusive))}'"
            + $" and PartitionKey ne '{Escape(BuildBatchPartitionKey(treeId, shardIndex, startOffset))}'"
            + $" and RowKey ge '{BuildEntryRowKey(startOffset)}'"
            + $" and RowKey le '{BuildEntryRowKey(endOffsetInclusive)}'";

        await foreach (var row in table
            .QueryAsync<AzureTableWalEntity>(filter, maxPerPage: 1, select: new[] { "PartitionKey" }, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            var marker = row.PartitionKey.LastIndexOf('S');
            return long.Parse(row.PartitionKey.AsSpan(marker + 1), NumberStyles.None, CultureInfo.InvariantCulture);
        }

        return -1L;
    }

    /// <summary>
    /// Looks for packed batches that hold an offset in <c>[startOffset, endOffsetInclusive]</c>:
    /// the start of one that starts elsewhere, or <c>-1</c>, and whether one starts at
    /// <paramref name="startOffset"/>. Every manifest row is committed. A packed batch holds
    /// at most <see cref="MaxEntriesPerBatch"/> entries, which bounds the range.
    /// </summary>
    private static async Task<(long OtherStart, bool Here)> FindPackedBatchesAsync(
        TableClient table,
        string manifestPartitionKey,
        long startOffset,
        long endOffsetInclusive,
        CancellationToken cancellationToken)
    {
        var filter =
            $"PartitionKey eq '{Escape(manifestPartitionKey)}'"
            + $" and RowKey ge '{BuildManifestRowKey(Math.Max(0L, startOffset - MaxEntriesPerBatch + 1L))}'"
            + $" and RowKey le '{BuildPackedManifestRowKey(endOffsetInclusive)}'"
            + $" and Offset ge {startOffset.ToString(CultureInfo.InvariantCulture)}";
        var here = false;
        await foreach (var row in table
            .QueryAsync<AzureTableWalEntity>(filter, select: ManifestExtentColumns, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            var start = ParseManifestRowKey(row.RowKey, out var packed);
            if (!packed)
            {
                continue;
            }

            if (start != startOffset)
            {
                return (start, here);
            }

            here = true;
        }

        return (-1L, here);
    }

    private static InvalidOperationException CreateOverlapException(
        string treeId,
        int shardIndex,
        long startOffset,
        long endOffsetInclusive,
        long otherStartOffset,
        bool inMotion) =>
        new($"Append batch for '{treeId}/{shardIndex}' covering offsets {startOffset}..{endOffsetInclusive} overlaps the batch "
            + $"starting at offset {otherStartOffset} ({(inMotion ? "in motion on this instance" : "already written")}); "
            + "a WAL offset must not be written twice.");
}
