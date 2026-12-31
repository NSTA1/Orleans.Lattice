using System.Buffers.Binary;
using System.Globalization;
using Azure.Data.Tables;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// The packed form of a batch (epic #7131): its manifest row carries the entries, so storing and
/// committing it is one transaction.
/// <para>
/// A batch confirmed only once it is committed (issue #7016) otherwise needs two transactions
/// one after the other, because its entry rows and its manifest row are in different partitions.
/// A packed batch is stored and committed, or neither, so recovery finds nothing half done. A
/// log can hold both forms in any order, for ever. Batches whose entries do not fit one column
/// keep their rows.
/// </para>
/// </summary>
public sealed partial class AzureTableWalStorageProvider
{
    /// <summary>
    /// What a packed manifest row's key ends with, after the start offset. It keeps the row in
    /// its place among the other manifest rows. v10.6.0 parses all that follows the prefix as a
    /// number, so it fails on the row; without the suffix it would find the batch partition
    /// empty and read on as if there had been nothing.
    /// </summary>
    internal const string PackedManifestRowKeySuffix = "i";

    /// <summary>The most one binary column holds, and so the most a packed batch takes.</summary>
    internal const int MaxPackedBatchBytes = 64 * 1024;

    /// <summary>Per entry: the stored length, and the compression tag.</summary>
    private const int PackedEntryHeaderBytes = sizeof(int) + 1;

    private static readonly string[] ManifestExtentColumns = [nameof(AzureTableWalEntity.RowKey), nameof(AzureTableWalEntity.Offset)];

    private readonly PackedWalBatchGate _packedGate = new();

    /// <summary>
    /// Overrides the gate: <see langword="true"/> packs, <see langword="false"/> never does, and
    /// <see langword="null"/>, the default, asks <see cref="PackedWalBatchGate"/>.
    /// </summary>
    internal bool? PackedBatchesForTesting { get; set; }

    /// <summary>
    /// Whether a new batch may take the packed form. Not while phase 2 is pipelined: that mode
    /// confirms an append before its commit, and a packed batch is not stored before it.
    /// </summary>
    private bool MayPack => !_options.PipelinePhaseTwoCommits && (PackedBatchesForTesting ?? _packedGate.IsOpen);

    /// <inheritdoc />
    void IWalStorageClusterBinding.BindCluster(IServiceProvider services) => _packedGate.Bind(services);

    /// <summary>The manifest row key of a packed batch that starts at <paramref name="startOffset"/>.</summary>
    internal static string BuildPackedManifestRowKey(long startOffset) => BuildManifestRowKey(startOffset) + PackedManifestRowKeySuffix;

    /// <summary>The start offset a manifest row key names, and which form the batch has.</summary>
    internal static long ParseManifestRowKey(string rowKey, out bool packed)
    {
        packed = rowKey.EndsWith(PackedManifestRowKeySuffix, StringComparison.Ordinal);
        var digits = rowKey.AsSpan(ManifestRowKeyPrefix.Length);
        return long.Parse(
            packed ? digits[..^PackedManifestRowKeySuffix.Length] : digits,
            NumberStyles.None,
            CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// The entries of <paramref name="entryRows"/> in one array, or <see langword="null"/> when
    /// they do not fit. The entry rows are the actions phase 1 would submit, in offset order.
    /// </summary>
    internal static byte[]? TryPack(IReadOnlyList<TableTransactionAction> entryRows)
    {
        var length = 0L;
        for (var i = 0; i < entryRows.Count; i++)
        {
            length += PackedEntryHeaderBytes + (((AzureTableWalEntity)entryRows[i].Entity).Payload?.Length ?? 0);
        }

        if (length > MaxPackedBatchBytes)
        {
            return null;
        }

        var packed = new byte[length];
        var at = 0;
        for (var i = 0; i < entryRows.Count; i++)
        {
            var entry = (AzureTableWalEntity)entryRows[i].Entity;
            var payload = entry.Payload ?? [];
            BinaryPrimitives.WriteInt32LittleEndian(packed.AsSpan(at), payload.Length);
            packed[at + sizeof(int)] = (byte)entry.Compression;
            payload.CopyTo(packed, at + PackedEntryHeaderBytes);
            at += PackedEntryHeaderBytes + payload.Length;
        }

        return packed;
    }

    /// <summary>
    /// The packed form of a batch, or <see langword="null"/> when its rows are to be stored.
    /// <paramref name="packHere"/> is what <see cref="ClaimOverlapFreeAsync"/> found at its start:
    /// a batch there decides the form, and an append that repeats it must take the same one.
    /// </summary>
    /// <exception cref="TimeoutException">A packed batch is at this start and this one does not fit that form, so it is another batch.</exception>
    private byte[]? PackOrRefuse(List<TableTransactionAction> entryRows, bool? packHere, string treeId, int shardIndex, long startOffset)
    {
        if (!(packHere ?? MayPack))
        {
            return null;
        }

        var packed = TryPack(entryRows);
        return packed is not null || packHere is null
            ? packed
            : throw new TimeoutException(
                $"Append batch for '{treeId}/{shardIndex}' at offset {startOffset} meets another batch that is committed there, so nothing "
                + "was written. The shard resyncs from storage; the write may be retried.");
    }

    /// <summary>
    /// The entries of a packed manifest row from <paramref name="firstOffset"/> on, at most
    /// <paramref name="cap"/>, as the entry rows the other form would have returned.
    /// </summary>
    /// <exception cref="InvalidDataException">The row does not hold exactly the entries its key and end offset name.</exception>
    internal static List<AzureTableWalEntity> Unpack(AzureTableWalEntity manifestRow, long startOffset, long firstOffset, int cap)
    {
        var packed = manifestRow.Payload ?? [];
        var entries = new List<AzureTableWalEntity>();
        var at = 0;
        var offset = startOffset;
        while (at < packed.Length)
        {
            var length = packed.Length - at < PackedEntryHeaderBytes ? -1 : BinaryPrimitives.ReadInt32LittleEndian(packed.AsSpan(at));
            if (length < 0 || length > packed.Length - at - PackedEntryHeaderBytes || offset > manifestRow.Offset)
            {
                throw CorruptPackedBatch(manifestRow);
            }

            if (offset >= firstOffset && entries.Count < cap)
            {
                entries.Add(new AzureTableWalEntity
                {
                    PartitionKey = manifestRow.PartitionKey,
                    RowKey = BuildEntryRowKey(offset),
                    Offset = offset,
                    Payload = packed.AsSpan(at + PackedEntryHeaderBytes, length).ToArray(),
                    Compression = packed[at + sizeof(int)],
                });
            }

            at += PackedEntryHeaderBytes + length;
            offset++;
        }

        return offset == manifestRow.Offset + 1 ? entries : throw CorruptPackedBatch(manifestRow);
    }

    private static InvalidDataException CorruptPackedBatch(AzureTableWalEntity manifestRow) =>
        new($"The packed WAL batch '{manifestRow.RowKey}' of partition '{manifestRow.PartitionKey}' does not hold the entries up to "
            + $"offset {manifestRow.Offset}; the row is corrupt.");

    /// <summary>
    /// The first offset a read may return once it has met a packed batch. Such a batch keeps the
    /// entries a trim has passed until all of it is trimmed, so the stored watermark is read, once
    /// per shard and provider instance, if this instance does not know one yet.
    /// </summary>
    private async ValueTask<long> ClampToStoredTrimWatermarkAsync(
        TableClient table,
        string manifestPartitionKey,
        long firstWantedOffset,
        CancellationToken cancellationToken)
    {
        if (!_trimWatermarks.ContainsKey(manifestPartitionKey))
        {
            NoteTrimWatermark(
                manifestPartitionKey,
                await ReadTrimWatermarkAsync(table, manifestPartitionKey, cancellationToken).ConfigureAwait(false));
        }

        return ClampToTrimWatermark(manifestPartitionKey, firstWantedOffset);
    }
}
