using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Globalization;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text;
using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Durable Azure Table Storage <see cref="IWalStorageProvider"/>. Uses
/// a two-phase per-batch / manifest schema for true
/// cross-batch partition-server parallelism.
/// <para>
/// <b>Schema.</b> Every <see cref="AppendBatchAsync"/> call lands in
/// its own batch partition keyed
/// <c>_b_|{treeId}|{shardIndex}|S{startOffset:D19}</c>; one row per
/// entry, row-key <c>E{offset:D19}</c>. Each shard also owns one
/// manifest partition keyed <c>_m_|{treeId}|{shardIndex}</c>; it holds
/// one row per committed batch (row-key <c>M{startOffset:D19}</c>,
/// Offset column = <c>endOffsetInclusive</c>) plus a single
/// <c>TAIL</c> row whose Offset column is the monotonic tail of the
/// shard. <see cref="GetHighestOffsetAsync"/> point-reads the TAIL
/// row; <see cref="ReadAsync"/> range-seeks the manifest partition from
/// the lowest batch start that can overlap the wanted offset and streams
/// the overlapping batches' entries.
/// </para>
/// <para>
/// <b>Atomicity (phase 1).</b> Every entry-row write for a batch is
/// committed in a single
/// <see cref="TableClient.SubmitTransactionAsync"/> against the batch
/// partition, so a batch is either fully durable or invisible. The
/// transaction holds up to <see cref="MaxEntriesPerBatch"/> add
/// actions; there is no per-batch HEAD sentinel because activation
/// reconciliation (stage 2c) derives <c>endOffsetInclusive</c> from a
/// <c>Top(1) DESC</c> query over the batch partition's entry rows.
/// </para>
/// <para>
/// <b>Atomicity (phase 2).</b> After phase 1 commits, the provider
/// hands off to a per-shard <see cref="PhaseTwoWorker"/>. The worker
/// drains pending commits in strict <c>startOffset</c> order and
/// coalesces up to 49 manifest-row adds plus one <c>TAIL</c> upsert
/// into a single phase-2 transaction. The strict-offset drain order
/// makes TAIL unconditionally monotonic regardless of phase-1
/// completion order, and the coalescing collapses N round-trips into
/// one under burst load. The v6.0.1 default
/// <see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
/// = <see langword="true"/> makes <see cref="AppendBatchAsync"/>
/// await the <i>previous</i> append's phase-2 task on the same
/// shard before returning - phase 2 of batch N runs in parallel with
/// phase 0+1 of batch N+1, halving the steady-state request-path
/// latency while preserving every durability and ordering invariant
/// the synchronous mode enforces (sticky failure still surfaces, just
/// on the next call; reconciliation still rolls forward any
/// phase-1-durable batch after a crash). Set the option to
/// <see langword="false"/> to restore the pre-v6.0.1 synchronous
/// shape where each <see cref="AppendBatchAsync"/> awaits its own
/// phase-2 commit (the rare host that needs failure-on-the-failing-
/// call semantics, or that runs against a single-writer backend
/// where overlapping writes contend rather than overlap).
/// </para>
/// <para>
/// <b>Capacity.</b> Azure Tables caps a single transaction at 100
/// actions and 4&#160;MiB. Phase 1 holds entry rows only (no HEAD
/// sentinel) and accepts up to <see cref="MaxEntriesPerBatch"/>
/// entries. Phase 2 deliberately holds up to 49 manifest-row adds plus the
/// shared TAIL upsert. Callers chunk larger logical batches upstream; the WAL
/// grain's <c>LatticeOptions.WalMaxPendingBatches</c> bounds concurrent batches,
/// not the row count of one batch.
/// </para>
/// <para>
/// <b>Thread safety.</b> Instances are safe for concurrent calls
/// across distinct partitions. Concurrent calls into the same shard
/// land in distinct batch partitions during phase 1 (no contention)
/// and serialise through the per-shard phase-2 worker for phase 2.
/// With the post-v6.2 default <c>WalMaxPendingBatches = 16</c>, up to
/// sixteen <see cref="AppendBatchAsync"/> calls can be in-flight per
/// shard; the worker's phase-2 coalescing window collapses
/// overlapping commits into one Azure-Tables transaction. A phase-1
/// failure on an earlier offset while a later offset has already
/// enqueued phase 2 will be caught by activation reconciliation
/// (stage 2c) and surfaced on next activation.
/// </para>
/// </summary>
public sealed partial class AzureTableWalStorageProvider : IWalStorageProvider, IAsyncDisposable
{
    /// <summary>
    /// Maximum number of <see cref="WalEntry"/> values that can be
    /// appended in a single <see cref="AppendBatchAsync"/> call. With
    /// the two-phase per-batch schema, phase 1 holds
    /// only entry rows - no per-batch HEAD sentinel - so the full
    /// 100-action Azure Tables transaction cap is available for
    /// entries.
    /// </summary>
    public const int MaxEntriesPerBatch = 100;

    /// <summary>
    /// Advertises <see cref="MaxEntriesPerBatch"/> so callers that assemble
    /// their own batches (the managed WAL move's copy loop) chunk to the
    /// transaction cap instead of tripping the per-call guard.
    /// </summary>
    public int MaxAppendBatchEntries => MaxEntriesPerBatch;

    /// <summary>
    /// Azure Table Storage is remote: a replay waits on table round trips, so
    /// an auto-sized replay gate admits the remote ceiling (issue #5957). This
    /// holds against Azurite too; a host co-located with it pins
    /// <c>LatticeOptions.WalMaterialiserMaxConcurrentReplays</c> to <c>0</c>.
    /// </summary>
    public bool IsRemote => true;

    /// <summary>
    /// Row-key prefix for entry rows. Sorts before <see cref="HeadRowKey"/>
    /// so a <see cref="Azure.Data.Tables.TableClient.QueryAsync{T}(System.Linq.Expressions.Expression{System.Func{T, bool}}, System.Nullable{int}, System.Collections.Generic.IEnumerable{string}, System.Threading.CancellationToken)"/> filtering on
    /// <c>RowKey ge 'E' and RowKey lt 'F'</c> returns only entries.
    /// </summary>
    internal const string EntryRowKeyPrefix = "E";

    /// <summary>
    /// Row-key reserved for a per-partition head-pointer sentinel. Phase 1
    /// writes entry rows only, so no row with this key is written; the
    /// key sorts after every entry row (because <c>'H' &gt; 'E'</c>), which
    /// keeps the entry-range query's upper bound tight either way.
    /// </summary>
    internal const string HeadRowKey = "HEAD";

    /// <summary>
    /// Per-batch partition prefix introduced by the per-batch partition
    /// + manifest schema. Every <see cref="AppendBatchAsync"/>
    /// call lands in its own partition keyed as
    /// <c>{BatchPartitionPrefix}|{treeId}|{shardIndex}|S{startOffset:D19}</c>,
    /// giving concurrent appends true partition-server parallelism on
    /// the Azure Tables side. The leading marker is the minimal three
    /// bytes (<c>_b_</c>) so the partition key stays compact on every
    /// row (each row carries a copy on the wire); a longer marker like
    /// <c>__batch__</c> would add ~6 bytes per row across an entire
    /// shard's storage and network surface. The marker also makes the
    /// namespace disjoint from the manifest namespace
    /// (<see cref="ManifestPartitionPrefix"/>).
    /// </summary>
    internal const string BatchPartitionPrefix = "_b_";

    /// <summary>
    /// Per-shard manifest partition prefix introduced by the per-batch
    /// partition + manifest schema. Each shard has
    /// exactly one manifest partition keyed as
    /// <c>{ManifestPartitionPrefix}|{treeId}|{shardIndex}</c>, holding
    /// one row per committed batch plus the
    /// <see cref="TailRowKey"/> pointer that
    /// <see cref="GetHighestOffsetAsync"/> point-reads. Same length /
    /// disjointness rationale as <see cref="BatchPartitionPrefix"/>.
    /// </summary>
    internal const string ManifestPartitionPrefix = "_m_";

    /// <summary>
    /// Per-batch row-key prefix for manifest rows. Each committed batch
    /// contributes one row with key
    /// <c>{ManifestRowKeyPrefix}{startOffset:D19}</c> in the shard's
    /// manifest partition; the row's <c>Offset</c> column carries
    /// <c>endOffsetInclusive</c>. The D19 width (long.MaxValue is 19
    /// digits) makes the row keys lexicographically equivalent to the
    /// numeric start-offset order, so a <c>RowKey</c> range query
    /// against the manifest partition returns the batches that overlap
    /// a requested window in ascending offset order.
    /// </summary>
    internal const string ManifestRowKeyPrefix = "M";

    /// <summary>
    /// Per-batch row-key prefix for the candidate-index row written
    /// during phase 0 of an append. The row sits in the shard's
    /// manifest partition (one C-row per in-flight batch, key
    /// <c>{CandidateRowKeyPrefix}{startOffset:D19}</c>, payload = the
    /// batch's <c>endOffsetInclusive</c>) so reconciliation can
    /// discover orphans with a single anchored
    /// <c>RowKey ge 'C' and RowKey lt 'D'</c> query against the
    /// manifest partition - no cross-partition scan over the shard's
    /// live batch partitions. Phase 2 deletes the C-row atomically
    /// with the M-row insert and TAIL upsert, so once a batch is
    /// committed no C-row remains; a non-empty C-row scan therefore
    /// returns exactly the set of phase-1-without-phase-2 orphans.
    /// The leading character <c>'C'</c> sorts before
    /// <see cref="ManifestRowKeyPrefix"/> (<c>'M'</c>) and
    /// <see cref="TailRowKey"/> (<c>'T'</c>) so every existing manifest
    /// range query (<c>RowKey ge 'M' and RowKey lt 'T'</c>) excludes
    /// C-rows without modification.
    /// </summary>
    internal const string CandidateRowKeyPrefix = "C";

    /// <summary>
    /// Exclusive upper bound matching <see cref="CandidateRowKeyPrefix"/>.
    /// Used by reconciliation's anchored range query against the
    /// manifest partition: <c>RowKey ge 'C' and RowKey lt 'D'</c>
    /// returns the shard's outstanding C-rows in ascending
    /// start-offset order.
    /// </summary>
    internal const string CandidateRowKeyExclusiveUpperBound = "D";

    /// <summary>
    /// Row-key for the shard's tail pointer. Stored in the manifest
    /// partition; its <c>Offset</c> column holds the maximum committed
    /// <c>endOffsetInclusive</c> across every batch in the shard. The
    /// row sorts after every manifest entry row (because <c>'T' &gt;
    /// 'M'</c>), matching the
    /// <c>'HEAD' &gt; 'E'</c> convention from the per-batch schema and
    /// letting a manifest-range query use a tight upper bound that
    /// excludes the tail row.
    /// </summary>
    internal const string TailRowKey = "TAIL";

    private const int MaxTransactionActions = 100;

    /// <summary>
    /// Process-wide cache of percent-encoded tree-id segments. The
    /// percent-encoding of a tree id is a pure function of the input
    /// string and the same id is hashed on every <see cref="AppendBatchAsync"/>,
    /// <see cref="ReadAsync"/>, <see cref="TrimAsync"/>,
    /// <see cref="GetHighestOffsetAsync"/>, and
    /// <see cref="GetLowestOffsetAsync"/> call into the provider - i.e.
    /// on every WAL operation. Caching the encoded form here saves a
    /// per-call <c>Encoding.UTF8.GetBytes</c> byte-array and a
    /// <c>StringBuilder</c> chararray allocation on each
    /// <see cref="BuildBatchPartitionKey"/> / <see cref="BuildManifestPartitionKey"/>
    /// / <see cref="BuildPartitionKey"/> invocation. The cache is
    /// process-static (no per-instance state) because the encoded form
    /// is invariant; the dictionary is bounded by the active-tree
    /// set, which is naturally O(tens) in the canonical deployment.
    /// </summary>
    private static readonly ConcurrentDictionary<string, string> EncodedPartitionSegmentCache =
        new(StringComparer.Ordinal);

    private readonly AzureTableWalStorageOptions _options;
    private readonly Serializer<WalRecord> _serializer;
    private readonly IWalSaturationSignal? _saturationSignal;

    // Per-row payload compression seam. The dictionary is keyed by the
    // raw LatticeCompression byte tag so any algorithm found on a row's
    // Compression column - including a host-defined tag in [0x80, 0xFF] -
    // can be decompressed on read. _activeCompressor is the single
    // compressor selected by AzureTableWalStorageOptions.Compression and
    // is the only one consulted on the encode hot path; it is null only when
    // Compression is None (the default is Zstd). Mirrors the
    // FrozenDictionary-at-construction pattern in
    // OrleansBinaryReplicationBatchEncoder.
    private readonly FrozenDictionary<byte, ILatticeCompressor> _compressors;

    // Classifies a row from its routing prefix for the filtered read (issue
    // #3565); null when the provider was built without a serializer session pool.
    private readonly WalRecordRoutingReader? _routing;
    private readonly ILatticeCompressor? _activeCompressor;
    private readonly byte _activeCompressionTag;
    private readonly int _compressionMinPayloadBytes;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagPipelinePhaseTwo"/> tag
    /// bound to this provider instance's effective
    /// <see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
    /// setting. The provider is a singleton in DI so the value is
    /// fixed for the lifetime of the host; caching at construction
    /// time keeps the Phase A provider hot path allocation-free. The
    /// tag is emitted on <see cref="LatticeMetrics.ProviderCommitDuration"/>
    /// and <see cref="LatticeMetrics.ProviderRetryExhausted"/> so the
    /// attribution sweep can pivot between synchronous and pipelined
    /// (default) phase-2 modes in a single dashboard query.
    /// </summary>
    private readonly KeyValuePair<string, object?> _pipelinePhaseTwoTag;

    // Per-shard phase-2 workers, lazily created on first append for a
    // given (treeId, shardIndex). Each worker owns a single Task plus
    // a bounded SortedSet drain buffer; shards are bounded by Orleans
    // activation counts so the steady-state overhead is bounded by
    // the silo's active-shard set. Exposed as `internal` so the test
    // assembly can structurally pin the "one worker per (treeId,
    // shardIndex)" parallelism characteristic without reflection.
    internal readonly ConcurrentDictionary<string, PhaseTwoWorker> _phaseTwoWorkers =
        new(StringComparer.Ordinal);

    // Per-shard "previous batch's phase-2 task" slot, populated only
    // when AzureTableWalStorageOptions.PipelinePhaseTwoCommits is on.
    // AppendBatchAsync swaps the new batch's phase-2 task into the
    // slot atomically and awaits whatever was there before, so phase
    // 2 of batch N overlaps phase 0+1 of batch N+1 while still
    // surfacing N's failure on call N+1. Keyed by manifest partition
    // key (same key the worker dictionary uses) so the two
    // dictionaries align entry-for-entry without an extra lookup.
    // Internal so the test assembly can introspect the slot's
    // identity-based swap behaviour without reflection.
    internal readonly ConcurrentDictionary<string, Task> _pipelinedPhaseTwoTasks =
        new(StringComparer.Ordinal);

    // Per-shard count of AppendBatchAsync / AppendEncodedBatchAsync
    // calls in motion, plus the lock that serialises ReconcileAsync
    // against itself. ReconcileAsync drains the count (and the shard's
    // phase-2 worker) before it scans, so it never mistakes a live
    // batch for an orphan (#3348). Keyed by manifest partition key.
    internal readonly ConcurrentDictionary<string, WalShardActivity> _shardActivity =
        new(StringComparer.Ordinal);

    private TableClient? _tableClient;
    private int _tableInitialised;
    private int _disposed;

    private readonly SemaphoreSlim _initLock = new(1, 1);

    /// <summary>
    /// Initialises the provider with the supplied options and Orleans
    /// serializer. Resolved from DI in the standard registration path
    /// (<see cref="LatticeAzureTableServiceCollectionExtensions.AddAzureTableWalStorage"/>);
    /// tests construct it directly with a serializer pulled from
    /// <c>new ServiceCollection().AddSerializer().BuildServiceProvider()</c>.
    /// <para>
    /// The <paramref name="saturationSignal"/> argument is optional
    /// (nullable). When non-<c>null</c> and
    /// <see cref="AzureTableWalStorageOptions.HonorSaturationSignal"/>
    /// is <see langword="true"/>, the provider attaches a
    /// <see cref="SaturationAwareRetryPolicy"/> to the
    /// constructed Azure SDK pipeline so the SDK's internal retry
    /// loop short-circuits on retries whenever the silo-scoped
    /// signal reports <see cref="WalSaturationState.Saturated"/>. A
    /// <see langword="null"/> signal (the historical single-node /
    /// unit-test deployment shape that does not call
    /// <c>AddLattice</c>) leaves the pipeline unchanged and the
    /// SDK's retry policy runs unmodified.
    /// </para>
    /// </summary>
    public AzureTableWalStorageProvider(
        IOptions<AzureTableWalStorageOptions> options,
        Serializer<WalRecord> serializer,
        IWalSaturationSignal? saturationSignal = null)
        : this(options, serializer, saturationSignal, compressors: null)
    {
    }

    /// <summary>
    /// Compression-aware constructor overload. Resolves the registered
    /// <see cref="ILatticeCompressor"/> sequence from DI and builds the
    /// per-tag dispatch dictionary used by the per-row payload
    /// compression path. The overload above, which takes no compressors,
    /// preserves the historical constructor shape; because
    /// <see cref="AzureTableWalStorageOptions.Compression"/> defaults to
    /// <see cref="LatticeCompression.Zstd"/>, a caller using it (or passing
    /// no matching compressor here) must set that option to
    /// <see cref="LatticeCompression.None"/>, or construction throws
    /// <see cref="InvalidOperationException"/>.
    /// </summary>
    public AzureTableWalStorageProvider(
        IOptions<AzureTableWalStorageOptions> options,
        Serializer<WalRecord> serializer,
        IWalSaturationSignal? saturationSignal,
        IEnumerable<ILatticeCompressor>? compressors)
        : this(options, serializer, saturationSignal, compressors, routing: null)
    {
    }

    /// <summary>
    /// The constructor <see cref="LatticeAzureTableServiceCollectionExtensions.AddAzureTableWalStorage"/>
    /// uses. <paramref name="routing"/> lets <see cref="ReadFilteredAsync"/>
    /// classify a row from its routing prefix without decoding it (issue
    /// #3565); a provider built through a public constructor, which has no
    /// serializer session pool to build one from, returns the same rows but
    /// decodes every one it examines.
    /// </summary>
    internal AzureTableWalStorageProvider(
        IOptions<AzureTableWalStorageOptions> options,
        Serializer<WalRecord> serializer,
        IWalSaturationSignal? saturationSignal,
        IEnumerable<ILatticeCompressor>? compressors,
        WalRecordRoutingReader? routing)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        _options = options.Value ?? throw new ArgumentException(
            $"{nameof(IOptions<AzureTableWalStorageOptions>)}.{nameof(IOptions<AzureTableWalStorageOptions>.Value)} returned null.",
            nameof(options));
        _serializer = serializer;
        _saturationSignal = saturationSignal;
        _routing = routing;
        _pipelinePhaseTwoTag = new KeyValuePair<string, object?>(
            LatticeMetrics.TagPipelinePhaseTwo,
            _options.PipelinePhaseTwoCommits);

        if (_options.CompressionMinPayloadBytes < 0)
        {
            throw new ArgumentOutOfRangeException(
                $"{nameof(options)}.{nameof(AzureTableWalStorageOptions.CompressionMinPayloadBytes)}",
                _options.CompressionMinPayloadBytes,
                "Compression minimum payload size must be non-negative.");
        }

        _compressors = BuildCompressorDictionary(compressors);
        _compressionMinPayloadBytes = _options.CompressionMinPayloadBytes;
        if (_options.Compression != LatticeCompression.None)
        {
            _activeCompressionTag = (byte)_options.Compression;
            if (!_compressors.TryGetValue(_activeCompressionTag, out var active))
            {
                throw new InvalidOperationException(
                    $"{nameof(AzureTableWalStorageOptions)}.{nameof(AzureTableWalStorageOptions.Compression)} is set to "
                    + $"{_options.Compression} (tag 0x{_activeCompressionTag:X2}) but no {nameof(ILatticeCompressor)} is registered "
                    + $"for that algorithm. Register one via AddLatticeCompressor (or rely on the AddAzureTableWalStorage default that "
                    + $"registers {nameof(ZstdLatticeCompressor)}) before enabling compression.");
            }
            _activeCompressor = active;
        }
    }

    /// <inheritdoc />
    public async Task AppendBatchAsync(
        string treeId,
        int shardIndex,
        IReadOnlyList<WalEntry> entries,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();
        ThrowIfDisposed();

        if (entries.Count == 0)
        {
            return;
        }

        if (entries.Count > MaxEntriesPerBatch)
        {
            throw new ArgumentException(
                $"Azure Table Storage caps a single transactional batch at {MaxTransactionActions} actions; "
                + $"the supplied batch of {entries.Count} entries exceeds the per-call limit of {MaxEntriesPerBatch}. Chunk the batch upstream before calling.",
                nameof(entries));
        }

        // Validate the supplied offsets are dense ahead of any I/O so a
        // misuse fails before consuming a transaction. The leading
        // offset must be non-negative; subsequent offsets must equal
        // entries[0].Offset + i. Validation runs ahead of mutation so a
        // rejected batch leaves observable state untouched.
        var firstOffset = entries[0].Offset;
        if (firstOffset < 0L)
        {
            throw new ArgumentException(
                $"Append batch for '{treeId}/{shardIndex}' starts at a negative offset ({firstOffset}); WAL offsets are non-negative dense integers.",
                nameof(entries));
        }

        ThrowIfBatchRunsPastTheLastOffset(treeId, shardIndex, firstOffset, entries.Count, nameof(entries));

        for (var i = 1; i < entries.Count; i++)
        {
            var expected = firstOffset + i;
            if (entries[i].Offset != expected)
            {
                throw new ArgumentException(
                    $"Append batch for '{treeId}/{shardIndex}' is not dense: entry {i} has offset {entries[i].Offset} but expected {expected}. "
                    + "Supplied offsets must equal entries[0].Offset + i for every i.",
                    nameof(entries));
            }
        }

        var endOffsetInclusive = firstOffset + entries.Count - 1;
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        var activity = GetShardActivity(manifestPartitionKey);

        // The append is in motion from before its claim (#6501): the claim
        // stage can await I/O, and an append its caller abandoned there can
        // still go on to land phase-1 rows. Reconciliation waits on this
        // tracker, so an append it cannot see must not be able to write.
        activity.Writes.Enter();

        // Claim the offsets before the first await so appends issued in
        // allocation order take the no-I/O path in that order.
        var claimed = activity.Fence.TryClaimAboveWritten(activity.Overlap, firstOffset, endOffsetInclusive, out var generation);
        try
        {
            var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
            if (!claimed)
            {
                generation = await ClaimOverlapFreeAsync(
                    table, activity, manifestPartitionKey, treeId, shardIndex, firstOffset, endOffsetInclusive, cancellationToken)
                    .ConfigureAwait(false);
                claimed = true;
            }

            await AppendClaimedBatchAsync(table, activity, manifestPartitionKey, treeId, shardIndex, entries, firstOffset, endOffsetInclusive, generation, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            if (claimed)
            {
                activity.Overlap.Release(firstOffset, endOffsetInclusive);
            }

            activity.Writes.Exit();
        }
    }

    private async Task AppendClaimedBatchAsync(
        TableClient table,
        WalShardActivity activity,
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        IReadOnlyList<WalEntry> entries,
        long firstOffset,
        long endOffsetInclusive,
        long generation,
        CancellationToken cancellationToken)
    {
        var eliminateCandidateRow = _options.EliminateCandidateRowOnHotPath;

        // Phase 0 (parallel with phase 1): stamp a candidate-row in
        // the shard's manifest partition so reconciliation can
        // discover this batch with a single anchored RowKey range
        // query if the silo crashes before phase 2 runs. Phase 2
        // deletes the C-row atomically with its M-row insert, so the
        // C-row's presence post-restart is the orphan signal.
        //
        // When EliminateCandidateRowOnHotPath is on, the C-row write
        // is skipped entirely and activation-time reconciliation
        // falls back to a cross-partition discovery scan that
        // enumerates batch partitions above TAIL. See
        // AzureTableWalStorageOptions.EliminateCandidateRowOnHotPath
        // for the soundness argument.
        //
        // The caller holds this append on activity.Writes for the whole
        // call, claim stage included (#6501).
        var candidateTask = eliminateCandidateRow
            ? Task.CompletedTask
            : WriteCandidateRowAsync(
                table, manifestPartitionKey, firstOffset, endOffsetInclusive, cancellationToken);

        // Phase 1: write the entry rows into the batch's own partition
        // in a single transaction. Each batch hits a distinct Azure
        // Tables partition server so concurrent batches against the
        // same shard get true parallelism.
        var batchPartitionKey = BuildBatchPartitionKey(treeId, shardIndex, firstOffset);
        var phaseOneActions = new List<TableTransactionAction>(entries.Count);
        EncodeEntriesForBatch(batchPartitionKey, entries, phaseOneActions, out var compressionStats);
        var phaseOneTask = SubmitPhaseOneAsync(table, phaseOneActions, treeId, shardIndex, cancellationToken);

        // Await both before enqueueing phase 2 so a failure in either
        // surfaces synchronously to the caller and the worker never
        // sees a phase-2 commit whose phase 1 or phase 0 didn't land.
        // A candidate-row write still running when phase 1 faults is
        // awaited too, so the tracker never releases while it can land.
        await AwaitPhaseZeroAndOneAsync(activity, candidateTask, phaseOneTask, firstOffset, endOffsetInclusive).ConfigureAwait(false);

        // The phase-1 rows have landed, so the batch's payload bytes are
        // now durable; attribute the compression savings to the tree.
        RecordWalCompressionMetrics(treeId, in compressionStats);

        // Phase 2: hand the (startOffset, endOffsetInclusive) pair to
        // the per-shard worker. The worker batches up to 49 phase-2
        // commits (each contributing 1 C-delete + 1 M-insert action,
        // plus the shared TAIL upsert, fitting under the 100-action
        // Azure Tables transaction cap) into one manifest-partition
        // transaction in strict ascending start-offset order, then
        // upserts TAIL to the group's highest endOffsetInclusive.
        await AwaitPhaseTwoDispatchAsync(
            activity,
            DispatchPhaseTwoAsync(manifestPartitionKey, treeId, shardIndex, firstOffset, endOffsetInclusive, hasCandidateRow: !eliminateCandidateRow, compressionStats.StoredBytes, generation, cancellationToken),
            firstOffset,
            endOffsetInclusive).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task AppendEncodedBatchAsync(
        string treeId,
        int shardIndex,
        ReadOnlyMemory<ArraySegment<byte>> encodedEntries,
        ReadOnlyMemory<long> offsets,
        IWalRecordEncoder encoder,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(encoder);
        cancellationToken.ThrowIfCancellationRequested();
        ThrowIfDisposed();

        if (encodedEntries.Length != offsets.Length)
        {
            throw new ArgumentException(
                $"Encoded segment count ({encodedEntries.Length}) does not match offset count ({offsets.Length}); the two sequences must be parallel.",
                nameof(encodedEntries));
        }

        if (encodedEntries.Length == 0)
        {
            return;
        }

        if (encodedEntries.Length > MaxEntriesPerBatch)
        {
            throw new ArgumentException(
                $"Azure Table Storage caps a single transactional batch at {MaxTransactionActions} actions; "
                + $"the supplied batch of {encodedEntries.Length} entries exceeds the per-call limit of {MaxEntriesPerBatch}. Chunk the batch upstream before calling.",
                nameof(encodedEntries));
        }

        // Validate dense offsets and materialise the transaction actions
        // in a synchronous helper so the ref-struct `Span<T>` locals do
        // not need to be preserved across the `await` boundary below.
        ValidateDenseOffsets(treeId, shardIndex, offsets.Span);

        var firstOffset = offsets.Span[0];
        var endOffsetInclusive = firstOffset + offsets.Length - 1;
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        var activity = GetShardActivity(manifestPartitionKey);

        // In motion from before the claim, and claimed before the first
        // await; see AppendBatchAsync.
        activity.Writes.Enter();
        var claimed = activity.Fence.TryClaimAboveWritten(activity.Overlap, firstOffset, endOffsetInclusive, out var generation);
        try
        {
            var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
            if (!claimed)
            {
                generation = await ClaimOverlapFreeAsync(
                    table, activity, manifestPartitionKey, treeId, shardIndex, firstOffset, endOffsetInclusive, cancellationToken)
                    .ConfigureAwait(false);
                claimed = true;
            }

            await AppendClaimedEncodedBatchAsync(table, activity, manifestPartitionKey, treeId, shardIndex, encodedEntries, offsets, firstOffset, endOffsetInclusive, generation, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            if (claimed)
            {
                activity.Overlap.Release(firstOffset, endOffsetInclusive);
            }

            activity.Writes.Exit();
        }
    }

    private async Task AppendClaimedEncodedBatchAsync(
        TableClient table,
        WalShardActivity activity,
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        ReadOnlyMemory<ArraySegment<byte>> encodedEntries,
        ReadOnlyMemory<long> offsets,
        long firstOffset,
        long endOffsetInclusive,
        long generation,
        CancellationToken cancellationToken)
    {
        var batchPartitionKey = BuildBatchPartitionKey(treeId, shardIndex, firstOffset);
        var phaseOneActions = BuildEncodedBatchActions(batchPartitionKey, encodedEntries.Span, offsets.Span, out var compressionStats);

        // Phase 0 / phase 1 / phase 2 split mirrors AppendBatchAsync;
        // see the comments there for the parallelism, candidate-row,
        // and monotonic-TAIL rationale.
        // The caller holds this append on activity.Writes for the whole
        // call, claim stage included (#6501).
        var eliminateCandidateRow = _options.EliminateCandidateRowOnHotPath;
        var candidateTask = eliminateCandidateRow
            ? Task.CompletedTask
            : WriteCandidateRowAsync(
                table, manifestPartitionKey, firstOffset, endOffsetInclusive, cancellationToken);
        var phaseOneTask = SubmitPhaseOneAsync(table, phaseOneActions, treeId, shardIndex, cancellationToken);
        await AwaitPhaseZeroAndOneAsync(activity, candidateTask, phaseOneTask, firstOffset, endOffsetInclusive).ConfigureAwait(false);

        RecordWalCompressionMetrics(treeId, in compressionStats);

        await AwaitPhaseTwoDispatchAsync(
            activity,
            DispatchPhaseTwoAsync(manifestPartitionKey, treeId, shardIndex, firstOffset, endOffsetInclusive, hasCandidateRow: !eliminateCandidateRow, compressionStats.StoredBytes, generation, cancellationToken),
            firstOffset,
            endOffsetInclusive).ConfigureAwait(false);
    }

    /// <summary>
    /// Awaits the phase-2 dispatch of a batch whose phase-1 entry rows have landed and,
    /// when it faults, records the batch with the shard's failed batches before
    /// rethrowing (issue #6663). Under pipelined phase 2 the dispatch enqueues this
    /// batch's commit and then awaits the previous batch's, so a flush deadline that
    /// cancels that wait - or a predecessor's fault - surfaces a failure while this
    /// batch's rows are durable and its commit may never land. Unrecorded, the shard's
    /// resync reissues those offsets with different content, the reissue collides with
    /// the rows (409 EntityAlreadyExists), and the reclaim of an uncommitted occupant
    /// (#6537), which accepts only a recorded failed batch, refuses it, so the shard
    /// latches a sticky failure. Recording is safe when the queued commit later lands:
    /// the reclaim and the reconciliation both keep a batch whose manifest row exists,
    /// and the reconciliation waits for outstanding commits before it scans. Only the
    /// fault path does any work.
    /// </summary>
    internal static async Task AwaitPhaseTwoDispatchAsync(
        WalShardActivity activity,
        Task dispatch,
        long firstOffset,
        long endOffsetInclusive)
    {
        try
        {
            await dispatch.ConfigureAwait(false);
        }
        catch (Exception)
        {
            activity.FailedBatches.Add(firstOffset, endOffsetInclusive);
            throw;
        }
    }

    /// <summary>
    /// Awaits <see cref="AwaitBothAsync"/> and, when it faults although the phase-1
    /// transaction committed, records the batch with the shard's failed batches
    /// before rethrowing (issue #6587). The append surfaces a fault, so phase 2 is
    /// never enqueued and the batch's entry rows are durable with no manifest row.
    /// Unrecorded, the WAL shard's resync can reissue their offsets with different
    /// content, the reissue collides with those rows (409 EntityAlreadyExists), and
    /// neither the replay proof nor the reclaim of an uncommitted occupant (#6537),
    /// which accepts only a recorded failed batch, can clear it. Recorded, the
    /// reconciliation reclaims the rows, and a reissue that collides first reclaims
    /// them itself. A candidate-row write cancelled by the flush deadline after
    /// phase 1 landed is the common case. A phase-1 transaction that was itself
    /// cancelled, timed out, or failed with a fault that leaves its outcome open is
    /// recorded too (issue #6669): its rows may be durable, and the unknown-outcome
    /// settle records the batch only once its probe settles, which a reissue at the
    /// same offsets can outrun. Only the fault path does any work.
    /// </summary>
    internal static async Task AwaitPhaseZeroAndOneAsync(
        WalShardActivity activity,
        Task candidateTask,
        Task phaseOneTask,
        long firstOffset,
        long endOffsetInclusive)
    {
        try
        {
            await AwaitBothAsync(candidateTask, phaseOneTask).ConfigureAwait(false);
        }
        catch (Exception) when (PhaseOneMayHaveLanded(phaseOneTask))
        {
            activity.FailedBatches.Add(firstOffset, endOffsetInclusive);
            throw;
        }
    }

    /// <summary>
    /// Whether the completed phase-1 task <paramref name="phaseOneTask"/> leaves open
    /// that its entry rows are durable: it committed, was cancelled, or faulted with
    /// a fault that may have landed or carries an unknown-outcome mark. A definitive
    /// rejection, such as a non-replay 409, wrote nothing and returns false.
    /// </summary>
    internal static bool PhaseOneMayHaveLanded(Task phaseOneTask)
    {
        if (phaseOneTask.IsCompletedSuccessfully || phaseOneTask.IsCanceled)
        {
            return true;
        }

        if (!phaseOneTask.IsFaulted || phaseOneTask.Exception is not { } aggregate)
        {
            return false;
        }

        foreach (var fault in aggregate.InnerExceptions)
        {
            if (IsPhaseOneConflictRefusal(fault))
            {
                // The transaction was refused outright: the rows at its offsets are
                // not this batch's, so recording them as its failed batch would let a
                // reclaim delete rows this instance never wrote (#5799, #6689).
                continue;
            }

            if (fault is OperationCanceledException or TimeoutException
                || MayHaveLanded(fault)
                || WalAppendOutcomeUnknown.Find(fault) is not null)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Awaits the phase-0 candidate-row write and the phase-1 entry
    /// transaction, surfacing the candidate-row fault first as before,
    /// but never returning while either is still running.
    /// </summary>
    internal static async Task AwaitBothAsync(Task candidateTask, Task phaseOneTask)
    {
        try
        {
            await candidateTask.ConfigureAwait(false);
        }
        catch (Exception candidateFault)
        {
            try
            {
                await phaseOneTask.ConfigureAwait(false);
            }
            catch (Exception phaseOneFault)
            {
                // The candidate-row fault is the one surfaced, so it carries the
                // phase-1 batch's unknown outcome, if any, to the WAL shard (#6116).
                if (WalAppendOutcomeUnknown.Find(phaseOneFault) is { } unknown)
                {
                    WalAppendOutcomeUnknown.Mark(
                        candidateFault, unknown.Settled, unknown.Attempts, unknown.ClientAbandonedAttempts);
                }
            }

            throw;
        }

        await phaseOneTask.ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the per-shard write-activity record for
    /// <paramref name="manifestPartitionKey"/>, creating it on first use.
    /// </summary>
    internal WalShardActivity GetShardActivity(string manifestPartitionKey) =>
        _shardActivity.TryGetValue(manifestPartitionKey, out var existing)
            ? existing
            : _shardActivity.GetOrAdd(manifestPartitionKey, static _ => new WalShardActivity());

    /// <summary>
    /// Submits a phase-1 transaction against the batch partition and
    /// records the wall-clock duration on
    /// <see cref="LatticeMetrics.ProviderCommitDuration"/>. Surfacing
    /// a retry exhaustion failure also emits
    /// <see cref="LatticeMetrics.ProviderRetryExhausted"/> with the
    /// HTTP status string so dashboards can attribute throttling /
    /// 429 / 5xx storms to the affected shard.
    /// <para>
    /// A <c>409 EntityAlreadyExists</c> is treated specially: the SDK
    /// retry pipeline can resend a batch whose first attempt already
    /// committed server-side but whose response was lost, so the resend
    /// collides with the durable rows. When the resident rows are proven
    /// byte-identical to this batch (see
    /// <see cref="IsIdempotentPhaseOneReplayAsync"/>) the call is resolved
    /// as a success and counted on
    /// <see cref="LatticeMetrics.ProviderIdempotentReplays"/> instead of
    /// <see cref="LatticeMetrics.ProviderRetryExhausted"/>, so an
    /// already-durable write neither fails the caller nor escalates the
    /// WAL saturation classifier. A 409 against the rows of an earlier batch
    /// at the same start that this instance recorded as its own failed batch
    /// and that never committed (no manifest row) reclaims those rows and
    /// resubmits once (<see cref="TryReclaimUncommittedOccupantAsync"/>,
    /// #6537); any other 409 - including one against an uncommitted batch
    /// another writer may still have in motion (#5799) - is never touched and
    /// surfaces as a retryable <see cref="TimeoutException"/> carrying the 409
    /// (<see cref="PhaseOneConflictRefusal"/>, issue #6689), so the shard's
    /// resync from storage decides the occupant's fate.
    /// </para>
    /// Internal (callers in <see cref="AppendBatchAsync"/> and
    /// <see cref="AppendEncodedBatchAsync"/> share a single timed
    /// path; also driven directly by the idempotent-replay regression
    /// test against a substituted <see cref="TableClient"/>).
    /// </summary>
    internal async Task SubmitPhaseOneAsync(
        TableClient table,
        IReadOnlyList<TableTransactionAction> actions,
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId);
        var tenantTag = LatticeTenantLabel.ForTree(treeId);
        var shardTag = new KeyValuePair<string, object?>(LatticeMetrics.TagShard, shardIndex);
        var startTicks = Stopwatch.GetTimestamp();

        // Stamp the per-batch idempotency sentinel onto the first entry row
        // before submitting. The hash covers the whole batch's canonical
        // content, so reading this single row back on a 409 proves both that
        // the batch is durable (atomic transaction => first row present =>
        // all rows present) and which batch's bytes are durable, in O(1).
        StampPhaseOneBatchSentinel(actions);

        var maxRetries = Math.Max(0, _options.PhaseOneTransientRetryMaxAttempts);
        var transientAttempt = 0;
        var clientAbandonedAttempts = 0;
        var reclaimedDivergentOccupant = false;

        try
        {
            while (true)
            {
                try
                {
                    await table.SubmitTransactionAsync(actions, cancellationToken).ConfigureAwait(false);
                    return;
                }
                catch (RequestFailedException rfe) when (rfe.Status == EntityAlreadyExistsStatusCode)
                {
                    // Idempotent-replay resolution. The Azure Tables SDK retry
                    // pipeline (or our own offset-preserving retry below) can
                    // resend a phase-1 batch whose first attempt already
                    // committed server-side but whose response was lost (a
                    // socket / read timeout under CPU or network pressure).
                    // The resend then collides with the rows the first attempt
                    // durably wrote and the service returns 409
                    // EntityAlreadyExists. Because a WAL batch partition is
                    // keyed by (treeId, shardIndex, firstOffset), a 409 here
                    // is either such a replay (the prior write is already
                    // durable, so the batch is a no-op success) or the rows of
                    // an earlier batch at the same start that never committed:
                    // an append that failed, was abandoned, or was refused
                    // leaves its phase-1 rows behind without a manifest row,
                    // and once the shard's writer re-reads TAIL it reissues
                    // those offsets with different content (#6537). We prove a
                    // replay by reading the resident batch-sentinel row back
                    // and confirming its hash + entry count match what this
                    // call tried to write (an O(1) proof that the whole batch
                    // committed byte-identically). Otherwise, an occupant this
                    // instance recorded as its own failed batch and that has no
                    // manifest row is uncommitted garbage nothing can read, so
                    // its rows are reclaimed and the batch resubmitted, at most
                    // once; a foreign occupant is refused (#5799). An occupant that is committed - or whose
                    // state cannot be read - is a genuine offset collision /
                    // upstream corruption, so we surface the original failure
                    // loudly rather than masking it. This mirrors the
                    // candidate row's long-standing Upsert(Replace) idempotency
                    // (see WriteCandidateRowAsync) which the phase-1 entry rows
                    // previously lacked. The single reclaim bound means this
                    // loop cannot spin on a genuine collision.
                    bool isReplay;
                    try
                    {
                        isReplay = await IsIdempotentPhaseOneReplayAsync(table, actions, cancellationToken).ConfigureAwait(false);
                    }
                    catch (RequestFailedException)
                    {
                        // The verification read-back itself failed transiently, so we
                        // cannot prove the 409 was an idempotent replay. Fall through
                        // as "not a replay" and surface the original conflict as a
                        // refusal rather than masking it.
                        isReplay = false;
                    }

                    if (!isReplay
                        && !reclaimedDivergentOccupant
                        && await TryReclaimUncommittedOccupantAsync(table, actions, treeId, shardIndex, cancellationToken).ConfigureAwait(false))
                    {
                        // The occupant was never committed, so nothing can read it;
                        // its rows are gone and this batch is resubmitted once.
                        reclaimedDivergentOccupant = true;
                        continue;
                    }

                    if (!isReplay)
                    {
                        LatticeMetrics.ProviderRetryExhausted.Add(
                            1,
                            new System.Diagnostics.TagList
                            {
                                treeTag,
                                shardTag,
                                LatticeMetrics.PhasePhase1Tag,
                                new KeyValuePair<string, object?>(LatticeMetrics.TagStatus, ResolveProviderStatusTag(rfe)),
                                tenantTag,
                            });

                        // Rows this batch did not write occupy its offsets: a batch an
                        // earlier attempt of the shard left behind, or one another writer
                        // still has in motion. They are never touched (#5799), and the
                        // shard's resync from storage decides the occupant's fate, so the
                        // collision is a retryable refusal rather than a terminal 409
                        // that every waiting append on the shard inherits (issue #6689).
                        throw PhaseOneConflictRefusal(rfe, treeId, shardIndex);
                    }

                    // Proven idempotent replay: the write is already durable.
                    // Record it on its own counter so dashboards can see
                    // lost-response retries without conflating them with genuine
                    // provider failures, and - critically - so the WAL
                    // saturation classifier (which escalates on
                    // ProviderRetryExhausted) is not driven to Saturated by a
                    // write that actually succeeded.
                    LatticeMetrics.ProviderIdempotentReplays.Add(
                        1,
                        new System.Diagnostics.TagList
                        {
                            treeTag,
                            shardTag,
                            LatticeMetrics.PhasePhase1Tag,
                            tenantTag,
                        });
                    return;
                }
                catch (Exception ex) when (
                    transientAttempt < maxRetries
                    && !cancellationToken.IsCancellationRequested
                    && IsTransientPhaseOneFault(ex))
                {
                    // Offset-preserving transient retry (#824). A phase-1
                    // transaction that faults transiently (timeout / 408 / 429
                    // / 5xx / non-shutdown network cancel) may or may not have
                    // become durable, but phase-2 has not run. Surfacing it to
                    // the shard would latch a sticky failure and resync
                    // _nextOffset to the phase-2 TAIL, which is blind to the
                    // just-written, still-uncommitted phase-1 rows above it;
                    // the shard would then re-coalesce different mutations and
                    // re-drive divergent content onto those occupied offsets,
                    // producing an unprovable 409 conflict storm. Instead we
                    // resubmit the BYTE-IDENTICAL batch at the SAME offsets: if
                    // the prior attempt was durable the resubmit 409s and the
                    // O(1) proof above resolves it as a success; if not, the
                    // resubmit commits. Either way offsets + content are
                    // preserved, so the shard never faults and the storm cannot
                    // ignite. Jittered backoff desynchronises co-firing shards.
                    transientAttempt++;
                    if (IsClientAbandonment(ex))
                    {
                        clientAbandonedAttempts++;
                    }

                    LatticeMetrics.ProviderPhaseOneTransientRetries.Add(
                        1,
                        new System.Diagnostics.TagList
                        {
                            treeTag,
                            shardTag,
                            LatticeMetrics.PhasePhase1Tag,
                            tenantTag,
                        });
                    var delay = ComputePhaseOneTransientRetryDelay(transientAttempt);
                    if (delay > TimeSpan.Zero)
                    {
                        try
                        {
                            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException cancelled)
                        {
                            // The attempt just retried may still land (issue #6116).
                            MarkPhaseOneOutcomeUnknown(
                                cancelled, table, actions, treeId, shardIndex, transientAttempt, clientAbandonedAttempts);
                            throw;
                        }
                    }
                }
                catch (Exception ex)
                {
                    LatticeMetrics.ProviderRetryExhausted.Add(
                        1,
                        new System.Diagnostics.TagList
                        {
                            treeTag,
                            shardTag,
                            LatticeMetrics.PhasePhase1Tag,
                            new KeyValuePair<string, object?>(LatticeMetrics.TagStatus, ResolveProviderStatusTag(ex)),
                            tenantTag,
                        });

                    // An earlier attempt retried in place, or this one, may still
                    // commit on the service after the fault surfaces (issue #6116),
                    // so the fault is reported as an unknown outcome the WAL shard
                    // fences until it settles. A non-replay 409 never reaches here:
                    // rows resident at those keys mean this batch can never land.
                    if (transientAttempt > 0 || MayHaveLanded(ex))
                    {
                        MarkPhaseOneOutcomeUnknown(
                            ex,
                            table,
                            actions,
                            treeId,
                            shardIndex,
                            attempts: transientAttempt + 1,
                            clientAbandonedAttempts: clientAbandonedAttempts + (IsClientAbandonment(ex) ? 1 : 0));
                    }

                    throw;
                }
            }
        }
        finally
        {
            var elapsedMs = Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds;
            // The pipeline-phase2 tag is identical for every call from
            // this provider instance (the option is read once at
            // construction), so the four-tag overload stays allocation-
            // free and the dashboards can still pivot the per-phase
            // duration series between sync and pipelined modes in a
            // single query.
            LatticeMetrics.ProviderCommitDuration.Record(
                elapsedMs,
                new System.Diagnostics.TagList
                {
                    treeTag,
                    shardTag,
                    LatticeMetrics.PhasePhase1Tag,
                    _pipelinePhaseTwoTag,
                    tenantTag,
                });
        }
    }

    /// <summary>
    /// Classifies whether a phase-1 <see cref="TableClient.SubmitTransactionAsync"/> fault is
    /// <i>transient</i> - i.e. safe to resolve by resubmitting the byte-identical batch at the
    /// same offsets (see <see cref="AzureTableWalStorageOptions.PhaseOneTransientRetryMaxAttempts"/>).
    /// A timeout, a non-shutdown network cancellation, or a 408 / 429 / 5xx (including the
    /// <c>OperationTimedOut</c> / <c>ServerBusy</c> table error codes) is transient; everything
    /// else - notably a non-replay 409, which is handled by its own catch - is not. The caller's
    /// catch filter additionally excludes the silo's own drain
    /// <see cref="CancellationToken"/> so a shutdown is never mistaken for a transient fault.
    /// </summary>
    private static bool IsTransientPhaseOneFault(Exception ex)
    {
        switch (ex)
        {
            // A cancellation reaching here is not the caller's drain token (the
            // catch filter excludes that), so it is a per-attempt network / SDK
            // timeout surfaced as a cancellation - retryable in place.
            case OperationCanceledException:
            case TimeoutException:
                return true;
            // TableTransactionFailedException derives from RequestFailedException,
            // so this arm also covers a transient batch-transaction fault.
            case RequestFailedException rfe:
                return rfe.Status is 408 or 429 or 500 or 502 or 503 or 504
                    || string.Equals(rfe.ErrorCode, "OperationTimedOut", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(rfe.ErrorCode, "ServerBusy", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(rfe.ErrorCode, "Timeout", StringComparison.OrdinalIgnoreCase);
            default:
                return false;
        }
    }

    /// <summary>
    /// Computes the jittered backoff before phase-1 transient retry <paramref name="attempt"/>
    /// (1-based): a uniform random value in <c>[0, BaseDelay * attempt)</c>, capped at
    /// <see cref="AzureTableWalStorageOptions.DefaultPhaseOneTransientRetryMaxDelay"/>. The jitter
    /// desynchronises the re-drive paths of multiple hot shards so they do not retry in lockstep.
    /// </summary>
    private TimeSpan ComputePhaseOneTransientRetryDelay(int attempt)
    {
        var baseDelay = _options.PhaseOneTransientRetryBaseDelay;
        if (baseDelay <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        var ceilingMs = Math.Min(
            baseDelay.TotalMilliseconds * attempt,
            AzureTableWalStorageOptions.DefaultPhaseOneTransientRetryMaxDelay.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * ceilingMs);
    }

    /// <summary>
    /// HTTP status code Azure Table Storage returns for a transactional
    /// batch (or single-entity insert) whose target row already exists.
    /// </summary>
    internal const int EntityAlreadyExistsStatusCode = 409;

    /// <summary>
    /// The retryable refusal surfaced when a phase-1 transaction collides with rows
    /// that are neither a proven replay of this batch nor a reclaimable failed batch
    /// of this instance (issue #6689). The transaction is atomic, so nothing was
    /// written and the occupant is untouched (#5799); the shard's resync decides the
    /// occupant's fate. The original <c>409</c> is the inner exception.
    /// </summary>
    internal static TimeoutException PhaseOneConflictRefusal(RequestFailedException conflict, string treeId, int shardIndex) =>
        new(
            $"Phase-1 append for tree '{treeId}' shard {shardIndex} collided with resident rows that are neither a "
            + "replay of this batch nor this instance's reclaimable failed batch, so nothing was written. The shard "
            + "resyncs from storage, which decides the occupant's outcome; the write may be retried (issue #6689).",
            conflict);

    /// <summary>
    /// Whether <paramref name="fault"/> is a <see cref="PhaseOneConflictRefusal"/>: a
    /// refused phase-1 transaction that wrote nothing.
    /// </summary>
    internal static bool IsPhaseOneConflictRefusal(Exception fault) =>
        fault is TimeoutException { InnerException: RequestFailedException { Status: EntityAlreadyExistsStatusCode } };

    /// <summary>
    /// HTTP status code Azure Table Storage returns when a point-read
    /// targets a row that does not exist.
    /// </summary>
    private const int EntityNotFoundStatusCode = 404;

    /// <summary>
    /// Reclaims the phase-1 rows of an earlier, never-committed batch that
    /// occupies the same start offset as the batch this call is writing
    /// (#6537). An append that failed, was abandoned, or was refused leaves
    /// its phase-1 entry rows durable with no manifest row; reconcile only
    /// reclaims recorded failed batches at or below the resulting TAIL, so once
    /// the shard's writer re-reads TAIL and reissues those offsets with
    /// different content the new phase-1 insert collides with garbage nothing
    /// can ever read.
    /// <para>
    /// The occupant is reclaimed only when it is provably this instance's own
    /// and uncommitted: its start is recorded in this instance's failed-batch
    /// set (an unrecorded occupant may be another writer's batch still in
    /// motion, which must be refused, #5799), the manifest row for its start
    /// is absent, no phase-2 commit this instance has accepted and not yet
    /// settled covers the occupant's offsets, and any abandoned submit in
    /// flight on the shard, which could still record it, has settled first.
    /// Commits for other
    /// offsets do not block the reclaim: under pipelined phase 2 one is almost
    /// always in flight, and blocking on them left every reissue to 409 (#6543).
    /// The caller holds the exclusive overlap claim on the
    /// range, so no other append on this instance targets the same start.
    /// A transient read or delete fault is retried a bounded number of times
    /// (#6683); a persistent fault is not proof, so it yields
    /// <see langword="false"/> and the caller surfaces the original conflict.
    /// </para>
    /// Internal so the regression test can drive it against a substituted
    /// <see cref="TableClient"/> without standing up Azurite.
    /// </summary>
    /// <returns><see langword="true"/> when the occupant's rows were deleted
    /// and the batch can be resubmitted.</returns>
    internal async Task<bool> TryReclaimUncommittedOccupantAsync(
        TableClient table,
        IReadOnlyList<TableTransactionAction> actions,
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        if (actions.Count == 0 || actions[0].Entity is not AzureTableWalEntity first)
        {
            return false;
        }

        var lastOffset = actions[^1].Entity is AzureTableWalEntity last ? last.Offset : -1L;
        return await TryReclaimRecordedFailedBatchAsync(table, treeId, shardIndex, first.Offset, lastOffset, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes the entry rows of the batch starting at
    /// <paramref name="occupantStart"/> when it is provably this instance's own,
    /// uncommitted, failed batch: recorded in the shard's failed-batch set, with
    /// no manifest row and no accepted local phase-2 commit over its offsets.
    /// It first waits for any abandoned submit on the shard to settle, and
    /// retries a transient read or delete fault up to
    /// <see cref="MaxReclaimAttempts"/> times (#6683). Shared by the same-start
    /// reissue path (<see cref="TryReclaimUncommittedOccupantAsync"/>, #6537) and
    /// the different-start overlap path (#6677). The caller must hold an
    /// overlap claim overlapping the occupant's offsets.
    /// </summary>
    /// <param name="table">The WAL table.</param>
    /// <param name="treeId">The tree id.</param>
    /// <param name="shardIndex">The shard index.</param>
    /// <param name="occupantStart">The start offset of the occupying batch.</param>
    /// <param name="occupantEndHint">A known lower bound on the occupant's end offset, or <c>-1</c>.</param>
    /// <param name="cancellationToken">Cancels the reads and deletes.</param>
    /// <returns><see langword="true"/> when the occupant's rows were deleted.</returns>
    internal async Task<bool> TryReclaimRecordedFailedBatchAsync(
        TableClient table,
        string treeId,
        int shardIndex,
        long occupantStart,
        long occupantEndHint,
        CancellationToken cancellationToken)
    {
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        _phaseTwoWorkers.TryGetValue(manifestPartitionKey, out var worker);
        if (worker is not null && worker.AbandonedSubmits.Active != 0)
        {
            // An abandoned submit carries no range and can still land M-rows, so
            // wait for it to settle, as the reconciliation does, and let the
            // manifest read below decide. Refusing instead left the reissue
            // latched on a 409 under storage brownout (issue #6683).
            await worker.AbandonedSubmits.WhenIdleAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        // Ownership: only rows this instance wrote and whose commit it saw fail are
        // reclaimable. Any other uncommitted occupant may be a batch another
        // writer still has in motion, so it is refused (issue #5799).
        var failedBatches = GetShardActivity(manifestPartitionKey).FailedBatches;
        if (!failedBatches.TryRemove(occupantStart, out var recordedEnd))
        {
            return false;
        }

        // Only a local commit over the occupant's own offsets could still record
        // it. Commits for unrelated offsets are always in flight under pipelined
        // phase 2, so refusing on any of them refused every reissue (#6543).
        var occupantEnd = Math.Max(recordedEnd, occupantEndHint);
        if (worker is not null && worker.HasAcceptedRangeOverlapping(occupantStart, occupantEnd))
        {
            failedBatches.Add(occupantStart, recordedEnd);
            return false;
        }

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var manifest = await TryReadEntityAsync(
                    table,
                    manifestPartitionKey,
                    BuildManifestRowKey(occupantStart),
                    cancellationToken).ConfigureAwait(false);
                if (manifest is not null)
                {
                    // The occupant is committed: a genuine offset collision. Reconcile
                    // keeps the committed batch, so the record is simply retired.
                    return false;
                }

                var filter =
                    $"PartitionKey eq '{Escape(BuildBatchPartitionKey(treeId, shardIndex, occupantStart))}' and RowKey ge '{EntryRowKeyPrefix}' and RowKey lt 'F'";
                await DeletePartitionInChunksAsync(table, filter, cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (RequestFailedException ex)
                when (attempt < MaxReclaimAttempts && MayHaveLanded(ex) && !cancellationToken.IsCancellationRequested)
            {
                // A transient fault on the read or the delete proves nothing either
                // way; both are idempotent, so retry rather than surface the 409 as
                // a sticky failure (issue #6683).
            }
            catch (RequestFailedException)
            {
                failedBatches.Add(occupantStart, recordedEnd);
                return false;
            }
            catch (OperationCanceledException)
            {
                failedBatches.Add(occupantStart, recordedEnd);
                throw;
            }
        }
    }

    /// <summary>
    /// Bound on the manifest-read-and-delete attempts
    /// <see cref="TryReclaimRecordedFailedBatchAsync"/> makes when a transient
    /// storage fault interrupts it (issue #6683).
    /// </summary>
    internal const int MaxReclaimAttempts = 3;

    /// <summary>
    /// Decides whether a <c>409 EntityAlreadyExists</c> surfaced by a
    /// phase-1 <see cref="TableClient.SubmitTransactionAsync"/> is an
    /// idempotent replay of an already-durable batch (the SDK resent a
    /// batch whose first attempt committed but whose response was lost)
    /// rather than a genuine offset collision.
    /// <para>
    /// <b>O(1) fast path.</b> A phase-1 batch commits in a single Azure
    /// Table transaction, so it is atomic all-or-nothing within the
    /// partition: if its first entry row is durable, every row is. That
    /// first row carries a <see cref="AzureTableWalEntity.BatchHash"/> over
    /// the whole batch's canonical content plus the batch's
    /// <see cref="AzureTableWalEntity.BatchEntryCount"/>. Reading back just
    /// that one row and confirming the resident hash + count equal the hash
    /// + count of the batch this call tried to write proves the entire batch
    /// committed byte-identically - with a single point-read instead of one
    /// read per entry. Any divergent payload anywhere in the batch changes
    /// the hash and is therefore still detected; a different batch length is
    /// caught by the count even under a (cryptographically negligible) hash
    /// collision.
    /// </para>
    /// <para>
    /// <b>Legacy fallback.</b> A resident first row written before the
    /// sentinel columns existed decodes <see cref="AzureTableWalEntity.BatchHash"/>
    /// to <see langword="null"/>. Such a row cannot be proven via the hash,
    /// so the guard falls back to the original per-entry read-back for that
    /// batch only (a transient cost during a rolling upgrade). New writes
    /// always carry the sentinel and take the O(1) path.
    /// </para>
    /// A first row that is absent, a hash/count mismatch, a payload
    /// mismatch, or an action of an unexpected shape all yield
    /// <see langword="false"/> so the caller treats the conflict as unproven
    /// (reclaiming it only if it is this instance's recorded failed batch,
    /// otherwise refusing it). A transient read fault propagates as a
    /// <see cref="RequestFailedException"/> to the caller, which cannot then
    /// prove the 409 was an idempotent replay and so treats it the same way
    /// rather than masking it.
    /// Internal so the regression test can drive it against a substituted
    /// <see cref="TableClient"/> without standing up Azurite.
    /// </summary>
    internal static async Task<bool> IsIdempotentPhaseOneReplayAsync(
        TableClient table,
        IReadOnlyList<TableTransactionAction> actions,
        CancellationToken cancellationToken)
    {
        if (actions.Count == 0)
        {
            // An empty batch can never have produced a 409; fail safe.
            return false;
        }

        if (actions[0].Entity is not AzureTableWalEntity expectedFirst)
        {
            // The first action's entity is not the WAL entity shape, so we
            // cannot prove a replay; fail safe.
            return false;
        }

        AzureTableWalEntity residentFirst;
        try
        {
            var response = await table.GetEntityAsync<AzureTableWalEntity>(
                expectedFirst.PartitionKey,
                expectedFirst.RowKey,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            residentFirst = response.Value;
        }
        catch (RequestFailedException rfe) when (rfe.Status == EntityNotFoundStatusCode)
        {
            // The batch's first row is absent. Because phase-1 commits
            // atomically, an absent first row means this exact batch is not
            // durable, so the 409 was not a clean replay of it.
            return false;
        }

        var expectedHash = ComputePhaseOneBatchHash(actions);

        if (residentFirst.BatchHash is null)
        {
            // Legacy row written before the sentinel columns existed: fall
            // back to the original per-entry byte-identity read-back for this
            // batch only.
            return await IsIdempotentPhaseOneReplayByFullReadbackAsync(table, actions, cancellationToken).ConfigureAwait(false);
        }

        // O(1) proof: the resident first row carries a sentinel. The batch is
        // an idempotent replay iff its entry count, its whole-batch hash, and
        // the first entry's own payload all match.
        return residentFirst.BatchEntryCount == actions.Count
            && ((ReadOnlySpan<byte>)residentFirst.BatchHash).SequenceEqual(expectedHash)
            && PhaseOneEntityPayloadMatches(expectedFirst, residentFirst);
    }

    /// <summary>
    /// Legacy per-entry read-back used only when a resident first row lacks
    /// the <see cref="AzureTableWalEntity.BatchHash"/> sentinel (a row
    /// written before the column existed, observable during a rolling
    /// upgrade). Reads every row the batch tried to add back and returns
    /// <see langword="true"/> only when each is present and byte-identical.
    /// Any absent row, any payload mismatch, or any action of an unexpected
    /// shape yields <see langword="false"/>. A transient read fault
    /// propagates to the caller, which treats it as "not a proven replay".
    /// </summary>
    private static async Task<bool> IsIdempotentPhaseOneReplayByFullReadbackAsync(
        TableClient table,
        IReadOnlyList<TableTransactionAction> actions,
        CancellationToken cancellationToken)
    {
        for (var i = 0; i < actions.Count; i++)
        {
            if (actions[i].Entity is not AzureTableWalEntity expected)
            {
                return false;
            }

            AzureTableWalEntity resident;
            try
            {
                var response = await table.GetEntityAsync<AzureTableWalEntity>(
                    expected.PartitionKey,
                    expected.RowKey,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                resident = response.Value;
            }
            catch (RequestFailedException rfe) when (rfe.Status == EntityNotFoundStatusCode)
            {
                return false;
            }

            if (!PhaseOneEntityPayloadMatches(expected, resident))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Stamps the per-batch idempotency sentinel
    /// (<see cref="AzureTableWalEntity.BatchHash"/> and
    /// <see cref="AzureTableWalEntity.BatchEntryCount"/>) onto the first
    /// entry row of a phase-1 batch immediately before it is submitted. The
    /// hash is computed over the whole batch's canonical content so the
    /// 409 idempotent-replay guard can prove the entire batch durable from a
    /// single read of this one row. A no-op for an empty batch or an action
    /// whose first entity is not the WAL entity shape (the bench-only
    /// in-process encode path never reaches Azure, so it is unaffected).
    /// Internal so the regression test can drive the same stamping the
    /// production submit path applies.
    /// </summary>
    internal static void StampPhaseOneBatchSentinel(IReadOnlyList<TableTransactionAction> actions)
    {
        if (actions.Count == 0 || actions[0].Entity is not AzureTableWalEntity first)
        {
            return;
        }

        first.BatchHash = ComputePhaseOneBatchHash(actions);
        first.BatchEntryCount = actions.Count;
    }

    /// <summary>
    /// Computes an XxHash128 fingerprint over a phase-1 batch's
    /// canonical content: the entry count followed by, for every entry in
    /// order, its offset, compression tag, and payload bytes (with an
    /// explicit null/length marker so a null payload cannot alias a
    /// zero-length one). The hash deliberately excludes the
    /// <see cref="AzureTableWalEntity.BatchHash"/> /
    /// <see cref="AzureTableWalEntity.BatchEntryCount"/> sentinel columns
    /// (which are stamped <i>after</i> hashing) and the partition/row keys
    /// (which are a deterministic function of the offsets already hashed).
    /// Two batches with identical hashes therefore carry identical entry
    /// payloads in identical order, so a resident row's matching hash proves
    /// an idempotent replay rather than a divergent collision. The guard is a
    /// non-adversarial accidental-divergence check under the single-writer,
    /// monotonic-offset WAL invariant (not a security boundary), so the
    /// 128-bit non-cryptographic XxHash128 - the same fingerprint primitive
    /// the core library uses for leaf/subtree projection digests - is used
    /// rather than a heavier cryptographic digest.
    /// </summary>
    internal static byte[] ComputePhaseOneBatchHash(IReadOnlyList<TableTransactionAction> actions)
    {
        var hash = new XxHash128();
        Span<byte> scratch = stackalloc byte[8];

        BinaryPrimitives.WriteInt32LittleEndian(scratch, actions.Count);
        hash.Append(scratch[..4]);

        for (var i = 0; i < actions.Count; i++)
        {
            if (actions[i].Entity is not AzureTableWalEntity entity)
            {
                // Mix a discriminator for a non-WAL action so the hash is
                // still well-defined; such a batch can never match a resident
                // WAL batch and will fail the replay check regardless.
                BinaryPrimitives.WriteInt64LittleEndian(scratch, -1L);
                hash.Append(scratch);
                continue;
            }

            BinaryPrimitives.WriteInt64LittleEndian(scratch, entity.Offset);
            hash.Append(scratch);
            BinaryPrimitives.WriteInt32LittleEndian(scratch, entity.Compression);
            hash.Append(scratch[..4]);

            if (entity.Payload is null)
            {
                BinaryPrimitives.WriteInt32LittleEndian(scratch, -1);
                hash.Append(scratch[..4]);
            }
            else
            {
                BinaryPrimitives.WriteInt32LittleEndian(scratch, entity.Payload.Length);
                hash.Append(scratch[..4]);
                hash.Append(entity.Payload);
            }
        }

        return hash.GetHashAndReset();
    }

    /// <summary>
    /// Returns <see langword="true"/> when a resident phase-1 entry row is
    /// byte-identical to the row a replayed batch tried to write - same
    /// offset, same compression tag, and same payload bytes (including the
    /// null-payload case). The comparison is what distinguishes an
    /// idempotent replay of an already-durable write from a genuine
    /// offset collision. Internal so the regression test can pin the
    /// comparison directly.
    /// </summary>
    internal static bool PhaseOneEntityPayloadMatches(AzureTableWalEntity expected, AzureTableWalEntity resident)
    {
        if (resident.Offset != expected.Offset || resident.Compression != expected.Compression)
        {
            return false;
        }

        return (expected.Payload, resident.Payload) switch
        {
            (null, null) => true,
            (not null, not null) => expected.Payload.AsSpan().SequenceEqual(resident.Payload),
            _ => false,
        };
    }

    /// <summary>
    /// Maps a provider exception to a low-cardinality
    /// <see cref="LatticeMetrics.TagStatus"/> tag value. The Azure
    /// Tables SDK surfaces transient and exhausted retries as
    /// <see cref="RequestFailedException"/>; everything else maps to
    /// the catch-all <c>unknown</c> bucket so the tag's cardinality
    /// stays bounded.
    /// </summary>
    private static string ResolveProviderStatusTag(Exception ex) => ex switch
    {
        RequestFailedException rfe => rfe.Status.ToString(CultureInfo.InvariantCulture),
        _ => "unknown",
    };

    /// <summary>
    /// Enqueues the phase-2 commit for the just-completed batch and
    /// awaits whichever phase-2 task the caller is supposed to block
    /// on per the configured durability mode.
    /// <para>
    /// <b>Synchronous mode (<see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
    /// is <see langword="false"/>).</b> Awaits the new batch's own
    /// phase-2 task, so a post-append <see cref="ReadAsync"/> and
    /// <see cref="GetHighestOffsetAsync"/> observe the new batch.
    /// </para>
    /// <para>
    /// <b>Pipelined mode (option <see langword="true"/>, the
    /// default).</b>
    /// Atomically swaps the new batch's phase-2 task into the
    /// per-shard slot and awaits whatever the slot held before.
    /// That previous task is the previous append's phase-2 commit
    /// on the same shard; once it lands, the current call returns,
    /// even though the current batch's phase-2 is still in flight.
    /// A failed phase-2 surfaces on the next
    /// <see cref="AppendBatchAsync"/> on the same shard (the worker's
    /// sticky-failure semantics still hold because <c>WalShardGrain</c>
    /// resyncs <c>_nextOffset</c> on observed failure exactly as in
    /// the synchronous mode). To guarantee surfacing even on a quiescent
    /// shard - the "last batch's phase-2 fault with no successor"
    /// gap - the slot occupant is also wired to
    /// <see cref="AzureTableWalStorageOptions.PipelinedPhaseTwoFaultHandler"/>
    /// via a one-shot continuation; see
    /// <see cref="AttachPipelinedFaultObserver(Task)"/>.
    /// </para>
    /// <para>
    /// <paramref name="cancellationToken"/> cancels only the current
    /// caller's wait on the predecessor's task (via
    /// <see cref="Task.WaitAsync(CancellationToken)"/>), never the
    /// predecessor's task itself - that task is shared state owned
    /// by the worker and any other observer (the next call, the
    /// fault-observer continuation, <see cref="DisposeAsync"/>) will
    /// continue to see it through to its terminal state.
    /// </para>
    /// </summary>
    private Task DispatchPhaseTwoAsync(
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        long firstOffset,
        long endOffsetInclusive,
        bool hasCandidateRow,
        long payloadBytes,
        long generation,
        CancellationToken cancellationToken)
    {
        var worker = GetOrCreatePhaseTwoWorker(treeId, shardIndex);
        var currentTask = worker.EnqueueAsync(firstOffset, endOffsetInclusive, hasCandidateRow, payloadBytes, generation);

        if (!_options.PipelinePhaseTwoCommits)
        {
            return cancellationToken.CanBeCanceled
                ? currentTask.WaitAsync(cancellationToken)
                : currentTask;
        }

        // The slot occupant must observe its own fault even if no
        // successor call ever arrives. AttachPipelinedFaultObserver
        // chains a one-shot continuation off currentTask before
        // currentTask enters the slot, so the configured handler
        // fires exactly once on fault regardless of who else awaits
        // the slot value (including DisposeAsync, which intentionally
        // swallows). The continuation runs on the thread pool with
        // ExecutionContext flow suppressed so it cannot re-enter the
        // request path or leak AsyncLocal state.
        var observed = AttachPipelinedFaultObserver(currentTask);
        return AwaitPreviousPipelinedAsync(manifestPartitionKey, observed, cancellationToken);
    }

    /// <summary>
    /// Wraps <paramref name="currentTask"/> with a one-shot
    /// fault-observation continuation routed to
    /// <see cref="AzureTableWalStorageOptions.PipelinedPhaseTwoFaultHandler"/>.
    /// The returned task is the same logical task the caller
    /// supplied; the continuation is fire-and-forget so it does not
    /// alter the task's settled value or timing relative to the
    /// pipelined slot's contract.
    /// <para>
    /// Returns <paramref name="currentTask"/> unchanged when no
    /// handler is configured, so the no-handler default path
    /// allocates nothing extra. When a handler is configured, the
    /// continuation is attached with
    /// <see cref="TaskContinuationOptions.OnlyOnFaulted"/> +
    /// <see cref="TaskContinuationOptions.ExecuteSynchronously"/>
    /// disabled, which queues to the thread pool only on fault and
    /// never on the success path.
    /// </para>
    /// <para>
    /// Internal so the test assembly can drive the helper directly
    /// without standing up Azurite.
    /// </para>
    /// </summary>
    internal Task AttachPipelinedFaultObserver(Task currentTask)
    {
        var handler = _options.PipelinedPhaseTwoFaultHandler;
        if (handler is null)
        {
            return currentTask;
        }

        // Suppress ExecutionContext so the continuation runs without
        // inheriting AsyncLocal state from the appending caller. The
        // continuation is shutdown-safe: it must not fault on its own
        // (handler exceptions are caught) and it accesses no captured
        // disposable state of the provider.
        using (ExecutionContext.SuppressFlow())
        {
            _ = currentTask.ContinueWith(
                static (t, state) =>
                {
                    var h = (Action<Exception>)state!;
                    var ex = t.Exception?.GetBaseException();
                    if (ex is null)
                    {
                        return;
                    }
                    try
                    {
                        h(ex);
                    }
                    catch
                    {
                        // The handler is for observability only; a
                        // throwing handler must not corrupt the
                        // pipeline's internal task graph.
                    }
                },
                handler,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.DenyChildAttach,
                TaskScheduler.Default);
        }

        return currentTask;
    }

    /// <summary>
    /// Exchanges the per-shard pipelined phase-2 task slot with
    /// <paramref name="currentTask"/> and awaits whatever was in the
    /// slot beforehand. Implemented as an explicit lock-free swap
    /// because <see cref="ConcurrentDictionary{TKey, TValue}"/> lacks
    /// an atomic exchange primitive that returns the previous value
    /// for an in-place update. Internal so the test assembly can
    /// pin the swap behaviour without driving the full append path.
    /// <para>
    /// <paramref name="cancellationToken"/> cancels only the wait on
    /// the predecessor task (via
    /// <see cref="Task.WaitAsync(CancellationToken)"/>), not the
    /// predecessor itself; the slot's task continues running and any
    /// other observer (next call, fault handler, dispose) will still
    /// see it through to its terminal state.
    /// </para>
    /// </summary>
    internal async Task AwaitPreviousPipelinedAsync(
        string manifestPartitionKey,
        Task currentTask,
        CancellationToken cancellationToken = default)
    {
        Task? previousTask;
        while (true)
        {
            if (_pipelinedPhaseTwoTasks.TryGetValue(manifestPartitionKey, out var existing))
            {
                if (_pipelinedPhaseTwoTasks.TryUpdate(manifestPartitionKey, currentTask, existing))
                {
                    previousTask = existing;
                    break;
                }
                // Lost the race; retry with the new comparand.
                continue;
            }

            if (_pipelinedPhaseTwoTasks.TryAdd(manifestPartitionKey, currentTask))
            {
                previousTask = null;
                break;
            }
            // Another thread added a slot between our TryGetValue
            // and TryAdd; retry the TryGetValue path.
        }

        if (previousTask is not null)
        {
            if (cancellationToken.CanBeCanceled)
            {
                await previousTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await previousTask.ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Awaits every phase-2 commit that is still in flight at the
    /// moment of the call, so that batches already accepted by
    /// <see cref="AppendBatchAsync"/> become observable to
    /// <see cref="ReadAsync"/>, <see cref="ReadEncodedAsync"/>, and
    /// <see cref="GetHighestOffsetAsync"/>. Read-your-writes on
    /// demand, without disposing the provider.
    /// <para>
    /// <b>Why this exists.</b> With
    /// <see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
    /// enabled (the default), <see cref="AppendBatchAsync"/> returns
    /// once the batch's phase 0+1 rows are durable and the
    /// <i>previous</i> batch's phase-2 commit has landed, so the
    /// returning batch's own manifest row and <c>TAIL</c> upsert may
    /// still be in flight. Manifest rows are what
    /// <see cref="ReadAsync"/> scans and what <c>TAIL</c> advertises,
    /// so the trailing batch on a shard is durable but not yet
    /// <i>visible</i> until its phase-2 commit lands. Callers that
    /// need a visibility barrier - a controlled hand-off, an
    /// operator-driven consistency probe, or a test asserting
    /// read-after-write - call this instead of guessing a delay or
    /// polling for the expected count.
    /// </para>
    /// <para>
    /// <b>Scope.</b> The drain covers the phase-2 tasks outstanding
    /// when the call snapshots the per-shard slots, across every
    /// shard this provider instance has appended to. Appends issued
    /// concurrently with (or after) the call are not waited on: the
    /// barrier is "everything appended before this call", which is
    /// the only barrier a single-writer-per-shard producer can
    /// meaningfully ask for.
    /// </para>
    /// <para>
    /// <b>Faults.</b> A faulted phase-2 commit is rethrown here
    /// rather than swallowed (which is what
    /// <see cref="DisposeAsync"/> does, being the terminal stage).
    /// The awaited tasks are deliberately left in their slots, so
    /// the existing sticky-failure contract is untouched: the next
    /// <see cref="AppendBatchAsync"/> on the shard still observes
    /// the same fault. When several shards faulted, the faults are
    /// aggregated so none is lost.
    /// </para>
    /// <para>
    /// When <see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
    /// is disabled, every append has already awaited its own phase-2
    /// commit, so no slot is ever occupied and this is a no-op.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">
    /// Cancels only the caller's wait, never the underlying phase-2
    /// commits - those are owned by the per-shard worker and remain
    /// observable to the next append and to
    /// <see cref="DisposeAsync"/>.
    /// </param>
    /// <exception cref="ObjectDisposedException">The provider has been disposed.</exception>
    public async Task FlushPhaseTwoAsync(CancellationToken cancellationToken)
    {
        ThrowIfDisposed();

        var pending = _pipelinedPhaseTwoTasks.Values.ToArray();
        if (pending.Length == 0)
        {
            return;
        }

        List<Exception>? faults = null;
        foreach (var task in pending)
        {
            try
            {
                if (cancellationToken.CanBeCanceled)
                {
                    await task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await task.ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // The caller's wait was cancelled, not the commit.
                // Surface cancellation directly; the remaining tasks
                // stay in their slots and are still observed by the
                // next append or by DisposeAsync.
                throw;
            }
            catch (Exception ex)
            {
                (faults ??= []).Add(ex);
            }
        }

        if (faults is null)
        {
            return;
        }

        if (faults.Count == 1)
        {
            ExceptionDispatchInfo.Capture(faults[0]).Throw();
        }

        throw new AggregateException(
            "One or more pipelined phase-2 commits faulted while flushing the Azure Table WAL provider.",
            faults);
    }

    /// <inheritdoc />
    /// <remarks>
    /// With <see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
    /// (the default) an append returns before its own phase-2 manifest commit,
    /// and <see cref="ReadAsync"/> / <see cref="ReadEncodedAsync"/> stream only
    /// batches the manifest records. This waits for the shard's phase-2 commits
    /// accepted before the call to settle, then for the shard's most recent
    /// pipelined commit, so a phase-2 fault that left a durable batch out of the
    /// manifest is rethrown rather than reported as visible. Unlike
    /// <see cref="FlushPhaseTwoAsync"/> it is scoped to one shard and does not
    /// wait on appends issued after the call. A shard this instance never
    /// appended to completes at once.
    /// </remarks>
    public async Task WaitForAppendVisibilityAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();
        ThrowIfDisposed();

        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        if (_phaseTwoWorkers.TryGetValue(manifestPartitionKey, out var worker))
        {
            await worker.WhenAcceptedCommitsSettledAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        if (_pipelinedPhaseTwoTasks.TryGetValue(manifestPartitionKey, out var latest))
        {
            await latest.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Writes one trim-candidate manifest row. The write is made idempotent
    /// via <see cref="TableUpdateMode.Replace"/> on the upsert so a
    /// retry inside the SDK does not surface as <c>EntityAlreadyExists</c>
    /// to the caller; the row's identity is fully determined by
    /// <c>(manifestPartitionKey, startOffset)</c> and its payload
    /// (<c>endOffsetInclusive</c>) is deterministic for a given
    /// <c>(startOffset, entries.Count)</c>.
    /// </summary>
    private static async Task WriteCandidateRowAsync(
        TableClient table,
        string manifestPartitionKey,
        long startOffset,
        long endOffsetInclusive,
        CancellationToken cancellationToken)
    {
        var entity = new AzureTableWalEntity
        {
            PartitionKey = manifestPartitionKey,
            RowKey = BuildCandidateRowKey(startOffset),
            Offset = endOffsetInclusive,
            Payload = null,
        };
        await table.UpsertEntityAsync(entity, TableUpdateMode.Replace, cancellationToken).ConfigureAwait(false);
    }

    private static void ValidateDenseOffsets(string treeId, int shardIndex, ReadOnlySpan<long> offsetSpan)
    {
        var firstOffset = offsetSpan[0];
        if (firstOffset < 0L)
        {
            throw new ArgumentException(
                $"Append batch for '{treeId}/{shardIndex}' starts at a negative offset ({firstOffset}); WAL offsets are non-negative dense integers.",
                "offsets");
        }

        ThrowIfBatchRunsPastTheLastOffset(treeId, shardIndex, firstOffset, offsetSpan.Length, "offsets");

        for (var i = 1; i < offsetSpan.Length; i++)
        {
            var expected = firstOffset + i;
            if (offsetSpan[i] != expected)
            {
                throw new ArgumentException(
                    $"Append batch for '{treeId}/{shardIndex}' is not dense: entry {i} has offset {offsetSpan[i]} but expected {expected}. "
                    + "Supplied offsets must equal offsets[0] + i for every i.",
                    "offsets");
            }
        }
    }

    /// <summary>
    /// Rejects a batch whose dense run would pass <see cref="long.MaxValue"/>.
    /// Without it, <c>firstOffset + i</c> wraps to a negative offset, so a batch
    /// that runs off the end of the offset space would pass the density check.
    /// </summary>
    private static void ThrowIfBatchRunsPastTheLastOffset(
        string treeId, int shardIndex, long firstOffset, int count, string paramName)
    {
        if (firstOffset > long.MaxValue - (count - 1))
        {
            throw new ArgumentException(
                $"Append batch for '{treeId}/{shardIndex}' of {count} entries starting at offset {firstOffset} would run past "
                + $"{long.MaxValue}, the largest a WAL offset can be.",
                paramName);
        }
    }

    internal List<TableTransactionAction> BuildEncodedBatchActions(
        string partitionKey,
        ReadOnlySpan<ArraySegment<byte>> segments,
        ReadOnlySpan<long> offsetSpan,
        out WalCompressionStats compressionStats)
    {
        var actions = new List<TableTransactionAction>(segments.Length);
        compressionStats = default;

        // Each segment is the already-encoded WalRecord bytes from the
        // shipper one-encode fast path - no re-encode. CompressPayload
        // either copies the segment into a freshly-owned byte[]
        // (uncompressed, tag None) or compresses it into a length-
        // prefixed byte[] (tag Zstd); either way the entity's Payload
        // field carries a stable reference, so the segment's underlying
        // array can be returned to the upstream pool once the producer's
        // batch completes. ReadEncodedAsync reverses any compression
        // before handing the segment back, so the shipper still observes
        // the verbatim encoded bytes.
        for (var i = 0; i < segments.Length; i++)
        {
            var segment = segments[i];
            var payload = CompressPayload(segment.AsSpan(), out var compressionTag);
            AccumulateCompressionStats(ref compressionStats, compressionTag, segment.Count, payload.Length);
            actions.Add(new TableTransactionAction(
                TableTransactionActionType.Add,
                new AzureTableWalEntity
                {
                    PartitionKey = partitionKey,
                    RowKey = BuildEntryRowKey(offsetSpan[i]),
                    Offset = offsetSpan[i],
                    Payload = payload,
                    Compression = compressionTag,
                }));
        }

        return actions;
    }

    /// <summary>
    /// Encodes <paramref name="entries"/> into <see cref="TableTransactionAction"/>
    /// add-actions appended onto <paramref name="actions"/>. Extracted from the
    /// <see cref="AppendBatchAsync"/> body so the per-entry encode hot path is
    /// callable from the bench host in-process without going through the Azure
    /// SDK transaction surface. Exposed <c>internal</c> for that single
    /// (bench-only) caller; production callers reach it through
    /// <see cref="AppendBatchAsync"/>.
    /// <para>
    /// A single <see cref="ArrayBufferWriter{T}"/> is allocated for the whole
    /// batch and reset between entries via <see cref="ArrayBufferWriter{T}.ResetWrittenCount"/>.
    /// The previous implementation allocated a fresh writer per entry; at the
    /// 99-entry transaction cap that materially dominated the encode-loop
    /// allocation profile (measured on the in-process WAL encode microbench).
    /// The shared writer's backing array is grown on demand as Orleans
    /// serialisation writes; subsequent entries reuse the grown capacity
    /// without reallocating until a payload exceeds the high-water mark.
    /// </para>
    /// </summary>
    internal void EncodeEntriesForBatch(
        string partitionKey,
        IReadOnlyList<WalEntry> entries,
        List<TableTransactionAction> actions) =>
        EncodeEntriesForBatch(partitionKey, entries, actions, out _);

    /// <summary>
    /// Encode overload that also reports per-batch compression accounting via
    /// <paramref name="compressionStats"/>. Its stored-byte total is recorded
    /// on the batch's manifest M-row so a shard's retained WAL footprint is
    /// summable in O(manifest-rows) without reading any entry payload, and its
    /// uncompressed total plus skip-reason buckets feed the compression-savings
    /// counters emitted once the batch's phase-1 rows land.
    /// </summary>
    internal void EncodeEntriesForBatch(
        string partitionKey,
        IReadOnlyList<WalEntry> entries,
        List<TableTransactionAction> actions,
        out WalCompressionStats compressionStats)
    {
        var writer = new ArrayBufferWriter<byte>();
        compressionStats = default;
        for (var i = 0; i < entries.Count; i++)
        {
            writer.ResetWrittenCount();
            var entity = BuildEntryEntity(partitionKey, entries[i], writer);
            actions.Add(new TableTransactionAction(TableTransactionActionType.Add, entity));
            // Account the bytes actually written to the row's Payload
            // column (the compressed length when compression applied) as
            // the stored total so the manifest M-row's PayloadBytes
            // reflects retained on-disk footprint, and the writer's pre-
            // compression WrittenCount as the uncompressed total.
            AccumulateCompressionStats(
                ref compressionStats, (byte)entity.Compression, writer.WrittenCount, entity.Payload?.Length ?? 0L);
        }
    }

    /// <inheritdoc />
    public IAsyncEnumerable<WalEntry> ReadAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        int maxEntries,
        CancellationToken cancellationToken)
    {
        return TranslateSaturatedReads(
            ReadCoreAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken),
            treeId ?? string.Empty,
            cancellationToken);
    }

    private async IAsyncEnumerable<WalEntry> ReadCoreAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        int maxEntries,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (maxEntries < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxEntries),
                maxEntries,
                "At least one entry must be requested per read.");
        }

        var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        var firstWantedOffset = ClampToTrimWatermark(manifestPartitionKey, Math.Max(0L, fromOffsetExclusive + 1L));

        // Walk the manifest partition in ascending start-offset order.
        // Each manifest row's RowKey suffix carries the batch's
        // startOffset; the Offset column carries endOffsetInclusive.
        // We need every batch where endOffsetInclusive >= firstWantedOffset.
        // The RowKey lower bound seeks past batches that cannot overlap,
        // and the Offset term drops the few that end before the wanted
        // offset; the rest are yielded in order, a few at a time
        // (QueryManifestRowsAsync).
        //
        // Each batch's rows are bracketed by `lt 'F'`, the whole E-prefix space:
        // every row in a batch partition is an entry row (no HEAD sentinel in the
        // per-batch schema). Batches are fetched ahead concurrently but consumed
        // in offset order (issue #5877).
        await foreach (var entity in ReadWindowRowsAsync(
            table,
            treeId,
            shardIndex,
            manifestPartitionKey,
            firstWantedOffset,
            long.MaxValue,
            "RowKey lt 'F'",
            maxEntries,
            cancellationToken).ConfigureAwait(false))
        {
            yield return new WalEntry
            {
                Offset = entity.Offset,
                Mutation = DeserialiseMutation(DecompressPayload(entity.Payload, (byte)entity.Compression)),
            };
        }
    }

    /// <summary>
    /// Bytes-shaped read override that hands the row <c>Payload</c>
    /// bytes back to the caller verbatim, skipping the
    /// <c>WalRecord</c> -&gt; <c>LatticeMutation</c> projection on
    /// the read path. Used by the shipper one-encode fast path to
    /// stream pre-encoded segments straight into the outbound framing
    /// encoder without an intermediate strongly-typed materialisation.
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under. Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree (not a tree shard index).</param>
    /// <param name="fromOffsetExclusive">Strict lower-bound offset; pass <c>-1</c> to read from the start of the log.</param>
    /// <param name="maxEntries">Maximum number of entries to yield; must be at least <c>1</c>.</param>
    /// <param name="encoder">Ignored on this override; the provider holds the encoded bytes verbatim. The argument is preserved on the signature to keep parity with the default fallback. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancellation token observed before the scan and between every yielded row.</param>
    public async Task<WalShardEncodedPage> ReadEncodedAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        int maxEntries,
        IWalRecordEncoder encoder,
        CancellationToken cancellationToken)
    {
        try
        {
            return await ReadEncodedCoreAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, encoder, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (SaturationAwareRetryPolicy.IsShortCircuit(ex))
        {
            throw SaturatedRead(treeId);
        }
    }

    private async Task<WalShardEncodedPage> ReadEncodedCoreAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        int maxEntries,
        IWalRecordEncoder encoder,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(encoder);
        if (maxEntries < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxEntries),
                maxEntries,
                "At least one entry must be requested per read.");
        }

        var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        var firstWantedOffset = ClampToTrimWatermark(manifestPartitionKey, Math.Max(0L, fromOffsetExclusive + 1L));

        // Accumulate the byte segments and offsets in parallel. For
        // uncompressed rows (the default) the segment wraps the row's
        // Payload array directly - one fewer allocation per entry than
        // the default fallback (which has to ToArray() the encoder's
        // WrittenSpan). For compressed rows DecompressPayload inflates
        // the row into a freshly-owned byte[] of the recovered encoded
        // bytes, restoring the verbatim segment the shipper expects. The
        // resulting arrays outlive the synchronous return of this method.
        var segments = new List<ArraySegment<byte>>(Math.Min(maxEntries, 256));
        var offsets = new List<long>(Math.Min(maxEntries, 256));
        await foreach (var manifestRow in QueryManifestRowsAsync(table, manifestPartitionKey, firstWantedOffset, maxEntries, cancellationToken)
            .ConfigureAwait(false))
        {
            if (segments.Count >= maxEntries)
            {
                break;
            }

            var startOffset = long.Parse(
                manifestRow.RowKey.AsSpan(ManifestRowKeyPrefix.Length),
                NumberStyles.None,
                CultureInfo.InvariantCulture);

            var batchPartitionKey = BuildBatchPartitionKey(treeId, shardIndex, startOffset);
            var batchLowerInclusiveRowKey = BuildEntryRowKey(Math.Max(firstWantedOffset, startOffset));
            var batchFilter =
                $"PartitionKey eq '{Escape(batchPartitionKey)}' and RowKey ge '{batchLowerInclusiveRowKey}' and RowKey lt 'F'";

            await foreach (var entity in table
                .QueryAsync<AzureTableWalEntity>(batchFilter, maxPerPage: Math.Min(maxEntries - segments.Count, 1000), cancellationToken: cancellationToken)
                .ConfigureAwait(false))
            {
                if (segments.Count >= maxEntries)
                {
                    break;
                }
                var payload = DecompressPayload(entity.Payload, (byte)entity.Compression) ?? Array.Empty<byte>();
                segments.Add(new ArraySegment<byte>(payload));
                offsets.Add(entity.Offset);
            }
        }

        var segmentsArray = segments.ToArray();
        var offsetsArray = offsets.ToArray();
        return new WalShardEncodedPage
        {
            EncodedEntries = segmentsArray,
            Offsets = offsetsArray,
            HighestOffsetInclusive = offsetsArray.Length == 0 ? -1L : offsetsArray[^1],
        };
    }

    /// <inheritdoc />
    /// <remarks>
    /// Returns the greater of the shard's persisted <c>TAIL</c> row
    /// and the contiguous run of phase-1-durable batches the live
    /// phase-2 worker has accepted above it, so an offset returned by
    /// a completed <see cref="AppendBatchAsync"/> is never reported
    /// back as though it did not exist.
    /// <para>
    /// Under
    /// <see cref="AzureTableWalStorageOptions.PipelinePhaseTwoCommits"/>
    /// (on by default) an append returns once its own phase 1 has
    /// committed and only the <i>predecessor's</i> phase 2 has
    /// landed, so <c>TAIL</c> alone lags by one batch per shard. The
    /// entries are nonetheless durable - phase 1 wrote their entry rows
    /// atomically - and activation-time
    /// reconciliation rolls exactly such contiguous batches forward,
    /// so folding in the worker's accepted ranges reports what
    /// recovery would keep rather than what the manifest happens to
    /// have caught up with.
    /// </para>
    /// <para>
    /// The walk starts at the persisted <c>TAIL</c> and stops at the
    /// first hole, so a batch whose lower neighbour is still in phase
    /// 1 is never reported - matching reconciliation, which rolls an
    /// orphan above a gap back rather than forward.
    /// </para>
    /// <para>
    /// The walk is anchored on the higher of the <c>TAIL</c> read and
    /// the <c>TAIL</c> the worker has itself committed. The read can go
    /// stale before the fold runs: a phase-2 commit landing in between
    /// prunes its batch from the accepted set, and a walk from the stale
    /// value would then stop short of that committed batch (issue #5466,
    /// where a WAL move's verification read the target one batch short).
    /// </para>
    /// <para>
    /// The fold degrades to the persisted value alone whenever this
    /// provider instance has no live worker for the shard - a fresh
    /// activation or another silo. With
    /// <c>PipelinePhaseTwoCommits = false</c> the worker is still live,
    /// but every append waits for its own phase 2, so the fold can add
    /// only batches whose appends have not yet returned. <c>TAIL</c>
    /// keeps its exact former meaning everywhere else, including on the
    /// <see cref="ReconcileAsync"/> path, which continues to read the
    /// persisted row and only the persisted row.
    /// </para>
    /// <para>
    /// <see cref="ReadAsync"/> and <see cref="ReadEncodedAsync"/> are
    /// unaffected: they stream entry rows through the manifest's
    /// <c>M</c> rows and still observe a not-yet-committed batch only
    /// after its phase 2 lands. Use
    /// <see cref="FlushPhaseTwoAsync"/> when a caller needs
    /// read-your-writes from those.
    /// </para>
    /// <para>
    /// Before reading <c>TAIL</c>, the call waits for every phase-2
    /// transaction this provider instance abandoned on its
    /// <see cref="AzureTableWalStorageOptions.PhaseTwoCommitTimeout"/>
    /// against the shard to reach a real outcome (#3458). Such a
    /// transaction can still land its manifest rows and <c>TAIL</c>
    /// after its callers were faulted; reading beneath it would hand the
    /// producer's post-failure resync an offset the transaction then
    /// writes. The wait is free when nothing was abandoned, and is
    /// bounded by the transport and by <paramref name="cancellationToken"/>.
    /// </para>
    /// </remarks>
    public async Task<long> GetHighestOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();

        try
        {
            var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
            var (_, highest) = await ReadHighestOffsetsAsync(table, treeId, shardIndex, cancellationToken).ConfigureAwait(false);
            return highest;
        }
        catch (RequestFailedException ex) when (SaturationAwareRetryPolicy.IsShortCircuit(ex))
        {
            throw SaturatedRead(treeId);
        }
    }

    /// <summary>
    /// Reads the shard's persisted <c>TAIL</c> and the highest offset
    /// <see cref="GetHighestOffsetAsync"/> reports, which folds this instance's
    /// accepted but not yet committed batches over it, from one read of the row.
    /// </summary>
    private async Task<(long PersistedTail, long Highest)> ReadHighestOffsetsAsync(
        TableClient table,
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);

        if (_phaseTwoWorkers.TryGetValue(manifestPartitionKey, out var fencedWorker))
        {
            await fencedWorker.AbandonedSubmits.WhenIdleAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        long persistedTail;
        ETag? tailETag = null;
        try
        {
            // Point-read the per-shard TAIL row. The phase-2 worker
            // upserts TAIL inside the same atomic transaction that
            // adds the M{startOffset} row, so observing TAIL = X means
            // every batch with endOffsetInclusive <= X is durably
            // recorded in the manifest.
            var response = await table.GetEntityAsync<AzureTableWalEntity>(
                manifestPartitionKey,
                TailRowKey,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            persistedTail = response.Value.Offset;
            tailETag = response.Value.ETag;
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            persistedTail = -1L;
        }

        // The commit fence (issue #5810) is filled from this read when it holds no ETag.
        var activity = GetShardActivity(manifestPartitionKey);
        activity.Fence.Fill(activity.Overlap, tailETag, persistedTail, writtenUpperBound: null);

        // Fold in the live worker's accepted ranges. The worker
        // dictionary is keyed by the same manifest partition key, so
        // this is one lookup and no extra round-trip. The worker
        // walks upward from the higher of the persisted value and its
        // own committed TAIL - the read above can already be stale
        // (#5466) - so the answer can never be dragged below TAIL.
        return (persistedTail, _phaseTwoWorkers.TryGetValue(manifestPartitionKey, out var worker)
            ? worker.ContiguousAcceptedEndOffsetInclusive(persistedTail)
            : persistedTail);
    }

    /// <inheritdoc />
    public async Task<long> GetLowestOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();

        try
        {
            return await GetLowestOffsetCoreAsync(treeId, shardIndex, cancellationToken).ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (SaturationAwareRetryPolicy.IsShortCircuit(ex))
        {
            throw SaturatedRead(treeId);
        }
    }

    private async Task<long> GetLowestOffsetCoreAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);

        // One Top(1) ascending scan of the manifest's M-rows. The row
        // key's D19 suffix sorts in numeric start-offset order so the
        // first match is the lowest committed batch start offset; that
        // batch's entry rows may have been partially trimmed, so the
        // live-low offset is the lowest extant entry-row offset inside
        // that batch partition - read it with a second Top(1).
        var manifestFilter =
            $"PartitionKey eq '{Escape(manifestPartitionKey)}' and RowKey ge '{ManifestRowKeyPrefix}' and RowKey lt '{TailRowKey}'";
        long batchStartOffset = -1L;
        await foreach (var page in table
            .QueryAsync<AzureTableWalEntity>(manifestFilter, maxPerPage: 1, cancellationToken: cancellationToken)
            .AsPages(pageSizeHint: 1)
            .ConfigureAwait(false))
        {
            if (page.Values.Count > 0)
            {
                batchStartOffset = long.Parse(
                    page.Values[0].RowKey.AsSpan(ManifestRowKeyPrefix.Length),
                    NumberStyles.None,
                    CultureInfo.InvariantCulture);
            }
            break;
        }

        if (batchStartOffset < 0L)
        {
            return -1L;
        }

        // Walk forward through manifest rows until we find one whose
        // batch partition still has entries (TrimAsync may have
        // deleted every entry in earlier batches but left the
        // manifest rows intact; the live-low offset must be sourced
        // from a non-empty batch).
        await foreach (var manifestRow in table
            .QueryAsync<AzureTableWalEntity>(manifestFilter, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            var startOffset = long.Parse(
                manifestRow.RowKey.AsSpan(ManifestRowKeyPrefix.Length),
                NumberStyles.None,
                CultureInfo.InvariantCulture);

            var batchPartitionKey = BuildBatchPartitionKey(treeId, shardIndex, startOffset);
            var entryFilter =
                $"PartitionKey eq '{Escape(batchPartitionKey)}' and RowKey ge '{EntryRowKeyPrefix}' and RowKey lt 'F'";
            await foreach (var entryPage in table
                .QueryAsync<AzureTableWalEntity>(entryFilter, maxPerPage: 1, cancellationToken: cancellationToken)
                .AsPages(pageSizeHint: 1)
                .ConfigureAwait(false))
            {
                if (entryPage.Values.Count > 0)
                {
                    return entryPage.Values[0].Offset;
                }
                break;
            }
        }

        return -1L;
    }

    /// <inheritdoc />
    public async Task<long> GetRetainedByteSizeAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();

        var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);

        // The figure is served from the shard's cached total while it is
        // fresh, as the contract recommends: the GC's occupancy sample and the
        // shard's own retained read each ask for it on every pass, and a full
        // manifest scan per call put the WAL table's request rate on the
        // critical path of every other read under load (issue #6762).
        var retained = GetShardActivity(manifestPartitionKey).Retained;
        if (retained.TryGet(WalShardRetainedBytes.MaxAge, out var cached))
        {
            return cached;
        }

        // Sum the PayloadBytes column across the shard's live manifest
        // M-rows. Trim deletes a fully-covered batch's M-row together
        // with its entry rows, so a summed M-row total tracks the
        // retained payload footprint within one batch's worth of slack
        // (the partially-trimmed boundary batch keeps its M-row and its
        // full PayloadBytes until it is itself fully trimmed). This is
        // the bounded over-report the interface contract permits for the
        // advisory uses of the figure, and it costs one ascending
        // manifest scan rather than reading any entry payload.
        var manifestFilter =
            $"PartitionKey eq '{Escape(manifestPartitionKey)}' and RowKey ge '{ManifestRowKeyPrefix}' and RowKey lt '{TailRowKey}'";

        var measurement = retained.BeginMeasure();
        var measureStartedAt = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            var total = await SumManifestPayloadBytesAsync(table, manifestFilter, cancellationToken).ConfigureAwait(false);
            retained.TryStore(measurement, total, measureStartedAt);
            return total;
        }
        catch (RequestFailedException ex) when (SaturationAwareRetryPolicy.IsShortCircuit(ex))
        {
            throw SaturatedRead(treeId);
        }
    }

    /// <summary>
    /// Sums the <c>PayloadBytes</c> column over the manifest rows
    /// <paramref name="manifestFilter"/> selects. Cancellation is checked on
    /// every row as well as handed to the query: a pageable that has already
    /// buffered its next page would otherwise run to the end of it, and a scan
    /// stopped part-way must throw rather than return the part it had summed,
    /// which a caller would read as a smaller - and wrong - retained figure
    /// (issue #6017).
    /// </summary>
    internal static async Task<long> SumManifestPayloadBytesAsync(
        TableClient table,
        string manifestFilter,
        CancellationToken cancellationToken)
    {
        long total = 0L;
        await foreach (var manifestRow in table
            .QueryAsync<AzureTableWalEntity>(manifestFilter, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            total += manifestRow.PayloadBytes;
        }

        cancellationToken.ThrowIfCancellationRequested();
        return total;
    }

    /// <inheritdoc />
    public async Task TrimAsync(
        string treeId,
        int shardIndex,
        long throughOffsetInclusive,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();

        if (throughOffsetInclusive < 0L)
        {
            return;
        }

        var table = await EnsureTableAsync(cancellationToken).ConfigureAwait(false);
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        try
        {
            await TrimShardRowsAsync(table, treeId, shardIndex, manifestPartitionKey, throughOffsetInclusive, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            // Rows may have been deleted even when the trim faulted part-way, so the
            // cached retained total is dropped either way (issue #6762).
            GetShardActivity(manifestPartitionKey).Retained.Invalidate();
        }
    }

    private async Task TrimShardRowsAsync(
        TableClient table,
        string treeId,
        int shardIndex,
        string manifestPartitionKey,
        long throughOffsetInclusive,
        CancellationToken cancellationToken)
    {
        // The watermark is durable before anything is deleted (issue #4621), so a
        // crash part-way through leaves it above entries that still exist, never
        // a deleted range below a stale watermark.
        // It covers only offsets that were ever committed: a trim past TAIL (a tree
        // discard, or long.MaxValue) deletes no batch above it.
        var (persistedTail, committedTail) = await ReadHighestOffsetsAsync(table, treeId, shardIndex, cancellationToken)
            .ConfigureAwait(false);
        var previousWatermark = -1L;
        if (Math.Min(throughOffsetInclusive, committedTail) is var mark and >= 0)
        {
            previousWatermark = await RaiseTrimWatermarkAsync(table, manifestPartitionKey, mark, cancellationToken).ConfigureAwait(false);
        }
        if (AfterTrimWatermarkRaisedForTesting is { } afterRaised)
        {
            await afterRaised().ConfigureAwait(false);
        }

        // Entry rows at or below the sweep mark are deleted by one key-range sweep
        // over the shard's batch partitions, which also reaches a partition no
        // manifest row names (issue #5810). The mark is capped at the persisted TAIL,
        // never the folded highest offset, which counts batches this instance has
        // accepted but not committed: those start above TAIL and are left alone.
        // A steady trim sweeps from the previous watermark's batch; about once per
        // TrimFullSweepInterval, at a jittered time, a trim sweeps from the first
        // partition instead.
        var sweepMark = Math.Min(throughOffsetInclusive, persistedTail);
        var sweptFrom = long.MaxValue;
        string? unexpectedRow = null;
        if (sweepMark >= 0L)
        {
            var full = IsFullSweepDue(manifestPartitionKey);
            var sweepStartedAt = System.Diagnostics.Stopwatch.GetTimestamp();
            // A batch holding an offset above the lower of the two marks starts at most
            // MaxEntriesPerBatch - 1 below it; everything wholly below was trimmed before.
            sweptFrom = full ? 0L : Math.Max(0L, Math.Min(previousWatermark, sweepMark) - MaxEntriesPerBatch + 1L);
            unexpectedRow = await SweepEntryRowsAsync(table, treeId, shardIndex, sweptFrom, sweepMark, cancellationToken)
                .ConfigureAwait(false);
            if (full)
            {
                NoteFullSweep(manifestPartitionKey, sweepStartedAt);
            }
        }

        // Walk manifest rows in ascending start-offset order. A batch that ends at
        // or before throughOffsetInclusive loses its manifest row once its entries
        // are gone. The sweep deleted them when the batch lies wholly inside its
        // range; otherwise - it ends above the sweep mark (committed above a TAIL a
        // racing writer lowered, #3348, or folded in by a trim through the highest
        // offset), or starts below a steady sweep's range (a crash part-way through
        // an earlier trim) - its whole partition is deleted here, as before.
        // TAIL is never moved back by trim.
        var manifestFilter =
            $"PartitionKey eq '{Escape(manifestPartitionKey)}' and RowKey ge '{ManifestRowKeyPrefix}' and RowKey lt '{TailRowKey}' and Offset le {throughOffsetInclusive.ToString(CultureInfo.InvariantCulture)}";

        var batchesFullyCovered = new List<(long Start, long End)>();
        await foreach (var manifestRow in table
            .QueryAsync<AzureTableWalEntity>(manifestFilter, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            var startOffset = long.Parse(
                manifestRow.RowKey.AsSpan(ManifestRowKeyPrefix.Length),
                NumberStyles.None,
                CultureInfo.InvariantCulture);
            batchesFullyCovered.Add((startOffset, manifestRow.Offset));
        }

        foreach (var (startOffset, endOffset) in batchesFullyCovered)
        {
            if (endOffset > sweepMark || startOffset < sweptFrom)
            {
                var batchPartitionKey = BuildBatchPartitionKey(treeId, shardIndex, startOffset);
                var entryFilter =
                    $"PartitionKey eq '{Escape(batchPartitionKey)}' and RowKey ge '{EntryRowKeyPrefix}' and RowKey lt 'F'";
                await DeletePartitionInChunksAsync(table, entryFilter, cancellationToken).ConfigureAwait(false);
            }

            // Delete the manifest row once the batch's entries are
            // gone. Order matters for crash safety: if we crashed
            // between entry-delete and manifest-delete, the manifest
            // row would point at an empty batch partition - benign,
            // the next read just yields zero entries from it. The
            // reverse order would leave entry rows live but
            // unreachable from the manifest.
            await table.DeleteEntityAsync(
                manifestPartitionKey,
                BuildManifestRowKey(startOffset),
                ETag.All,
                cancellationToken).ConfigureAwait(false);
        }

        // Boundary batch: the single batch whose startOffset <=
        // throughOffsetInclusive < endOffsetInclusive (batches are contiguous in
        // offset space). The sweep has already deleted its rows at or below the
        // sweep mark, so it is read only when the trim reaches past that mark.
        if (throughOffsetInclusive > sweepMark)
        {
            var boundaryFilter =
                $"PartitionKey eq '{Escape(manifestPartitionKey)}' and RowKey ge '{ManifestRowKeyPrefix}' and RowKey lt '{TailRowKey}' and Offset gt {throughOffsetInclusive.ToString(CultureInfo.InvariantCulture)}";
            await foreach (var manifestRow in table
                .QueryAsync<AzureTableWalEntity>(boundaryFilter, maxPerPage: 1, cancellationToken: cancellationToken)
                .ConfigureAwait(false))
            {
                var startOffset = long.Parse(
                    manifestRow.RowKey.AsSpan(ManifestRowKeyPrefix.Length),
                    NumberStyles.None,
                    CultureInfo.InvariantCulture);
                if (startOffset > throughOffsetInclusive)
                {
                    // The lowest still-extant manifest row already starts
                    // past the trim point; nothing to do for the boundary.
                    break;
                }

                var batchPartitionKey = BuildBatchPartitionKey(treeId, shardIndex, startOffset);
                var upperInclusiveRowKey = BuildEntryRowKey(throughOffsetInclusive);
                var entryFilter =
                    $"PartitionKey eq '{Escape(batchPartitionKey)}' and RowKey ge '{EntryRowKeyPrefix}' and RowKey le '{upperInclusiveRowKey}'";
                await DeletePartitionInChunksAsync(table, entryFilter, cancellationToken).ConfigureAwait(false);
                break;
            }
        }

        if (unexpectedRow is not null)
        {
            // Every row a trim may delete has been; this one was left in place.
            throw new InvalidOperationException(
                $"Trim of '{treeId}/{shardIndex}' found row '{unexpectedRow}' inside its sweep range that is not one of the shard's "
                + "entry rows at or below the trimmed offset, and did not delete it.");
        }
    }
    private static async Task DeletePartitionInChunksAsync(
        TableClient table,
        string filter,
        CancellationToken cancellationToken)
    {
        // Stream the matching rows in pages and delete in transactional
        // chunks of MaxTransactionActions. Each chunk is its own
        // partition-scoped transaction, so a crash mid-trim leaves the
        // WAL in a valid state with a contiguous live tail; the next
        // trim call resumes from the new head.
        var pending = new List<TableTransactionAction>(MaxTransactionActions);
        await foreach (var entity in table
            .QueryAsync<AzureTableWalEntity>(filter, maxPerPage: MaxTransactionActions, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            pending.Add(new TableTransactionAction(
                TableTransactionActionType.Delete,
                entity,
                ETag.All));

            if (pending.Count == MaxTransactionActions)
            {
                await table.SubmitTransactionAsync(pending, cancellationToken).ConfigureAwait(false);
                pending.Clear();
            }
        }

        if (pending.Count > 0)
        {
            await table.SubmitTransactionAsync(pending, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Returns the row-key for the entry at <paramref name="offset"/>.
    /// Exposed internally so tests can pin the layout without copying
    /// the format string.
    /// </summary>
    internal static string BuildEntryRowKey(long offset) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{EntryRowKeyPrefix}{offset:D19}");

    /// <summary>
    /// Builds the per-partition row-key for a <c>(treeId, shardIndex)</c>
    /// pair. Disallowed Azure Table partition-key characters
    /// (<c>'/'</c>, <c>'\'</c>, <c>'#'</c>, <c>'?'</c>, control bytes,
    /// and surrogates) are percent-encoded; <c>'%'</c> itself is also
    /// encoded so the function is round-trippable. Exposed internally
    /// for unit tests.
    /// </summary>
    internal static string BuildPartitionKey(string treeId, int shardIndex)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var encoded = EncodePartitionSegment(treeId);
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{encoded}|{shardIndex}");
    }

    /// <summary>
    /// Builds the per-batch partition key for a single
    /// <see cref="AppendBatchAsync"/> call in the per-batch partition
    /// + manifest schema. The key is
    /// <c>{BatchPartitionPrefix}|{encoded-treeId}|{shardIndex}|S{startOffset:D19}</c>.
    /// The <c>S</c> infix sorts after the manifest's <c>M</c> rows
    /// lexicographically and the D19 width makes the partition keys
    /// inside a shard sort in start-offset order, so a tail scan can
    /// stream them with a single ascending-<c>PartitionKey</c> range
    /// query. Exposed internally for unit tests.
    /// </summary>
    internal static string BuildBatchPartitionKey(string treeId, int shardIndex, long startOffset)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (startOffset < 0L)
        {
            throw new ArgumentOutOfRangeException(
                nameof(startOffset),
                startOffset,
                "Batch partition keys are derived from WAL offsets, which are non-negative.");
        }
        var encoded = EncodePartitionSegment(treeId);
        // Interpolated under DefaultInterpolatedStringHandler: shardIndex
        // and the D19-formatted startOffset are written directly into the
        // handler's pooled char buffer via TryFormat, so the helper
        // allocates exactly one string (the final result) per call - no
        // intermediate ToString boxing, no string.Concat params array.
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{BatchPartitionPrefix}|{encoded}|{shardIndex}|S{startOffset:D19}");
    }

    /// <summary>
    /// Builds the per-shard manifest partition key in the per-batch
    /// partition + manifest schema. One manifest
    /// partition per shard, keyed as
    /// <c>{ManifestPartitionPrefix}|{encoded-treeId}|{shardIndex}</c>.
    /// Disjoint from <see cref="BuildBatchPartitionKey"/> by prefix
    /// (<c>_m_</c> vs <c>_b_</c>). Exposed internally for unit tests.
    /// </summary>
    internal static string BuildManifestPartitionKey(string treeId, int shardIndex)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        var encoded = EncodePartitionSegment(treeId);
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{ManifestPartitionPrefix}|{encoded}|{shardIndex}");
    }

    /// <summary>
    /// Builds the row-key for the manifest entry that records the
    /// batch starting at <paramref name="startOffset"/>. Format:
    /// <c>{ManifestRowKeyPrefix}{startOffset:D19}</c>. The D19 width
    /// makes row keys lexicographically equivalent to numeric
    /// start-offset order, so an ascending-<c>RowKey</c> range scan of
    /// a shard's manifest partition returns committed batches in
    /// commit-offset order. Exposed internally for unit tests.
    /// </summary>
    internal static string BuildManifestRowKey(long startOffset)
    {
        if (startOffset < 0L)
        {
            throw new ArgumentOutOfRangeException(
                nameof(startOffset),
                startOffset,
                "Manifest row keys are derived from WAL offsets, which are non-negative.");
        }
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{ManifestRowKeyPrefix}{startOffset:D19}");
    }

    /// <summary>
    /// Builds the manifest query filter for a read that wants every batch
    /// overlapping <paramref name="firstWantedOffset"/> or later. Offsets are
    /// dense and every committed batch holds at most
    /// <see cref="MaxEntriesPerBatch"/> entries, so a batch whose end reaches
    /// <paramref name="firstWantedOffset"/> starts no lower than
    /// <c>firstWantedOffset - MaxEntriesPerBatch + 1</c>. The filter therefore
    /// lower-bounds <c>RowKey</c> at that batch start, which turns the read into
    /// a range seek rather than a scan of the whole manifest prefix. The
    /// <c>Offset ge</c> term still drops the batches in that window that end
    /// before the wanted offset. Exposed internally for unit tests.
    /// </summary>
    /// <param name="manifestPartitionKey">The shard's manifest partition key.</param>
    /// <param name="firstWantedOffset">The first offset the read must return.</param>
    /// <returns>The OData filter selecting the overlapping manifest rows.</returns>
    internal static string BuildManifestReadFilter(string manifestPartitionKey, long firstWantedOffset, string? afterRowKey = null)
    {
        ArgumentNullException.ThrowIfNull(manifestPartitionKey);
        var lower = afterRowKey is null
            ? $"RowKey ge '{BuildManifestRowKey(Math.Max(0L, firstWantedOffset - MaxEntriesPerBatch + 1L))}'"
            : $"RowKey gt '{Escape(afterRowKey)}'";
        return $"PartitionKey eq '{Escape(manifestPartitionKey)}' and {lower} and RowKey lt '{TailRowKey}' and Offset ge {firstWantedOffset.ToString(CultureInfo.InvariantCulture)}";
    }

    /// <summary>
    /// Builds the candidate-row key for an in-flight batch starting at
    /// <paramref name="startOffset"/>. Format:
    /// <c>{CandidateRowKeyPrefix}{startOffset:D19}</c>. The C-row sits
    /// in the shard's manifest partition during phase 0 of an append
    /// and is deleted by phase 2 atomically with its M-row insert and
    /// the TAIL upsert. The D19 width makes C-row keys
    /// lexicographically equivalent to numeric start-offset order, so
    /// an ascending-<c>RowKey</c> range scan returns outstanding
    /// candidates in commit-offset order. Exposed internally for unit
    /// tests.
    /// </summary>
    internal static string BuildCandidateRowKey(long startOffset)
    {
        if (startOffset < 0L)
        {
            throw new ArgumentOutOfRangeException(
                nameof(startOffset),
                startOffset,
                "Candidate row keys are derived from WAL offsets, which are non-negative.");
        }
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{CandidateRowKeyPrefix}{startOffset:D19}");
    }

    private static string EncodePartitionSegment(string segment)
    {
        // Hot path: percent-encoded form is invariant for a given
        // segment string, so cache by ordinal identity. The cache is
        // bounded by the active-tree set and shared across every
        // provider instance.
        if (EncodedPartitionSegmentCache.TryGetValue(segment, out var cached))
        {
            return cached;
        }

        var encoded = EncodePartitionSegmentCore(segment);
        // First-writer-wins: a race only allocates one extra string
        // and the cache shape stabilises after the second call.
        return EncodedPartitionSegmentCache.GetOrAdd(segment, encoded);
    }

    private static string EncodePartitionSegmentCore(string segment)
    {
        // Conservative encoding: leave alphanumerics, '-', '_', '.'
        // alone; percent-encode everything else. Keeps the encoded form
        // valid as a partition key under Azure's documented rules and
        // round-trippable for diagnostics. UTF-8 byte-wise so non-ASCII
        // tree ids survive.
        //
        // Pure-ASCII fast path: scan the chars; if every char is in the
        // safe set we return the original string verbatim (no UTF-8
        // round-trip, no StringBuilder, no allocation beyond the cache
        // entry the caller stores). The canonical replication path
        // names tree ids with ASCII alphanumerics + '-' / '_' so this
        // path matches almost every production call.
        var fastPath = true;
        for (var i = 0; i < segment.Length; i++)
        {
            if (!IsSafeAsciiSegmentChar(segment[i]))
            {
                fastPath = false;
                break;
            }
        }
        if (fastPath)
        {
            return segment;
        }

        var utf8 = Encoding.UTF8.GetBytes(segment);
        var builder = new StringBuilder(utf8.Length);
        for (var i = 0; i < utf8.Length; i++)
        {
            var b = utf8[i];
            var safe = b is (>= (byte)'a' and <= (byte)'z')
                          or (>= (byte)'A' and <= (byte)'Z')
                          or (>= (byte)'0' and <= (byte)'9')
                          or (byte)'-' or (byte)'_' or (byte)'.';
            if (safe)
            {
                builder.Append((char)b);
            }
            else
            {
                builder.Append('%');
                builder.Append(b.ToString("X2", CultureInfo.InvariantCulture));
            }
        }
        return builder.ToString();
    }

    private static bool IsSafeAsciiSegmentChar(char c) =>
        c is (>= 'a' and <= 'z')
          or (>= 'A' and <= 'Z')
          or (>= '0' and <= '9')
          or '-' or '_' or '.';

    private static string Escape(string value) =>
        // OData filter literal escape: only the single quote needs
        // doubling. The PartitionKey we feed in here is already
        // percent-encoded so it never contains a single quote, but the
        // helper guards against future callers.
        value.Replace("'", "''", StringComparison.Ordinal);

    private AzureTableWalEntity BuildEntryEntity(string partitionKey, in WalEntry entry, ArrayBufferWriter<byte> buffer)
    {
        // Serialise via Orleans so the payload survives every
        // additive change to WalRecord under the existing Orleans-
        // serialization wire-compat rules. The provider does not need
        // to know the field layout - only that the bytes round-trip
        // through the same serializer. The caller hands in a buffer
        // that has already been reset to zero written count; we own it
        // for the duration of the call but never retain a reference
        // past the WrittenSpan.ToArray copy below.
        // The provider-boundary WalEntry carries the LatticeMutation-
        // shaped payload; project it to the durability-shaped WalRecord
        // so the on-disk format matches AppendEncodedBatchAsync exactly.
        // Carry the mutation's own declared merge mode through so a
        // delta-only CRDT entry persisted on this legacy WalEntry seam
        // keeps its authored mode on disk (wire id 26). Hardcoding
        // LwwRegister here would re-introduce issue #926 on the Azure
        // provider: the stored record would replay as an LWW null and
        // silently empty the key on any tree the resolver does not know.
        // Origin falls back to empty because the converter preserves the
        // mutation's own origin id when present.
        var record = WalRecordConverter.ToWalRecord(
            entry.Mutation,
            entry.Mutation.Mode,
            string.Empty);
        _serializer.Serialize(record, buffer);
        var payload = CompressPayload(buffer.WrittenSpan, out var compressionTag);
        return new AzureTableWalEntity
        {
            PartitionKey = partitionKey,
            RowKey = BuildEntryRowKey(entry.Offset),
            Offset = entry.Offset,
            Payload = payload,
            Compression = compressionTag,
        };
    }

    private LatticeMutation DeserialiseMutation(byte[]? payload)
    {
        if (payload is null || payload.Length == 0)
        {
            // Defensive: a head-row payload should never reach this
            // path because the entry filter excludes RowKey 'HEAD'.
            // Returning a default mutation matches the in-memory
            // provider's behaviour for an absent shard.
            return default;
        }
        // On-disk format is WalRecord-shaped; project back to the
        // provider-boundary LatticeMutation shape so WalEntry.Mutation
        // consumers see the same surface they always have.
        var record = _serializer.Deserialize(new ReadOnlyMemory<byte>(payload));
        return WalRecordConverter.FromWalRecord(in record);
    }

    private async ValueTask<TableClient> EnsureTableAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _tableInitialised) == 1)
        {
            return _tableClient!;
        }

        await _initLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref _tableInitialised) == 1)
            {
                return _tableClient!;
            }

            var client = _options.BuildServiceClient(_saturationSignal).GetTableClient(_options.TableName);
            await client.CreateIfNotExistsAsync(cancellationToken).ConfigureAwait(false);
            _tableClient = client;
            Volatile.Write(ref _tableInitialised, 1);
            return client;
        }
        finally
        {
            _initLock.Release();
        }
    }

    internal PhaseTwoWorker GetOrCreatePhaseTwoWorker(string treeId, int shardIndex)
    {
        // Cache key matches the manifest partition layout but is held
        // as an ordinal string so the dictionary's hashing stays cheap.
        var manifestPartitionKey = BuildManifestPartitionKey(treeId, shardIndex);
        if (_phaseTwoWorkers.TryGetValue(manifestPartitionKey, out var existing))
        {
            return existing;
        }

        var created = new PhaseTwoWorker(
            EnsureTableAsync,
            manifestPartitionKey,
            treeId,
            shardIndex,
            _pipelinePhaseTwoTag,
            _options.PhaseTwoCoalescingWindow,
            _options.PhaseTwoCommitTimeout,
            fence: GetShardActivity(manifestPartitionKey).Fence,
            failedBatches: GetShardActivity(manifestPartitionKey).FailedBatches,
            retained: GetShardActivity(manifestPartitionKey).Retained);
        if (_phaseTwoWorkers.TryAdd(manifestPartitionKey, created))
        {
            return created;
        }

        // Lost the race; dispose our throwaway worker and use the
        // winner. DisposeAsync is fire-and-forget here because the
        // worker has done nothing yet (no commits enqueued).
        _ = created.DisposeAsync().AsTask();
        return _phaseTwoWorkers[manifestPartitionKey];
    }

    private void ThrowIfDisposed()
    {
        if (Volatile.Read(ref _disposed) == 1)
        {
            throw new ObjectDisposedException(nameof(AzureTableWalStorageProvider));
        }
    }

    /// <summary>
    /// Stops every per-shard phase-2 worker and awaits their drain
    /// loops. Pending phase-2 commits that have not yet been written
    /// are faulted with <see cref="ObjectDisposedException"/>; in-flight
    /// commits run to completion (the worker checks cancellation only
    /// between drains). Idempotent. Resolved by Orleans DI on silo
    /// shutdown via <see cref="IAsyncDisposable"/>.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        // Snapshot the workers; new appends are rejected by
        // ThrowIfDisposed so no new workers can race in.
        var workers = _phaseTwoWorkers.Values.ToArray();
        _phaseTwoWorkers.Clear();

        // Swallowing here is the terminal-stage policy, and it is safe only
        // while two obligations hold (issue #5861): after disposal nothing in
        // memory may still vouch for a refused or failed range (the worker
        // discards its accepted ranges before faulting a commit, and on
        // shutdown before faulting what was left pending), and no append is
        // acknowledged before its phase-1 rows are durable. Durability rests
        // on those rows and a successor's reconcile (#5827, #5824), never on
        // TAIL, so a phase-2 commit lost here costs only that reconcile.
        //
        // Drain any still-outstanding pipelined phase-2 tasks so a
        // host shutdown observes the same fault that a normal
        // post-append await would have. Faults are swallowed here
        // because Dispose is the terminal stage; the worker has
        // already surfaced them to its enqueued TCSs which the
        // pipelined tasks ultimately resolved against, and the
        // canonical surface for those faults is the next
        // AppendBatchAsync on the shard - which can no longer be
        // issued because the provider is disposed.
        var pipelined = _pipelinedPhaseTwoTasks.Values.ToArray();
        _pipelinedPhaseTwoTasks.Clear();
        foreach (var task in pipelined)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch
            {
                // See comment above; intentional swallow at shutdown.
            }
        }

        foreach (var worker in workers)
        {
            await worker.DisposeAsync().ConfigureAwait(false);
        }

        _initLock.Dispose();
    }
}
