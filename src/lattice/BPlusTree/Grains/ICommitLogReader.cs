namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Dormant seam over the per-shard write-ahead log read path. Pairs
/// with <see cref="ICommitLogWriter"/> to give the core library
/// offset-cursored access to the WAL without taking a hard reference on
/// the <c>Orleans.Lattice.Replication</c> package.
/// <para>
/// Resolved via <see cref="System.IServiceProvider"/> as a nullable
/// service: when the replication package''s
/// <c>AddLatticeReplication</c> extension has registered a concrete
/// adapter the seam yields it, otherwise the resolution returns
/// <see langword="null"/>.
/// </para>
/// <para>
/// <b>Dormancy.</b> the dormant seam ships this interface and its concrete
/// adapter without any foreground call site. the future replay coordinator''s per-shard replay
/// coordinator drives <see cref="ReadAsync"/> when a leaf grain
/// activates with a stale projection-checkpoint offset.
/// </para>
/// </summary>
internal interface ICommitLogReader
{
    /// <summary>
    /// Yields every entry on the per-shard WAL whose offset is strictly
    /// greater than <paramref name="fromOffsetExclusive"/>, in ascending
    /// offset order. The enumeration takes a snapshot of the WAL at
    /// call time and completes once that snapshot is exhausted; to pick
    /// up entries committed after the call, callers re-subscribe with
    /// the last yielded offset.
    /// </summary>
    /// <param name="treeId">The logical tree id whose WAL is being read. Must not be null or empty.</param>
    /// <param name="shardIndex">The WAL shard (partition) index. Must be non-negative.</param>
    /// <param name="fromOffsetExclusive">Strict lower-bound offset; the feed yields entries with <c>offset &gt; fromOffsetExclusive</c>. Pass <c>-1</c> to read from the start of the WAL (offset <c>0</c> inclusive).</param>
    /// <param name="cancellationToken">Cancellation token observed between every page read and every yielded entry.</param>
    IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Filtered counterpart of <see cref="ReadAsync"/> for a reader that owns
    /// <paramref name="filter"/> and discards every key-scoped record outside it
    /// - the leaf replay read path (issue #3565). Examines at most
    /// <paramref name="maxExamined"/> entries of the window
    /// <c>(<paramref name="fromOffsetExclusive"/>, <paramref name="toOffsetInclusive"/>]</c>
    /// and yields the ones the reader needs under the rule
    /// <see cref="IWalStorageProvider.ReadFilteredAsync"/> documents: every
    /// entry the filter does not exclude in full, no excluded entry, and the
    /// window's last examined entry routing-only when it is excluded, so a
    /// reader that advances by the last offset it receives still passes
    /// everything the filter dropped.
    /// <para>
    /// The bound is on entries examined, not yielded, which is what keeps a
    /// filtered slice's work equal to an unfiltered slice of the same width.
    /// The default implementation filters <see cref="ReadAsync"/>, which yields
    /// the same entries at the cost of decoding every payload; the WAL-backed
    /// reader overrides it to push the filter down to storage.
    /// </para>
    /// </summary>
    /// <param name="treeId">The logical tree id whose WAL is being read. Must not be null or empty.</param>
    /// <param name="shardIndex">The WAL shard (partition) index. Must be non-negative.</param>
    /// <param name="fromOffsetExclusive">Strict lower-bound offset; pass <c>-1</c> to read from the start of the WAL.</param>
    /// <param name="toOffsetInclusive">Inclusive upper bound of the window.</param>
    /// <param name="maxExamined">Maximum entries to examine; must be at least 1.</param>
    /// <param name="filter">The reader's ownership. An unbounded filter excludes nothing.</param>
    /// <param name="cancellationToken">Cancellation token observed between every page read and every yielded entry.</param>
    IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadFilteredAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int maxExamined,
        WalKeyFilter filter,
        CancellationToken cancellationToken = default) =>
        WalFilteredRead.ApplyAsync(
            ReadAsync(treeId, shardIndex, fromOffsetExclusive, cancellationToken),
            toOffsetInclusive,
            maxExamined,
            filter,
            cancellationToken);

    /// <summary>
    /// Returns the next offset that <see cref="ICommitLogWriter.AppendAsync"/>
    /// will assign for <c>(treeId, shardIndex)</c>. Equal to the number
    /// of entries currently persisted on the WAL shard. <c>0</c> when
    /// the WAL shard is empty.
    /// </summary>
    /// <param name="treeId">The logical tree id. Must not be null or empty.</param>
    /// <param name="shardIndex">The WAL shard (partition) index. Must be non-negative.</param>
    /// <param name="cancellationToken">Cancellation token propagated to the underlying WAL grain call.</param>
    Task<long> GetHeadOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// The partition's cut for an opening leaf
    /// (<see cref="ILeafReplayCoordinatorGrain.GetReplayCutAsync"/>, issue #6979). The default
    /// reports the head alone, for a reader with no WAL grain behind it.
    /// </summary>
    /// <param name="treeId">The physical tree id the WAL is written under.</param>
    /// <param name="shardIndex">The WAL partition index.</param>
    /// <param name="reader">The leaf the cut is for.</param>
    /// <param name="lowInclusive">The leaf's inclusive low key.</param>
    /// <param name="highExclusive">The leaf's exclusive high key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    async Task<WalSplitCut> GetReplayCutAsync(
        string treeId,
        int shardIndex,
        WalAppendStamp reader,
        string? lowInclusive,
        string? highExclusive,
        CancellationToken cancellationToken = default) =>
        new(await GetHeadOffsetAsync(treeId, shardIndex, cancellationToken), -1, -1);

    /// <summary>
    /// Returns the offset of the oldest still-readable entry on the
    /// per-shard WAL - the entry with the smallest offset that
    /// <see cref="ReadAsync"/> would yield if invoked with
    /// <c>fromOffsetExclusive = -1</c>. When the WAL has been trimmed,
    /// this is strictly greater than zero. When the WAL is empty
    /// (no appends or every entry has been trimmed), the value equals
    /// the result of <see cref="GetHeadOffsetAsync"/>.
    /// <para>
    /// Used by the leaf-grain replay path to detect a fall-off-log
    /// condition: when the tail offset is greater than the persisted
    /// projection checkpoint plus one, the first entry the projection still
    /// needs has been trimmed, tail-replay cannot bring it forward, and the
    /// leaf takes the recovery path indicated by
    /// <see cref="ProjectionRebuildPolicy"/> (every value currently surfaces
    /// <see cref="LeafProjectionStaleException"/>). A tail of exactly
    /// checkpoint plus one lost only the already-applied checkpoint entry
    /// and replays cleanly.
    /// </para>
    /// </summary>
    /// <param name="treeId">The logical tree id. Must not be null or empty.</param>
    /// <param name="shardIndex">The WAL shard (partition) index. Must be non-negative.</param>
    /// <param name="cancellationToken">Cancellation token propagated to the underlying WAL grain call.</param>
    Task<long> GetTailOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the WAL partition's durable incarnation (issue #5896), which every
    /// path that resets, truncates or rewrites the partition advances. A replay
    /// page cached at one incarnation is never served at another. Answered from
    /// memory; reads no storage.
    /// </summary>
    /// <param name="treeId">The physical tree id the WAL is written under.</param>
    /// <param name="shardIndex">The WAL partition index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    ValueTask<long> GetIncarnationAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Re-derives the partition's trim watermark from storage through
    /// <see cref="IWalShardGrain.RefreshTrimWatermarkAsync"/>, replacing any value
    /// the storage provider cached to clamp reads. A reader calls it when a
    /// partition keeps reporting entries <see cref="ReadAsync"/> does not return
    /// (issue #6036). The default does nothing, for a reader with no WAL grain
    /// behind it.
    /// </summary>
    /// <param name="treeId">The physical tree id the WAL is written under.</param>
    /// <param name="shardIndex">The WAL partition index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task RefreshTrimWatermarkAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default) =>
        Task.CompletedTask;

    /// <summary>
    /// A skip plan for the window
    /// <c>(<paramref name="fromOffsetExclusive"/>, <paramref name="toOffsetInclusive"/>]</c>
    /// for a reader owning <paramref name="filter"/> (issue #6166,
    /// <see cref="IWalShardGrain.SkipUnownedAsync"/>): up to <paramref name="maxSteps"/>
    /// contiguous steps from the window's start, each a span holding no record the reader
    /// keeps, ended by its last record routing-only - what <see cref="ReadFilteredAsync"/> of
    /// the span returns with its intermediate markers elided - or a span the reader must read.
    /// Empty when nothing is proved. The default proves nothing, for a reader with no WAL
    /// grain behind it.
    /// </summary>
    /// <param name="treeId">The physical tree id the WAL is written under.</param>
    /// <param name="shardIndex">The WAL partition index.</param>
    /// <param name="fromOffsetExclusive">Strict lower bound of the window.</param>
    /// <param name="toOffsetInclusive">Inclusive upper bound of the window.</param>
    /// <param name="filter">The reader's ownership.</param>
    /// <param name="stampedShard">
    /// The shard index the reader judges records by when it has no shard map
    /// (<see cref="LeafReplayOwnership.StampedShard"/>): a keyed record stamped for any
    /// other shard is one it rejects, so it may be passed too. <see langword="null"/> for none.
    /// </param>
    /// <param name="maxSteps">The most steps to plan; at least 1.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    ValueTask<CommitLogSkip[]> SkipUnownedAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        WalKeyFilter filter,
        int? stampedShard,
        int maxSteps,
        CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(Array.Empty<CommitLogSkip>());}
