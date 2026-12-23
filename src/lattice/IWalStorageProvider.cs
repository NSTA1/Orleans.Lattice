namespace Orleans.Lattice;

/// <summary>
/// Pluggable durability seam for the partitioned write-ahead log. Lets a
/// host swap the WAL's underlying storage backend (Orleans grain
/// persistence, Azure Table Storage, an in-memory test fake) without
/// touching the rest of the commit-log pipeline. Registered at silo
/// startup via <see cref="LatticeServiceCollectionExtensions.AddWalStorage"/>;
/// the replication package additionally exposes per-tree configurability
/// via <c>LatticeReplicationOptions.WalStorageProvider</c>.
/// <para>
/// <b>Atomicity contract.</b> <see cref="AppendBatchAsync"/> is
/// all-or-nothing per call: either every entry in the supplied list is
/// durably persisted before the returned task completes, or none of
/// them are. Backends that cannot meet that contract for a particular
/// batch (for example, a multi-partition write on a backend that does
/// not offer cross-partition transactions) must reject the batch at
/// validation time rather than silently fragmenting it.
/// </para>
/// <para>
/// <b>Offset density.</b> Offsets supplied in <see cref="WalEntry.Offset"/>
/// are caller-assigned. Within a single <see cref="AppendBatchAsync"/>
/// call they are strictly ascending and gap-free (entry[i+1].Offset ==
/// entry[i].Offset + 1). Across calls they are dense in aggregate under
/// normal operation - the WAL grain assigns offsets monotonically under
/// the grain turn - but with
/// <see cref="LatticeOptions.WalMaxPendingBatches"/> > 1 a single partition
/// can issue multiple concurrent <see cref="AppendBatchAsync"/> calls
/// whose batches may arrive at the provider out of order, and a failed
/// flush may leave a permanent gap in the log (downstream consumers
/// observe the gap honestly). Implementations must preserve the
/// supplied offsets verbatim and must reject overlap with any already-
/// persisted offset; they must not assume contiguity with the persisted
/// tail.
/// </para>
/// <para>
/// <b>Cross-package consumer.</b> The contract is shared by replication, materialised
/// views, backup, and the core commit-log pipeline: implementations preserve the
/// same append/read/trim semantics regardless of which package is consuming the WAL.
/// </para>
/// </summary>
public interface IWalStorageProvider
{
    /// <summary>
    /// Atomically appends <paramref name="entries"/> to the WAL for
    /// <paramref name="treeId"/> / <paramref name="shardIndex"/>. The
    /// task completes only after every supplied entry is durably
    /// persisted. On failure, no entry from the batch may remain
    /// observable to <see cref="ReadAsync"/> or
    /// <see cref="GetHighestOffsetAsync"/>.
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under, which differs from the logical id once the tree is aliased (for example after a resize); identifies the WAL the batch belongs to. Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="entries">Entries to append, in ascending <see cref="WalEntry.Offset"/> order. Offsets must be dense and equal to <c>currentHighest + 1, +2, …</c>; the implementation is permitted (but not required) to validate that.</param>
    /// <param name="cancellationToken">Cancellation token observed before the durable write commences.</param>
    Task AppendBatchAsync(
        string treeId,
        int shardIndex,
        IReadOnlyList<WalEntry> entries,
        CancellationToken cancellationToken);

    /// <summary>
    /// Zero-copy overload of <see cref="AppendBatchAsync"/> that
    /// takes pre-encoded payload bytes alongside their parallel
    /// dense offsets. Producers (the WAL grain) call this overload
    /// when they have already paid the encode cost via
    /// <see cref="IWalRecordEncoder"/> at append time, so the bytes
    /// that informed the per-batch byte budget are the same bytes
    /// handed to the provider - no second encode.
    /// <para>
    /// Backends that natively store binary payloads (Azure Table
    /// Storage, file-backed providers) hand the segments straight
    /// through to their persistence row. Backends that prefer to own
    /// the codec (for example, ones that index secondary fields off
    /// <see cref="WalRecord.Timestamp"/> or
    /// <see cref="WalRecord.OriginClusterId"/>) decode each segment
    /// with the configured <see cref="IWalRecordEncoder"/> before
    /// storing.
    /// </para>
    /// <para>
    /// All-or-nothing atomicity, offset density, and overlap
    /// semantics are identical to <see cref="AppendBatchAsync"/>; the
    /// only difference is the input shape. The default implementation
    /// decodes the segments to <see cref="WalEntry"/> values and
    /// delegates to <see cref="AppendBatchAsync"/>, so a provider
    /// authored against the <see cref="WalEntry"/>-shaped contract
    /// continues to work without recompiling - implementations that
    /// can skip the round-trip override this method to gain the
    /// zero-copy fast path.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="encodedEntries">Pre-encoded payload bytes for each entry, in the same order as <paramref name="offsets"/>. Segment lengths are arbitrary; segments are owned by the caller and must not be retained past the returned task's completion.</param>
    /// <param name="offsets">Dense ascending offsets parallel to <paramref name="encodedEntries"/>. Length must match.</param>
    /// <param name="encoder">Encoder used to decode segments for the default fallback implementation. Providers that override this method may ignore it.</param>
    /// <param name="cancellationToken">Cancellation token observed before the durable write commences.</param>
    Task AppendEncodedBatchAsync(
        string treeId,
        int shardIndex,
        ReadOnlyMemory<ArraySegment<byte>> encodedEntries,
        ReadOnlyMemory<long> offsets,
        IWalRecordEncoder encoder,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(encoder);
        if (encodedEntries.Length != offsets.Length)
        {
            throw new ArgumentException(
                $"Encoded segment count ({encodedEntries.Length}) does not match offset count ({offsets.Length}); the two sequences must be parallel.",
                nameof(encodedEntries));
        }

        // Default fallback: decode each segment back to the durability-
        // shaped WalRecord, project it onto the provider-boundary
        // WalEntry.Mutation (LatticeMutation-shaped), and delegate to
        // the legacy overload so third-party providers that have not
        // implemented this method keep working. Providers that can
        // store the segments directly (e.g. AzureTableWalStorageProvider)
        // override this method and skip the round-trip.
        var segments = encodedEntries.Span;
        var offsetSpan = offsets.Span;
        var decoded = new WalEntry[segments.Length];
        for (var i = 0; i < segments.Length; i++)
        {
            // Re-stamp TreeId from the partition-key context: the
            // producer's Encode strips the slot from the encoded bytes
            // (every storage seam already supplies the tree id as a
            // method parameter, so persisting it on every entry is
            // pure duplication). The decode overload is the single
            // place that restoration happens.
            var record = encoder.Decode(segments[i].AsSpan(), treeId);
            decoded[i] = new WalEntry
            {
                Offset = offsetSpan[i],
                Mutation = BPlusTree.Grains.WalRecordConverter.FromWalRecord(in record),
            };
        }
        return AppendBatchAsync(treeId, shardIndex, decoded, cancellationToken);
    }

    /// <summary>
    /// The largest number of entries this provider accepts in a single
    /// <see cref="AppendBatchAsync"/> or <see cref="AppendEncodedBatchAsync"/>
    /// call. A provider backed by a store with a per-transaction action cap
    /// rejects a larger batch rather than fragmenting it (see the atomicity
    /// contract above), so a caller that assembles batches from entries it did
    /// not size itself - the managed WAL move's copy loop - chunks each batch to
    /// this limit. The default is <see cref="int.MaxValue"/> (no per-call cap);
    /// the Azure Table provider overrides it with its 100-action transaction cap.
    /// Must be at least <c>1</c>.
    /// </summary>
    int MaxAppendBatchEntries => int.MaxValue;

    /// <summary>
    /// The most entries one <see cref="TrimAsync"/> call of the WAL garbage collector
    /// should cover. A pass that has more to trim calls <see cref="TrimAsync"/> several
    /// times with rising offsets and, before each call, asks again which leaves still
    /// need the log, because a leaf can be created while the pass runs (issue #7008).
    /// <para>
    /// Return a bound when the time a trim takes grows with the entries it deletes, so
    /// that one call stays short. Below the bound the collector picks the size itself: it
    /// starts with 100 entries and aims at calls of about a second. The default is <see cref="int.MaxValue"/>: the whole
    /// trim is one call, which suits a store that trims by writing one mark. The Azure
    /// Table provider returns <c>1000</c>. A value below <c>1</c> is read as <c>1</c>.
    /// </para>
    /// </summary>
    int TrimStepEntries => int.MaxValue;

    /// <summary>
    /// Whether this provider's store is remote: a read waits on network round
    /// trips rather than local CPU or disk. The default is
    /// <see langword="false"/> (in-memory and file stores). Only sizing reads
    /// it: when <see cref="LatticeOptions.WalMaterialiserMaxConcurrentReplays"/>
    /// is left at <see cref="LatticeOptions.AutoWalMaterialiserMaxConcurrentReplays"/>,
    /// a silo whose registered provider is remote admits
    /// <see cref="LatticeOptions.RemoteWalMaterialiserMaxConcurrentReplays"/>
    /// concurrent WAL replays, and any other silo the CPU-derived ceiling
    /// (issue #5957). The Azure Table provider returns <see langword="true"/>,
    /// including against a local emulator, so a host that runs it on the same
    /// machine as Azurite should set the option to <c>0</c>.
    /// </summary>
    bool IsRemote => false;

    /// <summary>
    /// Whether <paramref name="fault"/>, raised by
    /// <see cref="AppendBatchAsync"/> or <see cref="AppendEncodedBatchAsync"/>,
    /// is a <b>transient</b> storage fault: one the store may stop raising once
    /// it recovers, such as a request timeout, throttling or a temporarily
    /// unavailable server, as opposed to a fault that will recur on every retry
    /// (a malformed or oversized request, an authorization failure) (issue
    /// #6863).
    /// <para>
    /// The WAL shard surfaces a transient fault to every write it fails as a
    /// <see cref="LatticeSaturatedException"/> whose
    /// <see cref="LatticeSaturatedException.SaturationSource"/> is
    /// <see cref="LatticeSaturationSource.WalStorageFault"/>, with
    /// <paramref name="fault"/> as its inner exception, so a caller can tell a
    /// retryable storage stall from a real failure without knowing the WAL
    /// backend or parsing its error codes. A fault this method does not
    /// classify as transient reaches the caller unchanged. The append's
    /// recovery inside the WAL shard (the sticky failure, the resync from the
    /// store, and any unknown-outcome fence) is unchanged either way.
    /// </para>
    /// <para>
    /// The default returns <see langword="false"/>, so a provider that does not
    /// override it keeps surfacing its faults as before. An override must not
    /// throw for a non-null fault, must answer from the exception alone without
    /// I/O, and must not
    /// classify a cancellation the caller asked for as transient. The Azure
    /// Table provider classifies its timeouts, its 408, 429 and 5xx answers
    /// (including the <c>OperationTimedOut</c> and <c>ServerBusy</c> table error
    /// codes), transport failures, and its own retryable refusals (issue #5810
    /// and #6689) as transient.
    /// </para>
    /// </summary>
    /// <param name="fault">The exception an append raised.</param>
    /// <returns><see langword="true"/> when the fault is transient.</returns>
    bool IsTransientAppendFault(Exception fault) => false;

    /// <summary>
    /// Completes once every entry whose <see cref="AppendBatchAsync"/> or
    /// <see cref="AppendEncodedBatchAsync"/> call on this provider instance had
    /// already returned when this call began is readable through
    /// <see cref="ReadAsync"/> and <see cref="ReadEncodedAsync"/>. A returned
    /// append is always durable, but a provider may publish it to readers
    /// later: the Azure Table provider returns once a batch's entry rows are
    /// committed and makes the batch readable only when its manifest commit
    /// lands. <see cref="GetHighestOffsetAsync"/> already counts such a batch,
    /// so a caller that reads up to that offset - the managed WAL move's
    /// quiesce, which copies the source tail it reports - calls this first.
    /// <para>
    /// The default completes immediately, which is correct for any provider
    /// whose appends are readable when the call returns (the in-memory and file
    /// providers). The barrier covers only appends issued through this provider
    /// instance, so it is called on the silo that wrote. A deferred publication
    /// that fails surfaces its fault here.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree.</param>
    /// <param name="cancellationToken">Cancels the caller's wait, not the publication it waits on.</param>
    /// <returns>A task that completes when the partition's returned appends are readable.</returns>
    Task WaitForAppendVisibilityAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => Task.CompletedTask;

    /// <summary>
    /// Yields entries with <see cref="WalEntry.Offset"/> strictly greater
    /// than <paramref name="fromOffsetExclusive"/>, in ascending offset
    /// order, up to a maximum of <paramref name="maxEntries"/>. The
    /// enumeration completes when either the limit is reached or the
    /// underlying log is exhausted.
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="fromOffsetExclusive">Strict lower-bound offset; pass <c>-1</c> to read from the start of the log.</param>
    /// <param name="maxEntries">Maximum number of entries to yield; must be at least <c>1</c>.</param>
    /// <param name="cancellationToken">Cancellation token observed between every yielded entry.</param>
    IAsyncEnumerable<WalEntry> ReadAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        int maxEntries,
        CancellationToken cancellationToken);

    /// <summary>
    /// Bytes-shaped read seam mirroring
    /// <see cref="AppendEncodedBatchAsync"/>'s zero-copy write seam.
    /// Returns the same entries
    /// <see cref="ReadAsync"/> would yield - strictly greater than
    /// <paramref name="fromOffsetExclusive"/>, ascending, up to
    /// <paramref name="maxEntries"/> - but as pre-encoded byte
    /// segments rather than materialised <see cref="WalEntry"/>
    /// values. Used by the shipper drain to hand segments straight to
    /// the outbound framing encoder without an intermediate
    /// <see cref="WalRecord"/> materialisation.
    /// <para>
    /// The default implementation drains <see cref="ReadAsync"/> and
    /// re-encodes each entry's projected <see cref="WalRecord"/> via
    /// <paramref name="encoder"/>; providers that natively store the
    /// encoded bytes (the Azure Table Storage provider's row
    /// <c>Payload</c> column, an in-memory provider that retained the
    /// segments from <see cref="AppendEncodedBatchAsync"/>) override
    /// this method to return the bytes verbatim and skip the
    /// round-trip. Third-party providers that have not adopted the
    /// override continue to work unchanged - the default body
    /// preserves byte-for-byte equivalence with
    /// <see cref="ReadAsync"/> followed by an element-wise encode.
    /// </para>
    /// <para>
    /// The returned <see cref="WalShardEncodedPage"/> is transient:
    /// the underlying byte arrays are owned by the provider for the
    /// duration of the synchronous return and the caller must not
    /// retain references past consumption.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="fromOffsetExclusive">Strict lower-bound offset; pass <c>-1</c> to read from the start of the log.</param>
    /// <param name="maxEntries">Maximum number of entries to yield; must be at least <c>1</c>.</param>
    /// <param name="encoder">Encoder used by the default fallback to project each <see cref="WalEntry.Mutation"/> back to a <see cref="WalRecord"/> and serialise it. Providers that override this method may ignore the argument. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancellation token observed before the scan commences and between every yielded segment.</param>
    async Task<WalShardEncodedPage> ReadEncodedAsync(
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
        cancellationToken.ThrowIfCancellationRequested();

        // Default fallback: drain ReadAsync and re-encode each entry's
        // projected WalRecord. This preserves byte-for-byte equivalence
        // with the zero-copy override path because (a) the producer
        // wrote bytes via IWalRecordEncoder.Encode(in WalRecord, writer)
        // through AppendEncodedBatchAsync, (b) the provider's read path
        // here materialises a WalEntry whose Mutation field round-trips
        // through WalRecordConverter, and (c) re-encoding the
        // converter-projected WalRecord through the same encoder
        // reproduces the original bytes for the subset of fields
        // LatticeMutation carries. Providers that hold the original
        // bytes (Azure Table Storage, or an in-memory provider with a
        // segment pool retained from AppendEncodedBatchAsync) override
        // this method and skip the round-trip.
        var segmentsBuilder = new List<ArraySegment<byte>>(Math.Min(maxEntries, 256));
        var offsetsBuilder = new List<long>(Math.Min(maxEntries, 256));
        await foreach (var entry in ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken)
            .ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Pass the entry's durable merge mode through so the
            // re-encoded bytes are byte-faithful to the original append:
            // since wire id 26 the encoder persists Mode, so hardcoding
            // LwwRegister here would drop a CRDT record's mode from the
            // re-encoded payload. The mutation carries the authored mode
            // (recovered by the provider's decode), so it is the correct
            // source.
            var record = BPlusTree.Grains.WalRecordConverter.ToWalRecord(
                entry.Mutation,
                entry.Mutation.Mode,
                string.Empty);
            var writer = new System.Buffers.ArrayBufferWriter<byte>();
            encoder.Encode(in record, writer);
            segmentsBuilder.Add(new ArraySegment<byte>(writer.WrittenSpan.ToArray()));
            offsetsBuilder.Add(entry.Offset);
        }

        var segments = segmentsBuilder.ToArray();
        var offsets = offsetsBuilder.ToArray();
        return new WalShardEncodedPage
        {
            EncodedEntries = segments,
            Offsets = offsets,
            HighestOffsetInclusive = offsets.Length == 0 ? -1L : offsets[^1],
        };
    }

    /// <summary>
    /// Filtered counterpart of <see cref="ReadAsync"/> for a reader that owns
    /// <paramref name="filter"/> and discards every key-scoped record outside it
    /// - the leaf replay read path (issue #3565). It examines the entries of the
    /// window
    /// <c>(<paramref name="fromOffsetExclusive"/>, <paramref name="toOffsetInclusive"/>]</c>
    /// in ascending offset order, at most <paramref name="maxEntries"/> of them,
    /// and yields the subset the reader needs:
    /// <list type="bullet">
    /// <item><description>every examined entry the filter does not exclude
    /// (<see cref="WalKeyFilter.Excludes"/>), in full;</description></item>
    /// <item><description>no excluded entry, except that when the <b>last entry
    /// examined</b> is excluded it is yielded <i>routing-only</i> - its offset,
    /// <see cref="LatticeMutation.Kind"/> and <see cref="LatticeMutation.Key"/>
    /// exact, every other field default - so a reader that advances by the last
    /// offset it receives still moves past everything that was
    /// dropped.</description></item>
    /// </list>
    /// The enumeration is therefore empty exactly when the window holds no
    /// entry, as for <see cref="ReadAsync"/>, and <paramref name="maxEntries"/>
    /// bounds the work of a read, not merely its result.
    /// <para>
    /// The point of the seam is that a provider can decide exclusion before it
    /// materialises a payload, so a leaf replaying a partition shared with many
    /// siblings no longer allocates every sibling's value bytes. The default
    /// implementation drains <see cref="ReadAsync"/> and applies the same rule
    /// to the decoded entries: the same entries reach the caller, so a provider
    /// that has not overridden it keeps working, but it pays the full decode.
    /// With an unbounded filter (<see cref="WalKeyFilter.IsUnbounded"/>) the
    /// result equals <see cref="ReadAsync"/> over the window.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="fromOffsetExclusive">Strict lower-bound offset of the window; pass <c>-1</c> to read from the start of the log.</param>
    /// <param name="toOffsetInclusive">Inclusive upper-bound offset of the window. No entry above it is examined.</param>
    /// <param name="maxEntries">Maximum number of entries to examine; must be at least <c>1</c>. At most this many are yielded.</param>
    /// <param name="filter">The reader's ownership.</param>
    /// <param name="cancellationToken">Cancellation token observed between every yielded entry.</param>
    IAsyncEnumerable<WalEntry> ReadFilteredAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int maxEntries,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        if (maxEntries < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxEntries),
                maxEntries,
                "At least one entry must be requested per read.");
        }

        return BPlusTree.WalFilteredRead.ApplyAsync(
            ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken),
            toOffsetInclusive,
            maxEntries,
            filter,
            cancellationToken);
    }

    /// <summary>
    /// Returns the highest <see cref="WalEntry.Offset"/> ever assigned for
    /// <paramref name="treeId"/> / <paramref name="shardIndex"/>, or <c>-1</c>
    /// when the shard has never accepted an entry. Used by the WAL grain on
    /// activation to recover its next-offset counter without reading the whole
    /// log.
    /// <para>
    /// <b>This is a monotonic high-water mark, not a live-entry maximum, and
    /// the distinction is load-bearing (issue #3366).</b> An implementation
    /// that answers from its live entries regresses to <c>-1</c> once a trim
    /// removes them all, so the grain restarts allocation at offset <c>0</c>
    /// while the shard's durable trim watermark is still far above it. Every
    /// entry appended after that point is born at or below the watermark, and
    /// the next recovery classifies it as already-trimmed and discards it -
    /// silently destroying acknowledged writes. A trim must therefore never
    /// lower this value: after trimming through offset <c>N</c> an empty shard
    /// must still answer <c>N</c>, so the next offset allocated is <c>N + 1</c>.
    /// </para>
    /// <para>
    /// <c>AzureTableWalStorageProvider</c> is the reference shape - it
    /// point-reads a dedicated persisted <c>TAIL</c> row that records the
    /// highest committed offset independently of which entry rows still exist,
    /// so a trim cannot drag it down.
    /// </para>
    /// </summary>
    Task<long> GetHighestOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken);

    /// <summary>
    /// Returns the lowest <see cref="WalEntry.Offset"/> currently
    /// persisted for <paramref name="treeId"/> /
    /// <paramref name="shardIndex"/>, or <c>-1</c> when the WAL has no
    /// entries (either never written or fully trimmed). The default
    /// for an untrimmed shard is <c>0</c>; once
    /// <see cref="TrimAsync"/> has removed a prefix, this returns the
    /// first still-stored offset. Together with
    /// <see cref="GetHighestOffsetAsync"/> this lets a caller compute
    /// the number of live entries currently persisted as
    /// <c>highest - lowest + 1</c> without scanning the log; the WAL
    /// grain uses that pair to expose a trim-aware live entry count
    /// to diagnostics, dashboards, and back-pressure consumers.
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="cancellationToken">Cancellation token observed before the read.</param>
    Task<long> GetLowestOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken);

    /// <summary>
    /// Trims every entry with offset less than or equal to
    /// <paramref name="throughOffsetInclusive"/> from the WAL. Called by
    /// the GC predicate (<see cref="ILatticeWalGc"/>) once every consumer
    /// has acked past that point. Idempotent - trimming through an offset that
    /// has already been trimmed is a no-op. Trimming through an offset
    /// that does not yet exist is permitted; whether the trim point is
    /// retained for a future append is provider-specific.
    /// </summary>
    Task TrimAsync(
        string treeId,
        int shardIndex,
        long throughOffsetInclusive,
        CancellationToken cancellationToken);

    /// <summary>
    /// Returns the shard's durable trim watermark: the highest offset any
    /// <see cref="TrimAsync"/> has trimmed through, or <c>-1</c> when nothing has
    /// been trimmed. Returns <see langword="null"/> when the provider does not
    /// maintain one, which is the default.
    /// <para>
    /// Offsets are not dense: a flush abandoned at its deadline that never lands
    /// leaves a hole the WAL grain has already allocated past. A hole directly
    /// above a trim point is indistinguishable from a trim when judged by
    /// <see cref="GetLowestOffsetAsync"/>, so a reader that infers a trim from
    /// the lowest stored offset reports a spurious fall-off. The watermark is
    /// what separates the two (issue #4621): an offset at or below it was
    /// trimmed, and a missing offset above it is a hole.
    /// </para>
    /// <para>
    /// A provider that returns a watermark must persist it durably
    /// <i>before</i> it deletes any entry a trim removes, so a crash in between
    /// leaves the watermark above entries that still exist rather than a
    /// deleted range below a stale watermark, and must never return an entry at
    /// or below it from <see cref="ReadAsync"/> or report one from
    /// <see cref="GetLowestOffsetAsync"/>. A provider that returns
    /// <see langword="null"/> keeps every reader on the conservative rule that
    /// treats any jump in offsets as a trim.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="cancellationToken">Cancellation token observed before any I/O commences.</param>
    /// <returns>The trim watermark, <c>-1</c> when nothing was trimmed, or <see langword="null"/> when the provider keeps none.</returns>
    Task<long?> GetTrimWatermarkAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult<long?>(null);
    }

    /// <summary>
    /// Returns the shard's trim watermark exactly as
    /// <see cref="GetTrimWatermarkAsync"/> does, but re-derived from storage
    /// alone: a provider that caches the watermark to clamp its reads replaces
    /// the cached value with the one read here rather than keeping the larger of
    /// the two. A reader calls this when a partition has kept reporting entries
    /// it cannot read, so a cached watermark above the stored trim point - which
    /// hides every entry beneath it from <see cref="ReadAsync"/> - cannot
    /// outlive the next refresh (issue #6036).
    /// <para>
    /// The default delegates to <see cref="GetTrimWatermarkAsync"/>, which is
    /// correct for a provider that caches nothing.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1.</param>
    /// <param name="cancellationToken">Cancellation token observed before any I/O commences.</param>
    /// <returns>The trim watermark, <c>-1</c> when nothing was trimmed, or <see langword="null"/> when the provider keeps none.</returns>
    Task<long?> RefreshTrimWatermarkAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken) =>
        GetTrimWatermarkAsync(treeId, shardIndex, cancellationToken);

    /// <summary>
    /// Asks the provider to evaluate whether
    /// <paramref name="treeId"/> / <paramref name="shardIndex"/> is due for
    /// physical reclamation, and to perform it if its own policy says so.
    /// Called by the GC predicate (<see cref="ILatticeWalGc"/>) on a partition
    /// whose scan released nothing, so <see cref="TrimAsync"/> is not invoked
    /// for it on that pass.
    /// <para>
    /// This exists because for a log-structured backend the two are separable
    /// concerns that had been accidentally welded together. Trimming decides
    /// which <i>live</i> entries may be released, and is gated by consumers
    /// that have not yet applied them; reclamation returns space belonging to
    /// entries that are <i>already</i> trimmed and that nothing references. A
    /// provider that only reclaims as a side effect of being trimmed therefore
    /// cannot reclaim at all while the retention floor is held - and the floor
    /// being held is precisely the state in which the backlog is largest
    /// (issue #3207).
    /// </para>
    /// <para>
    /// The call carries no watermark and must not move one: it is not a trim,
    /// it grants no additional release, and it is safe to invoke on any shard
    /// at any time. Whether anything happens is entirely the provider's
    /// decision, taken against the same policy - and reported through the same
    /// instruments - as the evaluation <see cref="TrimAsync"/> performs. The
    /// contract is that the shard's <i>logical</i> contents are unchanged: the
    /// offsets <see cref="ReadAsync"/>, <see cref="GetLowestOffsetAsync"/> and
    /// <see cref="GetHighestOffsetAsync"/> report must be identical either
    /// side of the call.
    /// </para>
    /// <para>
    /// The default implementation is a no-op, which is correct and not an
    /// omission for a backend whose trim deletes its storage outright (the
    /// in-memory and Azure Table providers): deletion <i>is</i> reclamation
    /// there, so no dead bytes exist and there is nothing to evaluate. Only a
    /// backend that reclaims by rewriting - the file provider - has anything
    /// to do here.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="cancellationToken">Cancellation token observed before any I/O commences.</param>
    Task EvaluateCompactionAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Activation-time recovery hook. Called by the WAL grain's
    /// <c>OnActivateAsync</c> immediately after
    /// <see cref="GetHighestOffsetAsync"/>, before the grain accepts
    /// any appends, so the backend can reconcile any state that a
    /// crash between transactional phases may have left in a
    /// half-committed form. The method must complete (success or
    /// throw) before the grain is observable to callers.
    /// <para>
    /// The contract is "leave the log in a state where
    /// <see cref="GetHighestOffsetAsync"/>,
    /// <see cref="GetLowestOffsetAsync"/>, and
    /// <see cref="ReadAsync"/> all agree on the persisted tail" - the
    /// reconciliation step is permitted to either roll forward (commit
    /// missing manifest rows for fully-written batch partitions) or
    /// roll back (delete the orphan batch partitions), at the
    /// implementation's discretion.
    /// </para>
    /// <para>
    /// The default implementation is a no-op: single-transaction
    /// backends (the in-memory provider, any provider whose commit
    /// path is a single atomic operation) have no orphan state to
    /// reconcile. Multi-phase backends (the Azure Table Storage
    /// provider's per-batch partition + manifest layout) override
    /// this method to scan their commit log for orphans and either
    /// finish the commit or revert it.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="cancellationToken">Cancellation token observed before any I/O commences.</param>
    Task ReconcileAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Returns the approximate number of retained on-wire payload bytes
    /// currently persisted for <paramref name="treeId"/> /
    /// <paramref name="shardIndex"/> - the summed encoded length of every
    /// live WAL entry between the lowest and highest still-stored offset
    /// (post-trim). Used by the byte-accurate storage-usage aggregator
    /// (<c>ILattice.GetStorageUsageAsync</c>) and the advisory
    /// byte-pressure WAL retention policy to report the tree's <b>logical</b>
    /// WAL size without scanning the log on the hot path.
    /// <para>
    /// The figure is the retained <b>payload</b> byte total: it counts the
    /// encoded mutation bytes a provider stores per entry and deliberately
    /// excludes backend-specific per-row framing overhead (partition keys,
    /// row keys, column names), which varies by provider and is not part
    /// of the logical WAL size. Providers may compute it from a running
    /// counter maintained at append/trim time (the recommended O(1) path)
    /// or by a bounded metadata read; they must not scan the full log on
    /// every call. A provider whose trim leaves a partially-trimmed
    /// boundary batch may over-report by at most one batch's payload, which
    /// is bounded and acceptable for the advisory uses above.
    /// </para>
    /// <para>
    /// <b>This figure does not bound physical disk usage, and must not be
    /// used to.</b> It excludes framing, and - the dominant term for a
    /// log-structured backend - it excludes <i>dead</i> bytes: payload
    /// already trimmed but not yet physically reclaimed. A provider that
    /// reclaims space by rewriting a segment (the file provider compacts
    /// only once dead bytes reach a configured fraction of payload) can
    /// legitimately hold as many dead bytes as live ones, so the retained
    /// total can understate real occupancy by a factor approaching two.
    /// Callers that need occupancy - a disk ceiling, a usage report - must
    /// use <see cref="GetPhysicalByteSizeAsync"/> and fall back to this
    /// figure only when the provider returns the unsupported sentinel.
    /// </para>
    /// <para>
    /// The default implementation returns <c>-1</c> to signal "byte
    /// accounting unsupported" - the aggregator renders the affected
    /// surface as partial rather than reporting a wrong zero. Providers
    /// that can account bytes cheaply override this method to return a
    /// non-negative total (<c>0</c> for an empty or fully-trimmed shard).
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="cancellationToken">Cancellation token observed before any read.</param>
    /// <returns>The retained payload byte total (>= 0), or <c>-1</c> when the provider does not support byte accounting.</returns>
    Task<long> GetRetainedByteSizeAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(-1L);
    }

    /// <summary>
    /// Returns the number of bytes this provider <b>physically occupies</b>
    /// for <paramref name="treeId"/> / <paramref name="shardIndex"/>: every
    /// byte the backend is holding on the shard's behalf, whether or not it
    /// is still logically live. This is the figure that bounds disk, and the
    /// one a capacity ceiling or a usage report must consult.
    /// <para>
    /// It differs from <see cref="GetRetainedByteSizeAsync"/> in two ways,
    /// both of which it <i>includes</i> where the retained total excludes
    /// them: per-record framing overhead, and <b>dead bytes</b> - payload
    /// that has been trimmed but not yet physically reclaimed. Dead bytes
    /// are not an anomaly to be smoothed over; for a log-structured backend
    /// that reclaims space by rewriting a segment, they are a designed-in
    /// component of occupancy whose steady-state size is set by the
    /// provider's compaction policy, and they can equal the live payload.
    /// </para>
    /// <para>
    /// The figure must be cheap: providers answer it from a running counter
    /// or a bounded metadata read (the file provider returns its write
    /// position, which is the literal file length), and must never scan the
    /// log. It is permitted to be an at-a-moment snapshot that a concurrent
    /// append or compaction immediately invalidates.
    /// </para>
    /// <para>
    /// The default implementation returns <c>-1</c> to signal "physical
    /// accounting unsupported", the same sentinel convention
    /// <see cref="GetRetainedByteSizeAsync"/> uses. Callers fall back to the
    /// retained total in that case, which is the right approximation for a
    /// backend whose trim deletes rows outright (the in-memory and Azure
    /// Table providers) and therefore carries no dead bytes at all.
    /// </para>
    /// </summary>
    /// <param name="treeId">The WAL's tree id - the physical id the tree's data is written under (see <see cref="AppendBatchAsync"/>). Must not be <see langword="null"/>.</param>
    /// <param name="shardIndex">The WAL partition index within the tree, from 0 to the tree's pinned <see cref="LatticeOptions.WalPartitions"/> minus 1. Not a tree shard index: every shard of the tree shares these partitions.</param>
    /// <param name="cancellationToken">Cancellation token observed before any read.</param>
    /// <returns>The physical byte total (&gt;= 0), or <c>-1</c> when the provider does not support physical accounting.</returns>
    Task<long> GetPhysicalByteSizeAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(-1L);
    }
}
