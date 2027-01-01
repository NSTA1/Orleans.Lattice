using Orleans.Concurrency;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-shard write-ahead-log grain. The single source of truth for
/// every captured <see cref="WalRecord"/> destined for both leaf
/// recovery (single-cluster durability) and downstream shippers (cross-cluster replication, when registered). Grains are keyed by
/// <c>{treeId}/{partition}</c> where <c>partition</c> is a stable hash
/// of the entry's key modulo <see cref="LatticeOptions.WalPartitions"/>.
/// <para>
/// Append is the commit point - the originating grain awaits
/// <see cref="AppendAsync"/> before its own write returns, so a WAL
/// failure surfaces to the original writer instead of being silently
/// swallowed in a best-effort post-write append.
/// </para>
/// <para>
/// Entries are assigned a monotonically-increasing per-shard sequence
/// number on append. Reads are by sequence cursor, mirroring the
/// at-least-once / advance-strictly-on-ack semantics later phases use
/// to drive the outbound shipper.
/// </para>
/// </summary>
[Alias(TypeAliases.IWalShardGrain)]
internal interface IWalShardGrain : IGrainWithStringKey
{
    /// <summary>
    /// Persists <paramref name="entry"/> to the WAL and returns its
    /// assigned per-shard sequence number. Sequence numbers start at
    /// <c>0</c> and increase by one per append; gaps never appear in a
    /// successfully-persisted WAL.
    /// </summary>
    /// <param name="entry">The captured mutation record.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>The sequence number assigned to the appended entry.</returns>
    Task<long> AppendAsync(WalRecord entry, CancellationToken cancellationToken);

    /// <summary>
    /// Persists <paramref name="entries"/> to the WAL as a single
    /// grain-dispatch envelope and returns the per-shard sequence
    /// number assigned to each entry, in the same order as the input.
    /// Sequence numbers are dense and strictly ascending within the
    /// returned span (entry[i+1] == entry[i] + 1).
    /// <para>
    /// This is the batched counterpart to <see cref="AppendAsync"/>;
    /// the grain encodes every supplied <see cref="WalRecord"/> once,
    /// enqueues all encoded segments under a single state-gate hold,
    /// and parks every caller on a separate <see cref="TaskCompletionSource{TResult}"/>
    /// against a single in-flight flush. The whole batch shares one
    /// grain-dispatch turn (the caller pays one grain hop, not <c>N</c>);
    /// each entry's individual durability is signalled the same way
    /// <see cref="AppendAsync"/> signals it (per-entry TCS completion).
    /// </para>
    /// <para>
    /// All-or-nothing semantics are inherited from the underlying
    /// <see cref="IWalStorageProvider.AppendBatchAsync"/>: either every
    /// supplied entry is durably persisted before the returned task
    /// completes, or every entry's TCS faults with the same exception.
    /// The whole batch lands in a single per-batch flush window when
    /// the per-batch limits (<see cref="LatticeOptions.WalMaxBatchEntries"/>,
    /// <see cref="LatticeOptions.WalMaxBatchBytes"/>) allow it, and is
    /// transparently split across flushes by the same cutover protocol
    /// <see cref="AppendAsync"/> uses when the batch exceeds the limit.
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so multiple producer
    /// leaves / shard roots can enter the WAL grain concurrently and have
    /// their entries coalesce into the same in-flight flush window. Without
    /// this attribute the grain's default non-reentrant scheduling forces
    /// each caller to fully complete (assign offsets, kick a flush, await
    /// every per-entry TCS) before the next caller's turn starts, which
    /// pins the in-flight chain depth at 1 even when
    /// <see cref="LatticeOptions.WalMaxPendingBatches"/> is well above 1
    /// and starves the per-batch packer of concurrent entries. All
    /// mutable state inside the implementation is serialised by an
    /// internal state gate (offset assignment, pending-list mutation,
    /// in-flight cap enforcement), so concurrent interleaved turns are
    /// safe by construction and the dense / strictly-ascending offset
    /// invariant inside a single returned batch is preserved by the
    /// per-iteration gate hold.
    /// </para>
    /// </summary>
    /// <param name="entries">The captured mutation records to append, in caller-defined order. The returned offsets are parallel to this list.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>An immutable list of per-shard sequence numbers, one per input entry, in input order.</returns>
    [AlwaysInterleave]
    Task<IReadOnlyList<long>> AppendBatchAsync(IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken);

    /// <summary>
    /// The stamped counterpart of <see cref="AppendAsync"/> (epic #5605): appends
    /// <paramref name="entry"/> only if <paramref name="stamp"/> passes the append
    /// fence, checked under the same lock that assigns the offset. The stored record
    /// is unchanged; the stamp is never persisted.
    /// </summary>
    /// <param name="entry">The captured mutation record.</param>
    /// <param name="stamp">The authoring leaf, its claimed epoch, and optionally a routing generation.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>
    /// The allocated offset with the partition's unstamped watermark, or the reason
    /// the entry was rejected. A rejected entry was not allocated.
    /// </returns>
    /// <remarks>Called only while the caller's <see cref="IWalAppendFenceGate"/> is open.</remarks>
    Task<WalStampedAppendResult> AppendStampedAsync(WalRecord entry, WalAppendStamp stamp, CancellationToken cancellationToken);

    /// <summary>
    /// The stamped counterpart of <see cref="AppendBatchAsync"/> (epic #5605): each
    /// entry is checked against the append fence under the same lock that assigns
    /// its offset. The admitted entries are always a prefix; the result carries the
    /// per-entry outcome and the partition's unstamped watermark.
    /// </summary>
    /// <param name="entries">The captured mutation records, all authored under <paramref name="stamp"/>.</param>
    /// <param name="stamp">The authoring leaf, its claimed epoch, and optionally a routing generation.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>The per-entry offsets, the admitted prefix length, the watermark and the outcome.</returns>
    /// <remarks>Called only while the caller's <see cref="IWalAppendFenceGate"/> is open.</remarks>
    [AlwaysInterleave]
    Task<WalStampedBatchResult> AppendBatchStampedAsync(
        IReadOnlyList<WalRecord> entries,
        WalAppendStamp stamp,
        CancellationToken cancellationToken);

    /// <summary>
    /// Carries several callers' appends in one message: each part is exactly the
    /// arguments of one <see cref="AppendBatchAsync"/> (unstamped) or
    /// <see cref="AppendBatchStampedAsync"/> (stamped) call, and is appended as that
    /// call would be. The writer sends it when concurrent dispatches to this
    /// partition from one silo share one admission slot
    /// (<see cref="LatticeOptions.WalMergeConcurrentDispatches"/>).
    /// <para>
    /// The parts are started in order within this turn, so the grain sees the same
    /// sequence of appends as the same calls delivered back to back. Each part's
    /// result or exception is returned in its own outcome; one part failing never
    /// fails another.
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> like the
    /// calls it carries. A silo running an earlier build refuses the call while
    /// deserialising it, before any append, so the writer re-sends the parts as
    /// individual calls.
    /// </para>
    /// </summary>
    /// <param name="parts">The callers' appends, in the order to start them.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>One outcome per part, in the same order.</returns>
    [AlwaysInterleave]
    Task<WalMergedAppendOutcome[]> AppendMergedAsync(
        WalMergedAppendPart[] parts,
        CancellationToken cancellationToken);

    /// <summary>
    /// Claims append epoch <paramref name="epoch"/> for leaf <paramref name="leafId"/>
    /// at this partition (epic #5605): writes it to the partition's durable entry
    /// row as a conditional max-merge, then raises the in-memory entry under the
    /// offset lock and returns the allocator's next offset as the claim head. A
    /// re-presented claim (the same epoch, already durable) loads an entry this
    /// activation has not loaded.
    /// </summary>
    /// <param name="leafId">The claiming leaf's grain key.</param>
    /// <param name="epoch">The epoch the leaf's activation persisted in its epoch row; at least 1.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>
    /// Accepted with the claim head, or refused with the higher of the entry and the
    /// partition's retired floor, which the claim must exceed.
    /// </returns>
    /// <remarks>Called only while the caller's <see cref="IWalAppendFenceGate"/> is open.</remarks>
    [AlwaysInterleave]
    Task<WalAppendFenceClaimResult> ClaimAppendEpochAsync(Guid leafId, long epoch, CancellationToken cancellationToken);

    /// <summary>
    /// Arms <paramref name="leafId"/>'s activation at this partition (#5833, revision 2):
    /// the epoch claim of <see cref="ClaimAppendEpochAsync"/>, then, when
    /// <paramref name="deferredInitiator"/> is set, the re-claim of a deferred hand-off
    /// close's routing generation (C2), and the leaf's foreign high read after both (B1).
    /// A deferred generation below one this partition has already loaded is presented at
    /// the loaded value, so the arm takes the current head rather than being refused (C5).
    /// </summary>
    /// <param name="leafId">The arming leaf's grain key.</param>
    /// <param name="epoch">The epoch the leaf's activation persisted in its epoch row; at least 1.</param>
    /// <param name="activation">The arming activation's token (<see cref="WalAppendStamp.Activation"/>).</param>
    /// <param name="deferredInitiator">The initiator of a deferred close the leaf must resolve here, or <see cref="WalRoutingInitiator.None"/>.</param>
    /// <param name="deferredGeneration">That close's raised generation; ignored when the initiator is not set.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>The arm's outcome; see <see cref="WalAppendFenceArmResult"/>.</returns>
    /// <remarks>Called only while the caller's <see cref="IWalAppendFenceGate.IsPreArmOpen"/> holds.</remarks>
    [AlwaysInterleave]
    Task<WalAppendFenceArmResult> ArmAppendEpochAsync(
        Guid leafId,
        long epoch,
        Guid activation,
        WalRoutingInitiator deferredInitiator,
        long deferredGeneration,
        CancellationToken cancellationToken);

    /// <summary>
    /// Claims (or re-claims) routing generation <paramref name="generation"/> for
    /// <paramref name="initiator"/> at this partition (epic #5605), with the
    /// semantics of <see cref="ClaimAppendEpochAsync"/>, with the initiator's
    /// routing floor under the tree id (#5668, <see cref="RetireRoutingGenerationsAsync"/>)
    /// in place of the retired-epoch floor: a claim at or below it is refused. A
    /// re-claim at a hand-off close fences every write admitted under an older
    /// generation, and returns the allocator head the close records.
    /// </summary>
    /// <param name="initiator">The shard-level initiator; must be set.</param>
    /// <param name="generation">The generation to claim; at least 1.</param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>Accepted with the head, or refused with the entry the claim must exceed.</returns>
    /// <remarks>Called only while the caller's <see cref="IWalAppendFenceGate"/> is open.</remarks>
    [AlwaysInterleave]
    Task<WalAppendFenceClaimResult> ClaimRoutingGenerationAsync(
        WalRoutingInitiator initiator,
        long generation,
        CancellationToken cancellationToken);

    /// <summary>
    /// Retires leaf <paramref name="leafId"/>'s epoch entry at this partition (epic
    /// #5605): raises the partition's durable retired floor to at least the higher of
    /// the entry and <paramref name="rowEpoch"/>, then deletes the entry row and
    /// delists the leaf from the partition's append-epoch directory (#5634). Called
    /// when the leaf is retired, whether or not the fence gate is open; idempotent,
    /// and a no-op for a leaf with neither an entry nor an epoch row.
    /// </summary>
    /// <param name="leafId">The retired leaf's grain key.</param>
    /// <param name="rowEpoch">
    /// The value the retirement read from the leaf's epoch row; 0 when it has none;
    /// or <see cref="WalAppendFenceRows.RowEpochUnread"/> to have the partition read
    /// the row itself and return at once, with no floor or entry I/O, when the leaf
    /// has no row - it never claimed, or its clear already retired it.
    /// The floor must cover it as well as the entry (#5641): the clear deletes the
    /// epoch row, so a re-created incarnation starts again from 1, and a duplicate
    /// activation that wrote its row but not yet its entry here would otherwise
    /// share that epoch with it.
    /// </param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>The partition's retired floor after the retirement.</returns>
    [AlwaysInterleave]
    Task<long> RetireAppendEpochAsync(Guid leafId, long rowEpoch, CancellationToken cancellationToken);

    /// <summary>
    /// Retires every routing-generation entry this partition holds for its tree (epic
    /// #5605, #5668), when the tree is purged: raises each entry's initiator's durable
    /// routing floor to at least the entry, durable or loaded, then drops the loaded
    /// entries and deletes the entry rows. From then on this partition refuses a
    /// generation claim at or below its initiator's floor. Idempotent.
    /// </summary>
    /// <param name="shardCount">
    /// One past the highest shard index the tree ever allocated: the partition retires
    /// the entry of each of those shard roots and of the range-delete fence, plus any
    /// other initiator it has loaded.
    /// </param>
    /// <param name="cancellationToken">Cancellation token propagated from the originating call.</param>
    /// <returns>The highest of the tree id's routing floors after the retirement.</returns>
    [AlwaysInterleave]
    Task<long> RetireRoutingGenerationsAsync(int shardCount, CancellationToken cancellationToken);

    /// <summary>
    /// Returns up to <paramref name="maxEntries"/> entries with sequence
    /// number greater than or equal to <paramref name="fromSequence"/>,
    /// in ascending sequence order. The returned page carries the
    /// sequence number to use on the next call as
    /// <see cref="WalShardPage.NextSequence"/>.
    /// </summary>
    /// <param name="fromSequence">Inclusive starting sequence number.</param>
    /// <param name="maxEntries">Maximum number of entries to return; must be at least 1.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so catch-up readers
    /// (the materialised-view maintainer, leaf replay, fall-off detection,
    /// WAL introspection) do not head-of-line-block foreground appends.
    /// Without it the grain's default non-reentrant scheduling makes each
    /// read hold the single per-partition activation turn for the entire
    /// duration of the underlying provider round-trip (an Azure Table page
    /// fetch, paginated over the whole backlog), queuing every concurrent
    /// <see cref="AppendAsync"/> behind it and stalling the foreground write
    /// path. The read path touches only activation-immutable state
    /// (<c>_provider</c>, the tree / shard identity, the encoder, the mode
    /// resolvers) and committed provider rows - never the append-mutable
    /// state guarded by the internal state gate - so interleaving reads with
    /// appends is safe by construction; appends remain serialised by the
    /// same gate they already use.
    /// </remarks>
    [AlwaysInterleave]
    ValueTask<WalShardPage> ReadAsync(long fromSequence, int maxEntries, CancellationToken cancellationToken);

    /// <summary>
    /// Filtered counterpart of <see cref="ReadAsync"/> for a reader that owns
    /// <paramref name="filter"/> and discards every key-scoped record outside it
    /// - the leaf replay read path (issue #3565). Examines at most
    /// <paramref name="maxEntries"/> entries of the window
    /// <c>[<paramref name="fromSequence"/>, <paramref name="toSequenceInclusive"/>]</c>
    /// - clamped, like <see cref="ReadAsync"/>, to the durable gap-free prefix -
    /// and returns the entries the reader needs under the rule
    /// <see cref="IWalStorageProvider.ReadFilteredAsync"/> documents: every
    /// entry the filter does not exclude in full, no excluded entry, and the
    /// last entry examined routing-only when it is excluded. So
    /// <see cref="WalShardPage.NextSequence"/> still moves past everything the
    /// filter dropped, and an empty page still means the window holds nothing.
    /// <para>
    /// The rule is applied here whatever the configured
    /// <see cref="IWalStorageProvider"/> did, so no excluded payload crosses this
    /// grain's boundary even from a provider that decodes in full.
    /// </para>
    /// </summary>
    /// <param name="fromSequence">Inclusive starting sequence number.</param>
    /// <param name="toSequenceInclusive">Inclusive upper bound of the window; no entry above it is examined.</param>
    /// <param name="maxEntries">Maximum number of entries to examine; must be at least 1.</param>
    /// <param name="filter">The reader's ownership. An unbounded filter excludes nothing.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the
    /// same reason as <see cref="ReadAsync"/>: a replay read must not
    /// head-of-line-block foreground appends.
    /// </remarks>
    [AlwaysInterleave]
    ValueTask<WalShardPage> ReadFilteredAsync(
        long fromSequence,
        long toSequenceInclusive,
        int maxEntries,
        WalKeyFilter filter,
        CancellationToken cancellationToken);

    /// <summary>
    /// Reads the settled records at or above <paramref name="fromSequence"/>, past the
    /// readable head when an earlier append is still open (issue #6979). A record of an
    /// append that is open, or was given up on and may still land, is left out. The page is
    /// filtered as <see cref="ReadFilteredAsync"/>'s; its
    /// <see cref="WalShardPage.NextSequence"/> is where the next page starts, past the
    /// bound once nothing is left.
    /// <para>
    /// For an opening leaf only, which must hold every acknowledged record it owns before it
    /// answers. <b>What it returns never moves a read position</b>: an append left out can
    /// still land below it. A silo running an earlier build does not have it; its cut
    /// reports no highest stored offset, so no leaf asks for it.
    /// </para>
    /// </summary>
    /// <param name="fromSequence">Inclusive starting sequence number.</param>
    /// <param name="toSequenceInclusive">Inclusive upper bound, the cut's highest stored offset.</param>
    /// <param name="maxEntries">Maximum number of entries to examine; must be at least 1.</param>
    /// <param name="filter">The reader's ownership. An unbounded filter excludes nothing.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    ValueTask<WalShardPage> ReadSettledAsync(
        long fromSequence,
        long toSequenceInclusive,
        int maxEntries,
        WalKeyFilter filter,
        CancellationToken cancellationToken);

    /// <summary>
    /// A skip plan for <c>[<paramref name="fromSequence"/>, <paramref name="toSequenceInclusive"/>]</c>,
    /// clamped to the durable gap-free prefix (issue #6166), answered from this activation's
    /// append summaries without a storage read: up to <paramref name="maxSteps"/> contiguous
    /// steps from <paramref name="fromSequence"/>, each either a span holding no entry the
    /// reader keeps - passed, ended by its last entry routing-only, which is what
    /// <see cref="ReadFilteredAsync"/> of the span returns with its intermediate markers
    /// elided - or a span that may hold one, which the caller reads. An empty plan proves
    /// nothing, and the caller reads the window.
    /// </summary>
    /// <param name="fromSequence">Inclusive starting sequence number.</param>
    /// <param name="toSequenceInclusive">Inclusive upper bound of the window.</param>
    /// <param name="filter">The reader's ownership.</param>
    /// <param name="stampedShard">
    /// The shard index the reader judges keyed records by through their stamped shard
    /// index, when it has no shard map, so a record stamped for another shard may also be
    /// passed; <see langword="null"/> for none. With an unbounded filter and none, nothing
    /// is skipped.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same reason as <see cref="ReadAsync"/>.</remarks>
    /// <param name="maxSteps">The most steps to plan; at least 1.</param>
    [AlwaysInterleave]
    ValueTask<WalSkipStep[]> SkipUnownedAsync(
        long fromSequence,
        long toSequenceInclusive,
        WalKeyFilter filter,
        int? stampedShard,
        int maxSteps,
        CancellationToken cancellationToken);

    /// <summary>
    /// Bytes-shaped counterpart to <see cref="ReadAsync"/>. Returns the
    /// same per-shard window of entries strictly greater than or equal
    /// to <paramref name="fromSequence"/>, ascending, up to
    /// <paramref name="maxEntries"/>, but each entry carries the
    /// pre-encoded payload bytes the canonical
    /// <see cref="IWalRecordEncoder"/> wrote at append time instead of
    /// the materialised <see cref="WalRecord"/>. The replication
    /// shipper drains this method to feed the framing-only outbound
    /// transport seam without paying a per-send Orleans envelope
    /// serialize - the encode happens once at append time and the
    /// bytes are reused verbatim on every send to every peer.
    /// <para>
    /// Implementations resolve the encoded bytes from the underlying
    /// <see cref="IWalStorageProvider.ReadEncodedAsync"/> seam, which
    /// providers that natively store encoded bytes (the Azure Table
    /// provider) override to return rows verbatim.
    /// </para>
    /// </summary>
    /// <param name="fromSequence">Inclusive starting sequence number.</param>
    /// <param name="maxEntries">Maximum number of entries to return; must be at least 1.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same reason as
    /// <see cref="ReadAsync"/>: the replication shipper drains this method
    /// continuously, and without interleaving each shipping read would hold
    /// the single per-partition activation turn across its provider
    /// round-trip and starve foreground <see cref="AppendAsync"/> calls. The
    /// shipping read touches only activation-immutable state and committed
    /// provider rows, so it is safe to interleave with the gate-serialised
    /// append path.
    /// </remarks>
    [AlwaysInterleave]
    ValueTask<WalShardShippingPage> ReadShippingAsync(long fromSequence, int maxEntries, CancellationToken cancellationToken);

    /// <summary>
    /// Returns the next sequence number that will be assigned by the
    /// next successful <see cref="AppendAsync"/>. Equal to the number
    /// of entries currently persisted. <c>0</c> when the WAL is empty.
    /// </summary>
    ValueTask<long> GetNextSequenceAsync(CancellationToken cancellationToken);

    /// <summary>
    /// The consistent cut a splitting leaf reads (#5837, D4): the readable head, the
    /// highest offset an author other than <paramref name="reader"/>'s activation may have
    /// allocated for its leaf - with its persisted narrow's forwards excluded and the stale
    /// high of each donor close it carries included - and the unstamped high for the keys
    /// in <c>[<paramref name="lowInclusive"/>, <paramref name="highExclusive"/>)</c>
    /// (#5851, K1-K6; both <see langword="null"/> reads every key), all in one turn. The
    /// reader passes the range it owns, read in the same turn as the call. A silo running
    /// an earlier build does not have it; the leaf then reads the heads alone and caps
    /// them at its own frontier, as before.
    /// </summary>
    /// <remarks>
    /// Marked <see cref="AlwaysInterleaveAttribute"/> (issue #6166). The cut is read
    /// synchronously under the shard's state gate, which is what makes it one consistent
    /// reading; it never awaits, so interleaving cannot split it. Without the attribute it
    /// queued behind every exclusive turn that awaits storage - a single-entry append holds
    /// its turn across its flush - and every leaf of the tree reads it on each activation
    /// and stall drive, so the queue grew with the tree's leaf count.
    /// </remarks>
    [AlwaysInterleave]
    Task<WalSplitCut> GetSplitCutAsync(WalAppendStamp reader, string? lowInclusive, string? highExclusive, CancellationToken cancellationToken);

    /// <summary>
    /// The report a stamped append by <paramref name="reader"/> would carry back in this
    /// turn (#5851, R1), without appending: the shared unstamped watermark and the
    /// highest offset another author may have allocated for the reader's leaf - its
    /// foreign high for the reader's activation and narrow tag, never below the leaf's
    /// eviction floor, and the stale high of each donor close the reader carries. Read
    /// with the code the append response uses; attributes nothing. <c>-1</c> for a reader
    /// naming no leaf or no activation. A silo running an earlier build does not have it;
    /// the leaf then treats its partition as unreported, as before.
    /// </summary>
    [AlwaysInterleave]
    Task<long> ReadLeafReportAsync(WalAppendStamp reader, CancellationToken cancellationToken);

    /// <summary>
    /// Returns the head a reader may resume from: one past the highest sequence a
    /// read would expose. It is at or below <see cref="GetNextSequenceAsync"/>,
    /// lower while a flush is in flight, while an abandoned flush may still land,
    /// or while a trailing hole sits above every stored entry (issue #4621). A
    /// reader that resumes from the raw next sequence past such an offset can have
    /// a write land below its position and never see it; one that resumes from
    /// this head re-reads at most entries it already holds.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Marked <see cref="AlwaysInterleaveAttribute"/>, as <see cref="GetSplitCutAsync"/> and
    /// for the same reason (issue #6166): it is read synchronously under the state gate, and
    /// every leaf activation probes it once per partition.
    /// </remarks>
    [AlwaysInterleave]
    ValueTask<long> GetReadableHeadAsync(CancellationToken cancellationToken);

    /// <summary>
    /// <see cref="GetReadableHeadAsync"/>, returned once every record below it can be read
    /// from the log's store by any silo. A provider can return an append before it makes
    /// it readable (<see cref="IWalStorageProvider.WaitForAppendVisibilityAsync"/>), and
    /// only this silo's provider knows of it. So a reader that goes to the store itself,
    /// as the copy of a log move does, meets no gap below this head that is filled later.
    /// A silo running an earlier build does not have it; the move then copies with the
    /// source fenced, as before.
    /// </summary>
    /// <param name="cancellationToken">Cancels the wait.</param>
    [AlwaysInterleave]
    ValueTask<long> GetPublishedHeadAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the partition's durable incarnation (issue #5896, condition I3):
    /// the in-memory copy of <see cref="WalShardFloorState.Incarnation"/>, so the
    /// call touches no storage. A replay page cached at one incarnation is never
    /// served at another.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    ValueTask<long> GetIncarnationAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Durably advances the partition's incarnation (issue #5896, condition I1)
    /// and returns the new value. Called by every path that resets, truncates or
    /// rewrites the partition under the same physical tree id, after the change
    /// and before the partition admits a new append. The value is persisted
    /// before it is published, and a failed write leaves it where it was and
    /// throws, so the caller fails closed.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<long> AdvanceIncarnationAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the state observer's resume floor in one grain call: the lowest
    /// offset the storage provider still persists, or, when it persists none,
    /// one past its monotonic high-water mark (zero for a shard that has never
    /// stored an entry). The floor is derived from persisted state only, never
    /// from the in-memory allocator, so an append whose offset is reserved but
    /// not yet stored cannot make a still-valid cursor look expired (issue
    /// #5205). For an untrimmed shard the floor is zero. After
    /// <see cref="IWalStorageProvider.TrimAsync"/> removes a prefix (driven by
    /// <see cref="ILatticeWalGc"/> once every consumer has acked past that point)
    /// the floor rises to the first still-stored offset, so state-observation
    /// cursors can detect when a requested resume offset has fallen behind the
    /// retained prefix. This is not an atomic retention snapshot or a
    /// transaction-purge watermark.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<long> GetResumeFloorAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the lowest sequence number this shard still stores, or
    /// <c>-1</c> when it stores nothing (empty, or trimmed through its last
    /// entry). Read from the storage provider, so it reflects every
    /// <see cref="IWalStorageProvider.TrimAsync"/> and is not clamped by a
    /// transient hole below an in-flight flush: every entry the shard still
    /// retains has a sequence at or above the returned value. The transaction
    /// registry's decision-purge guard reads it (issue #4508).
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<long> GetLowestRetainedSequenceAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the shard's trim watermark - the highest sequence any trim has
    /// trimmed through, <c>-1</c> when nothing has been - when a reader may trust
    /// it, or <see langword="null"/> when it may not: the storage provider keeps
    /// no watermark, or a silo in the cluster predates the build whose providers
    /// persist it (issue #4621). A sequence at or below a trusted watermark was
    /// trimmed; a missing sequence above it is a hole that was never written. A
    /// reader given <see langword="null"/> must treat any jump in sequences as a
    /// trim.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<long?> GetTrimWatermarkAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the trim watermark as <see cref="GetTrimWatermarkAsync"/> does,
    /// re-derived from storage through
    /// <see cref="IWalStorageProvider.RefreshTrimWatermarkAsync"/>, so a value the
    /// provider cached above the stored trim point stops hiding entries from
    /// reads. A reader calls it when a partition keeps reporting entries it cannot
    /// read (issue #6036).
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<long?> RefreshTrimWatermarkAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Tells the activation that a trim through <paramref name="trimmedThrough"/> is
    /// about to be applied to its storage provider, so it stops serving entries at or
    /// below that offset from its tail read cache. A trimmer calls it before
    /// <see cref="IWalStorageProvider.TrimAsync"/>, so no read can be answered from
    /// memory with an entry storage no longer holds and fall-off stays observable
    /// (issue #6777).
    /// </summary>
    /// <param name="trimmedThrough">The highest offset the trim removes.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>: it only raises
    /// an in-memory floor under the state gate, so it must not queue behind a flush.
    /// </remarks>
    [AlwaysInterleave]
    Task NoteTrimPendingAsync(long trimmedThrough, CancellationToken cancellationToken);

    /// <summary>
    /// Returns the retention tail for fall-off detection in one grain call.
    /// Uses the trusted trim watermark, clamped to the next sequence; without
    /// watermark support, uses the first readable entry or the next sequence
    /// when no entry is readable. Provider reads retain their sequential order.
    /// Interleaves like the fallback page read so polling cannot block appends.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    Task<long> GetTailOffsetAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the approximate number of retained on-wire payload bytes
    /// currently persisted in this WAL shard, or <c>-1</c> when the
    /// configured <see cref="IWalStorageProvider"/> does not support byte
    /// accounting. Trim-aware: <see cref="IWalStorageProvider.TrimAsync"/>
    /// reduces the figure as a prefix is removed. The byte-accurate
    /// storage-usage aggregator (<see cref="ILattice.GetStorageUsageAsync"/>)
    /// sums this across a tree's WAL shards to report the tree's retained
    /// WAL footprint. Forwards to
    /// <see cref="IWalStorageProvider.GetRetainedByteSizeAsync"/> under the
    /// silo's usage-scan bound
    /// (<see cref="LatticeOptions.MaxConcurrentWalUsageScansPerSilo"/>): a scan
    /// that cannot take a slot within a short fixed wait is refused and also
    /// returns <c>-1</c>, so callers treat it exactly like an unsupported
    /// surface (issue #6017).
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so a storage-usage
    /// poll never queues behind an in-flight <c>AppendBatchAsync</c> /
    /// <c>TrimAsync</c> turn. The call is a read-only manifest scan on
    /// the underlying provider; it touches no shared in-grain state and
    /// safely interleaves with concurrent appends and trims (the
    /// returned figure is an at-a-moment snapshot, bounded over-report
    /// by one batch's worth of slack across a concurrent trim, exactly
    /// the contract callers already expect).
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    Task<long> GetRetainedByteSizeAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns the bytes this WAL shard's backend <b>physically occupies</b>,
    /// inclusive of per-record framing and of dead (trimmed but not yet
    /// reclaimed) payload, or <c>-1</c> when the configured
    /// <see cref="IWalStorageProvider"/> does not support physical accounting.
    /// Forwards directly to
    /// <see cref="IWalStorageProvider.GetPhysicalByteSizeAsync"/>.
    /// <para>
    /// This, not <see cref="GetRetainedByteSizeAsync"/>, is the figure that
    /// answers "how much disk is this shard using". The retained total omits
    /// dead bytes, which for a log-structured backend are a designed-in
    /// component of occupancy that can equal the live payload, so it can
    /// understate real usage by a factor approaching two.
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for
    /// the same reason as <see cref="GetRetainedByteSizeAsync"/>: a
    /// storage-usage poll must never queue behind an in-flight append or trim
    /// turn. The call reads a counter on the provider and touches no shared
    /// in-grain state, so the returned figure is an at-a-moment snapshot that a
    /// concurrent append or compaction may immediately invalidate.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    Task<long> GetPhysicalByteSizeAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Reads physical occupancy followed by retained payload size in one grain
    /// call. Each is an at-a-moment provider observation, not an atomic pair;
    /// unsupported surfaces retain their <c>-1</c> sentinel. The retained read
    /// is bounded exactly as <see cref="GetRetainedByteSizeAsync"/> is, so a
    /// refused scan reports a retained <c>-1</c> beside a real physical figure.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    Task<(long Retained, long Physical)> GetByteSizesAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Diagnostic helper: returns the number of entries currently
    /// persisted in this WAL shard. <b>Trim-unaware</b> -
    /// <see cref="IWalStorageProvider.TrimAsync"/> reduces the
    /// persisted footprint without updating this counter, so callers
    /// that need the trim-aware live footprint must use
    /// <see cref="GetResumeFloorAsync"/> instead. Retained
    /// as an obsolete forwarder for one minor version so existing
    /// callers compile without immediate change.
    /// </summary>
    [Obsolete("Use GetResumeFloorAsync instead. GetEntryCountAsync is not trim-aware and will be removed in a future minor version.", DiagnosticId = "LATTICE0001")]
    Task<long> GetEntryCountAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Quiesces this WAL shard for an administrative placement move: raises a
    /// fence that refuses new appends, flushes any pending batch, drains every
    /// in-flight flush so the source provider's tail is stable, and returns the
    /// stable highest offset for the move coordinator to copy.
    /// <para>
    /// The fence is validated against <paramref name="expectedPlacementVersion"/>:
    /// if the activation resolved its provider against a different placement
    /// version the call returns a non-quiesced result rather than fencing, so a
    /// coordinator working from a stale view aborts instead of quiescing the
    /// wrong activation. The fence self-heals: if the coordinator never completes
    /// the cutover, the <paramref name="lease"/> expires and a subsequent append
    /// deactivates the shard so the next activation re-resolves placement from
    /// the durable pin.
    /// </para>
    /// <para>
    /// The tail is reported only when it is stable. If the drain budget
    /// force-faulted in-flight appends, or a flush deadline abandoned a provider
    /// call, whose writes may still land, the call returns a non-quiesced result
    /// with <see cref="WalMoveQuiesceResult.DrainIncomplete"/> set, and the
    /// coordinator must not copy (issue #4525). The in-memory fence this call
    /// raises dies with the activation; the coordinator's durable fence in the
    /// placement pin is what fences any activation that replaces it.
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the fence is raised
    /// promptly even while appends are queued against the activation.
    /// </para>
    /// </summary>
    /// <param name="expectedPlacementVersion">The placement version the coordinator observed; the fence is only raised when it matches the activation's resolved version.</param>
    /// <param name="lease">How long the fence stays valid before an append self-heals by deactivating.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    Task<WalMoveQuiesceResult> QuiesceForMoveAsync(long expectedPlacementVersion, TimeSpan lease, CancellationToken cancellationToken);

    /// <summary>
    /// Forces this WAL shard activation to deactivate as the final cutover step
    /// of an administrative placement move, after the durable pin has been
    /// flipped. The next activation (on any silo) re-resolves placement from the
    /// pin and routes to the new provider. Idempotent and safe to call on an
    /// already-quiesced shard.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the deactivation request
    /// is not queued behind a fenced activation's pending turns.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    [AlwaysInterleave]
    Task DeactivateForMoveAsync(CancellationToken cancellationToken);
}
