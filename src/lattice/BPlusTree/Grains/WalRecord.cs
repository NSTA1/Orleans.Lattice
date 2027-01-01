using Orleans.Lattice.Primitives;

namespace Orleans.Lattice;

/// <summary>
/// A single change-feed record captured at commit time by the replication
/// package. Authored synchronously inside the originating grain's write
/// path (via the core <see cref="IMutationObserver"/> hook) and forwarded
/// to the registered <c>IReplogSink</c> before the grain method returns,
/// so the captured value is guaranteed to be the value that was just
/// committed - replication consumers never need to re-read the primary.
/// <para>
/// The shape is deliberately flat: every field necessary to apply the
/// mutation on a remote cluster (op, key, range bound, value bytes,
/// hybrid-logical clock, tombstone flag, expiry, origin cluster id) is a
/// top-level <c>[Id]</c> slot so the record round-trips through the
/// Orleans serializer without depending on any internal core DTO.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.WalRecord)]
[Immutable]
public readonly record struct WalRecord
{
    /// <summary>The WAL tree id the mutation was committed under.</summary>
    [Id(0)] public string TreeId { get; init; }

    /// <summary>The kind of mutation.</summary>
    [Id(1)] public MutationKind Op { get; init; }

    /// <summary>
    /// The key for <see cref="MutationKind.Set"/> / <see cref="MutationKind.Delete"/>,
    /// or the inclusive start key for <see cref="MutationKind.DeleteRange"/>.
    /// </summary>
    [Id(2)] public string Key { get; init; }

    /// <summary>
    /// The exclusive end key for <see cref="MutationKind.DeleteRange"/>;
    /// <c>null</c> for <see cref="MutationKind.Set"/> and <see cref="MutationKind.Delete"/>.
    /// </summary>
    [Id(3)] public string? EndExclusiveKey { get; init; }

    /// <summary>
    /// The committed value for <see cref="MutationKind.Set"/>; <c>null</c>
    /// for deletes and range deletes.
    /// <para>
    /// <b>Wire-shape note:</b> the canonical
    /// <see cref="OrleansBinaryWalRecordEncoder"/> codec strips this
    /// slot on CRDT-mode <see cref="MutationKind.Set"/> entries that
    /// carry a non-<see langword="null"/> <see cref="Delta"/> (every
    /// <see cref="LatticeMergeMode"/> other than
    /// <see cref="LatticeMergeMode.LwwRegister"/>): the receiver-side
    /// apply path dispatches every typed CRDT mode through
    /// <see cref="Delta"/> + the primitive's <c>MergeDelta</c>, so
    /// the full-state byte payload is pure overhead on both the
    /// storage WAL and the cross-cluster wire. The non-prepared
    /// CRDT-delta producer no longer materialises the post-merge state
    /// into this slot at all - <see cref="Orleans.Lattice.BPlusTree.Grains.WalRecordBuilder.ForCrdtDelta"/>
    /// leaves it <see langword="null"/> in the in-grain instance too, so
    /// the durable writer path pays no O(state) post-merge serialisation
    /// to feed a slot the encoder drops. Both the receiver-side apply and
    /// the activation-time cold-rebuild replay reconstruct the post-fold
    /// state by folding <see cref="Delta"/> into the current visible state.
    /// Prepared saga entries (<see cref="IsPrepared"/>) are the exception:
    /// they keep <see cref="Value"/> at both layers because the receiver
    /// buckets the merged-state value into its per-tx pending bucket and
    /// folds the typed <see cref="Delta"/> only on the terminal commit.
    /// <see cref="LatticeMergeMode.LwwRegister"/> entries are unaffected
    /// and continue to carry the canonical payload at both wire and
    /// storage layers.
    /// </para>
    /// </summary>
    [Id(4)] public byte[]? Value { get; init; }

    /// <summary>
    /// The <see cref="HybridLogicalClock"/> stamped on the committed entry
    /// for <see cref="MutationKind.Set"/> and <see cref="MutationKind.Delete"/>.
    /// For <see cref="MutationKind.DeleteRange"/> this carries the
    /// producer's authoring issue HLC - the single HLC pinned across the
    /// entire range-delete fan-out via <see cref="LatticeHlcOverrideContext"/>
    /// and stamped verbatim on every per-leaf tombstone. Receivers honour
    /// this value on their own apply seam so cross-origin LWW resolution
    /// agrees with the producer: a DeleteRange authored at frontier <c>T</c>
    /// cannot overwrite a foreign-origin write whose HLC is strictly
    /// greater than <c>T</c>. Legacy WAL entries persisted before this
    /// invariant was enforced carry <see cref="HybridLogicalClock.Zero"/>;
    /// receivers detect the sentinel and fall back to a freshly-ticked
    /// local HLC for back-compat (the historical buggy behaviour - cross
    /// -origin LWW is not preserved in that mode and operators should
    /// upgrade producers).
    /// </summary>
    [Id(5)] public HybridLogicalClock Timestamp { get; init; }

    /// <summary>
    /// <c>true</c> when the committed entry is a tombstone
    /// (<see cref="MutationKind.Delete"/> and <see cref="MutationKind.DeleteRange"/>
    /// always set this).
    /// </summary>
    [Id(6)] public bool IsTombstone { get; init; }

    /// <summary>
    /// Absolute UTC tick at which the committed entry expires, or <c>0</c>
    /// when it does not expire. Preserved end-to-end for
    /// <see cref="MutationKind.Set"/>; always <c>0</c> for deletes.
    /// </summary>
    [Id(7)] public long ExpiresAtTicks { get; init; }

    /// <summary>
    /// Identifier of the cluster that authored this mutation. Stamped at
    /// commit time from either the mutation's pre-existing
    /// <see cref="LatticeMutation.OriginClusterId"/> (for replays of a
    /// remote write) or the validated local cluster id (for local-origin
    /// writes when the replication package is registered; empty in
    /// single-cluster hosts). Receivers use this to attribute origin and
    /// break replication cycles. Will be non-empty for every entry
    /// produced by the replication-package commit-time observer because
    /// its options validator rejects an empty cluster id at first-resolve
    /// time; empty for entries authored by single-cluster hosts and for
    /// hand-constructed entries used in tests.
    /// </summary>
    [Id(8)] public string? OriginClusterId { get; init; }

    /// <summary>
    /// Declared <see cref="LatticeMergeMode"/> the receiver should use to
    /// apply this entry. Stamped at commit time from the producer-side
    /// <see cref="ILatticeMergeModeResolver"/>; defaults to
    /// <see cref="LatticeMergeMode.LwwRegister"/> for hand-constructed
    /// entries and for entries decoded from older wire formats that
    /// pre-date this field.
    /// <para>
    /// <b>Wire-shape note:</b> this slot is serialised at wire id
    /// <c>26</c> so the declared merge mode is durable on the encoded
    /// record and recoverable without any out-of-band context. The
    /// canonical <see cref="OrleansBinaryWalRecordEncoder"/> codec omits
    /// the slot from the bytes whenever it holds the enum default
    /// (<see cref="LatticeMergeMode.LwwRegister"/>) - the overwhelmingly
    /// common plain-LWW write - so the steady-state byte shape is
    /// unchanged; only the typed-CRDT modes (which already drop the
    /// stripped post-merge <see cref="Value"/> payload) pay the one or
    /// two extra bytes. Persisting the mode is required because the WAL
    /// <i>storage</i> replay path has no per-batch framing header to
    /// hoist it from, and the activation-cached
    /// <see cref="ILatticeMergeModeResolver.Resolve(string)"/> result is
    /// not a sound source: it returns <see langword="null"/> for every
    /// tree the resolver does not know (every tree on a single-cluster
    /// host, and any replicated-host tree absent from the configured
    /// replicated set), so a delta-only CRDT record would replay as an
    /// LWW null and silently empty the key (see issue #926).
    /// <para>
    /// The cross-cluster ship path still carries the mode once per batch
    /// in the framing header (<c>EncodedBatchHeader.Mode</c>) and the
    /// receiver-side apply seam re-stamps every decoded entry via
    /// <see cref="IWalRecordEncoder.Decode(System.ReadOnlySpan{byte}, string, LatticeMergeMode)"/>;
    /// that override is now idempotent because the decoded record already
    /// carries the same mode from its own bytes. The wire id <c>9</c>
    /// (the slot's original tag, retired when it was briefly de-tagged)
    /// is permanently reserved and must never be reused for a different
    /// field, because legacy WAL bytes authored while it was tagged still
    /// carry it; Orleans silently drops the unknown id <c>9</c> on decode
    /// and such records fall back to the default, exactly as a pre-CRDT
    /// LWW entry does.
    /// </para>
    /// </para>
    /// </summary>
    [Id(26)]
    public LatticeMergeMode Mode { get; init; }

    /// <summary>
    /// Sparse causal-plus vector-clock frontier
    /// (<c>{originClusterId &#8594; HybridLogicalClock}</c>) captured at
    /// commit time. Mirrors the ambient
    /// <see cref="LatticeVectorClockContext"/> on the originating grain
    /// write (preserved verbatim from
    /// <see cref="LatticeMutation.VectorClock"/>) so receivers can run a
    /// causal dependency check before applying the entry. The slot is
    /// strictly additive on the wire: legacy peers and entries authored
    /// before this slot existed decode as <see langword="null"/>, which
    /// receivers treat as the empty frontier so the apply path is
    /// indistinguishable from today's per-origin-only high-water-mark
    /// check. Stored as the absolute frontier on the in-memory record;
    /// transports that need a more compact form encode through
    /// <c>VectorClockCodec</c>
    /// </summary>
    [Id(10)] public Orleans.Lattice.VersionVector? VectorClock { get; init; }

    /// <summary>
    /// Compact representation of the causal predecessors of this entry.
    /// Initially aliased one-to-one with <see cref="VectorClock"/>: the
    /// canonical commit-time observer stamps an identical reference into
    /// both slots so a receiver that only consults
    /// <see cref="DependencySummary"/> reads the same frontier the
    /// dependency check sees. Reserved as a distinct slot so a future
    /// summary shape (for example a Bloom filter over predecessor HLCs)
    /// can ship without re-numbering the wire format. Decodes as
    /// <see langword="null"/> for legacy peers and pre-causal-plus
    /// entries.
    /// </summary>
    [Id(11)] public Orleans.Lattice.VersionVector? DependencySummary { get; init; }

    /// <summary>
    /// Pre-merge author's delta in opaque-bytes form, or
    /// <see langword="null"/> when the producer did not author a typed
    /// CRDT delta. Mirrored verbatim from
    /// <see cref="LatticeMutation.Delta"/>. When non-<see langword="null"/>,
    /// the bytes are the JSON-serialised form of the public typed
    /// delta DTO matching <see cref="Mode"/>; receivers dispatch on the
    /// mode to pick the deserialiser and call <c>MergeDelta</c> on the
    /// loaded primitive. Strictly additive on the wire; legacy peers
    /// and entries authored before this slot existed decode as
    /// <see langword="null"/>, which receivers treat as "no typed delta,
    /// fall back to the LWW / opaque-bytes apply over
    /// <see cref="Value"/>".
    /// <para>
    /// The wire id <c>13</c> matches the slot previously named
    /// <c>DeltaPayload</c>; the rename is source-breaking but wire-
    /// compatible. The companion <c>DeltaKind</c> string (formerly id
    /// <c>12</c>) was retired in the same change because receivers now
    /// dispatch on <see cref="Mode"/>; that wire id is permanently
    /// reserved and must never be reused for a different field.
    /// </para>
    /// </summary>
    [Id(13)] public byte[]? Delta { get; init; }

    /// <summary>
    /// Total number of entries in the enclosing atomic transaction
    /// (a <c>SetManyAtomicAsync</c> saga). Single-key writes and
    /// non-atomic batches stamp <c>0</c>; an atomic N-key write stamps
    /// <c>N</c> on every per-key emit. Mirrored verbatim from the
    /// producing <see cref="LatticeMutation.AtomicBatchSize"/>. Sibling
    /// membership is keyed by the existing <c>TransactionId</c> the
    /// core mutation observer already supplies; this slot is the
    /// canonical completeness signal a receiver-side staging buffer
    /// reads to detect when every entry of a batch has arrived.
    /// Strictly additive on the wire: legacy peers and entries
    /// authored before this slot existed decode as <c>0</c>, which a
    /// receiver with atomic-batch delivery enabled treats identically
    /// to a single-key write.
    /// </summary>
    [Id(14)] public int AtomicBatchSize { get; init; }

    /// <summary>
    /// Zero-based position of this entry within the enclosing atomic
    /// transaction; <c>0</c> for non-atomic writes. Mirrored verbatim
    /// from the producing <see cref="LatticeMutation.AtomicBatchIndex"/>.
    /// Strictly additive on the wire: legacy peers and entries
    /// authored before this slot existed decode as <c>0</c>.
    /// </summary>
    [Id(15)] public int AtomicBatchIndex { get; init; }

    /// <summary>
    /// Stable identifier of the enclosing atomic transaction
    /// (<c>SetManyAtomicAsync</c> saga). Mirrored verbatim from the
    /// producing <see cref="LatticeMutation.TransactionId"/>; every
    /// per-key emit inside the same saga shares a single
    /// transaction id. Public single-key and non-atomic batch writes stamp a fresh
    /// ambient id for the logical call; convergence-only or hand-constructed paths
    /// that publish without a leading public entry point can still carry
    /// <see cref="Guid.Empty"/>.
    /// <para>
    /// Strictly additive on the wire: legacy peers and entries
    /// authored before this slot existed decode as
    /// <see cref="Guid.Empty"/>, which receivers treat identically
    /// to a single-key non-atomic write regardless of the
    /// <see cref="AtomicBatchSize"/> slot's value (an entry without
    /// a transaction id has no sibling membership to detect).
    /// </para>
    /// </summary>
    [Id(16)] public Guid TransactionId { get; init; }

    /// <summary>
    /// <c>true</c> when this entry is a saga prepare-phase per-key
    /// write - a <see cref="MutationKind.Set"/> or <see cref="MutationKind.Delete"/>
    /// authored inside a <c>SetManyAtomicAsync</c> saga whose terminal
    /// mark has not yet been appended on its WAL partition. Mirrored
    /// verbatim from the producing
    /// <see cref="LatticeMutation.IsPrepared"/>. Receivers route
    /// <c>IsPrepared=true</c> entries into the per-leaf in-memory
    /// pending-tx map and filter them out of the visible projection
    /// until the matching <see cref="MutationKind.TxCommit"/> /
    /// <see cref="MutationKind.TxAbort"/> terminal mark replays through
    /// the standard projection path. <see cref="MutationKind.TxCommit"/>
    /// and <see cref="MutationKind.TxAbort"/> entries always carry
    /// <see cref="IsPrepared"/> as <c>false</c> - terminals are the
    /// resolution, not the prepare. Strictly additive on the wire:
    /// legacy peers and entries authored before this slot existed
    /// decode as <c>false</c>, which preserves the legacy
    /// "every Set / Delete is immediately visible" semantics.
    /// </summary>
    [Id(17)] public bool IsPrepared { get; init; }

    /// <summary>
    /// Logical chain-shard index that authored this entry - mirrored
    /// verbatim from <see cref="LatticeMutation.ShardIndex"/>. Stamped
    /// at commit time by the foreground commit path. Used by
    /// activation-time WAL replay on the receiving leaf to filter out
    /// records authored by sibling chain shards that share a WAL
    /// partition. Strictly additive on the wire: legacy peers and
    /// entries authored before this slot existed decode as <c>0</c>,
    /// which a receiving leaf with no persisted
    /// <c>LeafNodeState.ShardIndex</c> (also a legacy state shape)
    /// treats as "apply unconditionally" for back-compat with the V1
    /// single-shard layout. Replication-compatible: the slot rides
    /// the existing producer/consumer wire path so peers running
    /// pre-Option A code ignore the field, and post-Option A peers
    /// stamp the receiver's local shard index when re-committing
    /// through the local foreground path (so the filter at the
    /// receiver is keyed against the receiver's own routing).
    /// </summary>
    [Id(18)] public int ShardIndex { get; init; }

    /// <summary>
    /// Total number of source-cluster shards the enclosing atomic-write
    /// saga touched - i.e. the count of distinct
    /// <c>(originClusterId, sourceShardIndex)</c> terminal records the
    /// producer ships for this transaction. Stamped only on terminal
    /// records (<see cref="MutationKind.TxCommit"/> /
    /// <see cref="MutationKind.TxAbort"/>) at terminal-broadcast time
    /// from the saga coordinator's authoritative
    /// <c>TxRegistryState.Participants</c> set - which records every
    /// source shard that handled a prepare-phase write, including
    /// shadow-forward destinations. Every prepare-phase entry stamps
    /// <c>0</c>; non-saga writes stamp <c>0</c>.
    /// <para>
    /// Used by the receiver's <c>LatticeGrain.ApplyTxTerminalAsync</c>
    /// to gate the per-tree <c>ITxRegistryGrain</c> linearization mark
    /// until every per-shard terminal of the saga has arrived. Without
    /// this gate a receiver reader concurrent with replication of a
    /// multi-shard <c>SetManyAtomicAsync</c> can observe a strict
    /// subset of the saga's keys at the new value while the remaining
    /// shards still show the pre-saga value, because the first
    /// terminal flips the registry to <c>Committed</c> and unblocks
    /// reader-side resolution against the partial set of shards whose
    /// prepared records have arrived. The gating tally is keyed by
    /// source shard index, tolerates duplicate-delivery retries, and
    /// adopts a monotonically non-decreasing
    /// <c>max(seenExpected, incomingAtomicShardCount)</c> view of the
    /// expected count so a source-side mid-saga shadow-forward split
    /// that grows the touched-shard set between successive terminals
    /// is absorbed without missing the gate.
    /// </para>
    /// <para>
    /// Strictly additive on the wire: legacy peers and entries
    /// authored before this slot existed decode as <c>0</c>, which
    /// the receiver treats as "no gating information available" and
    /// falls back to the legacy "mark on first terminal" semantics -
    /// preserving today's best-effort cross-cluster atomic visibility
    /// against legacy shippers.
    /// </para>
    /// </summary>
    [Id(19)] public int AtomicShardCount { get; init; }

    /// <summary>
    /// <c>true</c> when the entry was authored by the leaf's merge
    /// channel (<see cref="MutationKind.Set"/> / <see cref="MutationKind.Delete"/>
    /// produced by <c>MergeEntriesAsync</c>, sibling-redistribute,
    /// snapshot-restore, or replication-apply) rather than a foreground
    /// caller-issued write. Mirrored verbatim from the producing
    /// <see cref="LatticeMutation.IsMerge"/>. Strictly additive on the
    /// wire: legacy peers and entries authored before this slot existed
    /// decode as <c>false</c>, which preserves the pre-slot
    /// "every entry is a foreground write" assumption.
    /// </summary>
    [Id(20)] public bool IsMerge { get; init; }

    /// <summary>
    /// <c>true</c> when the entry was authored by the saga
    /// cross-migration backstop path (a destination leaf catching up
    /// missing pre-saga values from the source leaf at terminal time).
    /// Mirrored verbatim from the producing
    /// <see cref="LatticeMutation.IsBackstop"/>. Strictly additive on
    /// the wire: legacy peers and entries authored before this slot
    /// existed decode as <c>false</c>.
    /// </summary>
    [Id(21)] public bool IsBackstop { get; init; }

    /// <summary>
    /// Classifies the entry as a user-driven write
    /// (<see cref="MutationCategory.User"/>) or a maintenance-driven
    /// write (<see cref="MutationCategory.Maintenance"/> - structural
    /// rewrites, tombstone reaps). Mirrored verbatim from the producing
    /// <see cref="LatticeMutation.Category"/>. Strictly additive on the
    /// wire: legacy peers and entries authored before this slot existed
    /// decode as <see cref="MutationCategory.User"/>, matching the
    /// pre-slot wire-compat default applied by
    /// <c>WalRecordConverter.FromWalRecord</c>.
    /// </summary>
    [Id(22)] public MutationCategory Category { get; init; }

    /// <summary>
    /// The keys a <see cref="MutationKind.DeleteRange"/> removed, or <see langword="null"/> on a
    /// record of another kind.
    /// <para>
    /// The authoring leaf lists the keys it found (issue #7057), and evaluates a predicate
    /// <b>once</b>, so replay and replication tombstone exactly these keys, whatever they hold
    /// themselves. A long list is spread over several records with the same stamp
    /// (<see cref="WalRecordBuilder.MaxListedKeyBytes"/>). <see langword="null"/> on a range delete
    /// without a predicate that v10.6.0 or an earlier version logged: the range bounds then drive
    /// the closure.
    /// </para>
    /// </summary>
    [Id(23)] public IReadOnlyList<string>? MatchedKeys { get; init; }

    /// <summary>
    /// The cross-tree coordinator key (the caller-supplied
    /// <c>operationId</c>) when this terminal belongs to a sub-saga of a
    /// multi-tree atomic write, or <see langword="null"/> for a
    /// single-tree saga terminal and every non-terminal entry. Stamped
    /// only on terminal records (<see cref="MutationKind.TxCommit"/> /
    /// <see cref="MutationKind.TxAbort"/>) of a cross-tree sub-saga, from
    /// the ambient set by <c>AtomicWriteGrain.BroadcastTerminalsAsync</c>.
    /// <para>
    /// Used together with <see cref="CrossTreeParticipants"/> by the
    /// receiver's replication-apply path to drive the <b>receiver-side
    /// cross-tree visibility barrier</b>: instead of flipping this tree's
    /// per-tree registry the moment this tree's per-shard terminal tally
    /// completes (which would expose tree A committed while tree B is
    /// still pre-saga on the receiver), the receiver delegates this tree's
    /// decision to a per-operation <c>ILatticeCrossTreeReceiverGrain</c>
    /// keyed by <c>(originClusterId, operationId)</c> and only releases
    /// every participating tree together once every participant tree the
    /// receiver replicates has had its terminal arrive.
    /// </para>
    /// <para>
    /// Strictly additive on the wire: legacy peers and entries authored
    /// before this slot existed (and every single-tree saga terminal)
    /// decode as <see langword="null"/>, which the receiver treats as
    /// "not a cross-tree terminal" and routes through the existing
    /// single-tree per-shard gate unchanged.
    /// </para>
    /// </summary>
    [Id(24)] public string? CrossTreeOperationId { get; init; }

    /// <summary>
    /// The full, canonical (ordinal-sorted, de-duplicated) set of logical
    /// tree ids that participate in the enclosing cross-tree atomic write,
    /// or <see langword="null"/> for a single-tree saga terminal and every
    /// non-terminal entry. Stamped only on the terminal records of a
    /// cross-tree sub-saga alongside <see cref="CrossTreeOperationId"/>.
    /// <para>
    /// The receiver intersects this set with the trees it actually
    /// replicates (from <c>LatticeReplicationOptions.ReplicatedTrees</c>)
    /// to compute the <i>wait set</i> the receiver-side barrier blocks on.
    /// A receiver that replicates only a subset of the participating trees
    /// waits only for that subset's terminals - a cross-tree batch
    /// spanning a mix of replicated and non-replicated trees is a valid,
    /// supported configuration. Every terminal of one operation carries
    /// the identical participant set; the receiver freezes it on the first
    /// terminal and rejects a mismatching later terminal.
    /// </para>
    /// <para>
    /// Strictly additive on the wire: legacy / single-tree terminals
    /// decode as <see langword="null"/>.
    /// </para>
    /// </summary>
    [Id(25)] public IReadOnlyList<string>? CrossTreeParticipants { get; init; }

    /// <summary>
    /// Whether this saga prepare-phase record is stamped with its prepare's
    /// <i>original</i> stamp (issue #4522): minted by the leaf the routing tier
    /// dispatched the prepare to, or carried verbatim from that leaf by a split's
    /// shadow-forward or retroactive sweep. Mirrors
    /// <see cref="LatticeMutation.PrepareStampOriginal"/>, so the activation-time
    /// replay classifies the rebuilt pending bucket exactly as the foreground
    /// write did. Meaningful only when <see cref="IsPrepared"/> is set.
    /// <para>
    /// Strictly additive on the wire and in every write-ahead-log store: each
    /// encoder and storage provider persists the record through the canonical
    /// Orleans serializer, so a record authored before the slot existed decodes
    /// as <see langword="false"/> (unmarked, keeping the pre-#4522 drain), and an
    /// older decoder skips the unknown id. Ignored by a replication receiver,
    /// which re-authors its own prepare record; a replicated prepare's bucket
    /// carries its origin cluster id and drains at the source stamp regardless.
    /// </para>
    /// </summary>
    [Id(27)] public bool PrepareStampOriginal { get; init; }

    /// <summary>
    /// The migration provenance (<c>LwwValue.IsMigrated</c>) of the value this
    /// record stores: set on a cross-shard migration import, and on a saga value
    /// stored at an original prepare stamp carried from another shard - its
    /// prepare, its drain and its committed-values backstop (issue #4564) - and on
    /// the prepare of a replicated batch that another shard passed on (issue #7065). Mirrors
    /// <see cref="LatticeMutation.IsMigrated"/>, so the activation-time replay
    /// restores the flag the foreground write stored and a later migration import
    /// is admitted or dropped exactly as it would have been before the leaf
    /// reactivated.
    /// <para>
    /// Strictly additive on the wire and in every write-ahead-log store, like
    /// <see cref="PrepareStampOriginal"/>: a record authored before the slot
    /// existed decodes as <see langword="false"/>, which is how replay treated
    /// every record before it, and an older decoder skips the unknown id.
    /// </para>
    /// </summary>
    [Id(28)] public bool IsMigrated { get; init; }

    /// <summary>
    /// Whether the record's stamp was carried from a write that was already
    /// appended - set by the commit-log writer when the producer stamped the
    /// record under a <see cref="LatticeHlcOverrideContext"/> that is not marked
    /// as freshly minted (issue #4586). A carried stamp is exempt from the WAL
    /// partition's clock floor, because the identity it names was first appended
    /// fresh at a lower offset. Only the appending partition reads it.
    /// <para>
    /// Strictly additive on the wire and in every write-ahead-log store: a record
    /// authored before the slot existed decodes as <see langword="false"/>, and an
    /// older decoder skips the unknown id.
    /// </para>
    /// </summary>
    [Id(29)] public bool IsCarriedStamp { get; init; }

    /// <summary>
    /// The decision stamps of the cross-tree write a shipped terminal belongs to
    /// (issue #4684): per participating tree, that tree's snapshot export epoch
    /// read after the decision was durable. Set by the replication shipper on
    /// the wire copy of a terminal only, never in the write-ahead log; a
    /// receiver's cross-tree barrier compares a participant's stamp with the
    /// export it imported that participant from. Strictly additive on the wire:
    /// an older decoder skips the unknown id, and a record without it decodes as
    /// <see langword="null"/>.
    /// </summary>
    /// <remarks>
    /// Internal, so the JSON grain-storage serializer would skip it without
    /// <c>[JsonProperty]</c>; a parked record in replication grain state lost it
    /// on every reload from Azure Table storage (issue #5579).
    /// </remarks>
    [Id(30)]
    [Newtonsoft.Json.JsonProperty]
    internal IReadOnlyDictionary<string, long>? CrossTreeDecisionStamps { get; init; }

    /// <summary>
    /// The decision sequences of the cross-tree write a shipped terminal belongs
    /// to (issue #4733), beside <see cref="CrossTreeDecisionStamps"/> and set the
    /// same way: on the wire copy only. A receiver keeps its decided tombstone
    /// for the operation until the origin's purge frontier passes them.
    /// </summary>
    /// <remarks>Carries <c>[JsonProperty]</c> for the same reason as <see cref="CrossTreeDecisionStamps"/>.</remarks>
    [Id(31)]
    [Newtonsoft.Json.JsonProperty]
    internal IReadOnlyDictionary<string, long>? CrossTreeDecisionSequences { get; init; }

    /// <summary>
    /// The authenticated principal that authored this write, stamped from
    /// <see cref="LatticeAuthorContext.CurrentTrusted"/> when the record is built
    /// (issue #6394). <see langword="null"/> unless a trusted server-side writer
    /// set it under a system-origin scope. Marked for Newtonsoft so JSON-backed
    /// grain state does not drop the internal member.
    /// </summary>
    [Id(32)]
    [Newtonsoft.Json.JsonProperty]
    internal string? Principal { get; init; }

    /// <summary>
    /// What the leaf that wrote this delete knew of open batches (issue #7006). See
    /// <see cref="DeleteScope"/>. A plain write has one only if it found an open batch's change of its key, or a newer
    /// CRDT row (issue #7173). The row that a batch's CRDT change has left (<see cref="IsRowLeftByCommit"/>, or a backstop) names those that delete the key or write it
    /// plain and are still open (issue #7131). <see langword="null"/> on every other record, and on what an older build wrote. An older
    /// decoder skips it.
    /// </summary>
    [Id(33)]
    [Newtonsoft.Json.JsonProperty]
    internal DeleteScope? DeleteScope { get; init; }

    /// <summary>
    /// The stamp of the delete a CRDT change, or a copied value, was put on top of (issue #7021): what the row held
    /// below that stamp was gone when the change was added. <see langword="null"/> when the leaf knew of
    /// no delete under the row, and on a later change of a build that let only the first one after the
    /// delete name it (issue #7080). A plain value that had replaced a counter names its own stamp when a
    /// division hands it over, because it replaced all that is older. A plain value that a batch prepares names
    /// <see cref="HybridLogicalClock.Zero"/> if the key was empty (issue #7172). An older decoder skips it.
    /// </summary>
    internal HybridLogicalClock? BuildsOnDelete
    {
        get => Others?.BuildsOnDelete;
        init => Others = OtherStamps.Of(value, Others?.ReplacedAt);
    }

    /// <summary>The stamps that few records carry, in one object. Lists of this record are copied as a whole wherever the log is read.</summary>
    [Id(34)]
    [Newtonsoft.Json.JsonProperty]
    internal OtherStamps? Others { get; init; }

    /// <summary>
    /// Set on a value that a shard split, merge or import copied in: the kind of CRDT value as which
    /// the leaf joined it with its own row, or <see cref="LatticeMergeMode.LwwRegister"/> if it found
    /// none to join (issue #7038). A change logged just before the record may be missing in
    /// <see cref="Value"/>, so an opening joins it with the row again if that is a CRDT value.
    /// <see langword="null"/> for a value that replaces the row, and from an older build. An older
    /// decoder skips it.
    /// </summary>
    internal LatticeMergeMode? JoinedAs
    {
        get => JoinedAsCode == 0 ? null : (LatticeMergeMode)(JoinedAsCode - 1);
        init => JoinedAsCode = value is { } kind ? checked((byte)((int)kind + 1)) : (byte)0;
    }

    /// <summary><see cref="JoinedAs"/> in one byte: 0 for none, otherwise one more than the kind.</summary>
    [Id(35)]
    [Newtonsoft.Json.JsonProperty]
    internal byte JoinedAsCode { get; init; }

    /// <summary>
    /// Set on a copied value whose sender knew every delete under it (issue #7049), and on a CRDT change of a leaf
    /// (issue #7082): <see cref="BuildsOnDelete"/> then names the newest, and <see langword="null"/> there means none.
    /// <see langword="false"/> when the sender did not say, as one of an older build. An older decoder skips it.
    /// </summary>
    [Id(36)]
    [Newtonsoft.Json.JsonProperty]
    internal bool KnowsDeletes { get; init; }

    /// <summary>
    /// On a prepare that stages a CRDT change in a tree that declares no merge mode: the kind of value the change is for
    /// (issue #7094). <see cref="Mode"/> stays as the tree has it, since a peer region refuses a record whose mode is
    /// not the one it has for the tree. An older decoder skips it and takes the prepare for a plain value.
    /// </summary>
    internal LatticeMergeMode? StagedAs
    {
        get => StagedAsCode == 0 ? null : (LatticeMergeMode)(StagedAsCode - 1);
        init => StagedAsCode = value is { } kind ? checked((byte)((int)kind + 1)) : (byte)0;
    }

    /// <summary><see cref="StagedAs"/> in one byte: 0 for none, otherwise one more than the kind.</summary>
    [Id(37)]
    [Newtonsoft.Json.JsonProperty]
    internal byte StagedAsCode { get; init; }

    /// <summary>
    /// On a prepare of a whole value: by which order it replaces the CRDT changes that other batches make to its key
    /// (issue #7131). A copy of the prepare says what the original says. <see langword="null"/> on every other record, in a
    /// tree that declares a CRDT kind, and from an older build: the tree then decides
    /// (<see cref="BatchValueOrders.Of"/>). An older decoder skips it.
    /// </summary>
    internal BatchValueOrder? ValueOrder
    {
        get => ValueOrderCode == 0 ? null : (BatchValueOrder)(ValueOrderCode - 1);
        init => ValueOrderCode = value is { } order ? checked((byte)((int)order + 1)) : (byte)0;
    }

    /// <summary><see cref="ValueOrder"/> in one byte: 0 for none, otherwise one more than the order.</summary>
    [Id(38)]
    [Newtonsoft.Json.JsonProperty]
    internal byte ValueOrderCode { get; init; }

    /// <summary>
    /// On a copied row that was put above the row it met: the stamp of the delete or plain value it stands on, or is, where that is older than what the
    /// record says (issue #7131). Another cluster's change is older or newer than that one. <see langword="null"/> on nearly every record. An older
    /// decoder skips it.
    /// </summary>
    internal HybridLogicalClock? ReplacedAt
    {
        get => Others?.ReplacedAt;
        init => Others = OtherStamps.Of(Others?.BuildsOnDelete, value);
    }

    /// <summary>
    /// On the end of a committed batch: the tree declared <see cref="LatticeMergeMode.LwwRegister"/> when it was logged, so the batch's CRDT changes count as the
    /// whole values they bring (issue #7131). <see langword="false"/> from a build that does not say it. An older decoder skips it.
    /// </summary>
    [Id(39)]
    [Newtonsoft.Json.JsonProperty]
    internal bool TakesWholeValues { get; init; }

    /// <summary>
    /// On the end of a committed batch: the shard was told of the end alone, and of no key what became of it, so it is over for all keys (issue #7131). Otherwise a leaf waits for the keys that
    /// a copied row has named. <see langword="false"/> from a build that does not say it. An older decoder skips it.
    /// </summary>
    [Id(40)]
    [Newtonsoft.Json.JsonProperty]
    internal bool EndsAllKeys { get; init; }

    /// <summary>
    /// Whether this is the row a batch's commit has left above a delete that its prepare did not name (issue #7031). It
    /// tells only an opening of this leaf something new: the change itself was logged with the prepare.
    /// </summary>
    internal bool IsRowLeftByCommit => KnowsDeletes && Delta is null && !IsMerge && !IsMigrated;

    /// <summary>The kind of the CRDT change the record carries. What the tree declares goes before what the record says.</summary>
    internal LatticeMergeMode ChangeKind => Mode != LatticeMergeMode.LwwRegister ? Mode : StagedAs ?? LatticeMergeMode.LwwRegister;
}

