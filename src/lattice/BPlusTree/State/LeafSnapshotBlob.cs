namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Persisted state row for <see cref="Grains.ILeafSnapshotStorageGrain"/>.
/// Holds a point-in-time copy of a single leaf grain's entry cache
/// together with the WAL offset the snapshot is consistent with.
/// <para>
/// The blob is the safety net for the leaf-state collapse: a
/// leaf whose persisted <c>ProjectionCheckpointOffset</c> would
/// otherwise fall off WAL retention captures its current projection
/// into this row, and the reactivation path prefers the snapshot
/// over a from-scratch WAL replay whenever the snapshot offset is
/// strictly newer than the persisted checkpoint.
/// </para>
/// <para>
/// At most one snapshot exists per leaf; a successful capture
/// overwrites the previous blob via a single Orleans
/// <c>WriteStateAsync</c> call on the storage grain. No historical
/// retention is intended; the WAL remains the long-term audit trail.
/// </para>
/// <para>
/// The blob implements <see cref="ILatticeBinaryPersistedState"/>,
/// so it is persisted through the Orleans binary serializer rather than the
/// default JSON grain-storage serializer. On a large leaf the JSON path has
/// to materialise the base64-encoded payload as one contiguous UTF-16
/// string, roughly 2.7x the frame, which is the allocation that exhausts
/// the heap when a silo replays a warm volume (issue #2481). Opting the
/// blob in is safe because every member of its state carries an
/// <c>[Id(n)]</c>: it already crosses a grain-call boundary on every
/// capture, so the binary serializer is already the arbiter of what
/// survives a round trip. The stored format is self-describing, so blobs
/// written as JSON by an earlier build are still read correctly and no
/// migration is required.
/// </para>
/// <para>
/// <b>This type is deliberately NOT <c>[Immutable]</c>, and that absence is
/// load-bearing rather than an oversight.</b> Marking it would be silent data
/// corruption in persisted state, which is why the reasoning is recorded here
/// rather than left to be re-derived. The blob IS mutated after construction:
/// <see cref="Grains.ILeafSnapshotStorageGrain.GetSnapshotByteSizeAsync"/>
/// lazily back-fills <see cref="SnapshotBytes"/> on its two recompute paths,
/// assigning into the storage grain's LIVE persisted state. Because
/// <c>LeafSnapshotStorageGrain.LoadAsync</c> returns <c>state.State</c> by
/// reference, the deep copy Orleans performs on the way out is currently the
/// only thing isolating a caller from that state - so suppressing the copy at
/// the type level would hand a caller an object the storage grain still
/// writes to, and hand its later mutations back into <c>SaveAsync</c>.
/// </para>
/// <para>
/// The supportable form is the member-level marking used on
/// <see cref="Rows"/> and <see cref="EncodedRows"/> below: those carry
/// essentially the whole mass of a snapshot and are immutable by
/// construction, so sharing them removes the allocation that matters while
/// the blob shell keeps being copied. Reach for that, not for the type
/// attribute. This is signposted because the shape invites the opposite
/// conclusion - the type has <c>[GenerateSerializer]</c> and <c>[Alias]</c>
/// and no <c>[Immutable]</c>, while the attribute is used widely elsewhere in
/// this assembly, so the absence reads as an omission until you find the
/// back-fill.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LeafSnapshotBlob)]
internal sealed class LeafSnapshotBlob : ILatticeBinaryPersistedState
{
    /// <summary>
    /// WAL offset (under "SCANNED through offset N inclusive"
    /// semantics, matching the projection checkpoint it is captured
    /// from - issue #2270, not "applied through") at which the
    /// projection in <see cref="Rows"/> is consistent, or
    /// <see langword="null"/> when partition 0 has no captured prefix.
    /// The projection is nonetheless consistent through that offset:
    /// the entries replay advanced over without applying are, by
    /// construction, ones outside this leaf's key range or shard, so
    /// they could not have changed <see cref="Rows"/>. A reactivation
    /// that prefers this snapshot must resume WAL replay strictly
    /// after this offset (<c>SnapshotOffset + 1</c>).
    /// <para>
    /// Nullable rather than a <c>-1</c> sentinel (issue 1888). A grain-storage
    /// serializer omits any member equal to <c>default(T)</c>, so under a
    /// <c>long</c> with a <c>-1</c> initializer a snapshot consistent through WAL
    /// offset <c>0</c> wrote <c>0</c>, had it dropped, and reloaded claiming
    /// nothing had been captured - discarding the blob on exactly the cold-restart
    /// path it exists to serve. Offset <c>0</c> is a legitimate captured prefix
    /// rather than an off state, so the initializer could not simply be removed.
    /// <c>default(long?)</c> is <see langword="null"/>, so a written <c>0</c> is no
    /// longer a default the serializer may drop.
    /// </para>
    /// <para>
    /// Blobs persisted before this member became nullable carry the literal
    /// <c>-1</c> (non-default for <c>long</c>, so it was written rather than
    /// omitted). Every reader folds a negative scalar onto the same "nothing
    /// captured" reading as <see langword="null"/> - see
    /// <see cref="ScalarOffsetOrSentinel"/> - so a legacy blob is read exactly as
    /// it always was. New captures normalise "unset" to <see langword="null"/>, so
    /// there is a single canonical representation going forward.
    /// </para>
    /// </summary>
    [Id(0)] public long? SnapshotOffset { get; set; }

    /// <summary>
    /// <see cref="SnapshotOffset"/> as the <c>-1</c>-sentinel scalar the coverage
    /// arithmetic works in, folding <see langword="null"/> (unset) and a legacy
    /// negative value onto the same "nothing captured" reading.
    /// <para>
    /// Declared as a method rather than a property on purpose, for the same reason
    /// <see cref="HasBinaryRowPayload"/> is: the blob is persisted through
    /// grain-storage serializers that serialise public properties reflectively, and
    /// a computed property would be written into every persisted row.
    /// </para>
    /// </summary>
    internal long ScalarOffsetOrSentinel()
        => SnapshotOffset is { } offset && offset >= 0 ? offset : -1L;

    /// <summary>
    /// Normalises a <c>-1</c>-sentinel scalar offset into the nullable
    /// representation this member stores, so a capture that covers nothing persists
    /// <see langword="null"/> rather than reintroducing a negative sentinel.
    /// </summary>
    internal static long? NormalizeScalarOffset(long offset)
        => offset >= 0 ? offset : null;

    /// <summary>
    /// Legacy canonical byte-row contents of the leaf's entry cache at
    /// <see cref="SnapshotOffset"/>. May be empty when the leaf had
    /// no live keys at capture time (a freshly created leaf whose
    /// projection is empty still has a meaningful checkpoint
    /// offset). Never <see langword="null"/>.
    /// <para>
    /// This slot is the <em>legacy</em> row carrier. A blob captured by a
    /// build that encodes rows into <see cref="EncodedRows"/> leaves this
    /// empty, and every reader should go through
    /// <see cref="EnumerateRows"/> / <see cref="GetRowCount"/> rather than
    /// reading it directly, so it sees the rows whichever encoding they
    /// arrived in. The slot itself is retained forever: blobs persisted
    /// before the binary encoding existed carry their rows here and must
    /// stay readable indefinitely.
    /// </para>
    /// <para>
    /// Marked <see cref="ImmutableAttribute"/> so Orleans shares this reference
    /// across a grain call instead of deep-copying it. See the note on
    /// <see cref="EncodedRows"/>, which carries the same marking for the same
    /// reason; a legacy blob's rows live here, so leaving this slot copied would
    /// simply move the failure onto pre-frame blobs.
    /// </para>
    /// </summary>
    [Id(1)][Immutable] public IReadOnlyList<LeafSnapshotRow> Rows { get; set; } = Array.Empty<LeafSnapshotRow>();

    /// <summary>
    /// Wall-clock <see cref="DateTime.Ticks"/> at the moment the
    /// snapshot was captured. Diagnostic only - the reactivation
    /// preference logic compares <see cref="SnapshotOffset"/>
    /// against the leaf's persisted checkpoint, not this stamp.
    /// </summary>
    [Id(2)] public long CapturedAtTicks { get; set; }

    /// <summary>
    /// Precomputed byte-accurate footprint of <see cref="Rows"/> using the
    /// same UTF-8-key + stored-value-length formula the leaf surface uses
    /// for <see cref="LeafStats.StateBytes"/>. Populated once at capture
    /// time by <see cref="Grains.ILeafSnapshotStorageGrain.SaveAsync"/> so
    /// <see cref="Grains.ILeafSnapshotStorageGrain.GetSnapshotByteSizeAsync"/>
    /// is a constant-time field read. Wire-compatible: legacy persisted
    /// blobs without this field decode to <c>0</c>, and the storage grain
    /// lazily back-fills the slot on the first byte-size read so the figure
    /// converges to the correct value without forcing a re-capture.
    /// </summary>
    [Id(3)] public long SnapshotBytes { get; set; }

    /// <summary>
    /// Per-partition WAL offset the projection in <see cref="Rows"/> is
    /// consistent through, under the same "SCANNED through offset N
    /// inclusive" semantics as the scalar <see cref="SnapshotOffset"/>
    /// (issue #2270).
    /// Slot <c>p</c> holds the checkpoint offset partition <c>p</c> was
    /// captured at; slot <c>0</c> mirrors <see cref="SnapshotOffset"/>.
    /// A partition that had never checkpointed at capture time holds the
    /// <c>-1</c> "nothing scanned" sentinel.
    /// <para>
    /// This exists because under the default <c>WalPartitions = 8</c> the
    /// scalar <see cref="SnapshotOffset"/> only describes partition 0; the
    /// coverage-gated WAL-GC trim floor (see
    /// <c>BPlusLeafGrain.ResolveDurablePinForPartition</c>) needs the
    /// per-partition covered offset to authorise trimming each partition's
    /// checkpointed prefix, and the rehydrate path needs it to advance each
    /// partition's persisted checkpoint independently. Wire-compatible:
    /// legacy blobs captured before this field decode to <see langword="null"/>,
    /// which the readers treat as "only partition 0 is covered, at
    /// <see cref="SnapshotOffset"/>".
    /// </para>
    /// </summary>
    [Id(4)] public long[]? SnapshotOffsetsByPartition { get; set; }

    /// <summary>
    /// Compact binary encoding of the leaf's entry cache produced by
    /// <see cref="LeafSnapshotCodec.Encode"/>, or <see langword="null"/> for a
    /// legacy blob whose rows live in <see cref="Rows"/>.
    /// <para>
    /// The legacy shape persists <see cref="Rows"/> as an object graph, which
    /// under the default JSON grain-storage serializer costs a property-name
    /// envelope and a base64 string for every single row. The frame collapses
    /// that to one length-prefixed buffer of raw value bytes, and lets the
    /// decode path run without materialising a key string, a base64 buffer, or
    /// a scratch array per row.
    /// </para>
    /// <para>
    /// Adoption is by dual-read with lazy rewrite, never by migration.
    /// <see cref="LeafSnapshotCodec.HasFrameMagic"/> sniffs the encoding on
    /// load, so a legacy blob is decoded from <see cref="Rows"/> exactly as it
    /// always was, and is only re-encoded into this slot when the leaf next
    /// captures naturally. Nothing rewrites a blob eagerly and nothing
    /// discards one: the coverage-gated WAL GC trims a checkpointed prefix
    /// because a snapshot covers it, so a snapshot that became unreadable over
    /// a trimmed prefix would be data loss rather than a slow start.
    /// </para>
    /// <para>
    /// Wire-compatible: legacy persisted blobs decode this slot to
    /// <see langword="null"/>, and a blob carrying a frame leaves
    /// <see cref="Rows"/> empty, so exactly one of the two ever holds rows.
    /// </para>
    /// <para>
    /// Marked <see cref="ImmutableAttribute"/>, which is load-bearing rather
    /// than an optimisation. This slot carries essentially the whole mass of a
    /// snapshot, and <c>LeafSnapshotStorageGrain.LoadAsync</c> returns its
    /// persisted state to a leaf that is normally CO-LOCATED, so without this
    /// Orleans deep-copies the frame on the way out - a second contiguous
    /// allocation the size of the payload, on a path where the first copy is
    /// already resident. On a large leaf that copy is what exhausts the heap,
    /// and the leaf then logs "could not load its snapshot because memory was
    /// exhausted" and activates cold (issue #2481). Because the snapshot load
    /// is what supplies durable coverage, and coverage is what lifts the
    /// coverage-gated WAL trim floor off zero, a snapshot that cannot be loaded
    /// keeps its whole tree's WAL from reclaiming.
    /// </para>
    /// <para>
    /// The marking is safe in BOTH directions, which is the part that has to be
    /// checked rather than assumed, since it suppresses the copy on the way in
    /// to <c>SaveAsync</c> as well. A frame is produced whole by
    /// <see cref="LeafSnapshotCodec.Encode"/> and thereafter only ever read
    /// through the codec: nothing writes into an existing frame, and the merge
    /// path builds a new array rather than editing one. Note this is a member
    /// marking, NOT <c>[Immutable]</c> on the blob type - the type is genuinely
    /// mutated after construction (the storage grain back-fills
    /// <see cref="SnapshotBytes"/> on the first byte-size read), so marking the
    /// type would alias a caller to live persisted state that still changes,
    /// which is silent corruption rather than a saving. Marking the payload
    /// members shares only what is immutable by construction and leaves every
    /// scalar copied as before.
    /// </para>
    /// </summary>
    [Id(5)][Immutable] public byte[]? EncodedRows { get; set; }

    /// <summary>
    /// Number of <see cref="LeafSnapshotSegment"/> rows this snapshot's payload
    /// is spread across, or <c>0</c> when the payload is carried inline by
    /// <see cref="EncodedRows"/> or <see cref="Rows"/>.
    /// <para>
    /// A non-zero value makes this blob a <b>manifest</b>: it carries the
    /// snapshot's coverage metadata but none of its rows, which live in
    /// <c>{leafGuid:N}/{index}</c>-keyed segment grains. The split exists
    /// because the storage provider materialises a BLOB column as one
    /// contiguous array before lattice code sees it, so bounding that
    /// allocation requires bounding the column, and a column belongs to a row
    /// which belongs to a grain (issue #2914, following the admission gate of
    /// issue #2844).
    /// </para>
    /// <para>
    /// Writing this slot is the <b>commit point</b> of a segmented capture.
    /// Segments are persisted first and the manifest last, so a capture torn
    /// part-way through leaves the previous manifest in place and the previous
    /// snapshot authoritative. A manifest is never written referencing a
    /// segment that has not durably landed, which is what keeps the
    /// coverage-gated WAL GC from trimming a prefix no snapshot can reproduce.
    /// </para>
    /// <para>
    /// Zero on every blob persisted before segmentation existed, so a legacy
    /// blob decodes as unsegmented and takes the inline path unchanged.
    /// </para>
    /// </summary>
    [Id(6)] public int SegmentCount { get; set; }

    /// <summary>
    /// Summed length of every segment frame when <see cref="SegmentCount"/> is
    /// non-zero; <c>0</c> otherwise. Recorded on the manifest so the hydration
    /// admission gate and the storage-usage aggregator can size a segmented
    /// snapshot without reading any segment - the alternative being a read of
    /// exactly the payload the segmentation exists to avoid reading whole.
    /// </summary>
    [Id(7)] public long SegmentFrameBytes { get; set; }

    /// <summary>
    /// Which generation of segment grains this manifest's segments live in.
    /// Incremented by every segmented capture, so a capture stages its segments
    /// into addresses the live manifest does not reference and the previous
    /// snapshot is never mutated before the new manifest commits.
    /// <para>
    /// <b>Without a generation the commit point is not actually a commit
    /// point.</b> Segment addresses were previously derived from the leaf key
    /// and the segment index alone, so a capture overwrote segments
    /// <c>0..n-1</c> of the <i>live</i> snapshot in place before writing the
    /// manifest that describes them. A capture torn part-way therefore left the
    /// previous manifest referencing a mixture of new segments (those already
    /// rewritten) and old ones (those not yet reached) - a snapshot reporting
    /// coverage it cannot reproduce, which is exactly the shape that lets the
    /// coverage-gated WAL GC trim the last durable copy of a prefix. The
    /// write-order argument was sound; the addressing silently defeated it.
    /// </para>
    /// <para>
    /// Zero on every blob persisted before generations existed, and generation
    /// zero keeps the legacy <c>{leafKey}/{index}</c> address form, so an
    /// existing segmented snapshot stays readable with no migration pass. The
    /// first capture after upgrade writes generation 1 and retires generation
    /// zero once its own manifest has committed.
    /// </para>
    /// </summary>
    [Id(8)] public int SegmentGeneration { get; set; }

    /// <summary>
    /// Segment runs this manifest no longer references and whose deletion is
    /// still owed (issue #4383), or <see langword="null"/> when none is owed.
    /// <para>
    /// A capture records the run it supersedes here in the same write that stops
    /// referencing it, then deletes it and drops the record. Before this existed
    /// the deletion was purely best-effort: a failed or interrupted retirement
    /// left segment rows that nothing referenced and nothing would ever revisit,
    /// so they stayed in storage for good. A recorded run is retried by the next
    /// capture and is finished by <see cref="Grains.ILeafSnapshotStorageGrain.ClearAsync"/>.
    /// </para>
    /// <para>
    /// Only runs the manifest does not reference are ever recorded, and a run
    /// stays unreferenced once it is: generations only increase, and a segmented
    /// capture always writes a generation above the live one. That is what makes
    /// a recorded run safe to retry at any later time.
    /// </para>
    /// <para>
    /// <see langword="null"/> on every blob persisted before this member existed,
    /// which reads as "nothing owed", so no migration is needed.
    /// </para>
    /// </summary>
    [Id(9)] public LeafSnapshotSegmentRange[]? PendingSegmentRetirements { get; set; }

    /// <summary>
    /// The WAL records this snapshot claims past in
    /// <see cref="SnapshotOffsetsByPartition"/> although <see cref="Rows"/> do not
    /// hold their effect: the unapplied entries of the leaf's
    /// <see cref="LeafNodeState.UnresolvedReplayWork"/> when the rows were copied
    /// (issue #6964). Their payloads stay in the leaf's row, so an entry of that
    /// list at or below the coverage is still owed exactly when it is named here.
    /// <para>
    /// Empty when the rows hold everything the coverage claims.
    /// <see langword="null"/> when the snapshot was written or stored by a silo
    /// that predates the member, which reads as "not known": every recorded entry
    /// is then applied again, as before the member existed.
    /// </para>
    /// </summary>
    [Id(10)] public UnappliedReplayRecord[]? UnappliedReplayRecords { get; set; }

    /// <summary>
    /// Set by the snapshot store on every blob it returns, to tell the leaf that the
    /// silo hosting the store keeps <see cref="UnappliedReplayRecords"/> (issue
    /// #6964). A store on an older silo drops the member and cannot set this.
    /// </summary>
    [Id(11)] public bool StoreKeepsUnappliedReplayRecords { get; set; }

    /// <summary>
    /// The newest delete under each CRDT row that is live again (issue #7021), by key, or
    /// <see langword="null"/> for none. A row that is deleted has an entry without a stamp if the delete removed a CRDT value
    /// (issue #7169). A store on a silo that predates the member drops it, and <see cref="DeletesUnknownUpTo"/> with it.
    /// </summary>
    [Id(12)] public Dictionary<string, HybridLogicalClock>? DeletesUnderRows { get; set; }

    /// <summary>
    /// Rows stamped up to here may stand on a delete that <see cref="DeletesUnderRows"/> does not
    /// name; zero when it names them all. <see langword="null"/> from a build that does not record
    /// them, so none is known.
    /// </summary>
    [Id(13)] public HybridLogicalClock? DeletesUnknownUpTo { get; set; }

    /// <summary>
    /// The rows the leaf had only from another shard's records (issue #7052), or <see langword="null"/>
    /// for none, as in nearly every snapshot. That shard's range deletes, read later, still remove them.
    /// </summary>
    [Id(14)] public string[]? RowsOfOtherShards { get; set; }

    /// <summary>
    /// The stamp of the newest copy each CRDT row contains that a shard split, a merge or a resize sent
    /// (issue #7036), or <see langword="null"/> for none. An older copy that is read later, or arrives
    /// late, is not joined with the row.
    /// </summary>
    [Id(15)] public Dictionary<string, HybridLogicalClock>? CopiesUnderRows { get; set; }

    /// <summary>
    /// Per log partition, the highest offset of a prepare with a stamp from elsewhere that the leaf
    /// had taken in (issue #7006), or <see langword="null"/> for none. Its later deletes record it, for a
    /// reader that has the log without this snapshot. See <see cref="DeleteScope.CarriedPreparesUpTo"/>.
    /// </summary>
    [Id(16)] public long[]? CarriedPreparesUpTo { get; set; }

    /// <summary>
    /// The atomic batches that were open on another leaf when their keys moved here, and had not ended
    /// here yet (issue #7043), or <see langword="null"/> for none, as in nearly every snapshot. A range
    /// delete logged after an opening from it leaves such a key alone if it has no value, so that what
    /// the batch brings later stays. A read of such a key waits once the batch has committed, until its
    /// value has come (issue #7010).
    /// </summary>
    [Id(17)] public Dictionary<string, Guid[]>? BatchesOpenElsewhere { get; set; }

    /// <summary>
    /// The leaf's clock when the rows were copied, and never below the stamp of one of them (issue #7060). A leaf
    /// that opens from here skips the records this snapshot claims, and its row can be older, so nothing else
    /// tells it what it has already seen. <see langword="null"/> from a build that does not record it.
    /// </summary>
    [Id(18)] public HybridLogicalClock? LeafClock { get; set; }

    /// <summary>
    /// By key, the atomic batches whose change of a counter, set or map a delete has removed, if the snapshot
    /// does not claim the batch's prepare (issue #7044). A leaf that opens from here and reads
    /// that prepare again passes it over. <see langword="null"/> for none, as in nearly every snapshot, and from a build
    /// that does not record them.
    /// </summary>
    [Id(19)] public Dictionary<string, Guid[]>? SettledChangesOfDeletedKeys { get; set; }

    /// <summary>
    /// The changes of atomic batches that the rows hold, if this snapshot claims their batch's end and not their prepare
    /// (issue #7044). A leaf that opens from here reads that prepare again and never the end. It must not add the change to a plain
    /// value that a batch has written since. At most <see cref="Grains.BPlusLeafGrain.MaxSettledChangesInSnapshot"/>.
    /// On top of those, whatever they claim, as many changes at most that a batch needs which writes or deletes the key and is open (issue #7131). If there are
    /// more, one entry with an empty batch for each such key says that they are not named.
    /// <see langword="null"/> for none, as in nearly every snapshot, and from a build that does not record them.
    /// </summary>
    [Id(25)] public SettledChangeInRow[]? SettledChangesInRows { get; set; }

    /// <summary>
    /// <see cref="LeafNodeState.SettledAtBirth"/>, which counts for this snapshot only with the names in <see cref="BatchesOpenElsewhere"/>.
    /// <see langword="null"/> when it is not known, and from a build that does not record it.
    /// </summary>
    [Id(26)] public long[]? SettledAtBirth { get; set; }

    /// <summary>
    /// The deletes and plain values that a copy brought and the leaf had to put above its row, by key: the stamp that is noted for each, and the true one
    /// (<see cref="Grains.WalRecord.ReplacedAt"/>). An entry counts only for the stamp it names. <see langword="null"/> for none, as in nearly every
    /// snapshot, and from a build that does not record them.
    /// </summary>
    [Id(27)] public Dictionary<string, HybridLogicalClock[]>? ReplacedAt { get; set; }

    /// <summary>
    /// The atomic batches whose end the rows have, by key, as far as the leaf had not stored that yet beside its row
    /// (<see cref="Grains.ILeafTerminalWitnessGrain"/>, issue #7141). A leaf that opens from here adds them to those it has
    /// stored. At most about <see cref="Grains.BPlusLeafGrain.MaxWitnessKeysInSnapshot"/> keys. <see langword="null"/> for
    /// none, and from a build that does not record them.
    /// </summary>
    [Id(20)] public AppliedTerminalWitness[]? UnstoredWitnesses { get; set; }

    /// <summary>
    /// Those of <see cref="BatchesOpenElsewhere"/> whose original prepare stamp is known (issue #7010), or
    /// <see langword="null"/> for none. Without it a read would wait for a value that the key's row already holds.
    /// </summary>
    [Id(21)] public BatchOpenElsewhere[]? StampsOfBatchesOpenElsewhere { get; set; }

    /// <summary>
    /// Whether claims of this snapshot were lowered because they lay beyond the end of the log (issue #7037). Only then is a
    /// snapshot loaded that claims nothing: its rows may be in no log. Earlier builds stored snapshots without a claim too,
    /// and left them behind when their leaf was cleared; those stay unread. The next capture does not carry the mark.
    /// </summary>
    [Id(22)] public bool ClaimsWereLowered { get; set; }

    /// <summary>
    /// By key, up to which stamp a delete may have come before something in the row that does not name it (issue #7082): a plain
    /// value that a counter began with, and in a snapshot that a leaf stores while it opens also a change that does not say
    /// what it knows. A delete up to that stamp leaves the row alone. Without this the next opening would take a confirmed value
    /// for a change that landed late. <see langword="null"/> for none, and from a build that does not record them.
    /// </summary>
    [Id(24)] public Dictionary<string, HybridLogicalClock>? UnplacedChanges { get; set; }

    /// <summary>
    /// By key, what says that all in the row is older than an open atomic batch's delete, although the row has a newer
    /// stamp (issue #7162). The delete then removes the row when its batch ends. <see langword="null"/> for none, as in nearly every snapshot, and from a build that does not
    /// record them. Without it such a delete leaves the row alone.
    /// </summary>
    [Id(23)] public Dictionary<string, RowBelowOpenDelete>? RowsBelowOpenDeletes { get; set; }

    /// <summary>
    /// <see langword="true"/> when this blob is a segmented manifest whose rows
    /// live in separate segment grains rather than inline.
    /// <para>
    /// Declared as a method rather than a property for the same reason as
    /// <see cref="HasBinaryRowPayload"/>: a computed property would be
    /// serialised into every persisted row by the grain-storage serializer.
    /// </para>
    /// </summary>
    internal bool IsSegmented() => SegmentCount > 0;

    /// <summary>
    /// This snapshot with no claim above <paramref name="ceilings"/>, and with the same rows; the same instance when none is
    /// (issue #7037).
    /// </summary>
    internal LeafSnapshotBlob WithClaimsUpTo(long[] ceilings)
    {
        var claims = SnapshotOffsetsByPartition is { Length: > 0 } stored ? stored : [ScalarOffsetOrSentinel()];
        if (!claims.Where((claim, partition) => partition < ceilings.Length && claim > ceilings[partition]).Any())
            return this;

        var lowered = (LeafSnapshotBlob)MemberwiseClone();
        lowered.SnapshotOffsetsByPartition = [.. claims.Select((claim, partition) => partition < ceilings.Length ? Math.Min(claim, ceilings[partition]) : claim)];
        lowered.SnapshotOffset = NormalizeScalarOffset(lowered.SnapshotOffsetsByPartition[0]);
        lowered.ClaimsWereLowered = true;
        return lowered;
    }

    /// <summary>
    /// <see langword="true"/> when this blob claims to carry its rows as a
    /// <see cref="LeafSnapshotCodec"/> binary frame. Claiming is not the same
    /// as being valid - see <see cref="ValidateRowPayload"/>.
    /// <para>
    /// Declared as a method rather than a property on purpose: the blob is
    /// persisted through grain-storage serializers that serialise public
    /// properties reflectively, and a computed property would be written into
    /// every persisted row.
    /// </para>
    /// </summary>
    internal bool HasBinaryRowPayload()
        => EncodedRows is { Length: > 0 } frame && LeafSnapshotCodec.HasFrameMagic(frame);

    /// <summary>
    /// Verifies that this blob's row payload can be read in full, in whichever
    /// encoding it arrived in: a binary frame must pass the codec's header,
    /// checksum, and structural checks, and a legacy row list must not carry a
    /// <see langword="null"/> key. A non-empty <see cref="EncodedRows"/> that
    /// is not a frame at all is rejected outright rather than silently falling
    /// back to <see cref="Rows"/>, since that shape can only mean corruption.
    /// <para>
    /// A <see langword="false"/> result must be treated by the caller as "no
    /// snapshot" - not as a snapshot with fewer rows, and never as coverage.
    /// Reporting coverage for a prefix this blob cannot actually reproduce is
    /// what would let the WAL GC trim the last durable copy of it.
    /// </para>
    /// </summary>
    internal bool ValidateRowPayload()
    {
        if (EncodedRows is { Length: > 0 } frame)
        {
            return LeafSnapshotCodec.Validate(frame);
        }

        var rows = Rows;
        if (rows is null)
        {
            return true;
        }

        for (var i = 0; i < rows.Count; i++)
        {
            if (rows[i].Key is null)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Number of rows this blob carries, in whichever encoding it uses. Reads
    /// the frame header rather than decoding any row.
    /// </summary>
    internal int GetRowCount()
    {
        if (EncodedRows is { Length: > 0 } frame)
        {
            return LeafSnapshotCodec.TryGetRowCount(frame, out var count) ? count : 0;
        }

        return Rows?.Count ?? 0;
    }

    /// <summary>
    /// Returns an allocation-free, encoding-agnostic view over this blob's
    /// rows. Callers that have not already validated the payload should call
    /// <see cref="ValidateRowPayload"/> first; enumerating an unvalidated
    /// malformed frame throws rather than yielding a silently short row set.
    /// </summary>
    internal LeafSnapshotRowSequence EnumerateRows()
        => EncodedRows is { Length: > 0 } frame
            ? LeafSnapshotRowSequence.FromFrame(frame)
            : LeafSnapshotRowSequence.FromLegacyRows(Rows);
}
