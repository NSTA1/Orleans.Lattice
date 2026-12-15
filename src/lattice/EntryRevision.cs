using Orleans.Lattice.Primitives;

namespace Orleans.Lattice;

/// <summary>
/// One revision of a single key in its change-history timeline, as returned by
/// <see cref="ILattice.ScanEntryHistoryAsync"/>. A revision mirrors the
/// stored <see cref="HistoryRow"/> shape (the durable history-view substrate) so a
/// reader can render the timeline without consulting the source tree, and is also
/// the mapping target for a retained write-ahead-log mutation on the best-effort
/// fallback path.
/// <para>
/// Values are size-bounded previews so a whole value never crosses the wire
/// unnecessarily: <see cref="ValuePreview"/> / <see cref="Delta"/> are clipped to a
/// fixed preview budget and <see cref="ValueTruncated"/> records whether the clip
/// happened, while <see cref="ValueLength"/> always reports the full source length.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.EntryRevision)]
[Immutable]
public readonly record struct EntryRevision
{
    /// <summary>The revision's hybrid-logical-clock timestamp - the timeline order key.</summary>
    [Id(0)] public HybridLogicalClock Hlc { get; init; }

    /// <summary>What the underlying source mutation was.</summary>
    [Id(1)] public HistoryRowKind Kind { get; init; }

    /// <summary>
    /// The source key this revision belongs to. For a
    /// <see cref="HistoryRowKind.RangeTombstone"/> marker this is the inclusive
    /// start of the swept range.
    /// </summary>
    [Id(2)] public string SourceKey { get; init; }

    /// <summary>
    /// Identifier of the cluster that authored the source mutation, or
    /// <see langword="null"/> for a local write.
    /// </summary>
    [Id(3)] public string? OriginClusterId { get; init; }

    /// <summary>
    /// A size-bounded preview of the LWW value bytes for a
    /// <see cref="HistoryRowKind.Set"/> revision when the active
    /// <see cref="HistoryRetentionMode"/> retained them; <see langword="null"/>
    /// when shaped to <see cref="HistoryRetentionMode.MetadataOnly"/>, and on
    /// delete, CRDT-delta, and range-tombstone revisions. When
    /// <see cref="ValueTruncated"/> is <see langword="true"/> this is shorter than
    /// the full value; <see cref="ValueLength"/> always reports the full length.
    /// </summary>
    [Id(4)] public byte[]? ValuePreview { get; init; }

    /// <summary>The full byte length of the source LWW value, or <c>0</c> when the revision carried no value.</summary>
    [Id(5)] public int ValueLength { get; init; }

    /// <summary>Whether <see cref="ValuePreview"/> (or <see cref="Delta"/>) was clipped to the preview budget.</summary>
    [Id(6)] public bool ValueTruncated { get; init; }

    /// <summary>
    /// A content hash (xxHash64) of the source LWW value, or <c>0</c> when the
    /// revision carried no value. Populated for a <see cref="HistoryRowKind.Set"/>
    /// revision even under <see cref="HistoryRetentionMode.MetadataOnly"/>, where it
    /// is the only value fingerprint retained.
    /// </summary>
    [Id(7)] public long ValueHash { get; init; }

    /// <summary>
    /// A size-bounded preview of the CRDT author delta for a
    /// <see cref="HistoryRowKind.CrdtDelta"/> revision; <see langword="null"/> for
    /// LWW, delete, and range-tombstone revisions. Clipped to the preview budget
    /// (with <see cref="ValueTruncated"/> set) so an inspection read never ships an
    /// unbounded delta.
    /// </summary>
    [Id(8)] public byte[]? Delta { get; init; }

    /// <summary>
    /// The declared convergence rule of the source mutation, so a
    /// <see cref="HistoryRowKind.CrdtDelta"/> revision's delta can be matched to the
    /// right decoder.
    /// </summary>
    [Id(9)] public LatticeMergeMode Mode { get; init; }

    /// <summary>
    /// The <see cref="HistoryRetentionMode"/> the maintainer applied when it wrote
    /// the stored revision, recording why a given revision does or does not carry
    /// value bytes. Revisions read from the write-ahead-log fallback window stamp
    /// the tree's configured retention mode.
    /// </summary>
    [Id(10)] public HistoryRetentionMode RetentionShape { get; init; }

    /// <summary>
    /// The exclusive upper bound of the swept range for a
    /// <see cref="HistoryRowKind.RangeTombstone"/> marker; <see langword="null"/>
    /// for point revisions.
    /// </summary>
    [Id(11)] public string? EndKey { get; init; }

    /// <summary>
    /// The sparse vector-clock frontier captured at commit time, available only on
    /// the write-ahead-log fallback path; always <see langword="null"/> on the
    /// history-view path, because the durable history substrate intentionally does
    /// not persist the frontier per revision.
    /// </summary>
    [Id(12)] public VersionVector? VectorClock { get; init; }

    /// <summary>
    /// The authenticated principal (subject id) that authored this revision, when
    /// a trusted server-side writer recorded one - for example the access
    /// administration facade writing a membership group or an authorization rule.
    /// <see langword="null"/> for ordinary data writes, replicated writes,
    /// structural markers, and revisions written before authorship was recorded.
    /// Always taken from the server-resolved identity, never from a caller-supplied
    /// value.
    /// </summary>
    [Id(13)] public string? Principal { get; init; }

    /// <summary>
    /// Compares two revisions by value: every scalar field plus the
    /// <see cref="ValuePreview"/> and <see cref="Delta"/> bytes compared by
    /// content. The compiler-generated record-struct equality compares those
    /// arrays with <see cref="EqualityComparer{T}.Default"/>, which for a
    /// <see cref="byte"/> array is reference equality, so two structurally
    /// identical revisions would otherwise never compare equal - and a revision
    /// that round-trips through serialization would never equal its
    /// pre-serialization self. <see cref="VectorClock"/> is compared by its own
    /// equality (it is <see langword="null"/> on the history-view path).
    /// </summary>
    /// <param name="other">The revision to compare against.</param>
    public bool Equals(EntryRevision other) =>
        Hlc.Equals(other.Hlc)
        && Kind == other.Kind
        && string.Equals(SourceKey, other.SourceKey, StringComparison.Ordinal)
        && string.Equals(OriginClusterId, other.OriginClusterId, StringComparison.Ordinal)
        && ValueLength == other.ValueLength
        && ValueTruncated == other.ValueTruncated
        && ValueHash == other.ValueHash
        && Mode == other.Mode
        && RetentionShape == other.RetentionShape
        && string.Equals(EndKey, other.EndKey, StringComparison.Ordinal)
        && string.Equals(Principal, other.Principal, StringComparison.Ordinal)
        && ByteArrayEquality.ContentEquals(ValuePreview, other.ValuePreview)
        && ByteArrayEquality.ContentEquals(Delta, other.Delta)
        && Equals(VectorClock, other.VectorClock);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Hlc);
        hash.Add(Kind);
        hash.Add(SourceKey, StringComparer.Ordinal);
        hash.Add(OriginClusterId, StringComparer.Ordinal);
        hash.Add(ValueLength);
        hash.Add(ValueTruncated);
        hash.Add(ValueHash);
        hash.Add(Mode);
        hash.Add(RetentionShape);
        hash.Add(EndKey, StringComparer.Ordinal);
        hash.Add(Principal, StringComparer.Ordinal);
        if (ValuePreview is { } preview)
        {
            hash.AddBytes(preview);
        }

        if (Delta is { } delta)
        {
            hash.AddBytes(delta);
        }

        hash.Add(VectorClock);
        return hash.ToHashCode();
    }
}
