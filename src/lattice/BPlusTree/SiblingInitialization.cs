using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The batched metadata a leaf-split donor stamps onto a freshly created
/// sibling in a single <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.InitializeSiblingAsync"/>
/// round-trip. Collapses the five separate gated setter RPCs the donor
/// used to issue (tree id, shard index, ownership key range, and the
/// next/prev sibling pointers) into one cross-grain call backed by a
/// single gate acquire and a single state persist on the sibling.
/// <para>
/// Every field carries the same idempotent semantics as the setter it
/// replaces: <see cref="TreeId"/> and <see cref="ShardIndex"/> are
/// write-once (a re-call against an already-seeded sibling is a no-op),
/// and the key-range low bound is the seeded sentinel. A
/// <see langword="null"/> <see cref="ShardIndex"/> means the donor's
/// own shard index was unset and the sibling should leave its slot
/// unseeded.
/// </para>
/// <para>
/// <see cref="MovedAwaySlots"/> and <see cref="MovedAwayVirtualShardCount"/>
/// replace no setter - they close issue 3121, where a sibling minted from a
/// sealed donor was born unsealed and served the migrated orphans the seal
/// exists to suppress. They are unioned rather than write-once, because a seal
/// is sticky and seeding must never drop one.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.SiblingInitialization)]
[Immutable]
internal readonly record struct SiblingInitialization
{
    /// <summary>The tree id the sibling is associated with (write-once).</summary>
    [Id(0)] public string TreeId { get; init; }

    /// <summary>The owning chain-shard index, or <see langword="null"/> when the donor's slot was unseeded.</summary>
    [Id(1)] public int? ShardIndex { get; init; }

    /// <summary>The inclusive low bound of the sibling's ownership range (the split key).</summary>
    [Id(2)] public string? LowKeyInclusive { get; init; }

    /// <summary>The exclusive high bound of the sibling's ownership range (the donor's pre-split high).</summary>
    [Id(3)] public string? HighKeyExclusive { get; init; }

    /// <summary>The sibling's right (next) sibling pointer.</summary>
    [Id(4)] public GrainId? NextSibling { get; init; }

    /// <summary>The sibling's left (prev) sibling pointer (the donor itself).</summary>
    [Id(5)] public GrainId? PrevSibling { get; init; }

    /// <summary>
    /// The donor's moved-away seal - the virtual slots that have migrated to
    /// another shard - or <see langword="null"/> when the donor holds no seal.
    /// <para>
    /// Carried because the seal is keyed by the key's HASH rather than by the
    /// leaf's declared range, so a sealed slot is a residue class scattered across
    /// the whole keyspace. Any non-trivial division of a sealed donor therefore
    /// hands the sibling part of a sealed residue class along with the rows, and a
    /// sibling born without the seal would serve the migrated orphans that the seal
    /// exists to suppress - permanently, because writes for those slots route to
    /// the destination shard and never reach it. Issue 3121.
    /// </para>
    /// <para>
    /// The receiver unions this into its own seal via
    /// <see cref="MovedAwaySealInheritance.TryInherit"/> rather than assigning it,
    /// so seeding stays monotonic and a re-call against a partially seeded sibling
    /// cannot drop a slot. The donor keeps its own seal: this is a copy, not a
    /// move.
    /// </para>
    /// <para>
    /// <b>The array arrives shared on the same-silo path</b> - this type is
    /// <see cref="ImmutableAttribute"/>, so Orleans hands the reference through
    /// without a deep copy. The receiver therefore copies it before retaining it in
    /// durable state, because a leaf that persisted the donor's own array would alias
    /// two leaves' persisted state to one instance. That copy is the receiver's
    /// responsibility, not this type's.
    /// </para>
    /// </summary>
    [Id(6)] public int[]? MovedAwaySlots { get; init; }

    /// <summary>
    /// The virtual shard count <see cref="MovedAwaySlots"/> was recorded under, or
    /// <see langword="null"/> when the donor holds no seal. A slot index only has
    /// meaning under its own count, so the two always travel together.
    /// </summary>
    [Id(7)] public int? MovedAwayVirtualShardCount { get; init; }

    /// <summary>
    /// The per-partition WAL head offsets the donor captured at split time, or
    /// <see langword="null"/> when the donor could not capture them (no tree id
    /// bound). Indexed by WAL partition, in the same offset space as
    /// <c>ILeafProjection.SetCheckpointOffsetAsync</c> - these are the very
    /// values the donor goes on to stamp through
    /// <c>SetCheckpointOffsetHintsAsync</c>: one below each head read, as a head is
    /// exclusive and a checkpoint inclusive (issue #5760), and no higher than the
    /// donor's own checkpoint (issue #5752).
    /// <para>
    /// <b>Why the birth pin needs them (issue #3094).</b> The sibling seeds a
    /// durable materialiser pin before the donor's <c>MergeEntriesAsync</c>
    /// makes its rows reachable in the WAL. That pin used to carry the "-1"
    /// no-offset sentinel, which leaves the pin outside the WAL GC's offset
    /// coverage set and so protected <i>only</i> by the Zero-HLC block-pin
    /// branch - and that branch disables the cursor trim for the entire tree.
    /// Because leaf keys hash across every partition, a single newborn leaf
    /// blocked all of them, and splits admit newborns continuously, so a
    /// growing tree could never reclaim. Carrying the captured heads lets the
    /// seed publish a real offset instead, which is both an accurate retention
    /// floor (the sibling's rows are appended at or above the head) and enough
    /// to bring the pin inside the offset coverage set.
    /// </para>
    /// <para>
    /// A head of <c>0</c> (or a negative) is not a usable checkpoint offset and
    /// is left as the sentinel, mirroring the <c>donorHead &gt; 0</c> guard the
    /// donor's own checkpoint advance applies to the same array.
    /// </para>
    /// </summary>
    [Id(8)] public long[]? WalHeadsAtBirth { get; init; }

    /// <summary>
    /// The donor's hybrid logical clock at split time (issue #4522), or the
    /// default when an older donor sent none. The sibling merges it into its own
    /// clock, so every write the sibling stamps is above every stamp the donor
    /// minted - in particular above a prepare stamp P of a key the sibling now
    /// owns. Without it a newborn sibling's clock starts below P, a write
    /// acknowledged after the prepare could be stamped below P, and a terminal
    /// applying the saga's value at its own P would overwrite that later write.
    /// </summary>
    [Id(9)] public HybridLogicalClock DonorClock { get; init; }

    /// <summary>
    /// The donor's applied-terminal witnesses for the keys that move to the
    /// sibling (issue #4545), or <see langword="null"/> when there are none or
    /// an older donor sent none. The sibling adopts them before it receives a
    /// single migrated row, so a delayed shadow marker for a saga whose
    /// terminal the donor already applied to a moved key is recognised on the
    /// sibling, which never sees that terminal.
    /// </summary>
    [Id(10)] public AppliedTerminalWitness[]? TerminalWitnesses { get; init; }

    /// <summary>
    /// Set only by a split's own birth of the sibling (#5837, P2): the sibling is then
    /// proven reachable at birth, on the call that seeds it and once that persist lands
    /// (P1), for that activation alone (P3). A bulk load's seeding, a recovery re-call
    /// and a build that does not send it leave it unset, and the sibling proves by descent.
    /// </summary>
    [Id(11)] public bool SplitBirth { get; init; }

    /// <summary>
    /// The shard root whose routing generation <see cref="SpanGeneration"/> is (#5837, T1);
    /// meaningful only while that is above 0.
    /// </summary>
    [Id(12)] public int SpanShard { get; init; }

    /// <summary>
    /// The routing generation the sibling's span was established under: the one its donor's
    /// writes were admitted under at the split (#5837, T1). The split's transfer into the
    /// sibling is appended under it, attributed to the sibling, never the shared watermark
    /// (T3). 0 when unknown, and from a build that does not send it: the transfer is then
    /// appended unstamped.
    /// </summary>
    [Id(13)] public long SpanGeneration { get; init; }

    /// <summary>
    /// Set by a creator that applies the sibling's birth checkpoint hint after this call
    /// (#6166): a split that captured its heads, a bulk load with a seed hint, and a bulk
    /// append whose switch close applies one. The sibling then waits a bounded grace for
    /// the hint before its coverage tick drives it as starved of a checkpoint. Unset - a
    /// creator that sends no hint, or a build that does not send it - and the tick drives
    /// it at once.
    /// </summary>
    [Id(14)] public bool AwaitsBirthHint { get; init; }

    /// <summary>
    /// The donor's parent internal node (#6944), or <see langword="null"/> when the donor
    /// has none, for a leaf no split bears, and from a build that does not send it. The
    /// sibling persists it with its birth, so the parent's link, which re-parents the
    /// sibling to itself, finds nothing to write. When the donor was re-parented in
    /// between, that call corrects the sibling as before. Until that call the sibling
    /// publishes no digest: its parent does not own it yet and would drop the publish.
    /// </summary>
    [Id(15)] public GrainId? ParentId { get; init; }

    /// <summary>
    /// Where the sibling may start to read each WAL partition while nothing it stores says more
    /// (#7003): see <see cref="State.LeafNodeState.BirthReadPositions"/>, which it becomes.
    /// <see langword="null"/> when the donor cannot show it, from a resumed division, a bulk
    /// load, and a build that does not send it.
    /// </summary>
    [Id(16)] public long[]? ReadPositionsAtBirth { get; init; }

    /// <summary>
    /// The donor's <see cref="State.LeafNodeState.LogEndsAtBirth"/> (#7009). The donor needs nothing the
    /// log holds at or below it, so neither does a leaf that takes over some of its keys.
    /// <see langword="null"/> when the donor does not know it.
    /// </summary>
    [Id(17)] public long[]? LogEndsAtBirth { get; init; }

    /// <summary>
    /// The atomic batches that are open on another leaf on moved keys, as far as the donor holds no marker
    /// for them (issue #7043), or <see langword="null"/> for none. The new leaf's range deletes leave such
    /// a key alone if it has no value. An older silo skips the member.
    /// </summary>
    [Id(18)] public Dictionary<string, Guid[]>? BatchesOpenElsewhere { get; init; }

    /// <summary>
    /// Every batch that is undecided on the donor on a moved key (issue #7010), or <see langword="null"/> for
    /// none. Also those that are over and that one of these still needs (<see cref="State.BatchOpenElsewhere.HasEnded"/>).
    /// The new leaf stores it with its birth, for an opening before its first snapshot. An older silo
    /// skips the member.
    /// </summary>
    [Id(19)] public BatchOpenElsewhere[]? BatchesOpenAtBirth { get; init; }

    /// <summary>
    /// By moved key, the batches whose change of it a delete has removed and whose prepare the donor does not
    /// claim yet (issue #7044): <see cref="State.LeafSnapshotBlob.SettledChangesOfDeletedKeys"/>, which it becomes.
    /// <see langword="null"/> for none. An older silo skips the member.
    /// </summary>
    [Id(20)] public Dictionary<string, Guid[]>? SettledChangesOfDeletedKeys { get; init; }

    /// <summary>
    /// The donor divides because of a large merge, so the new leaf may be over its limit too (issue #6997):
    /// <see cref="State.LeafNodeState.DividesOnAfterMerge"/>, which it becomes. An older silo skips the member.
    /// </summary>
    [Id(21)] public bool DividesOnAfterMerge { get; init; }

    /// <summary>
    /// Per WAL partition, up to where every batch that had prepared a moved key was over when the leaf was born, but for those in
    /// <see cref="BatchesOpenAtBirth"/>: <see cref="State.LeafNodeState.SettledAtBirth"/>, which it becomes. <see langword="null"/>
    /// when the donor cannot vouch for that. An older silo skips the member.
    /// </summary>
    [Id(22)] public long[]? SettledAtBirth { get; init; }

    /// <summary>
    /// The changes of ended atomic batches that the moved rows hold, as far as the donor cannot say by <see cref="SettledAtBirth"/> that they
    /// were settled: that stands still while an older batch is open, and until the donor has read on in the log (issue #7193). The newest
    /// ones, up to a limit. <see langword="null"/> for none. An older silo skips the member.
    /// </summary>
    [Id(23)] public State.SettledChangeInRow[]? SettledChangesInRows { get; init; }

    /// <summary>
    /// Per WAL partition, the highest offset of a prepare with a stamp from elsewhere that the donor has taken in (<see cref="DeleteScope.CarriedPreparesUpTo"/>). Those that are still open are in
    /// <see cref="BatchesOpenAtBirth"/>, so a delete or plain write of the new leaf comes after all of them. An older silo skips the member.
    /// </summary>
    [Id(24)] public long[]? CarriedPreparesUpTo { get; init; }
}
