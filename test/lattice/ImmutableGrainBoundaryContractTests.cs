using System.Reflection;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Concrete guard for the core <c>Orleans.Lattice</c> assembly: every
/// <c>[Immutable]</c> type reachable from one of its grain interfaces while
/// carrying a mutable <see cref="byte"/>[] or collection must be a reviewed,
/// read-only-on-receipt payload, and no CRDT state may be shared across a
/// skipped same-silo copy.
/// <para>
/// This is the enforcement half of the <c>[Immutable]</c> sweep deferred by the
/// CRDT primitive aliasing audit. That sweep concluded the risk is bounded
/// because CRDT payloads cross grain boundaries as opaque <see cref="byte"/>[]
/// and are decoded into a fresh object graph before being folded - never shared
/// and folded in place. That conclusion is a reachability argument about today's
/// signatures, so it is pinned here rather than left as prose: a future grain
/// method that puts a typed CRDT (or any other in-place-folded payload) on the
/// boundary fails this fixture until it is deliberately reviewed.
/// </para>
/// </summary>
[TestFixture]
public sealed class ImmutableGrainBoundaryContractTests : ImmutableGrainBoundaryContractTestsBase
{
    /// <summary>
    /// An opaque caller-authored buffer: the tree stores and returns the bytes
    /// without inspecting them, and a new value replaces the reference wholesale
    /// rather than being written into. Nothing on the receiving side indexes into
    /// the array, so a shared instance is only ever read.
    /// </summary>
    private const string OpaquePayload =
        "Opaque caller-authored value/delta bytes; stored and forwarded verbatim, replaced by reference on write, never written into.";

    /// <summary>
    /// A content digest computed by the sender and only ever compared by the
    /// receiver.
    /// </summary>
    private const string ContentDigest =
        "Content digest computed by the sender; the receiver only compares it for equality.";

    /// <summary>
    /// A projection built fresh for one call and handed to a caller that reads
    /// it. The producing grain keeps no reference to the collection after the
    /// call returns, so a skipped copy shares a graph nobody subsequently writes.
    /// </summary>
    private const string ReadModel =
        "Per-call read model projected out of grain state; the producer retains no reference and the consumer only enumerates it.";

    /// <summary>
    /// A mutable <c>VersionVector</c> reached through an <c>[Immutable]</c>
    /// carrier, made safe by a defensive copy on both the ingress seam
    /// (<c>LatticeVectorClockContext</c>'s setter) and the egress seam
    /// (<c>LwwEntry</c>'s <c>LwwValue</c> constructor).
    /// </summary>
    private const string CopiedAtBothSeams =
        "Mutable VersionVector inside an [Immutable] carrier, but copied at both the ingress seam "
        + "(LatticeVectorClockContext setter) and the egress seam (LwwEntry), so no shared instance "
        + "ever becomes durable state or escapes to a caller.";

    /// <summary>
    /// A mutable array inside an <c>[Immutable]</c> carrier that the receiver
    /// does retain - so acknowledgement alone would be wrong - made safe by a
    /// defensive copy taken at the one seam where the shared instance would
    /// otherwise become durable state.
    /// </summary>
    private const string CopiedOnReceipt =
        "Sorted moved-away slot array inside an [Immutable] carrier. The receiving leaf retains the seal in "
        + "durable state, so BPlusLeafGrain.InitializeSiblingAsync copies it on receipt (guarded by "
        + "ReferenceEquals, so only the shared path pays) before persisting; the sender's instance is never "
        + "retained and neither side writes into the array in place.";

    /// <inheritdoc />
    protected override Assembly PackageAssembly => typeof(LatticeWriteFencedException).Assembly;

    /// <summary>
    /// A long-running operation's start request or completion: built fresh by the
    /// runner for one call, and copied by the receiving operation grain into
    /// read-only instances before it keeps any of it, so a shared instance is
    /// never retained.
    /// </summary>
    private const string OperationCopiedOnReceipt =
        "Built fresh by LatticeOperationRunner for one call; LatticeOperationGrain copies every collection into its "
        + "own read-only instance before persisting it, so the sender's instance is never retained or written into.";

    /// <inheritdoc />
    protected override IReadOnlyDictionary<string, string> AcknowledgedReadOnlyPayloads =>
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["Orleans.Lattice.AtomicActionEntry"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.ApplyCrdtDeltaItem"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.ApplyMergeItem"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.Grains.LatticeQueueByteEntry"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.Grains.WalShardShippingEntry"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.LwwEntry"] = OpaquePayload,
            // Issue #7131: a leaf builds the arrays fresh for each row, or hands out the shared empty ones. A receiver
            // keeps the references in maps of its own for one copy, only searches the arrays, and filters into new ones.
            ["Orleans.Lattice.BPlusTree.LwwEntryNotes"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.OptimisticReadResult"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.PendingMutationSnapshot"] = OpaquePayload,
            ["Orleans.Lattice.BPlusTree.State.LeafBaselinePendingEntry"] = OpaquePayload,
            ["Orleans.Lattice.EntryRevision"] = OpaquePayload,
            ["Orleans.Lattice.LatticeMutation"] = OpaquePayload,
            ["Orleans.Lattice.Views.RuntimeViewRegistration"] = OpaquePayload,
            ["Orleans.Lattice.WalRecord"] = OpaquePayload,

            ["Orleans.Lattice.BPlusTree.ChildDigestSnapshot"] = ContentDigest,
            ["Orleans.Lattice.LeafProjectionDigest"] = ContentDigest,
            ["Orleans.Lattice.ViewDigest"] = ContentDigest,

            ["Orleans.Lattice.BPlusTree.CrossTreeReceiverDecision"] = ReadModel,
            // Built fresh on every GetStatusAsync from copies of the barrier's
            // wait set and arrivals, and only read by its caller (#4684).
            ["Orleans.Lattice.BPlusTree.CrossTreeReceiverStatus"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.CrossTreeReceiverTerminal"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.CrossTreeReceiverTreeFinalize"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.DirtyLeavesSnapshot"] = ReadModel,
            // Epic #5605 member 4: CloseHeads is a fresh array per call (HandOffMarkerCore.RequiredHeads
            // clones), and the leaf only reads it, per partition, for the one advance it decides.
            ["Orleans.Lattice.BPlusTree.LeafLiveAdvanceView"] = ReadModel,
            // Epic #5605 member 3 (#5752, #5755): Rows and ReadFrontier are built fresh by
            // NarrowHighKeyAsync for one call (CopyRowsAtOrAbove, a new frontier array); the
            // leaf keeps no reference, and the shard root only reads them to relocate the rows
            // and to cap a hint into a new array.
            ["Orleans.Lattice.BPlusTree.LeafNarrowResult"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.LeafLiveRawEntriesPage"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.LeafPendingMutationsPage"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.Grains.WalShardPage"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.Grains.WalShardShippingPage"] = ReadModel,
            // Epic #5605: Offsets is the stamped batch append's per-call offsets
            // array; the WAL shard keeps no reference once it returns, and the
            // leaf's writer only reads it, exactly as for the unstamped batch append.
            ["Orleans.Lattice.BPlusTree.Grains.WalStampedBatchResult"] = ReadModel,
            // Writer dispatch merging (#6891): Offsets is the merged append's per-part
            // offsets array, built per call exactly as for the batch appends; the WAL
            // shard keeps no reference once it returns, and the writer only reads it.
            ["Orleans.Lattice.BPlusTree.Grains.WalMergedAppendOutcome"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.Grains.WalMergedAppendPart"] =
                "Entries is the writer's per-dispatch list, built fresh by AppendManyCoreAsync and complete before dispatch, "
                + "and never written afterwards; WalShardGrain.AppendMergedAsync only indexes it, encoding each record into "
                + "its own segment, and keeps no reference to the list. Its WalRecord elements are already shared on the "
                + "separate batch appends this call replaces.",
            ["Orleans.Lattice.BPlusTree.OrphanedLeafRepairPage"] = ReadModel,
            // Issue #6900: Stamps is built fresh per call - by the leaf from its bucket,
            // by the routing tier's collector - and the producer keeps no reference. The
            // shard root and routing tier collectors keep the first answer by reference
            // but copy it before any merge (PreparedStampCollector), and the saga copies
            // the stamps into its own map before persisting them.
            ["Orleans.Lattice.BPlusTree.PreparedDispatchReport"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.PreparedSetManyResult"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.RoutingTableSnapshot"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.SealedSlotDeletes"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.ShardCountResult"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.ShardCountWithMovedAwayPage"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.ShardMaterialiserLagPage"] = ReadModel,
            // Issue #7033: NewerCrdtKeys is a list the shard root fills anew for each page. The tree grain copies
            // the keys it deletes into its own list and only reads this one.
            ["Orleans.Lattice.BPlusTree.ShardRangeDeletePage"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.ShardTopologyNode"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.SnapshotBaselineCaptureResult"] = ReadModel,
            // Issue #6991: Targets and SlotTargets are built fresh per call by the shard root, which
            // keeps no reference. The batch coordinator enumerates Targets into its own set and looks
            // slots up in SlotTargets for one broadcast; it writes into neither and persists neither.
            ["Orleans.Lattice.BPlusTree.SplitForwardReport"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.TerminalTallyResult"] = ReadModel,
            // Issue #6991: SlotTargets is the same per-call map, only looked up while the answer is
            // noted. Terminal is the WalRecord that the released overload also returns, appended as it is.
            ["Orleans.Lattice.BPlusTree.TxTerminalAnswer"] = ReadModel,
            ["Orleans.Lattice.BPlusTree.TxRegistrySnapshot"] = ReadModel,
            ["Orleans.Lattice.ConditionalSetManyResult"] = ReadModel,
            // Issue #7006: a leaf builds both arrays fresh for each delete and hands them to the log inside a
            // WalRecord. The leaf, the snapshot fold and the converters only search them; adding a spared key
            // builds a new array on a new scope, and the shared NoneOpen instance holds no arrays.
            ["Orleans.Lattice.DeleteScope"] = ReadModel,
            ["Orleans.Lattice.EntryHistoryPage"] = ReadModel,
            ["Orleans.Lattice.LatticeSnapshotCoordinate"] = ReadModel,
            ["Orleans.Lattice.OrphanedLeafRepairReport"] = ReadModel,
            ["Orleans.Lattice.RangeDeleteResult"] = ReadModel,

            ["Orleans.Lattice.BPlusTree.SiblingInitialization"] = CopiedOnReceipt,
            ["Orleans.Lattice.BPlusTree.State.AppliedTerminalWitness"] =
                "Applied-terminal witness keys (issue #4545). Every receiver copies them and keeps no shared array: the "
                + "split sibling's adoption and the leaf's sidecar hydration add each key to the leaf's own HashSet, and "
                + "LeafTerminalWitnessGrain.Merge builds fresh arrays for its durable record. No side writes into the "
                + "array in place.",

            ["Orleans.Lattice.Operations.LatticeOperationBeginRequest"] = OperationCopiedOnReceipt,
            ["Orleans.Lattice.Operations.LatticeOperationCompletion"] = OperationCopiedOnReceipt,
            ["Orleans.Lattice.Operations.LatticeOperationRecord"] =
                "Durable operation record. LatticeOperationGrain builds every collection in it as its own read-only copy on "
                + "receipt (TreeIds, Phases, Attributes, Result) and replaces the record wholesale with `with`; readers "
                + "only project it, and no instance in it can be written into.",
            ["Orleans.Lattice.Operations.LatticeOperationIndexPage"] = ReadModel,

            ["Orleans.Lattice.LatticePredicateNode"] =
                "Caller-authored predicate tree; the grain walks it to evaluate a match and never writes into it.",
        };

    /// <inheritdoc />
    protected override IReadOnlyDictionary<string, string> TrackedCrdtCarrierExemptions =>
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            // These carriers hold a VersionVector, which is a mutable CRDT, so an
            // elided same-silo copy shares one instance. They are safe because the
            // two seams where that instance could become durable state, or escape
            // to a caller, both take a defensive copy:
            //
            //   ingress - LatticeVectorClockContext's setter clones, so the frontier
            //             stamped onto every LwwValue<T>.VectorClock in a scope is
            //             platform-owned rather than the (possibly co-located
            //             sender's) instance that arrived in the carrier;
            //   egress  - LwwEntry's LwwValue constructor clones, so a caller reading
            //             an entry never receives a live handle on stored state.
            //
            // Both are `?.Clone()`, and a purely local write leaves the frontier null,
            // so the dominant path allocates nothing. Fixed under issue 1725.
            ["ApplyCrdtDeltaItem.SourceVectorClock"] = CopiedAtBothSeams,
            ["ApplyMergeItem.SourceVectorClock"] = CopiedAtBothSeams,
            ["EntryRevision.VectorClock"] = CopiedAtBothSeams,
            ["LatticeMutation.VectorClock"] = CopiedAtBothSeams,
            ["LwwEntry.VectorClock"] = CopiedAtBothSeams,
            ["PendingMutationSnapshot.VectorClock"] = CopiedAtBothSeams,
            ["WalRecord.DependencySummary"] = CopiedAtBothSeams,
            ["WalRecord.VectorClock"] = CopiedAtBothSeams,
        };
}
