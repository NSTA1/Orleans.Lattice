using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Replication.Grains;

/// <summary>
/// Persistent state for IReplicationShipperGrain. Tracks the per-peer
/// cursor and lightweight metadata that survive across silo restart.
/// Operational state (pending tasks, in-flight count, jitter RNG) lives
/// in transient grain fields and is reconstructed on activation.
/// </summary>
[GenerateSerializer]
[Alias(ReplicationTypeAliases.ReplicationShipperState)]
internal sealed class ReplicationShipperState
{
    /// <summary>
    /// Highest HLC of any successfully shipped and acknowledged entry
    /// for this (tree, peer). The cursor advances strictly to
    /// ReplicationAck.HighestAppliedHlc on a positive ack and is retained
    /// for reporting and WAL-GC registration; per-partition sequence
    /// cursors are the authoritative activation resume points.
    /// </summary>
    [Id(0)]
    public HybridLogicalClock Cursor { get; set; } = HybridLogicalClock.Zero;

    /// <summary>
    /// Number of consecutive transport failures since the last
    /// successful send. Reset to zero on the first successful ack.
    /// Used to size the next backoff delay via doubling.
    /// </summary>
    /// <remarks>
    /// <strong>Best-effort durability.</strong> The field is declared
    /// at <c>[Id(1)]</c> so it round-trips through Orleans serialization
    /// when state is persisted, but the shipper writes state through
    /// only on a successful cursor advance - a backoff path does not
    /// itself flush state. A silo crash mid-backoff therefore loses
    /// the failure count and a freshly-activated shipper resumes from
    /// <c>0</c>, paying one full ramp through the exponential backoff
    /// schedule before settling. The trade-off is intentional: writing
    /// state on every failure would amplify a transient outage into a
    /// per-failure storage write storm. Operators monitor the
    /// <c>orleans.lattice.replication.peer.consecutive_errors</c> metric
    /// for steady-state visibility rather than relying on this field
    /// surviving migration.
    /// </remarks>
    [Id(1)]
    public int ConsecutiveFailures { get; set; }

    /// <summary>
    /// Per-partition resume cursors keyed by partition index. Each value
    /// is the next unread WAL sequence number for that partition - i.e.
    /// the value to pass as <c>fromSequence</c> on the next call to
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.IWalShardGrain.ReadAsync(System.Int64,System.Int32,System.Threading.CancellationToken)"/>
    /// </summary>
    /// <remarks>
    /// <para>
    /// Sequence-based, not HLC-based, because the WAL partitions are
    /// append-only logs with monotonically increasing sequence numbers
    /// (not guaranteed dense: a sequence can be a hole) and
    /// resuming by sequence converts every pump tick from an O(N)
    /// rescan-from-zero walk into an O(page) read past the last
    /// successfully shipped offset. The HLC <see cref="Cursor"/> is
    /// retained alongside because it is the contract surface the
    /// <see cref="IWalCursorRegistry"/> / WAL GC
    /// predicate consume; partition cursors are private shipper state.
    /// </para>
    /// <para>
    /// <strong>Wire-compat additive.</strong> Legacy persisted state
    /// without an <c>[Id(2)]</c> slot decodes to an empty map and
    /// produces the same cold-start behaviour as a freshly activated
    /// shipper (every partition reads from sequence <c>0</c>); the
    /// HLC <see cref="Cursor"/> filters the rescan to entries the
    /// peer has not seen, so an upgrade is observable as a single
    /// extra rescan on first pump tick after activation.
    /// </para>
    /// <para>
    /// Persisted by the same <c>WriteStateAsync</c> call that flushes the
    /// HLC cursor - one round-trip, atomic across the two slots. That write
    /// is coalesced rather than issued on every cursor advance: it runs once
    /// <see cref="LatticeReplicationOptions.ShipCursorWriteInterval"/> advances
    /// are pending or <see cref="LatticeReplicationOptions.ShipCursorWriteMaxDelay"/>
    /// has passed since the oldest pending one. A failed write changes
    /// neither slot, preserving the pump-side guarantee that a transient
    /// storage failure leaves the shipper at the prior durable resume point.
    /// </para>
    /// </remarks>
    [Id(2)]
    public Dictionary<int, long> PartitionCursors { get; set; } = new();

    /// <summary>
    /// The physical tree id this shipper's per-partition cursors are bound to,
    /// resolved from the logical tree alias. A logical tree can be repointed to
    /// a new physical tree by a registry alias swap (shadow-cutover restore,
    /// resize or schema remediation); WAL partitions are keyed by the physical id, so when the
    /// resolved physical id changes the persisted <see cref="PartitionCursors"/>
    /// are absolute offsets into the retired log and must be discarded. The
    /// shipper normally rebinds from the alias-change notification and also
    /// performs a periodic backstop resolve; on a mismatch it resets the
    /// cursors and rebinds to the new physical WAL so shipping resumes from the
    /// new source's log start (the peer's LWW / HLC merge makes the re-ship
    /// idempotent).
    /// </summary>
    /// <remarks>
    /// <strong>Wire-compat additive.</strong> Legacy persisted state without an
    /// <c>[Id(3)]</c> slot decodes to <see langword="null"/>, which the shipper
    /// treats as "not yet bound" and populates on the first pump without
    /// resetting any cursor.
    /// </remarks>
    [Id(3)]
    public string? BoundPhysicalTreeId { get; set; }

    /// <summary>
    /// Identifier of the cross-cluster saga that has administratively paused
    /// this shipper, or <c>null</c> when shipping runs normally. Distinct from
    /// the transient per-peer backoff / <c>ReplicationAck.PauseForMs</c> flow
    /// control (which lives in a non-persisted retry-deadline field): this is a
    /// <b>durable</b> pause engaged for a saga cutover so no post-cut entries
    /// leave the cluster while the saga is in flight, and it survives an
    /// activation restart. While non-<c>null</c> the pump tick short-circuits
    /// before any send; the durable <see cref="Cursor"/> is never advanced, so
    /// shipping resumes from the same resume point once the pause is lifted.
    /// </summary>
    /// <remarks>
    /// <strong>Wire-compat additive.</strong> Legacy persisted state without an
    /// <c>[Id(4)]</c> slot decodes to <see langword="null"/> - the correct
    /// "not paused" steady state.
    /// </remarks>
    [Id(4)]
    public string? AdminPauseSagaId { get; set; }

    /// <summary>
    /// Legacy: sagas an earlier build poisoned for this peer after parking a
    /// prepare it could not encode (#4494). Nothing adds to it any more: an
    /// encode failure takes the peer off the log instead (#4614). A shipper that
    /// activates with entries here takes the peer off the log, so a re-seed
    /// delivers each such saga whole, and then empties it. Kept so persisted
    /// state, and the <see cref="PoisonedSaga"/> wire alias, still decode.
    /// </summary>
    /// <remarks>
    /// <strong>Wire-compat additive.</strong> Legacy persisted state without an
    /// <c>[Id(5)]</c> slot decodes to an empty map. Never reuse the slot.
    /// </remarks>
    [Id(5)]
    public Dictionary<Guid, PoisonedSaga> PoisonedSagas { get; set; } = new();

    /// <summary>
    /// The tree's snapshot export epoch at the moment this shipper found a
    /// forced gap - a write-ahead-log trim past its unacknowledged cursor that
    /// lost records the peer never received (issue #4534) - or <c>null</c> when
    /// no re-seed is outstanding. While set, the shipper withholds every saga
    /// record (prepares and terminals) from the peer, because a saga that lost
    /// a record in the gap would otherwise be delivered torn, and keeps shipping
    /// plain writes. It is cleared once the peer acknowledges a full bootstrap
    /// whose export epoch is greater (<see cref="ReplicationAck.BootstrapEpoch"/>),
    /// after which every partition is re-shipped from its lowest retained entry.
    /// </summary>
    /// <remarks>
    /// <strong>Wire-compat additive.</strong> Legacy persisted state decodes to
    /// <see langword="null"/>, the steady state.
    /// </remarks>
    [Id(6)]
    public long? ReseedRequiredEpoch { get; set; }

    /// <summary>
    /// When <see cref="ReseedRequiredEpoch"/> was set, in UTC ticks, for the
    /// re-seed age alarm; <c>0</c> when no re-seed is outstanding.
    /// </summary>
    [Id(7)]
    public long ReseedRequiredSinceUtcTicks { get; set; }

    /// <summary>
    /// Set while this shipper replays its log non-contiguously (issue #4533):
    /// after a re-seed rewinds it to the lowest retained entry, or after a
    /// source-identity rebind restarts it on a new log. Per partition, the next
    /// sequence when the replay began, raised whenever the shipper withholds a
    /// saga the origin proves forgotten and purged. While set, every saga
    /// record is checked; cleared once every partition's cursor has passed it.
    /// A contiguous stream never sets it. Legacy state decodes to
    /// <see langword="null"/>.
    /// </summary>
    [Id(8)]
    public long[]? ReplayFilterHorizon { get; set; }

    /// <summary>
    /// The physical log whose <c>IWalPurgeHoldGrain</c> carries this shipper's
    /// replay hold (issue #4533), or <see langword="null"/> when it holds none.
    /// Taken before the peer is taken off the log (or a rebind replay begins)
    /// and released once the replay filter clears with no re-seed outstanding,
    /// so no saga in flight at the re-seed's export loses its decision while
    /// the replay may still need it. Legacy state decodes to
    /// <see langword="null"/>.
    /// </summary>
    [Id(9)]
    public string? ReplayHoldLog { get; set; }

    /// <summary>
    /// While a re-seed is outstanding, per partition the lowest sequence this
    /// shipper keeps retained for the rewind (issue #4533): its durable cursor
    /// when it took the peer off the log, or the partition's lowest retained
    /// entry when a trim had passed the cursor. Saga records it withholds
    /// meanwhile sit at or above it, and its published read positions never
    /// pass it, so the WAL GC keeps them for the rewind to re-ship. A trim the
    /// retention ceiling forces past it is detected at the rewind, which then
    /// takes the peer off the log again instead. <see langword="null"/> when no
    /// re-seed is outstanding; legacy state decodes to <see langword="null"/>.
    /// </summary>
    [Id(10)]
    public long[]? ReseedRetainFrom { get; set; }

    /// <summary>
    /// <see langword="true"/> once the peer was removed from the replication
    /// topology (issue #4534): the shipper no longer holds the write-ahead log
    /// for it - it has withdrawn from the log's offset consumers and released
    /// its decision-purge holds - and, being off the log, ships only plain
    /// writes until the peer returns and is re-seeded. Cleared when the peer
    /// is added back. A state written before this slot decodes to
    /// <see langword="false"/>.
    /// </summary>
    [Id(11)]
    public bool DetachedFromLog { get; set; }

    /// <summary>
    /// Per partition, the first sequence of the encode-failure quarantine (issue
    /// #4614): the merged hull of every batch this shipper could not encode since
    /// the quarantine was last empty. Every record in it was appended before the
    /// re-seed marker the failure set, so the snapshot export that clears the
    /// marker carries its effects, and the rewind consumes it without shipping.
    /// Empty when nothing is quarantined; legacy state decodes to an empty map.
    /// </summary>
    [Id(12)]
    public Dictionary<int, long> EncodeQuarantineFrom { get; set; } = new();

    /// <summary>
    /// Per partition, the last sequence of the encode-failure quarantine (issue
    /// #4614); see <see cref="EncodeQuarantineFrom"/>. Cleared once no re-seed is
    /// outstanding and every partition's cursor has passed it, and on a rebind
    /// to a new source log. Legacy state decodes to an empty map.
    /// </summary>
    [Id(13)]
    public Dictionary<int, long> EncodeQuarantineThrough { get; set; } = new();

    /// <summary>
    /// What the shipper needs to vouch for the peer's applied low watermark
    /// (issue #4586 part 2b): the receiver lineage it last saw, the shipped
    /// prepares whose terminals the peer has not acknowledged yet, and the
    /// records it passed without delivering. Legacy state decodes to an empty
    /// value, under which the shipper vouches for nothing until it has seen
    /// the receiver's lineage. Slots 14 to 19 are reserved for other work.
    /// </summary>
    [Id(20)]
    public SourceFrontierShipperState Frontier { get; set; } = new();

    /// <summary>
    /// <see langword="true"/> once a silo that predates the decision-purge hold
    /// was seen while the re-seed marker was set (issue #4664). The first tick
    /// that sees every silo honour the hold raises the marker to the tree's
    /// current export epoch and clears this, so an export drained while an older
    /// registry could purge a decision never settles the re-seed. A state
    /// written before this slot decodes to <see langword="false"/>.
    /// </summary>
    [Id(21)]
    public bool ReseedSpansPreHoldSilo { get; set; }

    /// <summary>
    /// The source tree lineage the shipper's binding was resolved under (issue
    /// #4673), stamped on every push: the last non-null lineage a resolve read,
    /// kept while the registry reports none (a tree unregistered for a
    /// recreate), so a recreate is compared against it. <see langword="null"/>
    /// while no resolve has read a lineage. Meaningful only while
    /// <see cref="BoundSourceLineageKnown"/>.
    /// </summary>
    [Id(22)]
    public Guid? BoundSourceLineage { get; set; }

    /// <summary>
    /// Whether <see cref="BoundSourceLineage"/> describes the current binding
    /// (issue #4673). While it does not, pushes are stamped
    /// <see cref="Guid.Empty"/>, which a receiver that drained the source
    /// refuses. A state written before this slot decodes to
    /// <see langword="false"/>, so the first resolve records the lineage without
    /// treating it as a change.
    /// </summary>
    [Id(23)]
    public bool BoundSourceLineageKnown { get; set; }

    /// <summary>
    /// Per partition, the bound log's next sequence when the binding's lineage
    /// last changed (issue #4673), or when a CRDT tree got a peer that must not read
    /// its older deletes (issue #7026). Every record below it was appended before the
    /// re-seed marker that was set then, so the settling export carries it, and
    /// it is consumed without shipping for as long as the binding holds. Empty
    /// when there was neither; cleared on a rebind to another log.
    /// A state written before this slot decodes to an empty map.
    /// </summary>
    [Id(24)]
    public Dictionary<int, long> SourceLineageBoundary { get; set; } = new();

    /// <summary>
    /// Whether this shipper detached from the log because its tree's write
    /// class stopped resolving (the tree was disabled at runtime or its runtime
    /// merge mode became ambiguous). Distinct from a peer-removal detach: only
    /// the write-class gate re-attaches a shipper it suspended, and it does so
    /// once the class resolves again, re-marking the peer for re-seed. A state
    /// written before this slot decodes to <see langword="false"/>.
    /// </summary>
    [Id(25)]
    public bool SuspendedForWriteClass { get; set; }
}
