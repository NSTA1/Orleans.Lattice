using Orleans.Concurrency;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Cluster-wide durable registry of leaf-materialiser WAL checkpoint pins for a
/// single tree, keyed by the tree id. A single activation per tree persists the
/// highest durable checkpoint <see cref="HybridLogicalClock"/> each leaf has
/// reached so the per-shard WAL garbage collector can floor its trim point
/// under the slowest leaf's durable frontier <b>even across a full silo or
/// cluster restart</b>.
/// <para>
/// This is the durability backstop for the in-memory
/// <see cref="IWalCursorRegistry"/>: that registry is process-local and is
/// wiped on restart, after which a forward consumer (for example the
/// replication shipper) re-reports its durably-persisted, further-advanced
/// cursor before the dormant leaves have re-activated and re-reported their
/// own (lower) pins. Without this grain the GC would compute its trim floor
/// over the forward consumer alone and trim past the leaf's durable
/// checkpoint, losing the committed-but-not-yet-checkpointed WAL tail. The GC
/// consults this grain only for consumers <i>missing</i> from the in-memory
/// registry, so steady-state trimming (every leaf present) is unchanged.
/// </para>
/// <para>
/// Writes are made off the foreground/checkpoint hot path: the leaf reports its
/// frontier fire-and-forget and coalesced through
/// <see cref="ILeafCursorReporter.NoteDurableMaterialiserFrontier"/>. A stale
/// (older) durable pin is always GC-safe - it only retains more WAL - so the
/// durable record never needs up-to-the-millisecond accuracy.
/// </para>
/// </summary>
[Alias(TypeAliases.IWalMaterialiserPinGrain)]
internal interface IWalMaterialiserPinGrain : IGrainWithStringKey
{
    /// <summary>
    /// Records (monotonic-max merge) the durable checkpoint
    /// <paramref name="frontier"/> for <paramref name="consumerId"/>. A
    /// report whose frontier is not strictly greater than the stored value
    /// is coalesced (no write), preserving the monotonic, never-rolls-back
    /// contract. A <see cref="HybridLogicalClock.Zero"/> frontier seeds a
    /// "block" pin for a leaf that has activated but never checkpointed.
    /// </summary>
    /// <param name="consumerId">Stable leaf-materialiser consumer id. Must not be <see langword="null"/> or whitespace.</param>
    /// <param name="frontier">Highest HLC the leaf has durably checkpointed.</param>
    /// <remarks>Interleaves (#6166): the merge is synchronous and its durable write is coalesced, so a report never waits behind another call's storage write.</remarks>
    [AlwaysInterleave]
    Task ReportAsync(string consumerId, HybridLogicalClock frontier);

    /// <summary>
    /// Coalesced batch form of <see cref="ReportAsync"/>: records a
    /// monotonic-max merge for every report in <paramref name="reports"/> in a
    /// single grain round-trip. Each report is merged exactly as
    /// <see cref="ReportAsync"/> would merge it (a frontier not strictly
    /// greater than the stored value is coalesced). The durable write is
    /// debounced through the pin store's coalescing window, so a burst of
    /// reports collapses to at most one <c>WriteStateAsync</c> per window.
    /// </summary>
    /// <param name="reports">The pin reports to merge. Each report's consumer id must not be <see langword="null"/> or whitespace.</param>
    /// <remarks>Interleaves (#6166), as <see cref="ReportAsync"/> does.</remarks>
    [AlwaysInterleave]
    Task ReportManyAsync(IReadOnlyList<MaterialiserPinReport> reports);

    /// <summary>
    /// Durable batch seed: records a monotonic-max merge for every report in
    /// <paramref name="reports"/> and <b>awaits</b> a single
    /// <c>WriteStateAsync</c> covering the whole batch (and any pending
    /// coalesced advances). Used by a leaf at birth to plant
    /// <see cref="HybridLogicalClock.Zero"/> "block" pins for all of its WAL
    /// partitions <em>before</em> its data becomes reachable in the WAL,
    /// collapsing what was one awaited durable write per partition into one
    /// awaited write for the batch routed to this shard.
    /// </summary>
    /// <param name="reports">The pin reports to seed durably. Each report's consumer id must not be <see langword="null"/> or whitespace.</param>
    /// <remarks>
    /// Interleaves and group-commits (#6166): seeds that arrive while a write is in flight
    /// share the next one, so a shard's seeds no longer queue one storage write apiece.
    /// A seed still returns only once a write that began after its merge has landed.
    /// </remarks>
    [AlwaysInterleave]
    Task SeedManyAsync(IReadOnlyList<MaterialiserPinReport> reports);

    /// <summary>
    /// Returns a snapshot of every durable leaf-materialiser pin for this
    /// tree, keyed by consumer id. The WAL GC reads this to floor its trim
    /// point under the slowest durable leaf frontier for consumers absent
    /// from the in-memory cursor registry.
    /// </summary>
    [AlwaysInterleave]
    Task<IReadOnlyDictionary<string, HybridLogicalClock>> GetPinsAsync();

    /// <summary>
    /// Returns a snapshot of every durable leaf-materialiser checkpoint
    /// <b>offset</b> for this tree, keyed by consumer id. The WAL GC reads this
    /// to floor its trim point under the lowest durably-applied offset so a
    /// low-HLC / high-offset entry (a tombstone-compaction reap that re-emits an
    /// old timestamp at a new WAL offset) is never trimmed before the slowest
    /// leaf has applied it - a case the HLC-space <see cref="GetPinsAsync"/>
    /// floor alone cannot cover because the WAL is not HLC-monotonic in offset
    /// once reaps are in play.
    /// <para>
    /// A <c>-1</c> value is <b>excluded</b> from the floor rather than pinning
    /// it, and an absent consumer does not constrain it either (it contributes
    /// no entry to minimise over). <c>-1</c> means "this partition has no
    /// WAL-replay dependency", which arises three ways, and it is worth knowing
    /// which because only two of them are covered by a block pin:
    /// <list type="bullet">
    /// <item><description>
    /// A <b>genuinely empty</b> partition - no durable checkpoint and no live
    /// cache row - has no committed prefix to lose, so nothing needs retaining.
    /// <c>BPlusLeafGrain.ResolveDurablePinForPartition</c> reports this case
    /// with the leaf's <em>real</em> frontier and a <c>-1</c> offset, so it
    /// carries <b>no</b> block pin. It does not need one.
    /// </description></item>
    /// <item><description>
    /// A <b>data-bearing but not durably recoverable</b> partition (never
    /// checkpointed, or checkpointed with no snapshot covering the prefix)
    /// retains a <see cref="HybridLogicalClock.Zero"/> block pin alongside its
    /// <c>-1</c>. That pin is what enforces retention here, by disabling the
    /// cursor branch of the GC predicate outright - see <see cref="GetPinsAsync"/>.
    /// </description></item>
    /// <item><description>
    /// A <b>split sibling</b> whose entries arrived by in-memory handoff from
    /// the donor rather than by WAL replay.
    /// </description></item>
    /// </list>
    /// </para>
    /// <para>
    /// <b>The exclusion is a handoff, not a gap - and not a second independent
    /// guard.</b> Where a <c>-1</c> is covered, it is covered by the HLC block
    /// pin and by nothing on this seam: the offset floor is abstaining, on the
    /// assumption that the block pin is doing the work. Lifting a block pin on
    /// a partition still reporting <c>-1</c> therefore removes <em>both</em>
    /// protections at once and authorises a trim over a prefix the materialiser
    /// has never replayed. Read a tree whose offsets are uniformly <c>-1</c> as
    /// "retention is resting entirely on the HLC plane", never as "two planes
    /// agree it is safe".
    /// </para>
    /// <para>
    /// Absence is <b>not</b> the same state as a reported <c>-1</c>: a reported
    /// <c>-1</c> comes from a leaf that is participating and has told us it owes
    /// nothing, whereas an absent leaf has told us nothing at all and carries no
    /// HLC cover from this seam. Absence is still deliberately left
    /// non-constraining on the floor itself - treating it as offset <c>0</c>
    /// would pin the WAL forever for any permanently-departed leaf - but it is
    /// no longer silent (issue #2314). The GC cross-checks this plane's
    /// population against <see cref="GetPinsAsync"/>, which
    /// <c>WalMaterialiserPinGrain.Merge</c> writes in lockstep with it, so a
    /// consumer that has a pin but never reported an offset is detected and its
    /// partitions are blocked for that pass rather than trimmed on a floor that
    /// does not speak for it. A healthy store cannot produce that gap; it
    /// indicates state predating this plane, a swallowed birth seed, or a
    /// partially-upgraded population.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<IReadOnlyDictionary<string, long>> GetPinOffsetsAsync();

    /// <summary>
    /// Returns the pins of WAL partition <paramref name="partition"/> that a trim
    /// through <paramref name="offset"/> would pass: those with a lower offset,
    /// including <c>-1</c>. A pin whose consumer id names no partition belongs to every
    /// one. The WAL GC asks before each delete, for pins stored since the pass read
    /// them all (issue #7008), so the answer is nearly always empty. A silo built
    /// before this method fails the call, and the GC then reads that grain's pins and
    /// offsets in full.
    /// </summary>
    /// <param name="partition">The WAL partition, or <c>-1</c> for the pins of every partition.</param>
    /// <param name="offset">The offset the trim would go through.</param>
    [AlwaysInterleave]
    Task<IReadOnlyList<MaterialiserPinReport>> GetPinsBelowAsync(int partition, long offset);

    /// <summary>
    /// Raises an <b>override hold</b> for every consumer in
    /// <paramref name="consumerIds"/> and <b>awaits</b> its durable write
    /// (issue #4641). A leaf calls this before it appends a write stamped below
    /// its own clock, which can sit below the frontier the leaf last published by
    /// an empty release; the WAL GC treats a held consumer whose durable offset is
    /// still <c>-1</c> as a <see cref="HybridLogicalClock.Zero"/> block pin, so no
    /// arm - cursor, offset admission or retention - can trim that write before
    /// the leaf has made it durable.
    /// <para>
    /// A consumer whose durable offset is already a real offset (<c>&gt;= 0</c>)
    /// needs no hold, because the GC's offset-floor stop protects every entry
    /// above it, and is skipped without a write. A consumer with no pin gets a
    /// <see cref="HybridLogicalClock.Zero"/> block pin alongside its hold, so the
    /// GC census sees it. The store drops a hold itself the moment the consumer's
    /// durable offset becomes real; the leaf never clears one. Throws when the
    /// hold could not be made durable, so the caller does not append.
    /// </para>
    /// </summary>
    /// <param name="consumerIds">The consumers to hold. Each must not be <see langword="null"/> or whitespace.</param>
    Task RaiseOverrideHoldsAsync(IReadOnlyList<string> consumerIds);

    /// <summary>
    /// Returns the consumers currently holding an override hold (issue #4641).
    /// The WAL GC reads this <b>before</b> it reads <see cref="GetPinOffsetsAsync"/>,
    /// so a hold the store dropped because the consumer's offset became real is
    /// always followed by a census that sees that offset.
    /// </summary>
    [AlwaysInterleave]
    Task<IReadOnlyCollection<string>> GetOverrideHoldsAsync();

    /// <summary>
    /// Removes <paramref name="consumerId"/>'s durable pin. Idempotent: a
    /// no-op when the consumer has no pin. Reserved for terminal lifecycle
    /// events (leaf eviction during a purge) so a deleted leaf does not pin
    /// the WAL forever.
    /// </summary>
    /// <param name="consumerId">Stable leaf-materialiser consumer id to remove. Must not be <see langword="null"/> or whitespace.</param>
    Task RemoveAsync(string consumerId);

    /// <summary>
    /// Returns a retirement token for this activation (issue #5358). A WAL GC
    /// retirement takes it <b>before</b> it reads the pins it may remove, and
    /// presents it to <see cref="RemoveIfUnmergedSinceAsync"/>, so a removal
    /// decided on a stale read cannot erase a pin merged since.
    /// </summary>
    /// <returns>The token.</returns>
    Task<WalMaterialiserPinToken> GetRetirementTokenAsync();

    /// <summary>
    /// Removes <paramref name="consumerId"/>'s durable pin exactly as
    /// <see cref="RemoveAsync"/> does, but only when no report, seed or hold
    /// has merged into the consumer's pin since <paramref name="token"/> was
    /// taken, and only on the activation that issued it (issue #5358). A
    /// refusal leaves the pin exactly where it is.
    /// </summary>
    /// <remarks>
    /// This is the fence for the WAL GC's orphan retirement: the retirement
    /// reads the pinned leaf's row as a husk in a separate step, and a leaf
    /// re-created under the same grain id in between seeds its block pin under
    /// the same consumer id - often into the surviving entry, where the
    /// monotone merge changes nothing that a read could see. The merge is
    /// recorded regardless, so the stale removal is refused.
    /// </remarks>
    /// <param name="consumerId">The consumer whose pin to remove. Must not be <see langword="null"/> or whitespace.</param>
    /// <param name="token">The token taken before the read the removal was decided on.</param>
    /// <returns><see langword="true"/> when the pin was removed (or was already absent); <see langword="false"/> when the fence refused.</returns>
    Task<bool> RemoveIfUnmergedSinceAsync(string consumerId, WalMaterialiserPinToken token);

    /// <summary>
    /// Clears every durable pin for this tree. Reserved for terminal
    /// tree-lifecycle events (tree deletion / purge) so the per-shard WAL
    /// GC is no longer floored by stale leaf pins after the tree's data has
    /// been removed. Idempotent: a no-op when no pins are stored.
    /// </summary>
    Task ClearAsync();
}
