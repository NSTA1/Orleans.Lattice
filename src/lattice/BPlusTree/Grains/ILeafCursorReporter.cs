using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Internal silo-scoped seam by which a <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/> reports
/// the highest <see cref="HybridLogicalClock"/> its materialiser projection
/// has durably applied so the per-shard write-ahead-log GC can pin its
/// trim point under the slowest local consumer.
/// <para>
/// The core <c>Orleans.Lattice</c> assembly registers a lightweight
/// <see cref="InMemoryLeafCursorReporter"/> by default (via
/// <c>AddLattice</c>), so every host reports leaf cursors into the
/// always-on in-memory <c>IWalCursorRegistry</c> and the WAL saturation
/// sampler's materialiser drain-lag back-pressure is live for every write
/// workload out of the box. That default does only the cheap in-memory
/// work and treats every durable-pin method below as a no-op. The durable
/// cross-restart trim-floor backstop (the sharded cluster-wide
/// <see cref="IWalMaterialiserPinGrain"/> store) is the opt-in layer:
/// <c>AddWalCursorRegistry</c> (called directly, or transitively by the
/// WAL GC / views / replication / Azure-table storage packages) replaces
/// the lightweight default with the durable-pin-aware
/// <see cref="LeafCursorReporter"/>. The implementation is resolved from
/// <see cref="IGrainContext.ActivationServices"/> via
/// <see cref="Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetService{T}"/>;
/// a host that has somehow not registered any reporter returns
/// <see langword="null"/> and the leaf grain becomes a no-op on the
/// cursor-report path.
/// </para>
/// </summary>
internal interface ILeafCursorReporter
{
    /// <summary>
    /// Reserved consumer-id prefix for leaf-as-materialiser cursors.
    /// The full consumer id has the form
    /// <c>{MaterialiserConsumerIdPrefix}{treeName}_{leafGrainId}</c>;
    /// the <see cref="UnregisterTreeAsync"/> bulk path uses
    /// <c>{MaterialiserConsumerIdPrefix}{treeName}_</c> as a filter so
    /// only leaf-materialiser cursors are removed and any peer or
    /// custom consumer that happens to be registered against the tree
    /// is left alone.
    /// </summary>
    public const string MaterialiserConsumerIdPrefix = "_lattice_materialiser_";

    /// <summary>
    /// Reports the leaf's highest applied HLC for <paramref name="treeName"/>
    /// under the stable <paramref name="consumerId"/>. Implementations
    /// must be idempotent and monotonic - a report whose
    /// <paramref name="cursor"/> is below a previously-reported cursor for
    /// the same <c>(treeName, consumerId)</c> pair is silently coalesced
    /// rather than rolling backwards. The leaf grain only invokes this
    /// helper when <paramref name="cursor"/> is strictly greater than
    /// <see cref="HybridLogicalClock.Zero"/>.
    /// </summary>
    Task ReportAsync(
        string treeName,
        string consumerId,
        HybridLogicalClock cursor,
        CancellationToken cancellationToken);

    /// <summary>
    /// Reports the inclusive applied checkpoint independently of the applied HLC. The offset is
    /// advisory: only the drain-lag sampler reads it, and it is never a retention floor (the
    /// durable pin carries the persisted checkpoint). <c>-1</c> is "no claim".
    /// </summary>
    Task ReportCheckpointAsync(
        string treeName, string consumerId, HybridLogicalClock cursor,
        int walPartition, long checkpointOffset, CancellationToken cancellationToken);

    /// <summary>
    /// Withdraws the consumer's advisory checkpoint offset claim for a partition
    /// (<see cref="IWalCursorRegistry.ClearCheckpointAsync"/>): a resident leaf whose checkpoint
    /// the live advance moved makes no claim about undrained work there (issue #5981).
    /// </summary>
    Task ClearCheckpointAsync(
        string treeName, string consumerId, int walPartition, CancellationToken cancellationToken);

    /// <summary>
    /// Removes <paramref name="consumerId"/>'s registration for
    /// <paramref name="treeName"/>. Idempotent: unregistering a consumer
    /// that has not been registered (or was already unregistered) is a
    /// no-op. Reserved for terminal lifecycle events (tree deletion,
    /// leaf eviction during a purge) - routine deactivation must not
    /// deregister, otherwise the WAL GC could trim entries the next
    /// activation needs to replay.
    /// </summary>
    Task UnregisterAsync(
        string treeName,
        string consumerId,
        CancellationToken cancellationToken);

    /// <summary>
    /// Bulk-removes every leaf-materialiser cursor registered for
    /// <paramref name="treeName"/> (every consumer id matching
    /// <see cref="MaterialiserConsumerIdPrefix"/><c>{treeName}_*</c>).
    /// Called from terminal tree-lifecycle events (tree deletion /
    /// purge) so the per-shard WAL GC is no longer pinned by stale
    /// leaf cursors after the tree's data has been removed. Idempotent:
    /// a tree with no registered materiliser cursors is a no-op. Peer
    /// or custom consumers registered against the tree under non-
    /// materialiser consumer ids are left alone.
    /// </summary>
    /// <param name="treeName">Logical tree id whose leaf-materialiser cursors are being cleared. Must not be <see langword="null"/> or whitespace.</param>
    /// <param name="cancellationToken">Cancellation token observed before any state mutation.</param>
    Task UnregisterTreeAsync(
        string treeName,
        CancellationToken cancellationToken);

    /// <summary>
    /// Publishes the leaf's durable checkpoint <paramref name="frontier"/> to
    /// the cluster-wide durable pin store
    /// (<see cref="IWalMaterialiserPinGrain"/>) so the WAL GC's trim floor
    /// survives a full silo/cluster restart that wipes the process-local
    /// <see cref="IWalCursorRegistry"/>.
    /// <para>
    /// Deliberately fire-and-forget and coalesced: the call returns
    /// immediately without awaiting the durable write so the leaf's
    /// foreground/checkpoint path takes on no synchronous storage latency.
    /// A durable pin that lags the leaf's true frontier is always GC-safe
    /// (it only retains more WAL), so the implementation debounces writes
    /// and swallows transient failures. The leaf calls this on activation
    /// (seeding a <see cref="HybridLogicalClock.Zero"/> "block" pin for a
    /// leaf that has never checkpointed) and after each checkpoint flush.
    /// Implementations with no durable backing (no grain factory, pre-WAL
    /// hosts) treat this as a no-op.
    /// </para>
    /// </summary>
    /// <param name="treeName">Logical tree id whose leaf is reporting.</param>
    /// <param name="consumerId">Stable leaf-materialiser consumer id (the same id reported to the in-memory registry).</param>
    /// <param name="frontier">The leaf's durable checkpoint frontier; <see cref="HybridLogicalClock.Zero"/> seeds a never-checkpointed block pin.</param>
    /// <param name="checkpointOffset">The leaf's highest durably-applied WAL offset for the partition, or <c>-1</c> for a never-applied block pin. Advances the durable offset floor independently of <paramref name="frontier"/> so a reap that moves the applied offset while the HLC stays flat is still recorded.</param>
    void NoteDurableMaterialiserFrontier(
        string treeName,
        string consumerId,
        HybridLogicalClock frontier,
        long checkpointOffset);

    /// <summary>
    /// Durably seeds a leaf-materialiser <paramref name="frontier"/> pin
    /// (<see cref="IWalMaterialiserPinGrain"/>) and <b>awaits</b> the write,
    /// unlike the fire-and-forget <see cref="NoteDurableMaterialiserFrontier"/>.
    /// A leaf calls this at <i>birth</i> - the moment it first acquires a tree
    /// id and becomes capable of holding data (a split sibling's
    /// <c>InitializeSiblingAsync</c> or a root/bulk-load leaf's
    /// <c>SetTreeIdAsync</c>) - to plant a
    /// <see cref="HybridLogicalClock.Zero"/> "block" pin <em>before</em> any
    /// inherited or routed write becomes reachable in the WAL. Awaiting closes
    /// the window the fire-and-forget mirror leaves open: a forward trim driver
    /// (replication shipper, materialised view, or the wall-clock TTL ceiling)
    /// could otherwise advance the WAL GC floor past the new leaf's
    /// un-materialised frontier before the debounced durable write lands,
    /// trimming committed-but-not-yet-checkpointed data the leaf still needs to
    /// replay. The monotonic-max merge in the pin store makes a Zero seed a
    /// no-op once the leaf has reported a real frontier, so the call is
    /// idempotent and safe to re-issue on a recovery-path re-call. Transient
    /// durable-write failures are swallowed (logged) so the foreground
    /// birth/create path is never blocked; a missed seed only narrows the
    /// protection window and the next checkpoint flush re-seeds. Implementations
    /// with no durable backing (no grain factory, pre-WAL hosts) treat this as a
    /// no-op.
    /// </summary>
    /// <param name="treeName">Logical tree id whose leaf is being seeded.</param>
    /// <param name="consumerId">Stable leaf-materialiser consumer id (the same id later reported to the in-memory registry).</param>
    /// <param name="frontier">The block frontier to seed; <see cref="HybridLogicalClock.Zero"/> for a leaf whose entire data range is still un-materialised.</param>
    /// <param name="cancellationToken">Cancellation token observed before the durable write.</param>
    Task SeedDurableMaterialiserBlockAsync(
        string treeName,
        string consumerId,
        HybridLogicalClock frontier,
        CancellationToken cancellationToken);

    /// <summary>
    /// Batched form of <see cref="SeedDurableMaterialiserBlockAsync"/>: durably
    /// seeds every pin in <paramref name="reports"/> for
    /// <paramref name="treeName"/> and <b>awaits</b> the writes. A leaf at birth
    /// calls this once with one report per WAL partition instead of issuing one
    /// awaited seed per partition; the implementation groups the reports by their
    /// routed durable-pin shard and issues a single batched durable write per
    /// distinct shard concurrently, collapsing what was
    /// <c>O(partitions)</c> serialized round-trips through one hot grain into
    /// at most <c>O(shards)</c> concurrent batched writes. Same idempotency and
    /// crash-safety contract as the single-pin seed:
    /// the block pins must be durable before the caller lets the new leaf's data
    /// become reachable in the WAL, a Zero seed is a no-op once a real frontier
    /// has landed. A failed write is repeated at once (issue #7008). A no-op when
    /// the host has no durable backing.
    /// </summary>
    /// <param name="treeName">Logical tree id whose leaf is being seeded.</param>
    /// <param name="reports">One block pin per WAL partition; each report's consumer id must not be <see langword="null"/> or whitespace.</param>
    /// <param name="cancellationToken">Cancellation token observed before the durable writes.</param>
    /// <returns><see langword="true"/> when every pin is durable, or the host has no durable backing; <see langword="false"/> when a write failed on every try, so the log may be trimmed past the leaf.</returns>
    Task<bool> SeedDurableMaterialiserBlockManyAsync(
        string treeName,
        IReadOnlyList<MaterialiserPinReport> reports,
        CancellationToken cancellationToken);

    /// <summary>
    /// Persists a leaf's <b>real</b> checkpoint frontier pins (one per WAL
    /// partition) into the durable pin store as a single batched, awaited
    /// round-trip per routed shard, unlike the fire-and-forget, per-consumer
    /// debounced <see cref="NoteDurableMaterialiserFrontier"/>. The leaf calls
    /// it (1) the first time it crosses from a
    /// <see cref="HybridLogicalClock.Zero"/> block pin to a real checkpoint
    /// frontier and (2) on graceful deactivation after its final checkpoint
    /// flush, so a leaf that has checkpointed always publishes its frontier to
    /// the durable trim floor rather than relying on the debounce window
    /// happening to have fired.
    /// <para>
    /// The <em>merge</em> is immediate and awaited; the <em>durable write</em>
    /// is coalesced into the pin store's flush window rather than written
    /// through (issue #2012). Write-through here was O(consumers on the shard)
    /// per call - Orleans rewrites the whole shard blob - so on a tree with
    /// thousands of leaves every activation and deactivation rewrote megabytes,
    /// awaited and serialized through one non-reentrant grain, until its queue
    /// outran the response timeout. Coalescing is safe because the pin is a
    /// retention <i>floor</i>: a durable pin that lags the leaf's true frontier
    /// only retains more WAL, and the monotonic-max merge means it can never
    /// exceed the leaf's real position. Only the birth block pin
    /// (<see cref="SeedDurableMaterialiserBlockManyAsync"/>) needs a
    /// write-through, because there the pin must be durable before the new
    /// leaf's data becomes reachable in the WAL.
    /// </para>
    /// The pin store's monotonic-max merge makes a stale or equal frontier a
    /// no-op, so the call is idempotent and safe to re-issue. Transient
    /// failures are swallowed (logged) so deactivation and the checkpoint path
    /// are never blocked; a missed flush only narrows the protection window and
    /// the next flush catches up. Implementations with no durable backing (no
    /// grain factory, pre-WAL hosts) treat this as a no-op.
    /// <para>
    /// <b>Acknowledgement (issue #3643).</b> Because failures are swallowed,
    /// returning normally does not by itself mean the merge landed. The result
    /// says whether it did: <see langword="true"/> only when every routed
    /// shard write for the batch completed (or there was nothing to write),
    /// <see langword="false"/> when any write faulted (and was swallowed) or was
    /// shed. A caller that records
    /// what the pin store holds - the leaf's banked pin offsets and its
    /// deactivation-barrier elision record - must do so only on
    /// <see langword="true"/>, or a swallowed failure is banked as a landed pin.
    /// </para>
    /// </summary>
    /// <param name="treeName">Logical tree id whose leaf is flushing its frontier.</param>
    /// <param name="reports">One real-frontier pin per WAL partition; each report's consumer id must not be <see langword="null"/> or whitespace.</param>
    /// <param name="cancellationToken">Cancellation token observed before the durable writes.</param>
    /// <returns><see langword="true"/> when the pin store acknowledged every report in the batch; <see langword="false"/> when any shard write faulted and was swallowed, or was shed.</returns>
    Task<bool> FlushDurableMaterialiserFrontierAsync(
        string treeName,
        IReadOnlyList<MaterialiserPinReport> reports,
        CancellationToken cancellationToken);

    /// <summary>
    /// Durably raises an override hold (issue #4641) for every consumer in
    /// <paramref name="consumerIds"/> on <paramref name="treeName"/>, grouping
    /// them by their routed pin shard, and <b>awaits</b> every write. A leaf
    /// calls this before it appends a write stamped below its own clock, and a
    /// shard root before it appends a carried-stamp saga terminal on behalf of
    /// the leaves it touched.
    /// <para>
    /// Unlike the seed and flush paths this does <b>not</b> swallow failures: a
    /// hold that is not durable protects nothing, so the caller must not append
    /// and the write fails instead. Implementations with no durable backing (no
    /// grain factory, pre-WAL hosts) have no WAL GC to protect against and treat
    /// this as a no-op.
    /// </para>
    /// </summary>
    /// <param name="treeName">Logical tree id the consumers belong to.</param>
    /// <param name="consumerIds">The consumers to hold; each must not be <see langword="null"/> or whitespace.</param>
    /// <param name="cancellationToken">Cancellation token observed before the durable writes.</param>
    /// <returns>A task that completes once every hold is durable.</returns>
    Task RaiseOverrideHoldsAsync(
        string treeName,
        IReadOnlyList<string> consumerIds,
        CancellationToken cancellationToken);
}