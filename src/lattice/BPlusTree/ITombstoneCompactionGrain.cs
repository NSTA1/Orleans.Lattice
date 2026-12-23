
namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A grain responsible for periodic tombstone compaction across all leaves in
/// a single tree. One activation exists per tree, keyed by <c>{treeId}</c>.
/// Registers a single grain reminder whose period matches
/// <see cref="LatticeOptions.TombstoneGracePeriod"/>.
/// </summary>
[Alias(TypeAliases.ITombstoneCompactionGrain)]
internal interface ITombstoneCompactionGrain : IGrainWithStringKey
{
    /// <summary>
    /// Ensures the compaction reminder is registered, registering it only when
    /// it is absent so that a call never moves an existing schedule (issue
    /// #3592). Called by each <see cref="ILattice"/> worker activation on its
    /// first write, and by tree recovery and snapshot restore. A changed
    /// <see cref="LatticeOptions.TombstoneGracePeriod"/> is applied by the next
    /// reminder tick rather than here.
    /// </summary>
    Task EnsureReminderAsync();

    /// <summary>
    /// Runs a complete compaction pass synchronously - walks every shard's
    /// leaf chain and compacts tombstones older than the configured grace
    /// period. Intended for manual triggers and integration testing;
    /// the periodic reminder uses a timer-based approach instead.
    /// </summary>
    Task RunCompactionPassAsync();

    /// <summary>
    /// Schedules an out-of-cycle compaction pass for a single shard.
    /// Honours <see cref="LatticeOptions.CompactionTriggerCooldown"/> when
    /// <paramref name="triggerKind"/> is <c>"ratio"</c> or <c>"size"</c>:
    /// if a pass for the same shard ran inside the cooldown window the
    /// request is silently dropped. <c>"operator"</c> requests bypass the
    /// cooldown and proceed unconditionally. If a pass is already in
    /// flight on this grain (regular reminder or otherwise) the request
    /// is dropped because the in-flight pass will visit every shard.
    /// Returns <c>true</c> when the request was honoured (a pass was
    /// scheduled), <c>false</c> when it was dropped.
    /// </summary>
    /// <param name="shardIndex">Physical shard index to compact.</param>
    /// <param name="triggerKind">
    /// Diagnostic label tagged onto pass-level telemetry. One of
    /// <c>"ratio"</c>, <c>"size"</c>, or <c>"operator"</c>.
    /// </param>
    Task<bool> RequestCompactionAsync(int shardIndex, string triggerKind);

    /// <summary>
    /// Leaves shard <paramref name="shardIndex"/> uncompacted while shard
    /// <paramref name="sourceShardIndex"/> is migrating slots to it (#6974). Durable when it
    /// returns, and no batch is running then. Every later batch asks the source, and the first
    /// one to learn that it no longer migrates to this shard compacts it as usual.
    /// </summary>
    /// <param name="physicalTreeId">The physical tree both shards belong to.</param>
    /// <param name="shardIndex">The shard receiving the slots.</param>
    /// <param name="sourceShardIndex">The split's source or the fold's donor.</param>
    Task HoldReceivingShardAsync(string physicalTreeId, int shardIndex, int sourceShardIndex);

    /// <summary>
    /// Unregisters all compaction reminders and deactivates the grain.
    /// Called when the tree is deleted and compaction is no longer needed.
    /// </summary>
    Task UnregisterReminderAsync();
}
