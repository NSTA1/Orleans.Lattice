using Orleans.Lattice;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Metadata stored per tree in the internal registry tree.
/// Serialized as the <c>byte[]</c> value for each tree ID key.
/// Contains optional <see cref="LatticeOptions"/> overrides that take
/// priority over <c>IOptionsMonitor&lt;LatticeOptions&gt;</c> at runtime.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.TreeRegistryEntry)]
internal sealed record TreeRegistryEntry
{
    /// <summary>
    /// Maximum number of keys per leaf node, or <c>null</c> when the row carries
    /// no pin. Registering a new row fills a <c>null</c> here with
    /// <see cref="LatticeConstants.DefaultMaxLeafKeys"/>, and the options resolver
    /// substitutes that default for a row that lacks it; there is no configured
    /// option to fall back to.
    /// </summary>
    [Id(0)] public int? MaxLeafKeys { get; init; }

    /// <summary>
    /// Maximum number of children per internal node, or <c>null</c> when the row
    /// carries no pin. Registering a new row fills a <c>null</c> here with
    /// <see cref="LatticeConstants.DefaultMaxInternalChildren"/>, and the options
    /// resolver substitutes that default for a row that lacks it.
    /// </summary>
    [Id(1)] public int? MaxInternalChildren { get; init; }

    /// <summary>
    /// The tree's pinned shard count, or <c>null</c> when the row carries no pin.
    /// Registering a new row fills a <c>null</c> here with
    /// <see cref="LatticeConstants.DefaultShardCount"/>, and the options resolver
    /// substitutes that default for a row that lacks it. Adaptive shard splits
    /// add physical shards through <see cref="ShardMap"/> without changing it.
    /// </summary>
    [Id(2)] public int? ShardCount { get; init; }

    /// <summary>
    /// Physical tree ID that this logical tree ID maps to, or <c>null</c> if the
    /// logical ID is the physical ID (the default). Used by tree aliasing to redirect
    /// reads and writes to a different physical tree after a resize, shadow-cutover
    /// restore, schema remediation, or explicit alias assignment. Only a single
    /// level of indirection is supported - a physical tree must not itself have a
    /// <see cref="PhysicalTreeId"/>. Derived copies record the logical tree they
    /// were created to back in <see cref="DerivedFrom"/>.
    /// </summary>
    [Id(3)] public string? PhysicalTreeId { get; init; }

    /// <summary>
    /// Persistent shard map for this tree, or <c>null</c> if the tree uses
    /// the default identity map derived from
    /// <see cref="Orleans.Lattice.BPlusTree.LatticeConstants.DefaultVirtualShardCount"/>
    /// and the pinned <see cref="ShardCount"/>. The map records which
    /// physical shard owns each virtual slot and is rewritten when adaptive
    /// shard splits change the topology.
    /// </summary>
    [Id(4)] public ShardMap? ShardMap { get; init; }

    /// <summary>
    /// Highest physical shard index that has been allocated for this tree by
    /// adaptive splits, or <c>null</c> if no split has yet occurred.
    /// Used by <see cref="ILatticeRegistry.AllocateNextShardIndexAsync"/> to
    /// hand out unique target shard indices when multiple splits run
    /// concurrently for the same tree ( - <c>MaxConcurrentAutoSplits</c> &gt; 1).
    /// An empty-tree reshard that lowers the pin also raises it to the highest
    /// index the tree had before, so tree deletion keeps walking those shards.
    /// </summary>
    [Id(5)] public int? NextShardIndex { get; init; }

    /// <summary>
    /// Per-tree override for <see cref="LatticeOptions.PublishEvents"/>.
    /// When <c>null</c> (the default), the silo-wide option value is used.
    /// When set to <c>true</c> or <c>false</c>, the override takes priority over
    /// the silo option for this tree only. Mutated at runtime through
    /// <see cref="ILattice.SetPublishEventsEnabledAsync(bool?, CancellationToken)"/>.
    /// Propagation to other silo activations is best-effort: each activation
    /// refreshes its cached value every few seconds.
    /// </summary>
    [Id(6)] public bool? PublishEvents { get; init; }

    /// <summary>
    /// Per-tree override for <see cref="LatticeOptions.MaintainProjectionDigest"/>.
    /// When <c>null</c> (the default), the silo-wide option value is used.
    /// When set to <c>true</c> or <c>false</c>, the override takes priority
    /// over the silo option for this tree only. Note this override is
    /// itself superseded by <see cref="ProjectionDigestPermanentlyDisabled"/>:
    /// once a tree has accepted mutations while digest maintenance was
    /// disabled, the latch overrides any configured <c>true</c> value
    /// because the persisted aggregate is no longer the source of truth
    /// and re-enabling would expose a stale digest through the public API.
    /// </summary>
    [Id(7)] public bool? MaintainProjectionDigest { get; init; }

    /// <summary>
    /// One-way latch recording that this tree has accepted at least one
    /// mutation while <see cref="LatticeOptions.MaintainProjectionDigest"/>
    /// resolved to <c>false</c>. Stamped lazily by
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/> on the first trimmed-path mutation
    /// after activation, persists for the lifetime of the tree, and is
    /// never cleared. Once <c>true</c>, the effective resolved value of
    /// <see cref="LatticeOptions.MaintainProjectionDigest"/> for this
    /// tree is forced to <c>false</c> regardless of the silo-wide
    /// configuration or the per-tree
    /// <see cref="MaintainProjectionDigest"/> override - the digest API
    /// stays unavailable because the persisted aggregate has gaps that
    /// cannot be reconstructed without rewriting every key. Cross-cluster
    /// reconciliation tools must treat a latched tree as a non-participant.
    /// <para>
    /// A <c>null</c> value is equivalent to <c>false</c> (not latched);
    /// the nullable shape is purely for backwards compatibility with
    /// registry rows persisted before this field was added.
    /// </para>
    /// </summary>
    [Id(8)] public bool? ProjectionDigestPermanentlyDisabled { get; init; }

    /// <summary>
    /// Pinned WAL partition count for this tree. Stamped when
    /// <see cref="ILatticeRegistry.RegisterAsync"/> creates the row, from the
    /// registering caller's value when it supplies one and otherwise from the
    /// silo's then-current <see cref="LatticeOptions.WalPartitions"/> value;
    /// never changed thereafter, except that a resize clears it on the
    /// logical tree's row when it re-points the logical id at the resized
    /// copy (which carries its own pin), and an undo of that resize restores
    /// the row it replaced. <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver"/>
    /// prefers this slot over the live <c>IOptionsMonitor&lt;T&gt;</c>
    /// value so the resolved <c>WalPartitions</c> seen by every grain
    /// is tree-immutable for the lifetime of the tree.
    /// <para>
    /// Tree-structural pinning is required because the foreground
    /// commit-log writer hashes each mutation key modulo this value to
    /// route the write to a WAL partition grain; flipping the value
    /// after the tree has accepted writes would silently re-route new
    /// writes into grains that the activation-time materialiser is
    /// not configured to read from. The pin protects both the
    /// single-silo "operator retuned the value" case and the multi-
    /// silo "two silos in the cluster disagree" case.
    /// </para>
    /// <para>
    /// <see langword="null"/> on registry rows persisted before this
    /// slot was introduced; the resolver falls back to the live
    /// <c>IOptionsMonitor&lt;T&gt;</c> value in that case, exactly
    /// matching the legacy pre-pin behaviour. Registration does not
    /// stamp such a row: <see cref="ILatticeRegistry.RegisterAsync"/> is a
    /// no-op for a row that already exists, so every resolve of it keeps
    /// falling back, and the pin protection above does not cover it.
    /// </para>
    /// </summary>
    [Id(9)] public int? WalPartitions { get; init; }

    /// <summary>
    /// Durable per-partition WAL storage placement for this tree, or
    /// <see langword="null"/> on rows persisted before the placement slot was
    /// introduced (and on trees that never moved a partition away from the
    /// baseline provider). When <see langword="null"/>, every partition
    /// resolves to <see cref="IWalStorageProviderCatalog.DefaultProviderKey"/>,
    /// exactly matching pre-placement behaviour. Seeded to the default pin at
    /// first <see cref="ILatticeRegistry.RegisterAsync"/> and mutated only
    /// through the managed <see cref="ILatticeAdmin"/> move surface via
    /// <see cref="Orleans.Lattice.BPlusTree.ILatticeRegistry.UpdateWalPlacementAsync(string, long, int, string)"/>, which version-
    /// stamps each change for fail-closed fencing.
    /// </summary>
    [Id(10)] public WalPlacementPin? WalPlacement { get; init; }

    /// <summary>
    /// Per-tree durable-history retention mode override, or <see langword="null"/>
    /// (the default) to use <see cref="HistoryRetentionMode.MetadataOnly"/>. Read
    /// by the view maintainer at drain time to shape each LWW history revision row
    /// (full value, recent-hybrid, or metadata-only). Mutated at runtime through
    /// <see cref="ILattice.SetHistoryRetentionAsync(HistoryRetentionMode?, System.TimeSpan?, CancellationToken)"/>;
    /// propagation to other activations is best-effort (each resolve reads the
    /// registry fresh). Kept out of the projection's code identity so a mode change
    /// never trips a view rebuild.
    /// </summary>
    [Id(11)] public HistoryRetentionMode? HistoryRetentionMode { get; init; }

    /// <summary>
    /// Per-tree durable-history age bound in ticks: a history revision row written
    /// while this is set expires that many ticks after it is drained. <c>null</c>
    /// (the default) means no age bound - the timeline is retained until an
    /// explicit rebuild. Set through the same runtime setter as
    /// <see cref="HistoryRetentionMode"/> and validated to be strictly positive
    /// when supplied.
    /// </summary>
    [Id(12)] public long? HistoryRetentionWindowTicks { get; init; }

    /// <summary>
    /// Provenance marker set when this physical tree was created as the shadow
    /// target of a shadow-cutover restore: it carries the logical tree id the
    /// restore was performed for (the alias that now resolves to this physical
    /// tree). <c>null</c> (the default) for every ordinary tree and for the
    /// logical alias itself. Stamped once at the shadow tree's first
    /// <see cref="ILatticeRegistry.RegisterAsync"/> and never mutated. It lets
    /// callers classify a restore shadow as a first-class fact rather than
    /// inferring it from the tree name, so the state catalog can hide restore
    /// shadows from the default tree list and group them under their logical
    /// alias without a naming convention.
    /// </summary>
    [Id(13)] public string? RestoreShadowOfTreeId { get; init; }

    /// <summary>
    /// Per-tree runtime override for <see cref="LatticeOptions.MaxCacheValueBytes"/>.
    /// When <c>null</c> (the default), the silo-wide option value is used;
    /// when set to a positive byte count, the override takes priority over the
    /// silo option for this tree only, capping the resident value-payload bytes
    /// per read-through cache activation with LRU payload eviction. Mutated at
    /// runtime through <see cref="ILatticeRegistry.SetMaxCacheValueBytesAsync(string, long?)"/>
    /// and read back through <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver"/>
    /// (both the full <c>ResolveAsync</c> record and the lightweight
    /// <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver.GetMaxCacheValueBytesAsync(string)"/>
    /// fast path). Propagation to other silo activations is best-effort: each
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.LeafCacheGrain"/> activation
    /// re-resolves the cap on each cache refresh, so toggling it on a warm
    /// activation only bounds payloads merged after the change. Validated to be
    /// greater than or equal to 1 when supplied, exactly mirroring the silo-wide
    /// option's validation.
    /// </summary>
    [Id(14)] public long? MaxCacheValueBytes { get; init; }

    /// <summary>
    /// Per-tree runtime override for <see cref="LatticeOptions.WalMaxRetainedBytes"/>.
    /// When <c>null</c> (the default), the silo-wide option value is used; when
    /// set to a positive byte count, the override takes priority over the silo
    /// option for this tree only, setting the advisory retained-byte ceiling the
    /// WAL garbage collector evaluates byte pressure and ceiling satisfiability
    /// against. Mutated at runtime through
    /// <see cref="ILatticeRegistry.SetWalMaxRetainedBytesAsync(string, long?)"/>
    /// and read back through <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver"/>
    /// (both the full <c>ResolveAsync</c> record and the lightweight
    /// <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver.GetWalMaxRetainedBytesAsync(string)"/>
    /// fast path).
    /// <para>
    /// Propagation is prompt rather than best-effort, unlike the cache-value cap
    /// beside it: <c>LatticeWalGc.RunOnceAsync</c> re-resolves the ceiling on
    /// every pass rather than capturing it at activation, so a change takes
    /// effect on the next garbage-collection pass for the tree with no restart
    /// and no activation churn.
    /// </para>
    /// <para>
    /// The ceiling is advisory throughout - it never changes what a pass is
    /// allowed to trim, and the durability frontier always wins - so an override
    /// can never cause over-trimming or data loss. It exists because the correct
    /// ceiling is a function of the tree's live set, which grows, so a value
    /// calibrated correctly at deployment time becomes wrong over time with no
    /// code change and no misconfiguration (issue #3333). Validated to be
    /// greater than or equal to 1 when supplied, exactly mirroring the
    /// silo-wide option's validation.
    /// </para>
    /// </summary>
    [Id(15)] public long? WalMaxRetainedBytes { get; init; }

    /// <summary>
    /// Logical tree id this physical tree was created to back, or <see langword="null"/>
    /// for an independent tree (including entries written before this field existed).
    /// Stamped at creation by resize, shadow-cutover restore, and schema remediation.
    /// Standalone snapshots are independent trees. Restore shadows also retain
    /// <see cref="RestoreShadowOfTreeId"/> for restore-specific classification.
    /// </summary>
    [Id(16)] public string? DerivedFrom { get; init; }

    /// <summary>
    /// On a derived copy that a shadow-cutover restore or a schema remediation
    /// cut a logical tree over to: the routing map the logical tree addressed the
    /// physical tree it replaced by, captured once immediately before the cutover
    /// carried this copy's own map onto the logical entry (issue #4250).
    /// <see langword="null"/> on every other entry, and on a copy cut over
    /// before this field existed.
    /// <para>
    /// The logical entry holds the only live routing map, so after the cutover
    /// nothing else remembers how the replaced tree's shards were addressed. This
    /// is what a restore revert carries back onto the logical entry, and what a
    /// cutover resumed after the alias swap arms the replaced tree's shards from.
    /// Always a materialised map, never the implicit default, so a non-null value
    /// also records that the capture happened.
    /// </para>
    /// </summary>
    [Id(17)] public ShardMap? ReplacedShardMap { get; init; }

    /// <summary>
    /// The split allocation high-water mark (<see cref="NextShardIndex"/>) that
    /// accompanied <see cref="ReplacedShardMap"/> on the logical entry when it was
    /// captured, so a revert restores both together.
    /// </summary>
    [Id(18)] public int? ReplacedNextShardIndex { get; init; }

    /// <summary>
    /// On a logical entry: the physical tree an alias cutover (resize swap,
    /// shadow-cutover restore, schema remediation, or a restore revert) is moving
    /// the alias to, set when the cutover carries that tree's routing map onto
    /// this entry and cleared when the alias itself is written
    /// (issue #4264). <see langword="null"/> at every other time.
    /// <para>
    /// The map carry and the alias swap are two registry calls, so between them
    /// this entry's <see cref="ShardMap"/> already describes the destination
    /// while <see cref="PhysicalTreeId"/> still names the replaced tree. A split
    /// or fold bound to the replaced tree must not apply its slot diff in that
    /// gap; <see cref="ShardMapCommitFence"/> reads this marker to refuse it.
    /// </para>
    /// </summary>
    [Id(19)] public string? AliasCutoverTarget { get; init; }

    /// <summary>
    /// Stable content-lineage token for the logical tree. It changes when an
    /// operation swaps in content that was not derived key-for-key from the
    /// previous content, and is preserved across topology-only moves such as
    /// resize, reshard, shard split, and leaf split. <see langword="null"/> on
    /// legacy rows is unknown.
    /// </summary>
    [Id(20)] public Guid? Lineage { get; init; }

    /// <summary>
    /// The highest bootstrap drop-floor epoch installed for this physical tree
    /// (issue #4549), or <c>0</c> when none has been. Every shard root of the
    /// tree refuses a replicated write admitted under an older epoch, and a shard
    /// root that activates later - a split or reshard target included - reads it
    /// here before admitting its first replicated write. Raised only through
    /// <see cref="ILatticeRegistry.RaiseReplicationFloorEpochAsync(string, long)"/>;
    /// never lowered.
    /// </summary>
    [Id(21)] public long ReplicationFloorEpoch { get; init; }

    /// <summary>
    /// Routing map of the logical id's own shards before a bare alias moves it
    /// onto another copy. Restored when that alias is removed.
    /// </summary>
    [Id(22)] public ShardMap? UnaliasedShardMap { get; init; }

    /// <summary>
    /// Split allocation mark accompanying <see cref="UnaliasedShardMap"/>.
    /// </summary>
    [Id(23)] public int? UnaliasedNextShardIndex { get; init; }

    /// <summary>
    /// Ownership token of a bare alias publication, used by durable recovery to
    /// distinguish its own committed row from a newer alias change.
    /// </summary>
    [Id(24)] public string? AliasRoutingOperationId { get; init; }

    /// <summary>
    /// On a restore shadow (<see cref="RestoreShadowOfTreeId"/>) that a
    /// shadow-cutover restore cut its logical tree over to: the physical copy the
    /// logical tree resolved to immediately before that cutover, which is the copy
    /// the restore's revert returns to (issue #6103). Stamped by the commit from
    /// the registry's own projection, never from a caller-supplied result, and
    /// cleared when the restore is reverted or becomes final.
    /// <see langword="null"/> on every other entry, and on a shadow committed
    /// before this field existed - whose revert target is then unknown, so the
    /// restore-copy retirement retires nothing of its tree until that restore is
    /// reverted, superseded, released or ages out.
    /// </summary>
    [Id(25)] public string? RestoreRevertPhysicalTreeId { get; init; }

    /// <summary>
    /// On a restore shadow: when its shadow-cutover restore committed, used to end
    /// the restore's revert window once
    /// <c>LatticeBackupOptions.RestoreRevertRetention</c> has elapsed.
    /// <see langword="null"/> on every other entry.
    /// </summary>
    [Id(26)] public DateTimeOffset? RestoreCommittedAtUtc { get; init; }

    /// <summary>
    /// On a restore shadow: <see langword="true"/> once its shadow-cutover restore
    /// is final - a later cutover of the same logical tree superseded it, its
    /// caller released it, or its revert window elapsed - so it can no longer be
    /// reverted and the copy it replaced is retired. Cleared when the shadow is
    /// committed again.
    /// </summary>
    [Id(27)] public bool RestoreFinal { get; init; }

    /// <summary>
    /// <see langword="true"/> when this registration re-created an id whose previous
    /// tree was purged (issue #6903). The registry sets it when it writes a new row
    /// for an id whose deletion record still holds a completed purge, and every later
    /// update preserves it.
    /// <para>
    /// A routing activation can still hold the purged tree's shard map, and a purged
    /// shard root lifts its tombstone for the first write of the reused id (issue
    /// #3940), so those routers would otherwise place writes on shards the new map
    /// never reads. While this is set, a shard root of the tree records
    /// <see cref="Lineage"/> when it is seeded, and a router stamps the lineage it
    /// resolved on every routed call; a shard root refuses a routed call whose stamp
    /// is missing or different with <see cref="StaleShardRoutingException"/>, so the
    /// router refreshes its map. Trees that were never purged and re-created carry
    /// <see langword="false"/> and pay nothing. Adding this slot is
    /// backward-compatible: rows written before it existed read as
    /// <see langword="false"/>.
    /// </para>
    /// </summary>
    [Id(28)] public bool RecreatedAfterPurge { get; init; }
}
