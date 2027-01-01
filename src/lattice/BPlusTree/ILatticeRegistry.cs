using Orleans.Concurrency;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Internal grain that manages the tree registry - a Lattice tree
/// (<see cref="LatticeConstants.RegistryTreeId"/>) whose keys are user tree IDs
/// and whose values are serialized <see cref="State.TreeRegistryEntry"/> records.
/// <para>
/// Provides tree existence checks, per-tree configuration overrides, and
/// enumeration of all known tree IDs. The registry tree itself uses the
/// <see cref="LatticeConstants.SystemTreePrefix"/> and is excluded from
/// self-registration.
/// </para>
/// Key format: singleton - use <see cref="LatticeConstants.RegistryTreeId"/> as the grain key.
/// <para>
/// <b>Concurrency contract: point reads interleave, the enumeration and the
/// writes do not.</b> This grain is a
/// process-wide singleton and the serialization point for every tree-option
/// resolution, so its turn token is the scarcest scheduling resource in the
/// library. Every read-only member below that resolves a <em>bounded set of
/// named entries</em> is marked <see cref="AlwaysInterleaveAttribute"/>; every
/// member that mutates a registry entry deliberately is not, and neither are the
/// range scans (<see cref="GetAllTreeIdsAsync(string?)"/> and
/// <see cref="GetAliasesTargetingAsync"/>). The grain
/// type itself is <b>not</b>
/// <see cref="ReentrantAttribute"/>, which would be the blanket version of the
/// same change and is unsafe here - see the three parts below.
/// </para>
/// <para>
/// <b>Why the writes must stay exclusive.</b> Most mutators are
/// read-modify-writes over a single registry entry
/// (<see cref="SetAliasAsync"/>, <see cref="SetShardMapAsync"/>,
/// <see cref="Orleans.Lattice.BPlusTree.ILatticeRegistry.ReassignSlotsAsync(string, int[], int, Orleans.Lattice.ShardMap)"/>, <see cref="AllocateNextShardIndexAsync"/>,
/// <see cref="UpdateWalPlacementAsync(string, long, int, string)"/> and its batch
/// overload, and the per-field <c>Set*</c> upserts), and
/// <see cref="RegisterAsync"/> is a read-then-write on an existence check. Each
/// relies on the whole method body running without another <em>mutator</em>
/// interleaving: that is what makes two concurrent split coordinators receive
/// distinct shard indices, and what makes the placement compare-and-swap a real
/// CAS rather than a racy read followed by an unconditional write. Marking the
/// grain <see cref="ReentrantAttribute"/> would void all of it silently.
/// </para>
/// <para>
/// <b>Why the point reads are safe to interleave.</b> A read-only member never mutates
/// a registry entry, so admitting one mid-way through a mutator's body cannot
/// tear anything: an entry is rewritten by exactly one terminal
/// <c>SetAsync</c> against the backing tree, so a reader observes the entry
/// either wholly before or wholly after that write. Losing the narrower
/// "a read cannot land between a mutator's own read and its own write" property
/// costs nothing a caller could rely on, because two <em>separate</em> registry
/// calls were never atomic with respect to each other in the first place - which
/// is precisely why <see cref="Orleans.Lattice.BPlusTree.ILatticeRegistry.ReassignSlotsAsync(string, int[], int, Orleans.Lattice.ShardMap)"/> and
/// <see cref="AllocateNextShardIndexAsync"/> exist as single calls.
/// </para>
/// <para>
/// <b>Why range scans are excluded even though they are reads.</b> They are
/// not point lookups but multi-hop range traversals of
/// the registry's own backing tree, and the system-tree scan path deliberately
/// omits the topology re-probes that would otherwise re-enter this grain. Those
/// omissions are sound only while no mutator can run during the scan, so
/// admitting one would let a concurrent registration reshape the tree under the
/// cursor and silently drop an unrelated, already-registered id - which is a
/// wrong answer rather than a slow one. Excluding it costs nothing against the
/// head-of-line block, because <see cref="AlwaysInterleaveAttribute"/> admits
/// the <em>incoming</em> call past what is already running: it is marking the
/// point reads that lets option resolution overtake a long enumeration.
/// See <see cref="GetAllTreeIdsAsync(string?)"/> for the full derivation.
/// </para>
/// <para>
/// <b>What this fixes.</b> Without it, one whole-registry enumeration
/// (<see cref="GetAllTreeIdsAsync(string?)"/>, whose fan-out over the backing
/// system tree descends into shard and leaf activations) holds the singleton's
/// only turn for the entire scan, and every unrelated option resolution -
/// activation-time resolves, the hot-shard monitor, the shard healer, the view
/// maintainers, the WAL GC scheduler - queues behind it until the 30s response
/// timeout fires. That is a head-of-line block across the whole process, and it
/// wedged WAL reclamation entirely (issue #3180), because the enumeration is the
/// first call of a GC pass and its timeout abandons the pass for every tree at
/// once. The enumeration still holds the turn for its whole scan - that is
/// deliberate, and is what keeps it correct - but the option resolutions no
/// longer wait behind it.
/// </para>
/// </summary>
[Alias(TypeAliases.ILatticeRegistry)]
internal interface ILatticeRegistry : IGrainWithStringKey
{
    /// <summary>
    /// Registers a tree in the registry. If the tree already exists, this is a no-op
    /// (existing config is preserved). Must be called before the first data write to
    /// the tree succeeds.
    /// </summary>
    /// <param name="treeId">The tree ID to register.</param>
    /// <param name="entry">
    /// Optional configuration overrides. Pass <c>null</c> to register with default options.
    /// </param>
    Task RegisterAsync(string treeId, State.TreeRegistryEntry? entry = null);

    /// <summary>
    /// Registers a tree exactly as <see cref="RegisterAsync"/> does, and returns
    /// whether this call created the registration together with the effective
    /// entry - the default-seeded entry it just wrote, or the existing entry it
    /// preserved. One grain call in place of the
    /// <see cref="ExistsAsync"/> + <see cref="RegisterAsync"/> +
    /// <see cref="GetEntryAsync"/> triple, and the three observations come from a
    /// single registry turn, so no concurrent register can interleave between them.
    /// </summary>
    /// <param name="treeId">The tree ID to register.</param>
    /// <param name="entry">
    /// Optional configuration overrides, honoured only when the tree is not yet registered.
    /// </param>
    /// <returns>
    /// <c>Created</c> is <c>true</c> when this call wrote the registration;
    /// <c>Entry</c> is the effective registry entry.
    /// </returns>
    Task<(bool Created, State.TreeRegistryEntry? Entry)> RegisterAndGetEntryAsync(string treeId, State.TreeRegistryEntry? entry = null);

    /// <summary>
    /// Updates the registry entry for a tree, replacing any previous
    /// configuration overrides. If the tree is not yet registered, it is
    /// registered with the given entry (upsert semantics).
    /// </summary>
    Task UpdateAsync(string treeId, State.TreeRegistryEntry entry);

    /// <summary>
    /// Removes a tree from the registry. Idempotent - no-op if the tree is not registered.
    /// </summary>
    Task UnregisterAsync(string treeId);

    /// <summary>
    /// Returns <c>true</c> if the tree is registered.
    /// <para>
    /// Marked <see cref="AlwaysInterleaveAttribute"/>: a pure read that must not
    /// queue behind a whole-registry enumeration. See the interface remarks.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<bool> ExistsAsync(string treeId);

    /// <summary>
    /// Returns the <see cref="State.TreeRegistryEntry"/> for the given tree,
    /// or <c>null</c> if not registered.
    /// <para>
    /// Marked <see cref="AlwaysInterleaveAttribute"/>: a pure read that must not
    /// queue behind a whole-registry enumeration. See the interface remarks.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<State.TreeRegistryEntry?> GetEntryAsync(string treeId);

    /// <summary>
    /// Returns the <see cref="State.TreeRegistryEntry"/> for each of
    /// <paramref name="treeIds"/>, keyed by tree id. Tree ids that are not
    /// registered are simply absent from the result, so the returned dictionary
    /// may be smaller than the requested list. An empty list returns an empty
    /// dictionary without touching the registry tree.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The batched counterpart to <see cref="GetEntryAsync(string)"/>, for a
    /// caller that already holds a bounded set of ids (a catalog page). It wins
    /// twice over a per-id loop: the N facade-to-registry-grain round-trips
    /// collapse to one, and inside the grain the N reads of the backing registry
    /// tree are issued as a single concurrent wave instead of N sequential
    /// awaits.
    /// </para>
    /// <para>
    /// This is a <b>call-shape optimisation and never an authorization
    /// boundary</b>. It grants nothing: every id it returns is an id the caller
    /// could already have read one at a time through
    /// <see cref="GetEntryAsync(string)"/>, and it applies no filtering of its
    /// own. Callers that filter a candidate set (for visibility, tenancy, or
    /// lifecycle) must therefore run those filters <em>first</em> and batch only
    /// the surviving ids, so a batched read can never observe an entry the
    /// per-entry path would have dropped.
    /// </para>
    /// </remarks>
    /// <param name="treeIds">The tree ids to read. Must not be <c>null</c>.</param>
    [AlwaysInterleave]
    Task<Dictionary<string, State.TreeRegistryEntry>> GetEntriesAsync(IReadOnlyList<string> treeIds);

    /// <summary>
    /// Returns all registered tree IDs in sorted order.
    /// <para>
    /// Deliberately <b>not</b> marked <see cref="AlwaysInterleaveAttribute"/>:
    /// see <see cref="GetAllTreeIdsAsync(string?)"/>, which this delegates to.
    /// </para>
    /// </summary>
    Task<IReadOnlyList<string>> GetAllTreeIdsAsync();

    /// <summary>
    /// Returns the registered tree IDs that begin with <paramref name="prefix"/>,
    /// in sorted order. A <c>null</c> or empty prefix returns every id and is
    /// exactly equivalent to <see cref="GetAllTreeIdsAsync()"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The registry is itself an ordinally-sorted Lattice tree, so a prefix
    /// occupies one contiguous key range. Supplying a prefix therefore turns the
    /// enumeration into a bounded range scan (the registry stops touching pages
    /// outside the range) and keeps the whole catalog off the wire, instead of
    /// transferring every id for the caller to discard most of client-side.
    /// </para>
    /// <para>
    /// The prefix is a <b>performance hint, never an authorization boundary</b>.
    /// It narrows which ids are read; it grants nothing. Every caller-facing
    /// visibility and authorization check stays exactly where it was, so a
    /// hand-crafted prefix can only ever return a subset of what the caller could
    /// already have enumerated.
    /// </para>
    /// <para>
    /// The enumeration is deliberately <b>not</b> marked
    /// <see cref="AlwaysInterleaveAttribute"/>, like the reverse-alias scan.
    /// Unlike the point reads it is a multi-hop
    /// range traversal of the registry's own backing tree that spans many awaits,
    /// so admitting a mutator part-way through would let the backing tree's shard
    /// topology change underneath the cursor. The registry is a system tree, and
    /// the scan path deliberately disables both of its registry re-probes for a
    /// system tree (the moved-slot reconciliation branch and the final
    /// topology-stability check) precisely to avoid re-entering this grain. That
    /// omission is sound only while no registry mutation can run during the scan,
    /// which is exactly what excluding this method preserves; with a mutator
    /// admitted, the scan can silently skip an already-registered, unrelated id.
    /// </para>
    /// <para>
    /// Excluding it costs nothing against the head-of-line block this attribute
    /// set exists to fix. <see cref="AlwaysInterleaveAttribute"/> admits the
    /// <em>incoming</em> call past whatever is already running, so it is marking
    /// the point reads that lets option resolution proceed while a long
    /// enumeration is in flight. The enumeration does not need to interleave for
    /// others to overtake it.
    /// </para>
    /// </remarks>
    /// <param name="prefix">The tree-id prefix to scope the enumeration to, or <c>null</c> for all ids.</param>
    Task<IReadOnlyList<string>> GetAllTreeIdsAsync(string? prefix);

    /// <summary>
    /// Returns the logical tree ids whose stored alias targets
    /// <paramref name="physicalTreeId"/>, in ordinal order; empty when none do.
    /// Scans authoritative registry entries rather than a separately maintained
    /// reverse index, so set, remove, update, unregister, and resize swaps are
    /// reflected without an additional write or a stale-index recovery path.
    /// Like <see cref="GetAllTreeIdsAsync(string?)"/>, this range scan does not
    /// interleave with registry mutations. Separate calls are not a transaction.
    /// </summary>
    Task<IReadOnlyList<string>> GetAliasesTargetingAsync(string physicalTreeId);

    /// <summary>
    /// Sets a tree alias so that the logical <paramref name="treeId"/> maps to
    /// <paramref name="physicalTreeId"/>. All subsequent reads and writes routed
    /// through <see cref="ILattice"/> will target the physical tree instead.
    /// The target's shard map is carried with the alias in one row write, after
    /// fencing the previous copy's shards so every cached router re-resolves.
    /// Direct physical access remains available. Durable intent and a reminder
    /// recover interrupted moves without caller retry. A failure proven to
    /// precede publication restores only its own fences; after publication,
    /// recovery completes forward so accepted destination writes are retained.
    /// <para>
    /// Only a single level of indirection is allowed - <paramref name="physicalTreeId"/>
    /// must not itself be aliased. Throws <see cref="InvalidOperationException"/> if
    /// this constraint would be violated.
    /// </para>
    /// <para>
    /// Refused with <see cref="InvalidOperationException"/>, naming the holder and
    /// changing nothing, while an alias operation - an in-flight resize,
    /// shadow-cutover restore, restore revert, or schema remediation or migration -
    /// holds <paramref name="treeId"/>'s alias reservation, as a delete is
    /// (issue #5289). Those operations publish through
    /// <see cref="SwapAliasAsync"/>, which does not consult the reservation.
    /// </para>
    /// <para>
    /// Unlike the per-field mutators, this verb may create the logical tree's
    /// row: pointing a new logical name at an existing physical tree is a
    /// deliberate create. A purged logical id is still refused, because the
    /// deletion grain's alias-writability check runs first and no row is
    /// written (issue #4230).
    /// </para>
    /// </summary>
    Task SetAliasAsync(string treeId, string physicalTreeId);

    /// <summary>
    /// Removes the alias for <paramref name="treeId"/>, restoring it to use
    /// itself as the physical tree ID and restoring the map captured by a bare
    /// alias set. Cached routers are fenced off the replaced copy. No-op if no
    /// alias is set.
    /// </summary>
    Task RemoveAliasAsync(string treeId);

    /// <summary>
    /// Moves the logical <paramref name="treeId"/> onto
    /// <paramref name="physicalTreeId"/> together with the routing map that
    /// describes that tree's shards, in one write of the logical row. Routing reads
    /// the alias and the map from that one row, so a reader resolving it either
    /// before or after this call sees one physical tree paired with its own map -
    /// never one copy addressed by another copy's map, which is what a separate
    /// <see cref="SetAliasAsync"/> and map write left open to every reader that
    /// resolved between them.
    /// <para>
    /// <paramref name="physicalTreeId"/> equal to <paramref name="treeId"/> moves
    /// the tree back onto its own shards (the <see cref="RemoveAliasAsync"/> form)
    /// and refuses with <see cref="LatticeTreeNotRegisteredException"/> when the
    /// row does not exist. Any other target is validated exactly as
    /// <see cref="SetAliasAsync"/> validates it, before anything is written, so a
    /// refused swap changes neither the alias nor the map.
    /// </para>
    /// <para>
    /// <paramref name="shardMap"/> is stored as a copy re-versioned above both the
    /// row's current map and the supplied one, so every cached router and every
    /// map-version scan guard observes the swap; <paramref name="nextShardIndex"/>
    /// replaces the row's split allocation high-water mark. Any in-progress
    /// <see cref="State.TreeRegistryEntry.AliasCutoverTarget"/> marker is cleared.
    /// </para>
    /// </summary>
    /// <param name="treeId">The logical tree id whose row is rewritten.</param>
    /// <param name="physicalTreeId">The physical tree the logical id routes to after the swap.</param>
    /// <param name="shardMap">The map that describes <paramref name="physicalTreeId"/>'s shards.</param>
    /// <param name="nextShardIndex">The split allocation high-water mark that goes with <paramref name="shardMap"/>.</param>
    /// <param name="expectedPhysicalTreeId">
    /// The physical tree the caller read the logical id as resolving to, or
    /// <see langword="null"/> to skip the check. When it no longer does, the swap
    /// is refused with <see cref="InvalidOperationException"/> and nothing is
    /// written, so a coordinator acting on a stale read cannot overwrite a newer
    /// alias change.
    /// </param>
    /// <returns>
    /// The logical row as it stood immediately before the swap, or
    /// <see langword="null"/> when the swap created it. Its map is the final
    /// layout of the physical tree the alias left: a split or fold bound to that
    /// tree is refused once the alias has moved off it.
    /// </returns>
    Task<State.TreeRegistryEntry?> SwapAliasAsync(string treeId, string physicalTreeId, ShardMap shardMap, int? nextShardIndex, string? expectedPhysicalTreeId);

    /// <summary>
    /// Resolves the physical tree ID for the given logical <paramref name="treeId"/>.
    /// Returns <paramref name="treeId"/> itself if no alias is set.
    /// <para>
    /// Marked <see cref="AlwaysInterleaveAttribute"/>: a pure read on the routing
    /// hot path - it is the first registry call of every non-system
    /// <c>LatticeGrain</c> activation - so it must not queue behind a
    /// whole-registry enumeration. See the interface remarks.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<string> ResolveAsync(string treeId);

    /// <summary>
    /// Returns the persisted <see cref="ShardMap"/> for <paramref name="treeId"/>,
    /// or <c>null</c> if the tree uses the default identity map. Callers should
    /// fall back to <see cref="ShardMap.CreateDefault"/> when this returns <c>null</c>.
    /// <para>
    /// Marked <see cref="AlwaysInterleaveAttribute"/>: a pure read, fanned out by
    /// the scan reconciliation path and by activation-time routing, so it must
    /// not queue behind a whole-registry enumeration. See the interface remarks.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<ShardMap?> GetShardMapAsync(string treeId);

    /// <summary>
    /// Persists a custom <see cref="ShardMap"/> for <paramref name="treeId"/>.
    /// Used by adaptive shard splits to retarget virtual slots to new physical
    /// shards. Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// </summary>
    Task SetShardMapAsync(string treeId, ShardMap map);

    /// <summary>
    /// Atomically reassigns every virtual slot in <paramref name="slots"/> to
    /// <paramref name="targetShardIndex"/>, applying that diff onto whichever
    /// map is currently persisted, and returns the resulting map.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This exists because the read-modify-write it performs cannot be safely
    /// composed at the caller from <see cref="GetShardMapAsync"/> followed by
    /// <see cref="SetShardMapAsync"/>. Non-reentrancy makes each individual
    /// mutating grain call atomic; it does not make a sequence of two calls
    /// atomic, because the grain is free to serve another caller in the gap
    /// between them. Two topology coordinators that both read the map before
    /// either persists each derive a copy from the same pre-state, and whichever
    /// persists second silently erases the other's reassignment.
    /// </para>
    /// <para>
    /// A slot erased that way still routes to the shard the other coordinator
    /// has already migrated its rows away from, so every key in that slot
    /// becomes unreachable and any acknowledged write on it is lost.
    /// </para>
    /// </remarks>
    /// <param name="treeId">The tree whose shard map is being updated.</param>
    /// <param name="slots">Virtual-slot indices to reassign; may be empty.</param>
    /// <param name="targetShardIndex">Physical shard index to point them at.</param>
    /// <param name="fallbackMap">
    /// Map to apply the diff onto when the tree has no persisted map yet.
    /// </param>
    /// <exception cref="LatticeTreeNotRegisteredException">
    /// The tree has no registry row (never registered, or purged); nothing is
    /// created (issue #4230).
    /// </exception>
    Task<ShardMap> ReassignSlotsAsync(string treeId, int[] slots, int targetShardIndex, ShardMap fallbackMap);

    /// <summary>
    /// Fenced form of <see cref="ReassignSlotsAsync(string, int[], int, ShardMap)"/>
    /// for a split or fold bound to <paramref name="boundPhysicalTreeId"/>: applies
    /// the diff exactly as the unfenced form does, but only while
    /// <see cref="ShardMapCommitFence.Admits"/> holds for the tree's entry and the
    /// tree is not a derived copy its owner aliases
    /// (<see cref="ShardMapCommitFence.IsAliasTarget"/>, issue #6083), and
    /// returns <see langword="null"/> without writing anything otherwise.
    /// </summary>
    /// <remarks>
    /// The check and the write run inside one call, so no alias cutover can land
    /// between them (issue #4264). A <see langword="null"/> result means the
    /// logical tree now resolves to, or is being cut over to, a different
    /// physical tree, whose map the diff's shard indices do not describe, or that
    /// <paramref name="treeId"/> is a copy whose routing another tree's row
    /// holds; the caller abandons its migration rather than retrying.
    /// </remarks>
    /// <param name="treeId">The tree whose shard map is being updated.</param>
    /// <param name="slots">Virtual-slot indices to reassign; may be empty.</param>
    /// <param name="targetShardIndex">Physical shard index to point them at.</param>
    /// <param name="fallbackMap">
    /// Map to apply the diff onto when the tree has no persisted map yet.
    /// </param>
    /// <param name="boundPhysicalTreeId">
    /// The physical tree whose shards the caller drained and swapped.
    /// </param>
    /// <exception cref="LatticeTreeNotRegisteredException">
    /// The tree has no registry row (never registered, or purged); nothing is
    /// created (issue #4230).
    /// </exception>
    Task<ShardMap?> ReassignSlotsAsync(
        string treeId, int[] slots, int targetShardIndex, ShardMap fallbackMap, string boundPhysicalTreeId);

    /// <summary>
    /// Notes on <paramref name="treeId"/>'s shard map that the fold of
    /// <paramref name="donorShardIndex"/> into <paramref name="survivorShardIndex"/> has started, or
    /// started its last copy, or removes the donor's note when <paramref name="survivorShardIndex"/> is
    /// <see langword="null"/> (issue #6978). A leaf of the survivor that replays its log reads the
    /// note with the map and keeps the rows the fold has copied to it.
    /// </summary>
    /// <remarks>
    /// <paramref name="treeId"/> is the tree the leaves belong to: the physical copy, for a tree
    /// that was resized. A donor has at most one note, and the reassignment that takes its slots
    /// removes it in the same write. Does nothing when the tree has no map of its own, because
    /// its leaves then go by the shard each record was logged for.
    /// </remarks>
    /// <param name="treeId">The physical tree whose shards the fold moves rows between.</param>
    /// <param name="donorShardIndex">The shard being folded away.</param>
    /// <param name="survivorShardIndex">The shard that takes its slots, or <see langword="null"/> to remove the note.</param>
    /// <param name="beforeLastCopy">See <see cref="ShardFoldNote.BeforeLastCopy"/>.</param>
    Task NoteFoldAsync(string treeId, int donorShardIndex, int? survivorShardIndex, bool beforeLastCopy = false);

    /// <summary>
    /// Atomically allocates a fresh physical shard index for an adaptive split
    ///. Returns <c>max(currentMaxFromMap, persisted) + 1</c> and
    /// persists the new high-water mark so concurrent split coordinators each
    /// receive a unique target shard index. This method carries no
    /// <see cref="AlwaysInterleaveAttribute"/>, so the registry grain's
    /// non-reentrant scheduling keeps the read-modify-write atomic against every
    /// other mutator.
    /// </summary>
    /// <param name="treeId">The tree whose shard space is being expanded.</param>
    /// <param name="currentMaxFromMap">
    /// The maximum physical shard index in the caller's view of the current
    /// <see cref="ShardMap"/>. Used as the floor when no allocation has yet
    /// been recorded.
    /// </param>
    /// <exception cref="LatticeTreeNotRegisteredException">
    /// The tree has no registry row (never registered, or purged); nothing is
    /// created (issue #4230).
    /// </exception>
    Task<int> AllocateNextShardIndexAsync(string treeId, int currentMaxFromMap);

    /// <summary>
    /// Sets or clears the per-tree <see cref="State.TreeRegistryEntry.PublishEvents"/>
    /// override for <paramref name="treeId"/>. Pass <c>true</c>/<c>false</c> to
    /// pin the setting for this tree, or <c>null</c> to remove the override and
    /// fall back to the silo-wide <see cref="LatticeOptions.PublishEvents"/>.
    /// Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// </summary>
    Task SetPublishEventsAsync(string treeId, bool? enabled);

    /// <summary>
    /// Sets or clears the per-tree durable-history retention override for
    /// <paramref name="treeId"/> in one atomic upsert: the
    /// <see cref="State.TreeRegistryEntry.HistoryRetentionMode"/> applied to LWW
    /// value bytes and the age-bound
    /// <see cref="State.TreeRegistryEntry.HistoryRetentionWindowTicks"/>. A
    /// <see langword="null"/> argument clears that half of the override
    /// independently (mode falls back to
    /// <see cref="HistoryRetentionMode.MetadataOnly"/>; window falls back to no age
    /// bound). The <paramref name="window"/> must be strictly positive when
    /// supplied. Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// Propagation to other activations is best-effort.
    /// </summary>
    /// <param name="treeId">The tree whose history retention is being configured.</param>
    /// <param name="mode">The retention mode to pin, or <see langword="null"/> to clear it.</param>
    /// <param name="window">The age bound to pin, or <see langword="null"/> to clear it.</param>
    Task SetHistoryRetentionAsync(string treeId, HistoryRetentionMode? mode, TimeSpan? window);

    /// <summary>
    /// Sets or clears the per-tree
    /// <see cref="State.TreeRegistryEntry.MaintainProjectionDigest"/>
    /// override for <paramref name="treeId"/>. Pass <c>true</c>/<c>false</c>
    /// to pin the setting for this tree, or <c>null</c> to remove the
    /// override and fall back to the silo-wide
    /// <see cref="LatticeOptions.MaintainProjectionDigest"/>.
    /// Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// <para>
    /// Note: the
    /// <see cref="State.TreeRegistryEntry.ProjectionDigestPermanentlyDisabled"/>
    /// latch supersedes this override. Once mutations have landed while
    /// digest maintenance was disabled, the latch forces the effective
    /// resolved value to <c>false</c> regardless of what this method
    /// pins, because the persisted aggregate has gaps that cannot be
    /// reconstructed without rewriting every entry.
    /// </para>
    /// </summary>
    Task SetMaintainProjectionDigestAsync(string treeId, bool? enabled);

    /// <summary>
    /// Sets or clears the per-tree runtime
    /// <see cref="State.TreeRegistryEntry.MaxCacheValueBytes"/> override for
    /// <paramref name="treeId"/>. Pass a positive byte count to pin the
    /// read-through-cache payload cap for this tree, or <c>null</c> to remove
    /// the override and fall back to the silo-wide
    /// <see cref="LatticeOptions.MaxCacheValueBytes"/>. The value, when
    /// supplied, must be greater than or equal to 1 (mirroring the silo-wide
    /// option's validation); a value below 1 throws
    /// <see cref="ArgumentOutOfRangeException"/>. Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// Propagation to other activations is
    /// best-effort: each <see cref="Grains.LeafCacheGrain"/> re-resolves the cap
    /// on its next cache refresh.
    /// </summary>
    /// <param name="treeId">The tree whose cache-value cap override is being set.</param>
    /// <param name="maxCacheValueBytes">
    /// The per-tree payload-byte cap to pin (must be &gt;= 1), or <c>null</c> to
    /// clear the override.
    /// </param>
    Task SetMaxCacheValueBytesAsync(string treeId, long? maxCacheValueBytes);

    /// <summary>
    /// Sets or clears the per-tree runtime
    /// <see cref="State.TreeRegistryEntry.WalMaxRetainedBytes"/> override for
    /// <paramref name="treeId"/>. Pass a positive byte count to pin the advisory
    /// WAL retained-byte ceiling for this tree, or <c>null</c> to remove the
    /// override and fall back to the silo-wide
    /// <see cref="LatticeOptions.WalMaxRetainedBytes"/>. The value, when
    /// supplied, must be greater than or equal to 1 (mirroring the silo-wide
    /// option's validation); a value below 1 throws
    /// <see cref="ArgumentOutOfRangeException"/>. Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// <para>
    /// The new ceiling takes effect on the tree's next WAL garbage-collection
    /// pass, because that pass re-resolves the ceiling rather than capturing it
    /// at activation. The ceiling is advisory - it never changes what a pass is
    /// allowed to trim - so lowering it cannot cause over-trimming.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose WAL retained-byte ceiling override is being set.</param>
    /// <param name="walMaxRetainedBytes">
    /// The per-tree retained-byte ceiling to pin (must be &gt;= 1), or <c>null</c>
    /// to clear the override.
    /// </param>
    Task SetWalMaxRetainedBytesAsync(string treeId, long? walMaxRetainedBytes);

    /// <summary>
    /// Raises the physical tree's bootstrap drop-floor epoch to
    /// <paramref name="epoch"/> (issue #4549). Like every non-create verb it
    /// refuses a tree with no registry entry, with
    /// <see cref="LatticeTreeNotRegisteredException"/>, and writes nothing. A
    /// lower or equal value is a no-op: the epoch never decreases. Every shard
    /// root of the tree then refuses a replicated write admitted under an older
    /// epoch.
    /// </summary>
    /// <param name="treeId">The physical tree id.</param>
    /// <param name="epoch">The floor epoch to raise to.</param>
    Task RaiseReplicationFloorEpochAsync(string treeId, long epoch);

    /// <summary>
    /// Stamps the
    /// <see cref="State.TreeRegistryEntry.ProjectionDigestPermanentlyDisabled"/>
    /// latch to <c>true</c> for <paramref name="treeId"/>. Idempotent
    /// once stamped; the latch is one-way and never cleared. Called by
    /// the leaf trimmed mutation path the first time a write lands
    /// while the resolved
    /// <see cref="LatticeOptions.MaintainProjectionDigest"/> is
    /// <c>false</c>. Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// </summary>
    Task LatchProjectionDigestPermanentlyDisabledAsync(string treeId);

    /// <summary>
    /// Returns the durable WAL placement pin for <paramref name="treeId"/>.
    /// Never returns <see langword="null"/>: a tree with no persisted placement
    /// (a fresh registry row, or a row persisted before the placement slot was
    /// introduced) resolves to <see cref="State.WalPlacementPin.Create"/> - the
    /// default pin in which every partition uses
    /// <see cref="IWalStorageProviderCatalog.DefaultProviderKey"/>.
    /// <para>
    /// Marked <see cref="AlwaysInterleaveAttribute"/>: a pure read, taken once per
    /// WAL shard activation and once per GC tick, so it must not queue behind a
    /// whole-registry enumeration. See the interface remarks.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<State.WalPlacementPin> GetWalPlacementAsync(string treeId);

    /// <summary>
    /// Atomically re-points a single WAL partition to a new provider key using
    /// compare-and-swap on the placement <see cref="State.WalPlacementPin.Version"/>.
    /// This method carries no <see cref="AlwaysInterleaveAttribute"/>, so the
    /// registry grain's non-reentrant scheduling keeps the read-validate-write
    /// sequence atomic against every other mutator.
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> when the current pin's
    /// version does not equal <paramref name="expectedVersion"/> - the caller
    /// observed a stale placement and must re-read and retry. On success the
    /// returned pin carries the bumped version (<paramref name="expectedVersion"/>
    /// + 1). Routing a partition back to
    /// <see cref="IWalStorageProviderCatalog.DefaultProviderKey"/> removes its
    /// override, so a reversal restores the exact prior shape via the same call.
    /// Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose WAL placement is being changed.</param>
    /// <param name="expectedVersion">The placement version the caller last observed.</param>
    /// <param name="partition">The WAL partition to re-point.</param>
    /// <param name="providerKey">The catalog key the partition should resolve to.</param>
    Task<State.WalPlacementPin> UpdateWalPlacementAsync(string treeId, long expectedVersion, int partition, string providerKey);

    /// <summary>
    /// Atomically re-points several WAL partitions to new provider keys under a
    /// single compare-and-swap on the placement
    /// <see cref="State.WalPlacementPin.Version"/>. The batch analogue of
    /// <see cref="UpdateWalPlacementAsync(string, long, int, string)"/>: every
    /// reassignment in <paramref name="moves"/> is applied together and the
    /// version bumps exactly once (<paramref name="expectedVersion"/> + 1), so a
    /// multi-partition move flips atomically with no intermediate placement
    /// observable. This method carries no <see cref="AlwaysInterleaveAttribute"/>,
    /// so the registry grain's non-reentrant scheduling keeps the
    /// read-validate-write sequence atomic against every other mutator.
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> when the current pin's
    /// version does not equal <paramref name="expectedVersion"/> - the caller
    /// observed a stale placement and must re-read and retry, leaving the whole
    /// batch un-applied. Throws <see cref="ArgumentException"/> when
    /// <paramref name="moves"/> is empty. Routing a partition back to
    /// <see cref="IWalStorageProviderCatalog.DefaultProviderKey"/> removes its
    /// override. Throws <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when the tree has no registry row (never registered, or purged; issue #4230).
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose WAL placement is being changed.</param>
    /// <param name="expectedVersion">The placement version the caller last observed.</param>
    /// <param name="moves">The partition-to-key reassignments to apply together.</param>
    Task<State.WalPlacementPin> UpdateWalPlacementAsync(string treeId, long expectedVersion, IReadOnlyCollection<(int Partition, string ProviderKey)> moves);

    /// <summary>
    /// Raises, or renews, a WAL placement move's durable fence on each of
    /// <paramref name="partitions"/> (issue #4525), so that every activation of
    /// the source comes up fenced until the move flips, aborts, or lets the lease
    /// lapse. The new lease runs for <paramref name="lease"/> from the registry's
    /// own clock. Does not bump <see cref="State.WalPlacementPin.Version"/>.
    /// Carries no <see cref="AlwaysInterleaveAttribute"/>, so it is atomic against
    /// every other mutator, including the flip and the release.
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> and changes nothing when the
    /// placement version is not <paramref name="expectedVersion"/>, when another
    /// move holds a live fence on any of the partitions, or - on a renewal - when
    /// this move's fence is no longer held (it lapsed and was released, so the
    /// source may have served appends the copy never saw). Another move's lapsed
    /// fence is taken over. Throws <see cref="LatticeTreeNotRegisteredException"/>
    /// and creates nothing when the tree has no registry row.
    /// </para>
    /// </summary>
    /// <param name="treeId">The tree whose WAL partitions are being moved.</param>
    /// <param name="expectedVersion">The placement version the move read.</param>
    /// <param name="partitions">The partitions to fence.</param>
    /// <param name="moveId">The move's identity.</param>
    /// <param name="lease">How long the fence holds before an activation of the source may release it.</param>
    /// <param name="renew"><see langword="true"/> to renew a fence this move already raised; <see langword="false"/> to raise it.</param>
    Task<State.WalPlacementPin> RaiseWalMoveFencesAsync(
        string treeId, long expectedVersion, IReadOnlyCollection<int> partitions, string moveId, TimeSpan lease, bool renew);

    /// <summary>
    /// Releases a WAL placement move's durable fence on <paramref name="partition"/>
    /// when <paramref name="moveId"/> still holds it and, when
    /// <paramref name="onlyIfExpired"/>, its lease has lapsed by the registry's
    /// clock. Otherwise changes nothing. Returns the pin as it stands after the
    /// call, so a source activation that released a lapsed fence resolves its
    /// provider from a pin the release has been ordered against. Carries no
    /// <see cref="AlwaysInterleaveAttribute"/>, so a release and a flip are
    /// serialised and exactly one of them wins. Throws
    /// <see cref="LatticeTreeNotRegisteredException"/> when the tree has no
    /// registry row.
    /// </summary>
    /// <param name="treeId">The tree whose WAL partition is fenced.</param>
    /// <param name="partition">The fenced partition.</param>
    /// <param name="moveId">The move whose fence is released.</param>
    /// <param name="onlyIfExpired">Whether to release only a fence whose lease has lapsed.</param>
    Task<State.WalPlacementPin> ReleaseWalMoveFenceAsync(string treeId, int partition, string moveId, bool onlyIfExpired);

    /// <summary>
    /// The placement flip of a fenced WAL move: re-points every partition in
    /// <paramref name="moves"/> under a single compare-and-swap on
    /// <see cref="State.WalPlacementPin.Version"/>, exactly as
    /// <see cref="UpdateWalPlacementAsync(string, long, IReadOnlyCollection{ValueTuple{int, string}})"/>
    /// does, but only when every moved partition still carries the durable fence
    /// <paramref name="moveId"/> raised, and clears those fences in the same write
    /// (issue #4525). A fence that is gone was released after its lease lapsed,
    /// and the source may since have acknowledged appends the copy never saw, so
    /// the flip is refused with <see cref="InvalidOperationException"/> and
    /// nothing changes. Carries no <see cref="AlwaysInterleaveAttribute"/>. Throws
    /// <see cref="LatticeTreeNotRegisteredException"/> and creates nothing when
    /// the tree has no registry row.
    /// </summary>
    /// <param name="treeId">The tree whose WAL placement is being changed.</param>
    /// <param name="expectedVersion">The placement version the move read.</param>
    /// <param name="moves">The partition-to-key reassignments to apply together.</param>
    /// <param name="moveId">The move's identity; every moved partition must carry its fence.</param>
    Task<State.WalPlacementPin> FlipFencedWalPlacementAsync(
        string treeId, long expectedVersion, IReadOnlyCollection<(int Partition, string ProviderKey)> moves, string moveId);
}
