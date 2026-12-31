using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Read-side and persistence-side support for moved-away slot tracking
/// at the leaf layer. Companion to the shard-side coordinator on
/// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain"/>.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <inheritdoc />
    public async Task MarkSlotsMovedAwayAsync(int[] sortedMovedSlots, int virtualShardCount)
    {
        using var routingMutation = EnterLeafRoutingMutation();
        await AwaitReplayBarrierAsync();
        await _splitGate.WaitAsync().ConfigureAwait(true);
        try
        {
            _warmCacheTopologyChanged = true;
            ArgumentNullException.ThrowIfNull(sortedMovedSlots);
            if (virtualShardCount <= 0)
                throw new ArgumentOutOfRangeException(nameof(virtualShardCount), "Must be greater than 0.");

#if LATTICE_DIAG
        DiagSink.Write($"[DIAG mark-moved-away-enter] gid={context.GrainId} slots=[{string.Join(',', sortedMovedSlots)}] vsc={virtualShardCount} existingSlots=[{(state.State.MovedAwaySlots is null ? "" : string.Join(',', state.State.MovedAwaySlots))}] existingVsc={state.State.MovedAwayVirtualShardCount?.ToString() ?? "(none)"}");
#endif

            if (sortedMovedSlots.Length == 0)
            {
                // Nothing to record. The implementation tolerates an empty
                // slot list as a no-op rather than throwing so a shard-side
                // walk over leaves whose ownership is unchanged is cheap.
                return;
            }

            // Idempotency: if every incoming slot is already recorded under
            // the same virtual shard count, this is a no-op.
            var existingSlots = state.State.MovedAwaySlots;
            var existingVsc = state.State.MovedAwayVirtualShardCount;
            if (existingVsc == virtualShardCount && existingSlots is { Length: > 0 })
            {
                var allPresent = true;
                for (var i = 0; i < sortedMovedSlots.Length; i++)
                {
                    if (Array.BinarySearch(existingSlots, sortedMovedSlots[i]) < 0)
                    {
                        allPresent = false;
                        break;
                    }
                }
                if (allPresent) return;
            }

            // Merge the incoming slots into the existing set (sorted, distinct).
            // Slots are sticky once moved, so the merge is monotonic.
            int[] merged;
            if (existingSlots is null || existingSlots.Length == 0)
            {
                // Fresh state: dedupe the incoming array in case the caller
                // supplied duplicates. Cheap linear dedupe over a sorted
                // input avoids a HashSet allocation.
                var tmp = new List<int>(sortedMovedSlots.Length);
                int? last = null;
                foreach (var s in sortedMovedSlots)
                {
                    if (last is null || s != last.Value)
                        tmp.Add(s);
                    last = s;
                }
                merged = tmp.ToArray();
            }
            else
            {
                // Linear merge of two sorted arrays.
                var tmp = new List<int>(existingSlots.Length + sortedMovedSlots.Length);
                int i = 0, j = 0;
                while (i < existingSlots.Length && j < sortedMovedSlots.Length)
                {
                    if (existingSlots[i] == sortedMovedSlots[j])
                    {
                        tmp.Add(existingSlots[i]);
                        i++;
                        j++;
                    }
                    else if (existingSlots[i] < sortedMovedSlots[j])
                    {
                        tmp.Add(existingSlots[i++]);
                    }
                    else
                    {
                        tmp.Add(sortedMovedSlots[j++]);
                    }
                }
                while (i < existingSlots.Length) tmp.Add(existingSlots[i++]);
                while (j < sortedMovedSlots.Length) tmp.Add(sortedMovedSlots[j++]);
                merged = tmp.ToArray();
            }

            state.State.MovedAwaySlots = merged;
            state.State.MovedAwayVirtualShardCount = virtualShardCount;

            // Publish a Version advance + bump the revision cookie so
            // LeafCacheGrain observes the change on its next refresh cadence
            // and prunes cached entries for moved slots via the new StateDelta
            // fields. This op does not stamp any Entries, so the published
            // value must be derived from the local HLC - but it MUST be
            // strictly greater than Version[ReplicaId] to populate the
            // dictionary (PublishVersionAdvance is gated `> current`). Tick
            // the local Clock and publish the result; this never outruns
            // anything because no Entries are being stamped concurrently.
            state.State.Clock = HybridLogicalClock.Tick(state.State.Clock);
            PublishVersionAdvance(state.State.Clock);
            BumpLocalRevision();
            await PersistAsync();

#if LATTICE_DIAG
        DiagSink.Write($"[DIAG moved-away-slots] gid={context.GrainId} entriesCount={Cache.Count}");
#endif
        }
        finally
        {
            _splitGate.Release();
        }
    }

    /// <summary>
    /// Returns <c>true</c> when <paramref name="key"/> hashes into a virtual
    /// slot recorded in <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.MovedAwaySlots"/>.
    /// <para>
    /// Read entrypoints on this leaf (<see cref="GetAsync"/>,
    /// <see cref="GetWithVersionAsync"/>, <see cref="ExistsAsync"/>,
    /// <see cref="GetManyAsync"/>) consult this guard before any pending-tx
    /// or <c>Entries</c> probe so the source-side
    /// orphan snapshot left after a slot migration is not surfaced through
    /// any read path - including the <see cref="LeafCacheGrain"/>
    /// pending-key delegation hole that bypasses the shard front door.
    /// Storage stays intact on the source for k-way merge ordering (see
    /// the merge-ordering rationale on IBPlusLeafGrain.MarkSlotsMovedAwayAsync), but every externally reachable read is sealed.
    /// </para>
    /// <para>
    /// Hot-path: a single nullable read + length check returns
    /// <c>false</c> immediately on every leaf that has never had a slot
    /// migrate away, so unrelated leaves pay only one branch per read.
    /// </para>
    /// <para>
    /// This gate is keyed by the key's HASH, not by the leaf's declared
    /// range, so it seals a slot wherever that slot's keys happen to fall -
    /// including inside a range the leaf acquires later. That is what makes a
    /// sealed leaf unsafe to WIDEN, not merely unsafe to delete, and it is
    /// why empty-leaf reclaim asks
    /// <c>BPlusLeafGrain.HasWidenBlockingState</c> of a fold's predecessor
    /// before letting it absorb the victim's range (issue #2143). Anything
    /// else that grows a sealed leaf's span owes the same question.
    /// </para>
    /// <para>
    /// A division is the other seam that owes it, and it answers differently.
    /// Widening an existing leaf is declined; a split cannot be declined without
    /// wedging a growing tree, so instead the sibling <em>inherits</em> the seal at
    /// birth through <see cref="SiblingInitialization.MovedAwaySlots"/> and
    /// <see cref="MovedAwaySealInheritance"/>. Both halves of a divided sealed leaf
    /// therefore stay sealed (issue 3121).
    /// </para>
    /// </summary>
    private bool IsKeyMovedAway(string key)
    {
        var moved = state.State.MovedAwaySlots;
        if (moved is null || moved.Length == 0) return false;
        var vsc = state.State.MovedAwayVirtualShardCount;
        if (vsc is null || vsc.Value <= 0) return false;
        var slot = ShardMap.GetVirtualSlot(key, vsc.Value);
        return Array.BinarySearch(moved, slot) >= 0;
    }

    /// <summary>
    /// An opening passes over what the log holds of a key whose slot another shard has now, but a prepare that was still open is restored from the leaf's row. By itself, without what the log says beside it, its change would look like all
    /// that the key holds, and the last page of the move would bring it to the new owner (issue #7131). That one has been told of it before the slot went over. Where the leaf still has the key's row, from its snapshot, the page
    /// brings that, and has to say of it what it said before the opening: which changes it lacks, and which open values and deletes will replace them.
    /// </summary>
    private async ValueTask ForgetRestoredPreparesOfOtherOwnersAsync(string treeId)
    {
        if (state.State.MovedAwaySlots is not { Length: > 0 } || _pendingTx is not { Count: > 0 } pending || !pending.Values.Any(prepared => prepared.Keys.Any(IsKeyMovedAway)))
            return;
        if ((_mapOfReading ?? await ResolveReplayShardMapAsync(treeId)) is not { } map)
            return;
        foreach (var (batch, prepared) in pending)
        {
            foreach (var key in prepared.Keys)
            {
                if (!IsKeyMovedAway(key) || map.Resolve(key) == LogsAsShard)
                    continue;
                if (Cache.ContainsKey(key))
                {
                    // It was open here, whichever shard's record of it the leaf's row had kept.
                    _preparesOfOtherShards?.Remove((batch, key));
                    continue;
                }

                if (IsCrdtChange(batch, key))
                    (_changesPassedOver ??= [])[(batch, key)] = prepared[key].Timestamp;
                prepared.Remove(key);
                _pendingTxDeltas?.GetValueOrDefault(batch)?.Remove(key);
                _batchesByKey.Remove(key, batch);
            }

            if (prepared.Count > 0)
                continue;
            pending.Remove(batch);
            _pendingTxDeltas?.Remove(batch);
        }
    }

    /// <summary>
    /// The changes forgotten so, with the stamps of their prepares. The log still has those: if the slot comes back with a row that replaced such a change, the record of that row has to say that the batch is over,
    /// or a later opening adds the change (<see cref="SettledWhereItComesFrom"/>).
    /// </summary>
    private Dictionary<(Guid Batch, string Key), HybridLogicalClock>? _changesPassedOver;

    /// <summary>
    /// Whether the row of <paramref name="key"/> is what this shard had when it gave the slot away. Nobody has written here since, and what came after was
    /// written where the slot went. If the slot comes back, the row counts for no more than an old copy of the one that comes with it. Not in a finalise
    /// drain: that page is the late one, of a move before this shard gave the slot away.
    /// </summary>
    private bool WasGivenAway(string key) => IsKeyMovedAway(key) && !LatticeFinaliseDrainContext.IsActive;
}
