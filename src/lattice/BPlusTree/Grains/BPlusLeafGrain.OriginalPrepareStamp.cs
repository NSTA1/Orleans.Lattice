using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Original-prepare-stamp partial for <see cref="BPlusLeafGrain"/> (issue #4522).
/// <para>
/// <b>The defect.</b> A saga's terminal installed its committed values under a
/// stamp minted at terminal time, above every row the leaf held - the drain by a
/// counter bump past the leaf clock, the committed-values backstop by
/// <c>Tick(max(clock, row))</c>. A write acknowledged after the prepare that
/// reached the leaf as a cross-shard migration import (a split's shadow-forward
/// of a plain write) was overwritten by the drain, because the orphan guard
/// exempts a migrated row; and the backstop overwrote any later write on a leaf
/// that held no bucket. The acknowledged write was lost.
/// </para>
/// <para>
/// <b>The rule.</b> A <i>marked</i> prepare - one whose stamp P is its prepare's
/// original stamp - is applied under last-writer-wins at P: installed only when
/// the key has no row or a row stamped below P, and stored AT P. Any write
/// stamped at or above P survives, migrated or not, and in whichever order it
/// lands relative to the terminal. This rests on property H: every write
/// acknowledged after a prepare is stamped above that prepare's P, which holds
/// because the leaf that holds the key has a clock at or above P (it minted P,
/// or merged it when the prepare was forwarded or replayed, or inherited it
/// from its split donor). The read gate's supersession test is the exact
/// complement: a row stamped at or above P supersedes a marked prepare.
/// </para>
/// <para>
/// <b>Rolling upgrade.</b> A prepare is marked only on positive evidence that
/// its stamp is original (see <see cref="LatticeOriginalPrepareStampContext"/>).
/// An unmarked prepare - written by an older silo, forwarded without its
/// stamp, or replayed from a record that predates the marker - may be stamped
/// with the destination's own clock, below a pre-saga migrated value it must
/// still beat, so it keeps the pre-#4522 drain and read gate unchanged,
/// including the migrated-row carve-out (Fix M).
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The prepared keys, per saga, whose bucketed stamp is NOT known to be the
    /// prepare's original stamp. Tracked as the complement so the steady state
    /// (every prepare marked) allocates nothing: a key absent from this map is
    /// marked. Activation-scoped like <see cref="_pendingTx"/>; replay rebuilds
    /// it from each record's <see cref="LatticeMutation.PrepareStampOriginal"/>.
    /// </summary>
    private Dictionary<Guid, HashSet<string>>? _unmarkedPrepares;

    /// <summary>
    /// This leaf's own shard key, <c>{treeId}/{shardIndex}</c>, cached for the
    /// prepared-route comparison. Rebuilt when the tree id or shard index the
    /// cache was built from no longer match the leaf's state.
    /// </summary>
    private string? _ownShardKey;
    private string? _ownShardKeyTreeId;
    private int _ownShardKeyIndex = -1;

    /// <summary>
    /// Whether <paramref name="key"/>'s bucketed prepare under
    /// <paramref name="transactionId"/> carries its prepare's original stamp.
    /// </summary>
    private bool IsPrepareStampOriginal(Guid transactionId, string key) =>
        _unmarkedPrepares is null
        || !_unmarkedPrepares.TryGetValue(transactionId, out var unmarked)
        || !unmarked.Contains(key);

    /// <summary>
    /// Records <paramref name="key"/>'s classification under
    /// <paramref name="transactionId"/>.
    /// </summary>
    private void SetPrepareStampOriginal(Guid transactionId, string key, bool original)
    {
        if (original)
        {
            if (_unmarkedPrepares is not null
                && _unmarkedPrepares.TryGetValue(transactionId, out var set)
                && set.Remove(key)
                && set.Count == 0)
            {
                _unmarkedPrepares.Remove(transactionId);
            }

            return;
        }

        _unmarkedPrepares ??= new Dictionary<Guid, HashSet<string>>();
        if (!_unmarkedPrepares.TryGetValue(transactionId, out var unmarked))
        {
            unmarked = new HashSet<string>(StringComparer.Ordinal);
            _unmarkedPrepares[transactionId] = unmarked;
        }

        unmarked.Add(key);
    }

    /// <summary>
    /// Drops every classification recorded under <paramref name="transactionId"/>,
    /// once its bucket has drained or been discarded.
    /// </summary>
    private void ForgetPrepareStampClassification(Guid transactionId)
    {
        _unmarkedPrepares?.Remove(transactionId);
        _unmarkedSupersededByMarkedDrain?.Remove(transactionId);
        ForgetWhatValuesReplace(transactionId);
        ForgetValueOrders(transactionId);
    }

    /// <summary>
    /// Unmarked prepared keys, per saga, that a later saga's marked drain has
    /// already settled above their stamp (issue #6579). Null in the steady state
    /// (no unmarked prepares). Activation-scoped; replay rebuilds it because the
    /// drains that populate it replay in the same order.
    /// </summary>
    private Dictionary<Guid, HashSet<string>>? _unmarkedSupersededByMarkedDrain;

    /// <summary>
    /// Records that the marked drain of <paramref name="transactionId"/> at
    /// <paramref name="markedStamp"/> supersedes every other saga's unmarked
    /// last-writer-wins prepare of <paramref name="key"/> stamped below it.
    /// <para>
    /// An unmarked prepare may be stamped on the destination's own clock, so the
    /// row the marked drain stores - migrated when its stamp was carried from
    /// another shard (issue #4564) - is exempt from the unmarked supersession test
    /// by the migrated-row carve-out (Fix M). Without this record the older
    /// prepare, orphaned by a terminal lost across a silo restart mid-resize,
    /// kept deciding the key on the read gate and served its stale value over
    /// the committed newer round, and a late terminal for it would overwrite
    /// that round. Its stamp below the marked stamp places it before the marked
    /// saga: a prepare minted after the marked prepare reached this leaf is
    /// stamped above it (the leaf clock merged the carried stamp).
    /// </para>
    /// </summary>
    private void RecordUnmarkedPreparesSupersededBy(Guid transactionId, string key, HybridLogicalClock markedStamp)
    {
        if (_unmarkedPrepares is not { Count: > 0 } || _pendingTx is null)
            return;

        foreach (var (otherTx, keys) in _unmarkedPrepares)
        {
            if (otherTx == transactionId
                || !keys.Contains(key)
                || !_pendingTx.TryGetValue(otherTx, out var bucket)
                || !bucket.TryGetValue(key, out var prepared)
                || prepared.Timestamp.CompareTo(markedStamp) >= 0)
                continue;

            if (_pendingTxDeltas is not null
                && _pendingTxDeltas.TryGetValue(otherTx, out var deltas)
                && deltas.ContainsKey(key))
                continue;

            _unmarkedSupersededByMarkedDrain ??= new Dictionary<Guid, HashSet<string>>();
            if (!_unmarkedSupersededByMarkedDrain.TryGetValue(otherTx, out var superseded))
            {
                superseded = new HashSet<string>(StringComparer.Ordinal);
                _unmarkedSupersededByMarkedDrain[otherTx] = superseded;
            }

            superseded.Add(key);
        }
    }

    /// <summary>
    /// Whether <paramref name="key"/>'s unmarked prepare under
    /// <paramref name="transactionId"/> was superseded by a later saga's marked
    /// drain (see <see cref="RecordUnmarkedPreparesSupersededBy"/>).
    /// </summary>
    private bool IsUnmarkedPrepareSupersededByMarkedDrain(Guid transactionId, string key) =>
        _unmarkedSupersededByMarkedDrain is not null
        && _unmarkedSupersededByMarkedDrain.TryGetValue(transactionId, out var keys)
        && keys.Contains(key);

    /// <summary>
    /// Mints the stamp for a saga prepare-phase write of <paramref name="key"/>
    /// and classifies it (issue #4522).
    /// <list type="bullet">
    /// <item><description>
    /// A forwarder carried the prepare's original stamp P: the prepare is
    /// bucketed AT P (the leaf clock merged past it, keeping property H) and is
    /// marked.
    /// </description></item>
    /// <item><description>
    /// The routing tier dispatched the write to this leaf's own shard, and no
    /// override stamp is in force: the leaf mints the original stamp itself and
    /// the prepare is marked.
    /// </description></item>
    /// <item><description>
    /// Otherwise the stamp is minted as before and the prepare is unmarked.
    /// </description></item>
    /// </list>
    /// <c>Carried</c> reports the first case: the stamp was minted on another
    /// shard, so the value is on that shard's clock lineage and is stored
    /// migrated (issue #4564). It also reports a replicated prepare that another
    /// shard passed on (see <see cref="IsReplicatedPreparePassedOn"/>).
    /// </summary>
    private (HybridLogicalClock Stamp, bool Original, bool Carried) MintPreparedStamp(string key)
    {
        if (LatticeOriginalPrepareStampContext.TryGetStamp(key, out var carried))
        {
            state.State.Clock = HybridLogicalClock.Merge(state.State.Clock, carried);
            return (carried, true, true);
        }

        var original = LatticeHlcOverrideContext.Current is null
            && IsPreparedRouteToThisShard();
        return (AdvanceClockOrOverride(), original, IsReplicatedPreparePassedOn());
    }

    /// <summary>
    /// Whether the ambient prepare belongs to a batch of another cluster and was passed on by
    /// another shard, during a split or merge, rather than routed here. It is never marked, but
    /// its commit stores the value at the source's stamp on both shards, so the two copies are
    /// ordered as on the other shard, and what that shard deletes or writes later has to win here
    /// too. As the row of a post-split write it would refuse those copies (issue #7065). So it is
    /// with a CRDT change, which its commit adds just above what is here.
    /// </summary>
    private bool IsReplicatedPreparePassedOn() =>
        LatticeHlcOverrideContext.Current is not null
        && string.IsNullOrEmpty(LatticeOriginalPrepareStampContext.PreparedRoute)
        && !string.IsNullOrEmpty(LatticeOriginContext.Current);

    /// <summary>
    /// Whether the routing tier stamped this leaf's own shard as the target of
    /// the ambient prepared write.
    /// </summary>
    private bool IsPreparedRouteToThisShard()
    {
        if (LatticeOriginalPrepareStampContext.PreparedRoute is not { Length: > 0 } route)
            return false;

        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId) || state.State.ShardIndex is not { } shardIndex)
            return false;

        if (_ownShardKey is null
            || _ownShardKeyIndex != shardIndex
            || !string.Equals(_ownShardKeyTreeId, treeId, StringComparison.Ordinal))
        {
            _ownShardKey = $"{treeId}/{shardIndex}";
            _ownShardKeyTreeId = treeId;
            _ownShardKeyIndex = shardIndex;
        }

        return string.Equals(route, _ownShardKey, StringComparison.Ordinal);
    }

    /// <summary>
    /// Whether <paramref name="key"/>'s prepare under
    /// <paramref name="transactionId"/> is a marked last-writer-wins prepare,
    /// applied at its own stamp. A CRDT-delta prepare folds at the terminal
    /// stamp whatever its classification.
    /// </summary>
    private bool IsMarkedLwwPrepare(
        Guid transactionId,
        string key,
        Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket) =>
        (deltaBucket is null || !deltaBucket.ContainsKey(key))
        && IsPrepareStampOriginal(transactionId, key);

    /// <summary>
    /// The rule (d) install test for a value carrying its prepare's original
    /// stamp <paramref name="prepareStamp"/>: install only when the key has no
    /// row or a row stamped below it. A row stamped at or above it is a write
    /// acknowledged after the prepare (property H) and survives.
    /// </summary>
    private bool IsRowAtOrAboveOriginalStamp(string key, HybridLogicalClock prepareStamp) =>
        Cache.TryGetRow(key, out var row) && row.Timestamp.CompareTo(prepareStamp) >= 0;

    /// <summary>
    /// Installs <paramref name="value"/> for <paramref name="key"/> AT its own
    /// stamp under rule (d). The caller has established the row is stamped below
    /// it, so the last-writer-wins merge inside <see cref="StoreEntry"/> keeps
    /// this value. The value keeps the migration provenance its prepare was
    /// bucketed with: migrated when its original stamp was carried from another
    /// shard, so a later migration import of a write acknowledged after the
    /// prepare competes with it by last-writer-wins instead of being dropped
    /// (issue #4564); otherwise not migrated, which clears any stale marker.
    /// Returns the stamp the value was stored at.
    /// </summary>
    private HybridLogicalClock StoreAtOriginalStamp(string key, in LwwValue<byte[]> value)
    {
        StoreEntry(key, value);
        return value.Timestamp;
    }

    /// <summary>
    /// Whether a prepare that is not marked is passed on with its stamp all the same. That of another cluster has the stamp it
    /// got there, and is applied at it wherever the leaf has it itself. Under a new stamp it replaced what was confirmed since
    /// on the leaf that has the key now. A change that was removed here stays below what removed it.
    /// </summary>
    private bool IsPrepareAtItsOwnStamp(
        Guid transactionId,
        string key,
        in LwwValue<byte[]> prepared,
        Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket) =>
        deltaBucket?.ContainsKey(key) != true && (!string.IsNullOrEmpty(prepared.OriginClusterId) || WasChangeCancelled(transactionId, key));

    /// <summary>
    /// The original prepare stamp of each committed-values backstop key that
    /// has one, or <see langword="null"/> when none does: a stamp carried by the
    /// terminal delivery (a forwarder's <see cref="LatticeOriginalPrepareStampContext"/>
    /// map), else, for a stranded prepared key, its marked last-writer-wins
    /// bucket entry's own stamp. Called before the bucket's classification is
    /// discarded by the drain. <paramref name="migratedKeys"/> receives the keys
    /// whose value is stored migrated (issue #4564): a stamp carried by the terminal
    /// delivery was minted on another shard, and a stranded bucket entry keeps the
    /// provenance it was bucketed with.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? CollectBackstopOriginalStamps(
        Guid transactionId,
        List<KeyValuePair<string, byte[]>>? missingKeys,
        Dictionary<string, LwwValue<byte[]>>? bucket,
        HashSet<string>? strandedPrepared,
        out HashSet<string>? migratedKeys)
    {
        migratedKeys = null;
        if (missingKeys is not { Count: > 0 })
            return null;

        var carried = LatticeOriginalPrepareStampContext.HasStamps;
        if (!carried && strandedPrepared is null)
            return null;

        // Where a change counts as the whole value it brings, that goes by the prepare's stamp as any value does.
        Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket = null;
        if (!HoldsWholeValuesOnly)
            _pendingTxDeltas?.TryGetValue(transactionId, out deltaBucket);

        Dictionary<string, HybridLogicalClock>? stamps = null;
        foreach (var kvp in missingKeys)
        {
            if (carried && LatticeOriginalPrepareStampContext.TryGetStamp(kvp.Key, out var stamp))
            {
                (stamps ??= new Dictionary<string, HybridLogicalClock>(missingKeys.Count, StringComparer.Ordinal))[kvp.Key] = stamp;
                (migratedKeys ??= new HashSet<string>(StringComparer.Ordinal)).Add(kvp.Key);
                continue;
            }

            if (strandedPrepared is not null
                && strandedPrepared.Contains(kvp.Key)
                && bucket is not null
                && bucket.TryGetValue(kvp.Key, out var prepared)
                && (IsMarkedLwwPrepare(transactionId, kvp.Key, deltaBucket) || IsPrepareAtItsOwnStamp(transactionId, kvp.Key, prepared, deltaBucket)))
            {
                (stamps ??= new Dictionary<string, HybridLogicalClock>(missingKeys.Count, StringComparer.Ordinal))[kvp.Key] = prepared.Timestamp;
                if (prepared.IsMigrated)
                    (migratedKeys ??= new HashSet<string>(StringComparer.Ordinal)).Add(kvp.Key);
            }
        }

        return stamps;
    }

    /// <inheritdoc />
    public async Task<Dictionary<string, HybridLogicalClock?>?> GetOriginalPrepareStampsAsync(Guid transactionId)
    {
        await AwaitReplayBarrierAsync();
        EnsureInternalOrigin(LatticeOperation.RangeRead);

        if (_pendingTx is null || !_pendingTx.TryGetValue(transactionId, out var bucket) || bucket.Count == 0)
            return null;

        Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket = null;
        _pendingTxDeltas?.TryGetValue(transactionId, out deltaBucket);

        var stamps = new Dictionary<string, HybridLogicalClock?>(bucket.Count, StringComparer.Ordinal);
        foreach (var (key, prepared) in bucket)
        {
            stamps[key] = ReportedPrepareStamp(transactionId, key, prepared, deltaBucket);
        }

        return stamps;
    }

    /// <inheritdoc />
    public async Task<PreparedSetManyResult> SetManyPreparedAsync(List<KeyValuePair<string, byte[]>> entries, WalRoutingStamp routing)
    {
        // The routing is resolved synchronously at entry, as SetManyStampedAsync
        // resolves it, so the admission mark captures this activation's closes.
        var split = await SetManyCoreAsync(
            entries, routing.ForcesUnstamped ? WalRoutingStamp.Unstamped : StampedRouting(routing));
        return new PreparedSetManyResult { Split = split, Stamps = PreparedStampsOf(entries) };
    }

    /// <summary>
    /// The original prepare stamp of each of <paramref name="entries"/>, read from the
    /// ambient saga's bucket right after the batch was bucketed, exactly as
    /// <see cref="GetOriginalPrepareStampsAsync"/> reports it (issue #6900); or
    /// <see langword="null"/> when this leaf did not bucket every entry - the call is
    /// not a saga prepare, an entry was forwarded to a sibling or its prepare was
    /// dropped as late, or the batch was empty - so the saga reads them back instead.
    /// </summary>
    private Dictionary<string, HybridLogicalClock?>? PreparedStampsOf(List<KeyValuePair<string, byte[]>> entries)
    {
        var transactionId = LatticeTransactionContext.Current;
        if (!LatticePreparedContext.Current
            || transactionId == Guid.Empty
            || entries.Count == 0
            || _pendingTx is null
            || !_pendingTx.TryGetValue(transactionId, out var bucket))
        {
            return null;
        }

        Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket = null;
        _pendingTxDeltas?.TryGetValue(transactionId, out deltaBucket);

        var stamps = new Dictionary<string, HybridLogicalClock?>(entries.Count, StringComparer.Ordinal);
        foreach (var entry in entries)
        {
            if (!bucket.TryGetValue(entry.Key, out var prepared))
                return null;

            stamps[entry.Key] = ReportedPrepareStamp(transactionId, entry.Key, prepared, deltaBucket);
        }

        return stamps;
    }

    /// <summary>
    /// The stamp a bucketed prepare is reported at: its own stamp when it is a marked
    /// last-writer-wins prepare, otherwise <see langword="null"/>. A CRDT change in a tree that declares no kind
    /// (issue #7094) counts as one too: a leaf of v10.6.0 takes what its end brings for a plain value, and
    /// must not store that over a newer one. This build adds the change and does not look at the stamp.
    /// </summary>
    private HybridLogicalClock? ReportedPrepareStamp(
        Guid transactionId,
        string key,
        LwwValue<byte[]> prepared,
        Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>? deltaBucket) =>
        IsMarkedLwwPrepare(transactionId, key, IsCrdtTree ? deltaBucket : null) ? prepared.Timestamp : null;

    /// <summary>
    /// The subset of <paramref name="stamps"/> for <paramref name="keys"/>, or
    /// <see langword="null"/> when none of them has an original stamp, so a
    /// forward carries exactly its own keys' stamps.
    /// </summary>
    private static Dictionary<string, HybridLogicalClock>? SelectStamps(
        Dictionary<string, HybridLogicalClock>? stamps,
        IEnumerable<string> keys)
    {
        if (stamps is null)
            return null;

        Dictionary<string, HybridLogicalClock>? selected = null;
        foreach (var key in keys)
        {
            if (stamps.TryGetValue(key, out var stamp))
                (selected ??= new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal))[key] = stamp;
        }

        return selected;
    }
}
