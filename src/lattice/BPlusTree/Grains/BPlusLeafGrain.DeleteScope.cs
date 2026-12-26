using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Which of a delete and an atomic batch over the same keys the leaf applied first (issue #7006):
/// recorded with the delete, and followed when the leaf opens again. See <see cref="DeleteScope"/>.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Prepares that have their stamp and are still being logged. They are not in
    /// <see cref="_pendingTx"/> yet, but a delete stamped now lies above them.
    /// </summary>
    private List<PrepareBeingLogged>? _preparesBeingLogged;

    /// <summary>A prepare from its stamp until it is in <see cref="_pendingTx"/> or has failed.</summary>
    private sealed class PrepareBeingLogged(
        BPlusLeafGrain leaf, Guid batch, string? key, List<KeyValuePair<string, byte[]>>? entries) : IDisposable
    {
        internal Guid Batch => batch;

        internal IEnumerable<string> Keys => key is not null ? [key] : entries!.Select(static entry => entry.Key);

        public void Dispose() => leaf._preparesBeingLogged?.Remove(this);
    }

    /// <summary>
    /// Call as the prepare is stamped, with no await between. Dispose as it enters
    /// <see cref="_pendingTx"/>, and on every way out; a second call does nothing.
    /// </summary>
    private PrepareBeingLogged BeginLoggingPrepare(string? key, List<KeyValuePair<string, byte[]>>? entries = null) =>
        BeginLoggingPrepare(LatticeTransactionContext.Current, key, entries);

    private PrepareBeingLogged BeginLoggingPrepare(Guid batch, string? key, List<KeyValuePair<string, byte[]>>? entries)
    {
        var prepare = new PrepareBeingLogged(this, batch, key, entries);
        (_preparesBeingLogged ??= []).Add(prepare);
        return prepare;
    }

    private bool HoldsPrepares => _pendingTx is { Count: > 0 } || _preparesBeingLogged is { Count: > 0 } || _shadowedSagas is { Count: > 0 }
        || _openElsewhere is { Count: > 0 };

    /// <summary>What the delete of one key has to record. Call as it is stamped, with no await between.</summary>
    private DeleteScope ScopeOfDelete(string key, HybridLogicalClock stamp)
    {
        if (IsOutlivedByCrdtRow(key, stamp))
            return new() { SparedKeys = [key] };
        if (!HoldsPrepares && _carriedPreparesUpTo is null)
            return DeleteScope.NoneOpen;
        return WithOpenBatches(new() { CarriedPreparesUpTo = CaptureCarriedPreparesUpTo() }, new() { Kind = MutationKind.Delete, Key = key });
    }

    /// <summary>
    /// Whether the key's CRDT row is newer than the delete, which then changes nothing. The delete
    /// got its stamp before it reached the leaf, and a change came in between. An opening reads the
    /// changes one by one and would remove the older ones, so the delete records that it left the key alone.
    /// </summary>
    private bool IsOutlivedByCrdtRow(string key, HybridLogicalClock stamp) =>
        IsCrdtRow(key) && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && row.Timestamp >= stamp;

    /// <summary>
    /// The same for a range delete that removes <paramref name="deleted"/>, in key order. A key
    /// may still lie here outside the declared span, so the bounds take in every deleted one.
    /// </summary>
    private DeleteScope ScopeOfRangeDelete(
        string startInclusive, string endExclusive, List<string> deleted, bool predicated, bool someOutlive, HybridLogicalClock stamp)
    {
        var (low, high) = (state.State.LowKeyInclusive, state.State.HighKeyExclusive);
        if (low is not null && string.CompareOrdinal(deleted[0], low) < 0)
            low = deleted[0];
        if (high is not null && string.CompareOrdinal(deleted[^1], high) >= 0)
            high = deleted[^1] + "\0";
        var scope = new DeleteScope { LowKeyInclusive = low, HighKeyExclusive = high, CarriedPreparesUpTo = CaptureCarriedPreparesUpTo() };
        if (HoldsPrepares)
        {
            scope = WithOpenBatches(scope, new()
            {
                Kind = MutationKind.DeleteRange,
                Key = startInclusive,
                EndExclusiveKey = endExclusive,
                MatchedKeys = predicated ? deleted : null,
            });
        }

        if (someOutlive)
        {
            string[] outliving = [.. deleted.Where(key => IsOutlivedByCrdtRow(key, stamp))];
            if (outliving.Length > 0)
                scope = scope with { SparedKeys = [.. scope.SparedKeys ?? [], .. outliving] };
        }

        return scope;
    }

    private DeleteScope WithOpenBatches(DeleteScope scope, in LatticeMutation delete)
    {
        HashSet<Guid>? batches = null;
        HashSet<string>? spared = null;
        var now = DateTimeOffset.UtcNow.UtcTicks;
        foreach (var (batch, prepared) in _pendingTx ?? [])
        {
            var deltas = _pendingTxDeltas?.GetValueOrDefault(batch);
            foreach (var key in prepared.Keys)
            {
                if (!scope.Covers(delete, key))
                    continue;
                if (deltas?.ContainsKey(key) == true)
                    (batches ??= []).Add(batch);
                else if (!HasLiveRow(key))
                    (spared ??= []).Add(key);
            }
        }

        foreach (var prepare in _preparesBeingLogged ?? [])
        {
            // Whether it carries a CRDT change is not known yet, so it is recorded both ways.
            foreach (var key in prepare.Keys)
            {
                if (!scope.Covers(delete, key))
                    continue;
                (batches ??= []).Add(prepare.Batch);
                if (!HasLiveRow(key))
                    (spared ??= []).Add(key);
            }
        }

        // Of a batch still open on the leaf the key came from, only the marker is here. What it
        // prepared arrives with its commit, after this delete.
        foreach (var (key, open) in _shadowedSagas ?? [])
        {
            if (!scope.Covers(delete, key))
                continue;
            (batches ??= []).UnionWith(open);
            if (!HasLiveRow(key))
                (spared ??= []).Add(key);
        }

        // Not by batch: one that has ended here since would bring back what it added to a counter.
        // A change that arrives later needs no name, since its record is read again and added then.
        foreach (var key in _openElsewhere?.Keys ?? Enumerable.Empty<string>())
        {
            if (scope.Covers(delete, key) && !HasLiveRow(key))
                (spared ??= []).Add(key);
        }

        return scope with { OpenBatches = batches?.ToArray(), SparedKeys = delete.Kind == MutationKind.Delete ? null : spared?.ToArray() };

        bool HasLiveRow(string key) => Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && !row.IsExpired(now);
    }

    /// <summary>
    /// Removes, with a replayed delete, what batches settled before it had prepared on its keys:
    /// their commits may be read later, and would bring the values back.
    /// </summary>
    private void CancelPreparesSettledBefore(in LatticeMutation delete, in LwwValue<byte[]> tombstone)
    {
        if (delete.DeleteScope is null || _pendingTx is not { Count: > 0 })
            return;

        foreach (var (batch, prepared) in _pendingTx)
        {
            foreach (var (key, value) in prepared)
            {
                if (WasSettledBefore(delete, batch, key, value))
                    CancelPrepare(batch, key, MarkedAsItsRow(key, delete, tombstone));
            }
        }
    }

    /// <summary>Whether the batch had been settled when the delete came, so that the delete removed what it had prepared.</summary>
    /// <remarks>
    /// The stamps say that a prepare came first only if this leaf stamped it itself, since the
    /// leaf's clock stood at the delete's stamp when it gave that out. One that came in with its
    /// stamp, from another leaf, shard or cluster, can lie below the delete and still have arrived
    /// after it. Of those the delete recorded which it had found.
    /// </remarks>
    private bool WasSettledBefore(in LatticeMutation delete, Guid batch, string key, in LwwValue<byte[]> prepared) =>
        prepared.Timestamp < delete.Timestamp && ((!prepared.IsMigrated && IsPrepareStampOriginal(batch, key)) || WasTakenInBefore(delete, batch, key))
        && delete.DeleteScope!.Covers(delete, key) && DeclaresKey(key)
        && (!IsOtherShards(delete) || IsPrepareOfOtherShards(batch, key))
        && !(IsCrdtChange(batch, key) && delete.DeleteScope.OpenBatches?.AsSpan().Contains(batch) == true);

    private bool IsCrdtChange(Guid batch, string key) =>
        _pendingTxDeltas?.TryGetValue(batch, out var deltas) == true && deltas.ContainsKey(key);

    private void CancelPrepare(Guid batch, string key, in LwwValue<byte[]> tombstone)
    {
        // The row takes the delete's stamp, so a plain value loses to it at the commit. A CRDT
        // change would be added with a new stamp; without its delta it is a plain value with an
        // old one.
        MergeIntoProjection(key, tombstone);
        NoteBatchSettledKey(batch, key);
        if (_pendingTxDeltas?.TryGetValue(batch, out var deltas) == true && deltas.Remove(key))
            SettleReplayWorkOfPrepare(batch, key);
    }

    /// <summary>
    /// Counts the recorded prepare as applied, in the turn that cancelled it: a snapshot taken from
    /// here on holds that, and must not name the prepare as missing, or an interrupted opening
    /// would take it from the leaf's row again.
    /// </summary>
    private void SettleReplayWorkOfPrepare(Guid batch, string key)
    {
        for (var i = (state.State.UnresolvedReplayWork?.Count ?? 0) - 1; i >= 0; i--)
        {
            var entry = state.State.UnresolvedReplayWork![i];
            if (entry.Mutation.IsPrepared && entry.Mutation.TransactionId == batch && entry.Mutation.Key == key)
                ResolveUnresolvedReplayWork(entry.Partition, entry.Offset);
        }
    }

    private bool IsCrdtTree => ResolveMergeMode() != LatticeMergeMode.LwwRegister;

    /// <summary>
    /// Whether the key holds a CRDT value. A tree declared for one refuses a caller's delete, so
    /// the rows that are deleted are mostly in trees that declare nothing.
    /// </summary>
    private bool IsCrdtRow(string key) =>
        Cache.GetMergeMode(key) is { } mode ? mode != LatticeMergeMode.LwwRegister : IsCrdtTree;

    /// <summary>
    /// How many of its commits the leaf holds back in the partition read last. A commit's record
    /// can lie below a delete's that the leaf applied first, and a CRDT change has to be added after
    /// that delete. The two were in flight at the same time, so few of this leaf's commits lie
    /// between them. Holding every commit would keep them, with their prepares, in the leaf's row
    /// until the end, and an opening that is cut off again and again would stop getting further.
    /// </summary>
    private const int RecentCommitsHeld = 64;

    /// <summary>Holds a commit back, behind those an interrupted opening had left in the leaf's row.</summary>
    private static void HoldRecentCommit(List<DeferredTerminal> recent, in DeferredTerminal commit, List<DeferredTerminal> held)
    {
        if (recent.Count == 0)
        {
            var partition = commit.Partition;
            recent.AddRange(held.Where(t => t.Partition == partition && t.Mutation.Kind == MutationKind.TxCommit));
            held.RemoveAll(t => t.Partition == partition && t.Mutation.Kind == MutationKind.TxCommit);
        }

        recent.Add(commit);
    }

    private async Task ApplyOldestHeldCommitAsync(
        List<DeferredTerminal> recent, List<DeferredTerminal> held, DeferredOffsetLedger deferredOffsets)
    {
        var commit = recent[0];
        recent.RemoveAt(0);
        SettleHeldRangeDeletesFor(commit.Mutation.TransactionId, held);
        using (LatticeApplyOffsetContext.BeginScope(commit.Partition, commit.Offset))
            await ApplyReplayMutationAsync(commit.Mutation);
        deferredOffsets.Resolve(commit.Partition, commit.Offset);
        ResolveUnresolvedReplayWork(commit.Partition, commit.Offset);
    }

    /// <summary>
    /// Settles the range deletes still held back on the keys of a batch whose commit is about to be
    /// applied, so that the order between the two is right although the deletes come later. What
    /// the batch then leaves in a row, such a delete must not remove.
    /// </summary>
    private void SettleHeldRangeDeletesFor(Guid batch, List<DeferredTerminal> held)
    {
        if (_pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;

        for (var i = 0; i < held.Count; i++)
        {
            var delete = held[i].Mutation;
            if (!IsScoped(delete))
                continue;

            List<string>? spared = null;
            _appliesOtherShardsRecord = IsOtherShards(delete);
            var tombstone = LwwValue<byte[]>.Tombstone(delete.Timestamp) with
            {
                OriginClusterId = RowOrigin(delete.OriginClusterId),
                VectorClock = delete.VectorClock,
            };
            foreach (var (key, value) in prepared!)
            {
                var isChange = IsCrdtChange(batch, key);
                if (!delete.DeleteScope!.Covers(delete, key) || (!isChange && value.Timestamp >= delete.Timestamp))
                    continue;

                var hasRow = Cache.TryPeekRow(key, out var row, out _);
                if (_appliesOtherShardsRecord && (hasRow ? IsOutOfReach(delete, key) : !IsPrepareOfOtherShards(batch, key)))
                    continue;
                if (WasSettledBefore(delete, batch, key, value))
                    CancelPrepare(batch, key, MarkedAsItsRow(key, delete, tombstone));
                else if (isChange ? !hasRow || row.Timestamp < delete.Timestamp : hasRow && !row.IsTombstone)
                    MergeIntoProjection(key, MarkedAsItsRow(key, delete, tombstone));
                else if (!isChange)
                    (spared ??= []).Add(key);
            }

            _appliesOtherShardsRecord = false;
            if (spared is not null)
                SpareFromHeldDelete(held, i, spared);
        }
    }

    /// <summary>The held range delete leaves these keys alone, also after an interruption.</summary>
    private void SpareFromHeldDelete(List<DeferredTerminal> held, int index, List<string> keys)
    {
        var (partition, offset) = (held[index].Partition, held[index].Offset);
        var delete = held[index].Mutation;
        var scope = delete.DeleteScope!;
        delete = delete with { DeleteScope = scope with { SparedKeys = [.. scope.SparedKeys ?? [], .. keys] } };
        held[index] = new DeferredTerminal(partition, offset, delete);
        var work = state.State.UnresolvedReplayWork;
        for (var i = 0; i < (work?.Count ?? 0); i++)
        {
            if (work![i].Partition == partition && work[i].Offset == offset)
                work[i] = work[i] with { Mutation = delete };
        }
    }

    /// <summary>The order pass 2 applies the held-back records in: range deletes that say what they left alone first.</summary>
    private static List<DeferredTerminal> InApplyOrder(List<DeferredTerminal> held) =>
        held.Exists(static t => IsScoped(t.Mutation))
            ? [.. held.Where(static t => IsScoped(t.Mutation)), .. held.Where(static t => !IsScoped(t.Mutation))]
            : held;

    private static bool IsScoped(in LatticeMutation mutation) => mutation.DeleteScope is not null;
}
