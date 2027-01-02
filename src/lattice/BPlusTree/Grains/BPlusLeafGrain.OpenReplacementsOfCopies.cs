using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A row that is copied to another shard or tree while a batch is open that deletes its key or writes it as a plain value (issue #7131). The row can hold amounts from before the batch and from after it, and
/// its stamp says neither. The leaf it comes from knows (<see cref="ChangesBeside"/>), and tells it with the row, as one that divides tells the new leaf.
/// </summary>
/// <remarks>What is told belongs to that one row. It counts here only if the row that is stored is that row; otherwise the stamps decide, as before.</remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>What a copy of <paramref name="key"/> says. Call in the turn that reads the row. Without an open batch it costs one look.</summary>
    private BatchOpenElsewhere[]? OpenReplacementsToName(string key)
    {
        if (MayBeReplicated || (!HoldsPrepares && _replacementsOpenElsewhere is not { Count: > 0 }) || OpenReplacementsOf(key) is not { Count: > 0 } open)
            return null;
        List<BatchOpenElsewhere> told = [];
        foreach (var (batch, prepared) in open)
        {
            if (string.IsNullOrEmpty(prepared.OriginClusterId) && !IsTerminalWitnessed(batch, key))
                told.Add(OnOlderRow(Described(key, batch, null, moves: true)));
        }

        // With very many every page and record of the key would name them all. The stamps decide then, as for changes (MaxOpenChangesNamed).
        return told.Count is 0 or > MaxOpenChangesNamed ? null : WithinLimit(told, MaxRecordBytesWithWhatStays);
    }

    /// <summary>A row with an older stamp than the prepare holds nothing that came after it. That is said too, so that what comes later can be told from it.</summary>
    private BatchOpenElsewhere OnOlderRow(in BatchOpenElsewhere told) =>
        told.OnRow is null && Cache.TryPeekRow(told.Key, out var row, out _) && row.Timestamp < told.ReplacesAt ? told with { OnRow = InItsPlace(told.Key, row).Timestamp } : told;

    private Dictionary<string, BatchOpenElsewhere[]>? OpenReplacementsToName(IEnumerable<string> keys)
    {
        if (MayBeReplicated || (!HoldsPrepares && _replacementsOpenElsewhere is not { Count: > 0 }))
            return null;
        Dictionary<string, BatchOpenElsewhere[]>? named = null;
        foreach (var key in keys)
        {
            if (OpenReplacementsToName(key) is { } open)
                (named ??= new(StringComparer.Ordinal))[key] = open;
        }

        return named;
    }

    /// <summary>Whether the batch is open here with the very prepare that the copy speaks of. A sweep brings that before the page.</summary>
    private bool IsOpenHere(in BatchOpenElsewhere told) =>
        told.ReplacesAt is { } at && OpenReplacementOf(told.Batch, told.Key) is { } prepared && prepared.Timestamp == at;

    /// <summary>
    /// Whether the batch has been committed and is over here for the key: that is recorded. One that was aborted leaves the row as it is. A leaf that has opened may only have
    /// the batch's very delete. A sweep does not bring the prepare of a value that a newer row is over, so that it is not here does not say it.
    /// </summary>
    private bool IsOverHere(in BatchOpenElsewhere told) => !IsOpenHere(told) && _abortedBatches?.Contains(told.Batch) != true
        && (IsTerminalWitnessed(told.Batch, told.Key) || _backstoppedTerminals?.GetValueOrDefault(told.Batch)?.Contains(told.Key) == true
            || (told.DeletedAt is { } deletedAt && RemovedHere(told.Key) == deletedAt));

    /// <summary>Whether nothing of the batch has come here for the key, nor an end of it for another key that may have had this one's part with it.</summary>
    private bool IsNotKnownHere(in BatchOpenElsewhere told) => !IsOpenHere(told) && !IsTerminalWitnessed(told.Batch, told.Key)
        && (_pendingTx?.GetValueOrDefault(told.Batch)?.ContainsKey(told.Key) != true || IsPrepareOfOtherShards(told.Batch, told.Key)) && _recentlyTerminal?.Contains(told.Batch) != true;

    /// <summary>An open batch that this leaf knows from a copied row alone. Its end brings the value here, or says that it is a delete, and takes the note away.</summary>
    private void NoteToldByCopy(in BatchOpenElsewhere told)
    {
        if (told.ReplacesAt is not { } at || !IsNotKnownHere(told))
            return;
        (_replacementsOpenElsewhere ??= new())[(told.Batch, told.Key)] = at;
        if (told.DeletedAt is { } deletedAt)
            (_preparesOpenElsewhere ??= [])[(told.Batch, told.Key)] = (deletedAt, true);
        NoteValueOrdersTold([told]);
    }

    /// <summary>The keys that a copied row has told this leaf the batch replaces.</summary>
    private string[] ToldKeysOf(Guid batch) =>
        _replacementsOpenElsewhere is { Count: > 0 } told ? Array.ConvertAll(told.Of(batch), static one => one.Key) : [];

    /// <summary>
    /// The end of a batch leaves out keys that have a newer row where it was prepared (<see cref="LatticeTerminalReplacedContext"/>). What it replaced stays gone. But an older change that ended after that row
    /// was written lies on it here, and goes now, as it does there. One that is still open does not count any more.
    /// </summary>
    /// <param name="batch">The batch.</param>
    /// <param name="isWhole">Whether the end names no key, as it is told to the other shards of a resized tree. It is the end for all keys then, and nothing more comes.</param>
    private void EndToldReplacements(Guid batch, bool isWhole)
    {
        foreach (var key in isWhole ? ToldKeysOf(batch) : LatticeTerminalReplacedContext.Current ?? [])
        {
            if (_replacementsOpenElsewhere?.TryGetValue((batch, key), out var at) != true || ReplacementElsewhere(batch, key, at) is not { } replaces)
                continue;
            var beside = ChangesMadeBeside(batch, key, replaces);
            if (beside is { LaterUnder: not null })
                TakeOlderChangesOut(key, at, beside);
            else if (isWhole && replaces.IsTombstone && beside is not null)
                DeleteWhatCameBefore(key, replaces, isOtherShards: false, beside, batch);
            var removes = (replaces.IsTombstone || GoesByPrepares(batch, key)) && HasOpenChangeBefore(key, replaces);
            CancelChangesUnder(batch, key, replaces);
            if (removes)
                TellRowAgain(key);
            ForgetBatchOpenElsewhere(batch, key);
            _changesBeside?.Remove((batch, key));
        }
    }

    /// <summary>Whether a change is open here that the end of a value or delete, <paramref name="replacing"/>, removes.</summary>
    private bool HasOpenChangeBefore(string key, in LwwValue<byte[]> replacing)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (IsCrdtChange(batch, key) && _pendingTx?.GetValueOrDefault(batch)?.TryGetValue(key, out var change) == true && IsBeforeBatchDelete(batch, key, change, replacing))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Has the row of a delete or plain value logged once more, with the changes that are open still. The log has the prepare of one that was just removed, and its end will come, but nothing here says what removed
    /// it: the end of the batch that did only names the key as left out, or brings a value that the leaf had carried out before.
    /// </summary>
    private void TellRowAgain(string key)
    {
        if (_rowsToTell?.Exists(row => row.Key == key) == true || !Cache.TryPeekRow(key, out var row, out _))
            return;
        // A plain value too says up to where prepares were taken in here: the change that it removed can have been passed on, and its stamp alone does not tell that it was here before.
        if (row.IsTombstone || !IsCrdtRow(key) || HasReplacedWhatIsOlder(key, row))
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, row, LatticeMergeMode.LwwRegister, delete: null) with { DeleteScope = ScopeOfDelete(key, row.Timestamp) });
    }

    /// <summary>
    /// An opening reads the end of a <paramref name="batch"/> of which this leaf has only what a copied row told it: the prepare is in the log of another shard or tree. The older changes that are still open go with what
    /// it replaced, as they did when the end came.
    /// </summary>
    private void CancelChangesUnderToldReplacements(Guid batch)
    {
        if (_replayBarrierSatisfied)
            return;
        foreach (var key in ToldKeysOf(batch))
        {
            if (ReplacementElsewhere(batch, key, _replacementsOpenElsewhere![(batch, key)]) is { } replaces)
                CancelChangesUnder(batch, key, replaces);
        }
    }

    /// <summary>A <paramref name="batch"/> has ended, and its delete or value took out what older batches had changed.</summary>
    private void CancelChangesUnder(Guid batch, string key, in LwwValue<byte[]> replaces)
    {
        if (replaces.IsTombstone || GoesByPrepares(batch, key))
            CancelOlderChanges(key, replaces, isOtherShards: false);
    }

    /// <summary>
    /// For a value or delete that this leaf hears of only now, while no page has come yet: if all that is in the row is what other batches have added here, it is known what of it came after the
    /// <paramref name="preparedAt">prepare</paramref>. <see langword="null"/> if there is more in it.
    /// </summary>
    private ChangesBeside? BesideEndedChanges(Guid batch, string key, HybridLogicalClock preparedAt)
    {
        if (MayBeReplicated || _endedSinceCopy?.TryGetValue(key, out var since) != true || since.Copy.Stamp != default || RowNow(key) is not { } row || since.Row != row.Stamp || NotedDeleteUnder(key) > preparedAt)
            return null;
        var beside = new ChangesBeside(batch, preparedAt) { HoldsOlder = since.Changes.Any(change => change.PreparedAt < preparedAt), Row = row };
        beside.Changes.AddRange(since.Changes.Where(change => change.PreparedAt > preparedAt).Select(static change => (change.Delta, change.Kind, 0L)));
        return beside;
    }

    /// <summary>What this leaf knows itself of the open batches on <paramref name="key"/>, for the row that a copy is about to replace.</summary>
    private List<ChangesBeside>? ListsBeforeCopy(string key, in SplitTransferScope.Notes notes)
    {
        if (MayBeReplicated || notes.OpenReplacements?.GetValueOrDefault(key) is not { } told)
            return null;
        List<ChangesBeside>? mine = null;
        foreach (var one in told)
        {
            if (one.ReplacesAt is { } at && IsNotKnownHere(one) && BesideEndedChanges(one.Batch, key, at) is { } beside)
                (mine ??= []).Add(beside);
        }

        foreach (var (batch, prepared) in OpenReplacementsOf(key) ?? [])
        {
            if (ListOf(batch, key, prepared) is { } known)
                (mine ??= []).Add(known);
        }

        return mine;
    }

    /// <summary>
    /// The row of the copy is stored. If it is the one that was <paramref name="sent"/>, what was told of it counts. If it was joined with the row that was here, both have to say the same of what lies under it,
    /// and what was added is joined too. A batch that only one of them knows is left to the stamps.
    /// </summary>
    private void AdoptOpenReplacements(string key, in LwwValue<byte[]> sent, HybridLogicalClock? before, List<ChangesBeside>? mine, in SplitTransferScope.Notes notes)
    {
        if (notes.OpenReplacements?.GetValueOrDefault(key) is not { } told || RowNow(key) is not { } row)
            return;
        var kind = notes.KindOf(key) ?? Cache.GetMergeMode(key);
        var isSent = row.Value is not null && sent.Value is not null && (row.Value.AsSpan().SequenceEqual(sent.Value) || IsAllIn(key, kind, row.Value, sent.Value));
        foreach (var one in told)
        {
            NoteToldByCopy(one);
            if (!IsOpenHere(one))
                continue;
            var own = mine?.Find(known => known.Batch == one.Batch);
            if (row.Stamp > sent.Timestamp && row.Stamp == before && (isSent || !IsCrdtRow(key)))
            {
                // The page is late and has changed nothing: a newer write is here, which can have the same value. What is known of that one stays, or it is left to the stamps.
                if (own is not null)
                {
                    own.Row = row;
                    (_changesBeside ??= [])[(one.Batch, key)] = own;
                }

                continue;
            }

            var stays = isSent ? one : JoinedWith(one, own, kind);
            AdoptWhatStays(stays is { OnRow: not null } known ? known with { OnRow = row.Stamp } : one with { OnRow = null }, row);
        }
    }

    /// <summary>Whether <paramref name="state"/> adds nothing to <paramref name="other"/>. Their bytes can differ all the same, as they depend on the order in which the amounts came.</summary>
    private bool IsAllIn(string key, LatticeMergeMode? kind, byte[] state, byte[] other) =>
        kind is { } known and not LatticeMergeMode.LwwRegister && RequireShape(key, known) is var shape && JoinedStates(shape, other, state).AsSpan().SequenceEqual(JoinedStates(shape, other, other));

    private BatchOpenElsewhere? JoinedWith(in BatchOpenElsewhere told, ChangesBeside? mine, LatticeMergeMode? kind)
    {
        if (told.OnRow is null || mine is null || mine.LaterUnder?.Timestamp != told.Under?.Timestamp || LeftBy(mine, told.Key, null, told.OnRow.Value) is not { } own)
            return null;
        if (own.Added is not { } here || told.Added is not { } there)
            return told with { Added = own.Added ?? told.Added, AddedAs = own.AddedAs ?? told.AddedAs, HoldsOlder = told.HoldsOlder || own.HoldsOlder };
        if ((kind ?? told.AddedAs ?? own.AddedAs) is not { } known)
            return null;
        var added = here with { Value = JoinedStates(RequireShape(told.Key, known), here.Value!, there.Value!), ExpiresAtTicks = Math.Max(here.ExpiresAtTicks, there.ExpiresAtTicks) };
        return told with { Added = added, AddedAs = known, HoldsOlder = told.HoldsOlder || own.HoldsOlder };
    }

    /// <summary>
    /// The record of a copied row says it too. An opening and a backup read it there. If the row is joined with the one that is here, it says what this leaf notes then (<see cref="AdoptOpenReplacements"/>).
    /// A copied delete that says nothing of what is open goes by its stamp alone, and is left so.
    /// </summary>
    private WalRecord WithToldReplacements(in WalRecord record, in LwwValue<byte[]> sent, in SplitTransferScope.Notes notes)
    {
        var told = notes.OpenReplacements?.GetValueOrDefault(record.Key) ?? [];
        if ((told.Length == 0 && (_changesBeside is not { Count: > 0 } || !notes.SaysWhatIsOpen(record.Key))) || record.IsTombstone != sent.IsTombstone || record is { IsTombstone: true, DeleteScope: null })
            return record;
        var (key, stamp, kind) = (record.Key, record.Timestamp, notes.KindOf(record.Key) ?? Cache.GetMergeMode(record.Key));
        var isTheSame = (record.Value ?? []).AsSpan().SequenceEqual(sent.Value ?? []);
        var isSent = isTheSame || (record.Value is { } value && sent.Value is { } sentValue && IsAllIn(key, kind, value, sentValue));
        // A late page that has changed nothing: what is known of the row that is here stays.
        var isLate = stamp > sent.Timestamp && RowNow(key)?.Stamp == stamp && (isSent || !IsCrdtRow(key));
        var mine = isTheSame && !isLate ? null : ListsBeforeCopy(key, notes);
        BatchOpenElsewhere[] open = [.. told.Where(one => IsOpenHere(one) || IsNotKnownHere(one)).Select(one => Said(one, mine?.Find(known => known.Batch == one.Batch)))
            .OfType<BatchOpenElsewhere>().Select(one => one.OnRow is null ? one : one with { OnRow = stamp })];
        // A page that leaves the row as it is can have been read before a batch was prepared, and does not name it then. Only this leaf knows what came after that prepare, and an opening reads it here or not at all (issue #7131).
        BatchOpenElsewhere[] unnamed = stamp > sent.Timestamp && RowNow(key) is { } now && now.Stamp == stamp && (record.Value ?? []).AsSpan().SequenceEqual(now.Value ?? [])
            ? [.. (OpenReplacementsOf(key) ?? []).Where(own => !Array.Exists(told, one => one.Batch == own.Batch))
                .Select(own => ListOf(own.Batch, key, own.Prepared) is { } known ? LeftBy(known, key, null, stamp) : null).OfType<BatchOpenElsewhere>()]
            : [];
        // A record has to fit into one append with all it says.
        var left = MaxRecordBytesWithWhatStays - (record.Value?.Length ?? 0);
        var said = WithinLimit([.. open], left)!;
        if (unnamed.Length > 0)
        {
            // With a scope the record also says which changes are open: an opening takes one that it does not name for over. A page names few batches, but very many can be open here.
            var scope = record.DeleteScope ?? WithNamedOpen(ScopeOfOpenBatches(key), key, notes);
            var own = Fitting([.. unnamed], left - said.Sum(BytesOf) - (BytesOfOpenBatch * (scope.OpenBatches?.Length ?? 0)));
            if (own.Length > 0)
                return record with { DeleteScope = scope with { WhatStays = [.. said, .. own] } };
        }

        return said.Length == 0 ? record : record with { DeleteScope = (record.DeleteScope ?? new()) with { WhatStays = said } };

        BatchOpenElsewhere? Said(in BatchOpenElsewhere one, ChangesBeside? own) =>
            !isLate ? isSent ? one : JoinedWith(one, own, kind) ?? one with { OnRow = null }
            : own is not null && LeftBy(own, key, null, stamp) is { } left ? one with { Under = left.Under, OnRow = stamp, Added = left.Added, AddedAs = left.AddedAs, HoldsOlder = left.HoldsOlder }
            : null;
    }

    /// <summary>
    /// The keys whose row stands on a delete that only a passed-on change has named. The next page of the key is logged, also if it is the very row: it says which batches were open at that delete, and the log says it nowhere else.
    /// </summary>
    private HashSet<string>? _deletesFromPassedOnChanges;

    /// <summary>
    /// The last value or delete of each key that a batch's end has stored above its prepare's stamp, for a page that still has to come. An opening finds it in the log. One entry for a key is enough, since only
    /// the newest counts, and it goes with the row (<see cref="RemoveEntry"/>), so there are never more than the leaf has keys.
    /// </summary>
    private Dictionary<string, (Guid Batch, HybridLogicalClock Raised)>? _raisedByEnds;

    internal int RaisedByEndsForTest => _raisedByEnds?.Count ?? 0;

    private void NoteRaisedByEnd(Guid batch, string key, HybridLogicalClock raised)
    {
        if (batch != default && !MayBeReplicated)
            (_raisedByEnds ??= new(StringComparer.Ordinal))[key] = (batch, raised);
    }

    /// <summary>The same from the log, which has no other word of what the end has done here. The record of such a row names the batch, but is neither its prepare nor what its end has brought, and it says what it stands on or what is open.</summary>
    private void NoteRaisedByEnd(in LatticeMutation left)
    {
        if (left.TransactionId == default || left is not { IsPrepared: false, IsBackstop: false, IsMerge: false, JoinedAs: null, Delta: null } || left is { KnowsDeletes: false, DeleteScope: null } || IsOtherShards(left))
            return;
        NoteRaisedByEnd(left.TransactionId, left.Key, left.Timestamp);
        RecordTerminalWitness(left.TransactionId, left.Key);
    }

    /// <summary>
    /// The delete or plain value under the row, for a shard root that asks whether it is newer than a batch's prepare. Not one that a batch's end has stored above its prepare's stamp: an end that is told again would find
    /// its own value newer than itself. A tree that declares its kind does not note which those are.
    /// </summary>
    private HybridLogicalClock? ReplacedUnder(string key) =>
        NotedDeleteUnder(key) is not { } noted || MayBeReplicated || (_raisedByEnds?.TryGetValue(key, out var by) == true && by.Raised == noted) ? null : noted;

    /// <summary>The stamp under which the batch's value or delete was stored here, if the row still stands on just that.</summary>
    private HybridLogicalClock? StandsHereOn(Guid batch, string key) =>
        _raisedByEnds?.TryGetValue(key, out var by) == true && by.Batch == batch && (NotedDeleteUnder(key) == by.Raised || (Cache.TryPeekRow(key, out var row, out _) && row.Timestamp == by.Raised)) ? by.Raised : null;

    /// <summary>
    /// Call before the leaf names what is open on the keys that <paramref name="isCopied"/>. A batch that it knows from a copied row alone can be over although no end of it comes here any more: the end was here before
    /// the row, and the leaf has opened since. The registry knows, or has forgotten it. Asked only if there is such a note.
    /// </summary>
    private async Task ForgetToldBatchesThatAreOverAsync(Func<string, bool> isCopied)
    {
        if (_replacementsOpenElsewhere is not { Count: > 0 } told || LatticeRegistrySnapshotContext.IsUnavailable)
            return;
        List<Guid> batches = [.. told.Keys.Where(one => isCopied(one.Key)).Select(static one => one.Batch).Distinct()];
        if (batches.Count == 0 || await GetRegistryTreeIdAsync() is not { } registryTreeId)
            return;
        foreach (var (batch, status) in await GetBatchStatusesForSettlementAsync(registryTreeId, batches))
        {
            if (status is not (TxStatus.Aborted or TxStatus.Indeterminate))
                continue;
            ForgetBatchOpenElsewhere(batch);
            ForgetChangesBeside(batch);
        }
    }

    /// <summary>
    /// A batch that a copied row names as open has ended here since the row was read. The row is taken as the batch leaves it: what was added since its prepare, on what lies under that. The batch's own value is
    /// here already, or a delete.
    /// </summary>
    private Dictionary<string, LwwValue<byte[]>> AsLeftByEndedReplacements(Dictionary<string, LwwValue<byte[]>> entries, ref SplitTransferScope.Notes notes)
    {
        if (notes.OpenReplacements is not { } told || MayBeReplicated)
            return entries;
        Dictionary<string, LwwValue<byte[]>>? changed = null;
        Dictionary<string, HybridLogicalClock>? deletes = null;
        foreach (var (key, open) in told)
        {
            if (!entries.TryGetValue(key, out var sent) || sent.IsTombstone)
                continue;
            BatchOpenElsewhere? last = null;
            foreach (var one in open)
            {
                if (one is { OnRow: not null, ReplacesAt: not null } && IsOverHere(one) && (last is null || one.ReplacesAt > last.Value.ReplacesAt))
                    last = one;
            }

            if (last is not { } ended)
                continue;
            var under = ended.Under is { IsTombstone: false } later ? later.Value : null;
            var kind = notes.KindOf(key) ?? ended.AddedAs;
            var value = ended.Added?.Value is not { } added ? under : under is null || kind is null ? added : JoinedStates(RequireShape(key, kind.Value), under, added);
            changed ??= new(entries, StringComparer.Ordinal);
            if (ended is { Under: null, DeletedAt: null })
            {
                // The batch's value is here, with the stamp of its prepare or a newer one. What was added to it is joined with it.
                if (value is null)
                {
                    changed.Remove(key);
                    continue;
                }

                if (StandsHereOn(ended.Batch, key) is not { } raised)
                {
                    changed[key] = sent with { Value = value };
                    continue;
                }

                NoteReplacedAt(key, raised, ended.ReplacesAt!.Value);
                changed[key] = StandingOn(sent, value, raised);
                (deletes ??= new(notes.DeletesUnderRows ?? [], StringComparer.Ordinal))[key] = raised;
                continue;
            }

            var removed = ended.Under?.Timestamp ?? StandsHereOn(ended.Batch, key) ?? ended.ReplacesAt!.Value;
            if (ended.Under is null)
                NoteReplacedAt(key, removed, ended.ReplacesAt!.Value);
            changed[key] = value is null ? LwwValue<byte[]>.Tombstone(removed) with { IsMigrated = sent.IsMigrated } : StandingOn(sent, value, removed);
            if (value is not null)
                (deletes ??= new(notes.DeletesUnderRows ?? [], StringComparer.Ordinal))[key] = removed;
        }

        if (deletes is not null)
            notes = notes with { DeletesUnderRows = deletes };
        return changed ?? entries;

        static LwwValue<byte[]> StandingOn(in LwwValue<byte[]> sent, byte[] value, HybridLogicalClock delete) =>
            sent with { Value = value, Timestamp = sent.Timestamp > delete ? sent.Timestamp : TreeShardConsolidationGrain.JustAbove(delete) };
    }
}
