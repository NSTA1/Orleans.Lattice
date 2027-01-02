using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A shard splits, or a tree is resized, while atomic batches change its counters, sets and maps (issue #7131). The copy of a row says which batches
/// are open on the key where it comes from. The leaf that gets it can hold more of them as open: a batch is decided, the key is deleted or written,
/// and the batch's end is still on its way. The leaf the copy comes from had settled that batch first. Without its word this one would add the change
/// on top when the end arrives.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>More open changes of one key than this are not named. The copy says nothing about them then, as one of v10.6.0.</summary>
    internal const int MaxOpenChangesNamed = 64;

    private static readonly Guid[] NoOpenChanges = [];

    /// <summary>Whether a copy can meet a batch's change here at all: decided without looking at the rows, since nearly none does.</summary>
    private bool MayMeetChanges(in SplitTransferScope.Notes notes) => HoldsPrepares || _endedSinceCopy is { Count: > 0 } || notes.OpenChanges is { Count: > 0 }
        || (notes.OpenChanges is null && _terminalWitness is { Count: > 0 });

    /// <summary>What a copy of <paramref name="key"/> says (see <see cref="LwwEntry.OpenChanges"/>). Call in the turn that reads the row.</summary>
    private Guid[]? OpenChangesToName(string key)
    {
        if (!HasOpenChangeOf(key))
            return NoOpenChanges;
        var open = WithOpenBatches(DeleteScope.NoneOpen, new HashSet<string> { key }, []).OpenBatches ?? NoOpenChanges;
        // Of one that is open on the leaf this one came from it may only know that it deletes the key or writes it. A sweep marks every batch it hands on, also one whose prepare says that:
        // named as a change it would never come, and the key could not be read where the copy goes.
        open = Array.FindAll(open, batch => _replacementsOpenElsewhere?.ContainsKey((batch, key)) != true && IsKnownChange(batch, key)
            && PreparedReplacement(batch, key) is null);
        return open.Length <= MaxOpenChangesNamed ? open : null;
    }

    /// <summary>The same for the rows of a page. Nearly always there is no open change, and then the page says just that.</summary>
    private Dictionary<string, Guid[]?> OpenChangesToName(IEnumerable<string> keys)
    {
        Dictionary<string, Guid[]?> named = [];
        if (!HoldsPrepares)
            return named;
        foreach (var key in keys)
        {
            var open = OpenChangesToName(key);
            if (open is not { Length: 0 })
                named[key] = open;
        }

        return named;
    }

    /// <summary>The batches the copy of <paramref name="key"/> names; <see langword="null"/> if it does not say.</summary>
    private static Guid[]? NamedOpen(string key, in SplitTransferScope.Notes notes) =>
        notes.OpenChanges is not { } open ? null : open.TryGetValue(key, out var named) ? named : NoOpenChanges;

    /// <summary>
    /// Notes the batches that a copy of <paramref name="key"/> names and that this leaf has not heard of. They come after what the copy says was deleted or written,
    /// also one that is decided by the time it is passed on: without the note it would be taken for one that was over before. Not one that is over for this key (<see cref="IsHereOrOver"/>): nothing would
    /// remove the note any more, and reads would wait for it. If the copy says when they were prepared, a delete or value of a batch that was prepared later removes them.
    /// </summary>
    private void MarkOpenWhereItComesFrom(string key, HybridLogicalClock copiedAt, HybridLogicalClock? removed, in SplitTransferScope.Notes notes)
    {
        foreach (var batch in NamedOpen(key, notes) ?? [])
        {
            var preparedAt = notes.OpenChangePreparedAt(key, batch);
            if (!IsHereOrOver(batch, key, preparedAt ?? copiedAt, removed))
                AddOpenElsewhere(key, batch, preparedAt, copiedAt);
        }
    }

    /// <summary>
    /// Whether a batch that a copy of <paramref name="key"/> names as open need not be noted: its prepare is here, or it is over for this key. Only two things say that it is over: what this leaf has recorded
    /// for the batch and this very key, and a delete that came here from where the copy comes from, is newer than what the copy knows of, and did not name the batch. That an end of the batch
    /// has been here says nothing: it comes in parts, one for each key when a sweep finds the batch decided, and the part for this key can still be on its way.
    /// </summary>
    /// <param name="batch">The batch.</param>
    /// <param name="key">The key.</param>
    /// <param name="openedBy">When the batch was prepared at the latest.</param>
    /// <param name="removed">Up to where the copy knows of what was deleted or written.</param>
    private bool IsHereOrOver(Guid batch, string key, HybridLogicalClock openedBy, HybridLogicalClock? removed) =>
        _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) == true || IsTerminalWitnessed(batch, key)
        || (RemovedHere(key) is { } newer && openedBy < newer && !(removed >= newer) && _openElsewhere?.GetValueOrDefault(key)?.Contains(batch) != true);

    /// <summary>What a part of a committed batch's end brings to a leaf that has none of its keys. Without values at all it would be the whole end.</summary>
    internal static readonly IReadOnlyDictionary<string, byte[]> NoValues = new Dictionary<string, byte[]>();

    /// <summary>Whether a committed end says of no key what became of it. A delete whose placeholder should be among the values, and is not, does not count.</summary>
    internal static bool SaysNoKeys(IReadOnlyDictionary<string, byte[]>? values) =>
        values is null && LatticeTerminalDeleteContext.Current?.Values.Any(static hasPlaceholder => !hasPlaceholder) != true;

    /// <summary>The keys that an end of the batch brings or leaves out as replaced, or that have its prepare here, as far as this leaf has the batch noted as open elsewhere for them. Nearly always none.</summary>
    private List<string>? NamedKeysOf(Guid batch, Dictionary<string, LwwValue<byte[]>>? bucket, IReadOnlyDictionary<string, byte[]>? values)
    {
        var leftOut = LatticeTerminalReplacedContext.Current;
        if (leftOut is null && _openElsewhere is not { Count: > 0 } && _shadowedSagas is not { Count: > 0 } && _replacementsOpenElsewhere is not { Count: > 0 })
            return null;
        List<string>? named = null;
        foreach (var key in (bucket?.Keys ?? Enumerable.Empty<string>()).Union(values?.Keys ?? []).Union(LatticeTerminalDeleteContext.Current?.Keys ?? Enumerable.Empty<string>())
            .Union(leftOut ?? (SaysNoKeys(values) ? ToldKeysOf(batch) : [])))
        {
            if ((TryGetShadowedSagas(key, out var open) && open.Contains(batch)) || _replacementsOpenElsewhere?.ContainsKey((batch, key)) == true
                // A page that was read before can still come, and names the batch as open.
                || (leftOut?.Contains(key) == true && DeclaresKey(key)))
                (named ??= []).Add(key);
        }

        return named;
    }

    /// <summary>The newest delete that this leaf's row is or stands on.</summary>
    private HybridLogicalClock? RemovedHere(string key) =>
        Cache.TryPeekRow(key, out var row, out _) && row.IsTombstone ? row.Timestamp : NotedDeleteUnder(key);

    /// <summary>
    /// The same from the log, for a copied delete or plain value: the leaf that logged it knew the batches. Not for one whose end has been read already, as it can lie
    /// in another part of the log, nor from a record that is older than any batch can be open. What an earlier copy named and this one does not is over (<see cref="SettledWhereItComesFrom"/>).
    /// </summary>
    private void NoteBatchesNamedByCopy(in LatticeMutation copy)
    {
        if (copy is not { IsMerge: true, IsPrepared: false, DeleteScope: { } scope } || !DeclaresKey(copy.Key) || copy.Timestamp < OldestBatchStillOpen())
            return;
        var named = scope.OpenBatches ?? NoOpenChanges;
        // A row of v10.6.0 stands for all that is older where no kind is declared.
        var isWhole = copy is { IsTombstone: true } or { JoinedAs: null or LatticeMergeMode.LwwRegister } || (!copy.KnowsDeletes && !IsCrdtTree);
        // By the true stamp, as for the page (<see cref="SettledWhereItComesFrom"/>).
        var removed = isWhole ? copy.Timestamp : copy.ReplacedAt ?? copy.BuildsOnDelete;
        foreach (var batch in NamesOver(copy.Key, removed, copy.Timestamp, named, saysWhatIsOpen: copy.KnowsDeletes))
            SettleElsewhere(batch, copy.Key);
        // The record lists all that was open here as well. So a change that is older than what it stands on, and is not listed, had ended by then and was removed: its end is read later.
        // One that has no list, but tells of open values, was not asked for the changes. Another shard's record says nothing of what this one has prepared itself: a former owner can log one late.
        var isOthers = IsOtherShards(copy);
        if (copy.KnowsDeletes && removed is not null && (scope.OpenBatches is not null || scope.WhatStays is null))
        {
            foreach (var batch in _batchesByKey.Of(copy.Key)?.ToArray() ?? [])
            {
                if (IsCrdtChange(batch, copy.Key) && _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(copy.Key, out var change) == true && change.Timestamp < removed
                    && string.IsNullOrEmpty(change.OriginClusterId) && !named.Contains(batch) && (!isOthers || IsPrepareOfOtherShards(batch, copy.Key)) && !HoldsChange(copy, batch))
                    CancelChange(batch, copy.Key);
            }
        }

        // What was open on another shard when it took a page is not open here for that. This shard's own page names again what still is, and nobody would tell this leaf that the rest has ended (issue #7131).
        if (isOthers)
            return;
        foreach (var batch in named)
        {
            var preparedAt = scope.OpenBatchesPreparedAt is { } stamps ? RowNotes.PreparedAt(batch, named, stamps) : null;
            // The record names every batch that was open where it was logged. Of a value or delete it says so, and then the stamp of its prepare tells whether it is in the row or older.
            var replacesAt = scope.WhatStays is { } stays ? Array.Find(stays, one => one.Batch == batch).ReplacesAt : null;
            if (IsHereOrOver(batch, copy.Key, replacesAt ?? preparedAt ?? copy.Timestamp, removed))
                continue;
            if (replacesAt is not { } at)
            {
                AddOpenElsewhere(copy.Key, batch, preparedAt, copy.Timestamp);
                continue;
            }

            AddOpenElsewhere(copy.Key, batch);
            RecordShadowMarkerStamp(copy.Key, batch, at);
        }
    }

    /// <summary>Whether the copy has the batch's change in it. What a batch's end has stored above later changes has a newer stamp than they have, and they lie on it.</summary>
    private bool HoldsChange(in LatticeMutation copy, Guid batch)
    {
        if (copy is not { Value: { } held, JoinedAs: { } kind and not LatticeMergeMode.LwwRegister } || _pendingTxDeltas?.GetValueOrDefault(batch)?.TryGetValue(copy.Key, out var change) != true || change.Mode != kind)
            return false;
        var shape = RequireShape(copy.Key, kind);
        var (with, without) = (shape.DeserializeState(StripStateForFold(held)), shape.DeserializeState(StripStateForFold(held)));
        shape.MergeDelta(with, shape.DeserializeDelta(change.Delta));
        return shape.SerializeState(with).AsSpan().SequenceEqual(shape.SerializeState(without));
    }

    /// <summary>This leaf need not have heard yet of a batch that is open where the copy comes from. Its prepare can stand in the log all the same.</summary>
    private static DeleteScope WithNamedOpen(DeleteScope scope, string key, SplitTransferScope.Notes notes)
    {
        if (NamedOpen(key, notes) is not { Length: > 0 } named)
            return scope;
        Guid[] open = [.. (scope.OpenBatches ?? []).Union(named)];
        return scope with
        {
            OpenBatches = open,
            OpenBatchesPreparedAt = notes.OpenChangesPreparedAt?.ContainsKey(key) != true ? null : Array.ConvertAll(open, batch => notes.OpenChangePreparedAt(key, batch) ?? RowNotes.NotKnown(default)),
        };
    }

    /// <param name="key">The key.</param>
    /// <param name="batch">The batch that changes it.</param>
    /// <param name="preparedAt">When it was prepared, if the copy says so.</param>
    /// <param name="copiedAt">The stamp of the copy that names it.</param>
    private void AddOpenElsewhere(string key, Guid batch, HybridLogicalClock? preparedAt, HybridLogicalClock copiedAt)
    {
        AddOpenElsewhere(key, batch);
        if (preparedAt is { } at)
            (_preparesOpenElsewhere ??= [])[(batch, key)] = (at, false);
        if (!(_namedAt ??= []).TryGetValue((batch, key), out var before) || before < copiedAt)
            _namedAt[(batch, key)] = copiedAt;
    }

    /// <summary>The stamps of the newest copies that named a batch's open change. It was prepared before the copy was read, and had not ended then.</summary>
    private Dictionary<(Guid Batch, string Key), HybridLogicalClock>? _namedAt;

    /// <summary>
    /// The batches that this leaf knows only by name, from an earlier copy of <paramref name="key"/>, and that are over: a later one says that all but those that it has
    /// <paramref name="named"/> were <paramref name="removed"/>, or it is newer than the one that named them and says what is open there: they have ended there since, and it has their changes.
    /// Nobody brings anything of them any more, and a read would wait for it. Only changes: a copy does not name an open value or delete.
    /// </summary>
    private List<Guid> NamesOver(string key, HybridLogicalClock? removed, HybridLogicalClock copiedAt, Guid[] named, bool saysWhatIsOpen)
    {
        List<Guid> over = [];
        if (_openElsewhere?.TryGetValue(key, out var known) != true)
            return over;
        foreach (var batch in known!)
        {
            HybridLogicalClock? namedAt = _namedAt?.TryGetValue((batch, key), out var since) == true ? since : null;
            var openedBy = _preparesOpenElsewhere?.TryGetValue((batch, key), out var told) == true ? told.Deletes ? null : told.At : namedAt;
            // An open value or delete is never named, so a marker that need not be one of a change says nothing here.
            if ((openedBy < removed || (saysWhatIsOpen && openedBy is not null && IsKnownChange(batch, key) && namedAt < copiedAt)) && !named.Contains(batch) && _replacementsOpenElsewhere?.ContainsKey((batch, key)) != true && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true)
                over.Add(batch);
        }

        return over;
    }

    /// <summary>Whether what is known of the batch's part in the key is that it changes it: a copied row named it, or the leaf it came from said so.</summary>
    private bool IsKnownChange(Guid batch, string key) =>
        _preparesOpenElsewhere?.TryGetValue((batch, key), out var told) == true ? !told.Deletes : ShadowMarkerStamp(key, batch) is null;

    /// <summary>Whether rows leave this leaf with what it says of them (<see cref="RowNotes"/>). Not in a tree that declares its kind: there a vector clock is one.</summary>
    private bool MayNameInRows => DeclaredMergeMode() is null;

    /// <summary>When the open changes that a copy names were prepared.</summary>
    private HybridLogicalClock[]? WhenPrepared(string key, Guid[]? open) => open is not { Length: > 0 } ? null : Array.ConvertAll(open, batch => PreparedAtOrNotKnown(batch, key));

    private Dictionary<string, HybridLogicalClock[]>? WhenPrepared(Dictionary<string, Guid[]?>? open)
    {
        Dictionary<string, HybridLogicalClock[]>? prepared = null;
        foreach (var (key, named) in open ?? [])
        {
            if (WhenPrepared(key, named) is { } stamps)
                (prepared ??= new(StringComparer.Ordinal))[key] = stamps;
        }

        return prepared;
    }

    private HybridLogicalClock PreparedAtOrNotKnown(Guid batch, string key) =>
        _pendingTx?.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) == true ? prepared.Timestamp : PreparedElsewhereAt(batch, key) ?? RowNotes.NotKnown(state.State.Clock);

    private LwwEntry SayingItself(in LwwEntry entry) => !MayNameInRows ? entry with { OpenChangesPreparedAt = WhenPrepared(entry.Key, entry.OpenChanges) ?? [] }
        : entry with { OpenChangesPreparedAt = WhenPrepared(entry.Key, entry.OpenChanges) ?? [], VectorClock = SayingItself(entry.Key, entry.ToLwwValue(), new(entry.OpenChanges, entry.DeletedUpTo, entry.MergeMode) { Replacements = ReplacingOpenChanges(entry.Key, entry.OpenChanges, entry.OpenReplacements) }).VectorClock };

    /// <summary>
    /// The open values and deletes that a row names for its way through v10.6.0: those that replace a change which is open too, as nothing else would tell the new leaf that it goes. A row without such a change says no more
    /// than it did.
    /// </summary>
    private (Guid Batch, HybridLogicalClock At, bool Deletes)[]? ReplacingOpenChanges(string key, Guid[]? changes, BatchOpenElsewhere[]? open)
    {
        if (open is null || changes is not { Length: > 0 })
            return null;
        var oldest = changes.Min(batch => PreparedAtOrNotKnown(batch, key));
        return [.. open.Where(one => one.ReplacesAt > oldest).Select(static one => (one.Batch, one.ReplacesAt!.Value, one.DeletedAt is not null))];
    }

    private LwwValue<byte[]> SayingItself(string key, in LwwValue<byte[]> row, in RowNotes.Said said) => RowNotes.With(row, said, batch => PreparedAtOrNotKnown(batch, key));

    /// <summary>The same for the rows of a page, with what the page has beside them.</summary>
    private void LetRowsSay(Dictionary<string, LwwValue<byte[]>> rows, in SplitTransferScope.Notes notes, HybridLogicalClock unknownUpTo, Dictionary<string, Guid[]?> open)
    {
        if (!MayNameInRows)
            return;
        foreach (var key in rows.Keys.ToArray())
        {
            var row = rows[key];
            var said = new RowNotes.Said(open.TryGetValue(key, out var named) ? named : NoOpenChanges,
                row.Timestamp <= unknownUpTo ? null : notes.DeleteUnder(key) ?? default(HybridLogicalClock), notes.KindOf(key))
            {
                Replacements = named is { Length: > 0 } ? ReplacingOpenChanges(key, named, OpenReplacementsToName(key)) : null,
            };
            if (!said.IsNothing(row.IsTombstone))
                rows[key] = SayingItself(key, row, said);
        }
    }

    /// <summary>A batch that a row names and that has prepared before that is taken to be over: the row has lain somewhere (<see cref="RowNotes.TakeFrom"/>).</summary>
    private HybridLogicalClock OldestBatchStillOpen() =>
        new() { WallClockTicks = Math.Max(0, DateTimeOffset.UtcNow.UtcTicks - TreeShardConsolidationGrain.LongestOpenBatch.Ticks) };

    /// <summary>
    /// What copied rows say themselves that come without a word beside them, in a tree that declares no kind. A coordinator or shard root of v10.6.0 has sent them.
    /// It can have put rows of this build and rows of v10.6.0 into one call.
    /// </summary>
    private static SplitTransferScope.Notes NotesInRows(Dictionary<string, LwwValue<byte[]>> rows, Dictionary<string, RowNotes.Said> saidInRows)
    {
        if (saidInRows.Count == 0)
            return default;
        Dictionary<string, HybridLogicalClock> deletes = new(StringComparer.Ordinal);
        Dictionary<string, LatticeMergeMode> kinds = new(StringComparer.Ordinal);
        Dictionary<string, Guid[]?> open = new(StringComparer.Ordinal);
        Dictionary<string, HybridLogicalClock[]> preparedAt = new(StringComparer.Ordinal);
        Dictionary<string, BatchOpenElsewhere[]> replaced = new(StringComparer.Ordinal);
        HashSet<string> silent = new(StringComparer.Ordinal), untold = new(StringComparer.Ordinal);
        foreach (var (key, row) in rows)
        {
            if (!saidInRows.TryGetValue(key, out var said))
            {
                silent.Add(key);
                open[key] = null;
                continue;
            }

            if (said.OpenChanges is not { Length: 0 })
                open[key] = said.OpenChanges;
            if (said is { OpenChanges.Length: > 0, PreparedAt: { } stamps })
                preparedAt[key] = stamps;
            if (said.Replacements is { Length: > 0 } replacements)
                replaced[key] = Array.ConvertAll(replacements, one => new BatchOpenElsewhere(key, one.Batch, null, DeletedAt: one.Deletes ? one.At : null, ReplacesAt: one.At));
            if (row.IsTombstone)
                continue;
            if (said.DeletedUpTo is not { } delete)
                untold.Add(key);
            else if (delete != default)
                deletes[key] = delete;
            if (said.Kind is { } kind)
                kinds[key] = kind;
        }

        return new(deletes, HybridLogicalClock.Zero, kinds, OpenChanges: open, Silent: silent, Untold: untold, OpenChangesPreparedAt: preparedAt, OpenReplacements: replaced);
    }

    /// <summary>
    /// A sweep of v10.6.0 passes a decided batch's change on as a plain value, and this leaf noted that it replaced what was older. The row that comes now names that very
    /// batch as one with an open change. So nothing was replaced, and a change that was prepared before it still counts.
    /// </summary>
    private void TakeBackPlainValue(string key, in RowNotes.Said said)
    {
        if (NotedDeleteUnder(key) is not { } noted || said.PreparedAt?.Contains(noted) != true)
            return;
        if (said.DeletedUpTo is { } delete && delete != default)
            _deletesUnderRows![key] = delete;
        else
            _deletesUnderRows!.Remove(key);
    }

    /// <summary>
    /// Whether a copied value stands for all that is older. One that says nothing at all is a plain value of a leaf of this build, or from a leaf of v10.6.0. There a batch's
    /// change in a tree that declares no kind is a plain value: a newer row holds it already, or replaces it on that shard too, also if the batch ends later.
    /// </summary>
    private bool IsWhole(string key, in LwwValue<byte[]> copy, in SplitTransferScope.Notes notes) => StandsForWhatIsOlder(key, notes) && !copy.IsTombstone;

    /// <summary>
    /// The same for a row of any kind. Not where the tree declares a counter, set or map: a silent row is joined there with what is here, and the two together are newer than both. Under the stamp
    /// of a plain value that a batch has written here, the log would say that the row stands on something unknown that is as new as itself, and an opening would drop it.
    /// </summary>
    private bool StandsForWhatIsOlder(string key, in SplitTransferScope.Notes notes) => notes.IsSilent(key) && !IsCrdtTree;

    /// <summary>The kind of a batch's change that a coordinator of v10.6.0 passes on (<see cref="RowNotes"/>).</summary>
    private bool IsSaidInClock(out LatticeMergeMode kind)
    {
        kind = MayNameInRows && RowNotes.KindIn(LatticeVectorClockContext.AsSent) is { } said ? said : LatticeMergeMode.LwwRegister;
        return kind != LatticeMergeMode.LwwRegister;
    }

    /// <summary>
    /// Whether a change prepared at <paramref name="preparedAt"/>, of which this leaf hears only now that its batch has ended, is older than the plain value in
    /// <paramref name="row"/> that was copied here. The shard it comes from had the change first: it is in the value, or was replaced by it. A counter's own row comes with its kind. If such a value has been joined with one here, the leaf has its stamp.
    /// </summary>
    private bool IsOlderThanCopiedValue(string key, HybridLogicalClock preparedAt, in LwwValue<byte[]> row) =>
        !row.IsTombstone && !IsCrdtTree
        && preparedAt < (IsCrdtRow(key) ? _copiesUnderRows?.GetValueOrDefault(key) ?? default : row.IsMigrated ? row.Timestamp : default);

    /// <summary>
    /// The batches this leaf has open on <paramref name="key"/> that were settled where <paramref name="copy"/> comes from: another shard passed their
    /// prepares on, they are older than what the copy says was deleted or written, and the copy does not name them. Also those that this leaf knows only from an earlier copy that named them.
    /// </summary>
    private List<Guid>? SettledWhereItComesFrom(string key, in LwwValue<byte[]> copy, in SplitTransferScope.Notes notes)
    {
        // A silent delete as well: one of this build that finds a change open names it.
        var isWhole = IsWhole(key, copy with { IsTombstone = false }, notes);
        if ((isWhole ? NoOpenChanges : NamedOpen(key, notes)) is not { } named || (_batchesByKey.Of(key) is null && _openElsewhere?.ContainsKey(key) != true && _changesPassedOver is not { Count: > 0 } && _preparesOpenElsewhere is not { Count: > 0 }))
            return null;
        var removed = isWhole ? copy.Timestamp : RemovedUpTo(key, copy, notes);
        // A delete or value that a batch's end has raised here removes only what was prepared before it. What came after that, and after the copy was read, the copy cannot name.
        if (removed is { } noted)
            removed = ReplacedAt(key, noted);
        // A silent row that this leaf has already, by the ends it has heard of itself, tells nothing of the others.
        if (isWhole && !copy.IsTombstone && Cache.TryGetRow(key, out var held) && !held.IsTombstone && held.Timestamp >= copy.Timestamp && held.Value.AsSpan().SequenceEqual(copy.Value))
            return null;

        // A slot that comes back was given away with what was open on it, so a copy that says what is open there says it of this shard's own changes as well.
        var wasGivenAway = !isWhole && WasGivenAway(key);
        List<Guid>? settled = null;
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (IsCrdtChange(batch, key) && _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var change) == true && (change.IsMigrated || wasGivenAway)
                && change.Timestamp < removed && !named.Contains(batch))
                (settled ??= []).Add(batch);
        }

        foreach (var ((batch, of), preparedAt) in wasGivenAway && _changesPassedOver is { Count: > 0 } passedOver ? passedOver : [])
        {
            if (of == key && preparedAt < removed && !named.Contains(batch))
                (settled ??= []).Add(batch);
        }

        foreach (var batch in NamesOver(key, removed, copy.Timestamp, named, saysWhatIsOpen: NamedOpen(key, notes) is not null))
            (settled ??= []).Add(batch);
        // Since a division of this shard the prepare that was passed on can be on the leaf before, and this one knows of it only what it was told at its birth.
        foreach (var ((batch, of), told) in _preparesOpenElsewhere ?? [])
        {
            if (of == key && !told.Deletes && told.At < removed && !named.Contains(batch) && TryGetShadowedSagas(key, out var passedOn) && passedOn.Contains(batch) && settled?.Contains(batch) != true)
                (settled ??= []).Add(batch);
        }

        return settled;
    }

    /// <summary>
    /// Those of copies that are being logged. They are still open here, but were over before the copy was read. What is written meanwhile
    /// does not name them as open.
    /// </summary>
    private List<(Guid Batch, string Key)>? _settledByCopiesBeingLogged;

    /// <summary>
    /// The newest delete or plain value that a copy says it is or stands on. One that says of itself that it is no counter, set or map is a plain value, and in a tree that declares
    /// no kind what is older counts only if the copy names it as open.
    /// </summary>
    private HybridLogicalClock? RemovedUpTo(string key, in LwwValue<byte[]> copy, in SplitTransferScope.Notes notes) =>
        copy.IsTombstone || (!IsCrdtTree && notes.KnowsDeletesUnder(key, copy.Timestamp) && notes.KindOf(key) is null && NamedOpen(key, notes) is not null) ? copy.Timestamp : notes.DeleteUnder(key);

    /// <summary>
    /// The changes of batches that another shard had passed on and that have ended here, for a row that has had nothing else since the last copy, or since
    /// there was none: the row's stamp then, that of the copy, and the changes. A copy can have been read before such an end
    /// and arrive after it. It lacks the change then, and its stamp does not tell. Not stored: a leaf that opened since joins the two if the copy names
    /// a batch that is over here. Nor is it handed over in a division, and the new leaf does the same. An entry goes with the next copy or write of its
    /// key. After a move, whether finished or undone, the last ones stay until the leaf closes, up to the limit.
    /// </summary>
    private Dictionary<string, RowSinceCopy>? _endedSinceCopy;

    private readonly record struct RowSinceCopy(HybridLogicalClock Row, CopySeen Copy, EndedChange[] Changes);

    /// <summary>
    /// Tells whether a copy is the very one that is here. Its stamp alone does not: a batch's end stamps the row just above what it finds, so a shard that took
    /// the change before the copy came can have given its row the stamp that the row has where the copy comes from.
    /// </summary>
    private readonly record struct CopySeen(HybridLogicalClock Stamp, int Content)
    {
        internal static CopySeen Of(HybridLogicalClock stamp, byte[]? value)
        {
            HashCode content = default;
            content.AddBytes(value);
            return new(stamp, content.ToHashCode());
        }
    }

    private readonly record struct EndedChange(Guid Batch, HybridLogicalClock PreparedAt, byte[] Delta, LatticeMergeMode Kind);

    private const int MaxRowsWithEndedChanges = 1_000;

    /// <summary>A change that was passed on has been added to <paramref name="before"/>, and the row has the stamp <paramref name="after"/> now.</summary>
    private void NoteEndedSinceCopy(string key, in EndedChange change, in LwwValue<byte[]> before, HybridLogicalClock after)
    {
        RowSinceCopy known = default;
        if (_endedSinceCopy?.TryGetValue(key, out known) != true || known.Row != before.Timestamp)
        {
            if (!IsStillACopy(before) && !WasGivenAway(key))
            {
                _endedSinceCopy?.Remove(key);
                return;
            }

            known = new(default, CopySeen.Of(before.Timestamp, before.Value), []);
        }

        Remember(key, after, known.Copy, [.. known.Changes, change]);
    }

    /// <summary>
    /// A copy is in the row of <paramref name="key"/>, which has the stamp <paramref name="row"/> now, with the changes it lacks. Noted if a batch is open on
    /// the key here or there: its end can come next. Any other copy only ends what was known of the key, and so does one that was joined with something else,
    /// as with what was written here: the row <paramref name="isTheCopy"/> no longer then.
    /// </summary>
    private void NoteCopyBesideOpenChanges(string key, HybridLogicalClock row, in LwwValue<byte[]> copy, bool isTheCopy, EndedChange[] lacking, in SplitTransferScope.Notes notes)
    {
        if (!isTheCopy)
            _endedSinceCopy?.Remove(key);
        else if (lacking.Length > 0 || HasOpenChangeOf(key) || (notes.SaysWhatIsOpen(key) && NamedOpen(key, notes) is not { Length: 0 }))
            Remember(key, row, CopySeen.Of(copy.Timestamp, copy.Value), lacking);
        else
            _endedSinceCopy?.Remove(key);
    }

    /// <summary>
    /// Whether the <paramref name="row"/> holds nothing but the <paramref name="copy"/> and the changes that it is <paramref name="lacking"/>. It goes by what the two hold. That the row before was marked as copied does
    /// not say it: one that a division has handed over is too, with what callers had written into it.
    /// </summary>
    private bool IsNoMoreThanCopy(string key, in LwwValue<byte[]> row, in LwwValue<byte[]> copy, EndedChange[] lacking)
    {
        if (row.IsTombstone || copy.IsTombstone || row.Value is not { Length: > 0 } held || copy.Value is not { Length: > 0 } sent)
            return row.IsTombstone == copy.IsTombstone;
        if (held.AsSpan().SequenceEqual(sent))
            return true;
        if ((lacking.Length > 0 ? lacking[0].Kind : Cache.GetMergeMode(key)) is not { } kind || kind == LatticeMergeMode.LwwRegister)
            return false;
        var shape = RequireShape(key, kind);
        foreach (var change in lacking)
            sent = AddChange(shape, change.Delta, sent);
        return IsStateOf(shape, sent) && IsStateOf(shape, held) && JoinedStates(shape, sent, held).AsSpan().SequenceEqual(JoinedStates(shape, sent, sent));
    }

    private bool HasEndedSinceCopy(string key, in LwwValue<byte[]> row) =>
        _endedSinceCopy?.TryGetValue(key, out var known) == true && known.Row == row.Timestamp && known.Changes.Length > 0;

    /// <summary>If the limit is reached the key is forgotten, and a copy is joined with its row then.</summary>
    private void Remember(string key, HybridLogicalClock row, CopySeen copy, EndedChange[] changes)
    {
        if (changes.Length > MaxOpenChangesNamed || (_endedSinceCopy is { Count: >= MaxRowsWithEndedChanges } && !_endedSinceCopy.ContainsKey(key)))
            _endedSinceCopy?.Remove(key);
        else
            (_endedSinceCopy ??= new(StringComparer.Ordinal))[key] = new(row, copy, changes);
    }

    /// <summary>Whether <paramref name="row"/> is none, or came from elsewhere, with nothing but such changes since.</summary>
    private bool IsCopyWithEndedChanges(string key, in LwwValue<byte[]> row) =>
        IsStillACopy(row) || (_endedSinceCopy?.TryGetValue(key, out var known) == true && known.Row == row.Timestamp);

    /// <summary>
    /// The keys of a copy that says nothing on which a batch has ended here. The record of ended batches is gone through once for the whole copy: it keeps a
    /// batch until the registry has forgotten it, a minute or two, and has no other limit. It has to be loaded.
    /// </summary>
    private HashSet<string>? KeysWithEnds(Dictionary<string, LwwValue<byte[]>> copied)
    {
        HashSet<string>? ended = null;
        foreach (var (batch, (keys, _)) in _terminalWitness ?? [])
        {
            foreach (var key in keys)
            {
                if (copied.ContainsKey(key) && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true)
                    (ended ??= new(StringComparer.Ordinal)).Add(key);
            }
        }

        return ended;
    }

    /// <summary>
    /// Whether one of the named batches has ended here, or any at all if the copy of a counter, set or map does not say. Not one that was aborted: nothing of
    /// it is in the row, and a copied delete that had not heard of that must not leave the row standing.
    /// </summary>
    private bool IsAnyOverHere(string key, Guid[]? named, HashSet<string>? withEnds) => named is null
        ? withEnds?.Contains(key) == true && IsCrdtRow(key)
        : named.Any(batch => _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true && IsTerminalWitnessed(batch, key) && _abortedBatches?.Contains(batch) != true);

    /// <summary>
    /// Whether the row of <paramref name="key"/> stands on this very <paramref name="copy"/>, with changes that all still count, so that
    /// the copy has nothing to add. Only if it is known what the row holds, and changes have ended here since. An older copy is joined as any other: the row
    /// can have come from a leaf that divided, and then it does not stand on what that copy brings.
    /// What a write or delete has replaced since the older copy was read does not come back with it: the caller has passed over every copy that is older than
    /// what this leaf's row stands on (StandsOn, or IsBelowDeleteUnder for a copy that does not say).
    /// </summary>
    private bool HasNothingToAdd(string key, in LwwValue<byte[]> held, in LwwValue<byte[]> copy, in SplitTransferScope.Notes notes, HashSet<string>? withEnds)
    {
        var named = NamedOpen(key, notes);
        if (copy.IsTombstone && named is null)
            return false;
        // A delete cannot be joined with a row that may hold what it does not know of, so that row stays as it is.
        if (_endedSinceCopy?.TryGetValue(key, out var known) != true || known.Row != held.Timestamp)
            return copy.IsTombstone && !held.IsTombstone && held.Timestamp != default && IsAnyOverHere(key, named, withEnds);
        if (known.Changes.Length == 0 || known.Copy.Stamp == default)
            return false;
        // A copy cannot name a batch that prepared after it was read.
        var copiedAt = copy.Timestamp;
        return copiedAt == known.Copy.Stamp && CopySeen.Of(copiedAt, copy.Value) == known.Copy && (named is null || known.Changes.All(change => named.Contains(change.Batch) || change.PreparedAt >= copiedAt));
    }

    /// <summary>
    /// Makes the row of <paramref name="key"/> anew from <paramref name="copy"/>, if the one that is here is that of an older copy with changes that ended
    /// here since, and some of them were removed where the copy comes from. Kept are those of the batches the copy names, which it lacks, and those it cannot
    /// know yet. A copy that does not say it for this key keeps them all, as it can lack an open one: an old amount too many, not a confirmed one lost. A delete, and
    /// a copy of an older build, which says it for no key, keep those that are newer than what was deleted or written: the others had nearly always ended before,
    /// and a deleted or replaced amount must not come back. <paramref name="stoodOn"/> is the delete or value that the row here stood on before. <paramref name="isOutdated"/> says that the
    /// row is older than what the copy stands on, and is cleared if the two are to be joined. <paramref name="isBehindSource"/> says that a resize copies the key, and that its source's row stands on
    /// something newer than the row here. <paramref name="replaces"/> is above the row that is here and below
    /// the new one: the log names it like a delete, so that an opening drops the old row too.
    /// </summary>
    private LwwValue<byte[]>? MadeAnewFrom(
        string key, in LwwValue<byte[]> held, in LwwValue<byte[]> copy, in SplitTransferScope.Notes notes, HashSet<string>? withEnds, HybridLogicalClock? stoodOn, bool isBehindSource, ref bool isOutdated, out EndedChange[] kept, out LatticeMergeMode kind,
        out HybridLogicalClock replaces)
    {
        var (named, copiedAt, keepsAll) = (NamedOpen(key, notes), copy.Timestamp, notes.SaysWhatIsOpen(key) && !copy.IsTombstone);
        var isWhole = IsWhole(key, copy, notes);
        var removed = isWhole ? copiedAt : RemovedUpTo(key, copy, notes);
        (kept, kind, replaces) = ([], LatticeMergeMode.LwwRegister, default);
        if (held.Timestamp == default || held.IsTombstone)
            return null;
        if (_endedSinceCopy?.TryGetValue(key, out var ended) != true || ended.Row != held.Timestamp || copy.Timestamp < ended.Copy.Stamp)
        {
            // The very row that left is back. It stays as it is: the other shard may have forgotten that it is a counter, set or map.
            var isUnchanged = copiedAt == held.Timestamp && held.Value.AsSpan().SequenceEqual(copy.Value);
            if (removed is not null && !isUnchanged && IsAllInReturningCopy(key, held, copy, notes, withEnds))
            {
                isOutdated = true;
                // A plain value is made anew also if it is the newer one: the log then says that it has replaced the counter that was here.
                if (held.Value.AsSpan().SequenceEqual(copy.Value) || (copiedAt > held.Timestamp && notes.KindOf(key) is not null))
                    return null;
                return MadeFrom(copy, held, [], notes.KindOf(key) ?? LatticeMergeMode.LwwRegister, removed, copy.Value, out kind, out replaces);
            }

            // Unless the two joined are the copy all the same: a row that is made anew holds up what is written beside it.
            if ((isWhole || (removed == copiedAt && !copy.IsTombstone && named is { Length: 0 })) && copiedAt > held.Timestamp && IsStillACopy(held)
                && TryJoinMigratedCrdtRow(key, held, copy, told: null, knowsDeletes: false, out var joined, out _) && !joined.Value.AsSpan().SequenceEqual(copy.Value))
                return copy;
            // The row of a resize's copy has nothing that the source did not have, and the source names no batch that it lacks. So all of the row that is older than what the source's row stands on now is gone.
            // Not in a tree that can be replicated: the copy may be held for a bootstrap, whose rows come to it alone.
            if (isBehindSource && !MayBeReplicated && named is { Length: 0 } && !copy.IsTombstone && copiedAt >= held.Timestamp && !isUnchanged && IsCrdtRow(key))
                return MadeFrom(copy, held, [], notes.KindOf(key) ?? LatticeMergeMode.LwwRegister, removed, copy.Value, out kind, out replaces);
            // It is not known what the row holds. A batch that is open there and over here may be in it.
            isOutdated = isOutdated && (!notes.SaysWhatIsOpen(key) || !IsAnyOverHere(key, named, withEnds));
            return null;
        }

        // The row stood on the very delete or value that the copy names, before the copy came, and that one was raised here above what had ended before it. So nothing was removed there that is not gone here, and a change is not
        // gone for having been prepared before that stamp. Made anew the row would lose what a caller has changed since, and the batch's value (issue #7131).
        if (!isOutdated && !copy.IsTombstone && removed is not null && stoodOn == removed && _raisedByEnds?.TryGetValue(key, out var end) == true && end.Raised == removed)
            return null;

        kept = Array.FindAll(ended.Changes, change => (named is null ? keepsAll || !(change.PreparedAt < removed) : named.Contains(change.Batch)) || change.PreparedAt >= copiedAt);
        var remaining = kept;
        // A copied delete that the row stands on already, and all that lies on it is still open there. The row says just that. Made anew it would get stamps of its own, and the other shard can give the same ones to something else.
        if (copy.IsTombstone && stoodOn == copiedAt && kept.Length == ended.Changes.Length)
        {
            kept = [];
            return null;
        }

        // A delete that this leaf has not heard of removed the older copy too, as a batch's does whose end came without it from a silo of v10.6.0.
        var isBaseRemoved = ended.Copy.Stamp != default && ended.Copy.Stamp < removed && !copy.IsTombstone;
        if (!isOutdated && !isBaseRemoved && !(copy.IsTombstone && kept.Length > 0) && !ended.Changes.Any(change => change.PreparedAt < removed && !remaining.Contains(change)))
            return null;

        var value = copy.IsTombstone ? null : copy.Value;
        foreach (var change in kept)
            value = AddChange(key, change.Delta, change.Kind, value);
        return MadeFrom(copy, held, kept, kept.Length > 0 ? kept[0].Kind : notes.KindOf(key) ?? LatticeMergeMode.LwwRegister, removed, value, out kind, out replaces);
    }

    private static LwwValue<byte[]> MadeFrom(
        in LwwValue<byte[]> copy, in LwwValue<byte[]> held, EndedChange[] kept, LatticeMergeMode kindOfAnew, HybridLogicalClock? removed, byte[]? value, out LatticeMergeMode kind, out HybridLogicalClock replaces)
    {
        kind = kindOfAnew;
        replaces = held.Timestamp >= (removed ?? default) ? TreeShardConsolidationGrain.JustAbove(held.Timestamp) : removed!.Value;
        var newest = copy.Timestamp > replaces ? copy.Timestamp : replaces;
        return copy with
        {
            Value = value,
            IsTombstone = value is null,
            Timestamp = held.Timestamp < copy.Timestamp && kept.Length == 0 && (kind == LatticeMergeMode.LwwRegister || copy.Timestamp > replaces) ? copy.Timestamp
                : TreeShardConsolidationGrain.JustAbove(newest),
            IsMigrated = held.IsMigrated,
        };
    }

    /// <summary>
    /// Whether this shard had given the slot away and all that its old row of <paramref name="key"/> holds is in the <paramref name="copy"/> that comes back, or was
    /// removed where that comes from, whatever the two stamps say. The slot took the row along, and since then only ends of batches can have added to it. The
    /// other shard has heard of such an end too, or its copy names the batch as open. Then the row has to be joined with the copy. So it is where nothing was
    /// removed: the row can only add what the copy has already. One gap is left: if the leaf has opened from a snapshot since, it does not know which part of the row
    /// a batch added that the copy still names, so an amount that was deleted elsewhere stays with it. To drop the row would lose the batch's confirmed change.
    /// Never in a tree that declares plain values: there the stamps say it all, and a copy does not name a batch's value that has ended here meanwhile.
    /// A copy that may not know all deletes still knows the one that it names, and a row that is older than that is gone. A leaf that opened while the slot was away can have such a row: it passes over what
    /// the log says of the key, also over the delete that came after the row (issue #7131).
    /// </summary>
    private bool IsAllInReturningCopy(string key, in LwwValue<byte[]> held, in LwwValue<byte[]> copy, in SplitTransferScope.Notes notes, HashSet<string>? withEnds) =>
        !HoldsWholeValuesOnly && WasGivenAway(key) && !copy.IsTombstone && (notes.KnowsDeletesUnder(key, copy.Timestamp) || held.Timestamp < notes.DeleteUnder(key)) && notes.SaysWhatIsOpen(key) && !IsAnyOverHere(key, NamedOpen(key, notes), withEnds);
}
