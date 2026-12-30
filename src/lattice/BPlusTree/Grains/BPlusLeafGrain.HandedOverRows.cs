using Microsoft.Extensions.Logging;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Rows a division hands to the new leaf (issue #7080). The new leaf reads the log from where the old one
/// had stopped, so it can hold some changes of a CRDT value before the whole row reaches it, and the row's
/// stamp does not say which of the two has more: a change that was logged late raises the leaf's own. The
/// two are joined. The record says so too, with the kind of value (<see cref="WalRecord.JoinedAs"/>), and it
/// names the delete under the row, so that nothing the old leaf had deleted comes back with the join. Both are
/// known to the old leaf only, which sends them along.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>What a named delete adds beside its key: a stamp in the call and one in the row's log record.</summary>
    internal const int DeleteNoteBytes = 48;

    /// <summary>What a row's kind adds beside its key, in the call and in the log record.</summary>
    internal const int KindNoteBytes = 16;

    /// <summary>The most a call carries of them, whatever the budget: they travel in the message's header, which has a limit of its own (10 MB unless the host sets it).</summary>
    internal const long MaxNoteBytes = 4 * 1024 * 1024;

    /// <summary>
    /// Sends <paramref name="rows"/> to the new leaf, with what this one knows of their kinds and of the deletes under
    /// them. The rows were cut to <paramref name="budgetBytes"/> without these notes, which repeat the keys. With long
    /// keys and small counters they can be larger than the rows, so they are counted here, and the rows go in more
    /// than one call if they do not fit. Non-positive means no limit for the rows; the notes keep <see cref="MaxNoteBytes"/>.
    /// </summary>
    internal async Task HandOverAsync(IBPlusLeafGrain newLeaf, Dictionary<string, LwwValue<byte[]>> rows, long budgetBytes)
    {
        rows = InItsPlace(rows);
        var plain = PlainValuesOfACrdtTree(rows);
        foreach (var slice in CutWithNotes(rows, plain, budgetBytes))
            await SplitTransferScope.RunAsync(() => newLeaf.MergeEntriesAsync(slice), NotesFor(slice, plain, isDivision: true));
    }

    /// <summary>
    /// The rows of <paramref name="entries"/>, which a division hands over, at or above this leaf's upper bound (issue
    /// #7084). The division was interrupted, and this leaf, its new half, has divided since. Kept here, no read by key
    /// would find them. <see langword="null"/> when there are none.
    /// </summary>
    private Dictionary<string, LwwValue<byte[]>>? RowsPastRange(Dictionary<string, LwwValue<byte[]>> entries)
    {
        if (state.State.HighKeyExclusive is not { } high || NextOwner is null)
            return null;
        Dictionary<string, LwwValue<byte[]>>? past = null;
        foreach (var (key, row) in entries)
        {
            if (string.CompareOrdinal(key, high) >= 0)
                (past ??= new(StringComparer.Ordinal))[key] = row;
        }

        return past;
    }

    /// <summary>A new dictionary, as the caller of a merge keeps its own.</summary>
    private static Dictionary<string, LwwValue<byte[]>> Without(
        Dictionary<string, LwwValue<byte[]>> entries, Dictionary<string, LwwValue<byte[]>> past)
    {
        var own = new Dictionary<string, LwwValue<byte[]>>(entries.Count - past.Count, StringComparer.Ordinal);
        foreach (var (key, row) in entries)
        {
            if (!past.ContainsKey(key))
                own[key] = row;
        }

        return own;
    }

    /// <summary>
    /// Hands <paramref name="rows"/> to the next leaf as the division would have, which passes on what is past its own
    /// range. Only to a leaf that begins exactly at this one's bound: a damaged chain can name another, and there no
    /// read would find the rows, or they could go round for ever.
    /// </summary>
    /// <returns>Whether the next leaf has them.</returns>
    private async Task<bool> HandOnAsync(Dictionary<string, LwwValue<byte[]>> rows, SplitTransferScope.Notes notes)
    {
        var (nextId, bound) = (NextOwner!.Value, state.State.HighKeyExclusive);
        var next = grainFactory.GetGrain<IBPlusLeafGrain>(nextId);
        if ((await next.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive != bound)
        {
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} of tree {TreeId} was handed {Rows} rows of an interrupted division above its bound '{Bound}' and cannot pass them on: the next leaf in the chain, {Next}, does not begin there. Reads do not find these keys.",
                context.GrainId, state.State.TreeId, rows.Count, bound, nextId);
            return false;
        }

        await TransferShadowMarkersToSiblingAsync(next, rows.Keys);
        await WalFenceSeamRetry.RunAsync(
            () => SplitTransferScope.RunAsync(() => next.MergeEntriesAsync(rows), notes), WalFenceSeamRetry.CallerLeaf, state.State.TreeId);
        return true;
    }

    /// <summary>
    /// The rows of a tree declared for a CRDT that hold no such value, as one written before the declaration. A row
    /// that a CRDT change was added to is recorded as one, so only the others are read here.
    /// </summary>
    private HashSet<string>? PlainValuesOfACrdtTree(Dictionary<string, LwwValue<byte[]>> rows)
    {
        if (!IsCrdtTree)
            return null;
        HashSet<string>? plain = null;
        var mode = ResolveMergeMode();
        var shape = ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId!), mode);
        foreach (var (key, row) in rows)
        {
            if (!row.IsTombstone && Cache.GetMergeMode(key) is null && !IsStateOf(shape, row.Value))
                (plain ??= new(StringComparer.Ordinal)).Add(key);
        }

        return plain;
    }

    private bool IsStateOf(CrdtShape? shape, byte[]? value)
    {
        if (shape is null || value is not { Length: > 0 })
            return false;
        try
        {
            shape.DeserializeState(StripStateForFold(value));
            return true;
        }
        catch (Exception)
        {
            // The shape's serializer can be the host's, so what it throws is not known here.
            return false;
        }
    }

    /// <summary>
    /// Joins <paramref name="incoming"/> into the row, unless one of the two is no such CRDT value. An opening must
    /// not fail over that: the newer of the two is kept then, as for plain values.
    /// </summary>
    private bool TryJoinCrdtStateIntoRow(string key, LatticeMergeMode mode, byte[] incoming, out byte[] joined)
    {
        try
        {
            joined = JoinCrdtStateIntoRow(key, mode, incoming);
            return true;
        }
        catch (Exception ex) when (ex is not LatticeCrdtShapeNotRegisteredException)
        {
            ResolveLogger()?.LogWarning(ex, "Leaf {Leaf} read a row that is no {Mode} value although its log says so. The newer value is kept.", context.GrainId, mode);
            joined = [];
            return false;
        }
    }

    private SplitTransferScope.Notes NotesFor(Dictionary<string, LwwValue<byte[]>> rows, HashSet<string>? plain, bool isDivision = false)
    {
        Dictionary<string, HybridLogicalClock>? deletes = null;
        Dictionary<string, LatticeMergeMode>? kinds = null;
        Dictionary<string, HybridLogicalClock>? copies = null;
        Dictionary<string, HybridLogicalClock>? standOnlyOn = null;
        foreach (var (key, row) in rows)
        {
            if ((isDivision ? DeleteToNameHere(key, row) : DeleteToName(key, row)) is { } delete)
                (deletes ??= new(StringComparer.Ordinal))[key] = delete;
            if (row.IsTombstone)
                continue;
            if (KindOfItsOwn(key, plain) is { } kind)
                (kinds ??= new(StringComparer.Ordinal))[key] = kind;
            if (CopyToName(key) is { } copy)
                (copies ??= new(StringComparer.Ordinal))[key] = copy;
            if (StandsOnlyOn(key) is { } older)
                (standOnlyOn ??= new(StringComparer.Ordinal))[key] = older;
        }

        return new(deletes, _deletesUnknownUpTo, kinds, IsCrdtTree ? ResolveMergeMode() : null, copies, standOnlyOn, state.State.DividesOnAfterMerge);
    }

    /// <summary>What a copy of the one row says (see <see cref="LwwEntry.DeletedUpTo"/>).</summary>
    private HybridLogicalClock? DeletedUpTo(string key, in LwwValue<byte[]> row) =>
        row.IsTombstone || (HoldsUntoldCopy(key, row) && !Cache.HasReplacedCrdtRow(key)
                && !(row.Timestamp > _deletesUnknownUpTo && _copiesUnderRows?.TryGetValue(key, out var copy) == true && IsWrittenHere(key, copy)))
            ? null : DeleteToName(key, row) ?? default(HybridLogicalClock);

    /// <summary>
    /// The delete the new leaf has to know under a row. A plain value that replaced a counter, as a batch's does that is
    /// stored over a deleted one, replaced all that is older, and the new leaf may read the counter's old changes. So it
    /// names its own stamp. Other plain values have no such changes. A delete that removed a counter does the same, for the plain value
    /// that the new leaf may get over it (issue #7169).
    /// </summary>
    private HybridLogicalClock? DeleteToName(string key, in LwwValue<byte[]> row) =>
        Cache.HasReplacedCrdtRow(key) || HoldsOnDeletedCounter(key, row) ? row.Timestamp
        : row.IsTombstone ? null
        : _deletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;

    /// <summary>
    /// The same for a leaf of the same copy of the tree: one that a division makes, or this one when it opens. In a tree that declares its kind every
    /// plain value over an older one names its own stamp then, because such a leaf joins the row with what it reads. Not for another copy, as a resize, a
    /// bootstrap or a shard split fills one. That can hold amounts which this leaf never had, and they are not older ones that the value replaced.
    /// </summary>
    private HybridLogicalClock? DeleteToNameHere(string key, in LwwValue<byte[]> row) =>
        IsCrdtTree && HasReplacedWhatIsOlder(key, row) ? row.Timestamp : DeleteToName(key, row);

    /// <summary>The kind of a row, unless it is the whole tree's: also that of a plain value in a tree declared for a CRDT.</summary>
    private LatticeMergeMode? KindOfItsOwn(string key, HashSet<string>? plain) =>
        plain?.Contains(key) == true ? LatticeMergeMode.LwwRegister
        : Cache.GetMergeMode(key) is { } kind && kind != ResolveMergeMode() ? kind : null;

    private IEnumerable<Dictionary<string, LwwValue<byte[]>>> CutWithNotes(Dictionary<string, LwwValue<byte[]>> rows, HashSet<string>? plain, long budgetBytes)
    {
        long all = 0, notes = 0;
        foreach (var (key, row) in rows)
        {
            all += LeafEntryCache.EntryBytes(key, row.Value);
            notes += NoteBytes(key, row, plain);
        }

        if (budgetBytes <= 0)
            budgetBytes = long.MaxValue;
        if (notes == 0 || (all + notes <= budgetBytes && notes <= MaxNoteBytes))
        {
            yield return rows;
            yield break;
        }

        var slice = new Dictionary<string, LwwValue<byte[]>>();
        long sliceBytes = 0, sliceNotes = 0;
        foreach (var (key, row) in rows)
        {
            var note = NoteBytes(key, row, plain);
            var bytes = LeafEntryCache.EntryBytes(key, row.Value) + note;
            if (slice.Count > 0 && (bytes > budgetBytes - sliceBytes || note > MaxNoteBytes - sliceNotes))
            {
                yield return slice;
                (slice, sliceBytes, sliceNotes) = ([], 0, 0);
            }

            slice[key] = row;
            sliceBytes += bytes;
            sliceNotes += note;
        }

        yield return slice;
    }

    private long NoteBytes(string key, in LwwValue<byte[]> row, HashSet<string>? plain)
    {
        var named = DeleteToNameHere(key, row) is not null;
        var kind = !row.IsTombstone && KindOfItsOwn(key, plain) is not null;
        var copy = !row.IsTombstone && CopyToName(key) is not null;
        var older = !row.IsTombstone && StandsOnlyOn(key) is not null;
        if (!named && !kind && !copy && !older)
            return 0;
        var keyBytes = LeafEntryCache.EntryBytes(key, null);
        return (named ? keyBytes + DeleteNoteBytes : 0) + (copy ? keyBytes + DeleteNoteBytes : 0) + (older ? keyBytes + DeleteNoteBytes : 0) + (kind ? keyBytes + KindNoteBytes : 0);
    }

    /// <summary>
    /// Stores a row the old leaf sent. One it said something about goes the way its log record goes at an opening:
    /// this leaf may have read some of its changes already, and both must end the same.
    /// </summary>
    private void StoreHandedOver(string key, in LwwValue<byte[]> row, LatticeMergeMode? kind, HybridLogicalClock? delete, bool knowsDeletes)
    {
        NoteOlderMayBeUnderValues(key);
        if (row.IsTombstone || (kind is null && delete is null))
        {
            StoreEntry(key, row);
            if (row.IsTombstone && delete is not null)
                (_deletedCounters ??= []).Add(key);
            return;
        }

        // Nearly always: nothing to join and nothing to drop. An opening also remembers the delete as a recent
        // one, for changes that stand behind the record in the log. Here that would be an entry for every row.
        if (!Cache.TryPeekRow(key, out _, out _))
        {
            StoreEntry(key, row);
            if (kind is { } told)
                Cache.SetMergeMode(key, told);
            if (delete is { } known)
            {
                NoteDeleteUnder(key, known);
                NoteDeleteNamed(key, known);
            }

            NoteWhatTheCopySaid(key, knowsDeletes);
            return;
        }

        ApplySet(new LatticeMutation
        {
            TreeId = state.State.TreeId ?? string.Empty,
            Kind = MutationKind.Set,
            Key = key,
            Value = row.Value,
            Timestamp = row.Timestamp,
            ExpiresAtTicks = row.ExpiresAtTicks,
            OriginClusterId = row.OriginClusterId,
            VectorClock = row.VectorClock,
            ShardIndex = LogsAsShard,
            IsMerge = true,
            IsMigrated = true,
            JoinedAs = kind,
            BuildsOnDelete = delete,
            KnowsDeletes = knowsDeletes,
        });
        NoteDeleteNamed(key, delete);
    }
}
