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
    private const int DeleteNoteBytes = 48;

    /// <summary>What a row's kind adds beside its key, in the call and in the log record.</summary>
    private const int KindNoteBytes = 16;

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
        var plain = PlainValuesOfACrdtTree(rows);
        foreach (var slice in CutWithNotes(rows, plain, budgetBytes))
            await SplitTransferScope.RunAsync(() => newLeaf.MergeEntriesAsync(slice), NotesFor(slice, plain));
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

    private SplitTransferScope.Notes NotesFor(Dictionary<string, LwwValue<byte[]>> rows, HashSet<string>? plain)
    {
        Dictionary<string, HybridLogicalClock>? deletes = null;
        Dictionary<string, LatticeMergeMode>? kinds = null;
        Dictionary<string, HybridLogicalClock>? copies = null;
        foreach (var (key, row) in rows)
        {
            if (row.IsTombstone)
                continue;
            if (DeleteToName(key, row) is { } delete)
                (deletes ??= new(StringComparer.Ordinal))[key] = delete;
            if (KindOfItsOwn(key, plain) is { } kind)
                (kinds ??= new(StringComparer.Ordinal))[key] = kind;
            if (CopyToName(key) is { } copy)
                (copies ??= new(StringComparer.Ordinal))[key] = copy;
        }

        return new(deletes, _deletesUnknownUpTo, kinds, IsCrdtTree ? ResolveMergeMode() : null, copies);
    }

    /// <summary>
    /// The delete the new leaf has to know under a row. A plain value that replaced a counter, as a batch's does that is
    /// stored over a deleted one, replaced all that is older, and the new leaf may read the counter's old changes. So it
    /// names its own stamp. Other plain values have no such changes.
    /// </summary>
    private HybridLogicalClock? DeleteToName(string key, in LwwValue<byte[]> row) =>
        Cache.HasReplacedCrdtRow(key) ? row.Timestamp
        : _deletesUnderRows?.TryGetValue(key, out var delete) == true ? delete : null;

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
        if (row.IsTombstone)
            return 0;
        var named = DeleteToName(key, row) is not null;
        var kind = KindOfItsOwn(key, plain) is not null;
        var copy = CopyToName(key) is not null;
        if (!named && !kind && !copy)
            return 0;
        var keyBytes = LeafEntryCache.EntryBytes(key, null);
        return (named ? keyBytes + DeleteNoteBytes : 0) + (copy ? keyBytes + DeleteNoteBytes : 0) + (kind ? keyBytes + KindNoteBytes : 0);
    }

    /// <summary>
    /// Stores a row the old leaf sent. One it said something about goes the way its log record goes at an opening:
    /// this leaf may have read some of its changes already, and both must end the same.
    /// </summary>
    private void StoreHandedOver(string key, in LwwValue<byte[]> row, LatticeMergeMode? kind, HybridLogicalClock? delete)
    {
        if (row.IsTombstone || (kind is null && delete is null))
        {
            StoreEntry(key, row);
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
        });
        NoteDeleteNamed(key, delete);
    }
}
