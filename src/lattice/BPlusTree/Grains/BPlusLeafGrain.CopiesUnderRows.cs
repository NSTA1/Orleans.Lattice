using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Copies of a counter, or another CRDT value, that a shard split, a merge or a resize sends (issue
/// #7036). A leaf in an undeclared tree learns only from a change of its own that a copied row holds
/// such a value. Until then a newer copy replaces an older one, and what the newer one lacks was
/// deleted where both come from. From then on a copy is joined with the row. One that is older than
/// the copy the row stands on would bring back what was deleted, and is left out.
/// </summary>
/// <remarks>
/// This is not noted as a delete under the row: the leaf's own change can be stamped below a copy that
/// lands beside it, and must not be taken for deleted. The stamp here is compared with copies only.
/// A tree that declares its kind of value needs none: it refuses a caller's delete, so a newer copy
/// holds all that an older one does.
/// <para>
/// All this is for copies that do not say what had been deleted under them: those a silo of v10.6.0 sends. One
/// that says so (<see cref="WalRecord.KnowsDeletes"/>) is judged by the delete it names (issue #7049).
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The stamp, as it was sent, of the newest copy each CRDT row contains that came as a copy. Stored
    /// with the snapshot (<see cref="LeafSnapshotBlob.CopiesUnderRows"/>). Zero for one that did not say
    /// what had been deleted under it, and whose stamp is not known.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _copiesUnderRows;

    /// <summary>
    /// Call before a CRDT change is added to the row of <paramref name="key"/>, on the open leaf and when
    /// the log is read. A live row of a kind the leaf does not know is a copy, whatever stood there before.
    /// </summary>
    private void NoteCopyUnder(string key)
    {
        if (!Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone)
        {
            // The row begins anew. Whatever a copy did not say of the old one, nothing of that is left.
            _copiesUnderRows?.Remove(key);
            return;
        }

        NotePlainValueUnder(key, row);
        if (IsCrdtRow(key))
            return;

        // It does not say which delete it was stored after (issue #7082).
        NoteUnplacedChange(key, row.Timestamp);
        if (!(_rowsWithoutNotes?.TryGetValue(key, out var sent) == true && sent == row.Timestamp))
            (_copiesUnderRows ??= [])[key] = row.Timestamp;
    }

    /// <summary>
    /// Rows a division of an older build handed over, with the stamps they came with (issue #7088). That build does not
    /// say whether such a row holds changes of its own beside a copy, so the row's stamp may be above the copy's. Later
    /// copies are then joined, as that build does. Only for this activation: the log does not tell these rows apart.
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _rowsWithoutNotes;

    /// <summary>The newest copy in the row of <paramref name="key"/>, for the leaf a division hands the row to.</summary>
    private HybridLogicalClock? CopyToName(string key) =>
        _copiesUnderRows?.TryGetValue(key, out var copy) == true && IsCrdtRow(key) && !IsWrittenHere(key, copy) ? copy : null;

    /// <summary>
    /// Whether what looks like a copy of an unknown kind in the row of <paramref name="key"/> is a plain value that was written here, and then changed as
    /// a CRDT. It is noted like a delete then: it replaced all that is older (<see cref="NotePlainValueUnder"/>).
    /// </summary>
    private bool IsWrittenHere(string key, HybridLogicalClock copy) => copy != default && NotedDeleteUnder(key) == copy;

    /// <summary>The copy sent with <paramref name="stamp"/> is in the CRDT row of <paramref name="key"/> now.</summary>
    private void NoteCopyUnder(string key, HybridLogicalClock stamp)
    {
        if (!IsCrdtTree && (_copiesUnderRows?.TryGetValue(key, out var held) != true || held < stamp))
            (_copiesUnderRows ??= [])[key] = stamp;
    }

    /// <summary>
    /// Call when a copy is in the row of <paramref name="key"/>. If it did not say what had been deleted under it, a
    /// later one may hold less, and the rules for that stay on (<see cref="IsOutOfReach"/>).
    /// </summary>
    /// <param name="key">The key.</param>
    /// <param name="knowsDeletes">Whether the copy said it.</param>
    /// <param name="readAgain">The stamp of a copy that is read. A leaf that opened from a snapshot has what came after it already, and with it the stamp of the copy that lies under that.</param>
    private void NoteWhatTheCopySaid(string key, bool knowsDeletes, HybridLogicalClock? readAgain = null)
    {
        if (knowsDeletes && readAgain is { } stamp && IsCrdtRow(key) && _copiesUnderRows?.GetValueOrDefault(key) == stamp && Cache.TryPeekRow(key, out var newer, out _) && newer.Timestamp > stamp)
            return;
        if (knowsDeletes)
            _copiesUnderRows?.Remove(key);
        else if (IsCrdtRow(key) && Cache.TryPeekRow(key, out var row, out _) && row is { IsTombstone: false, IsMigrated: true })
            (_copiesUnderRows ??= []).TryAdd(key, default);
    }

    /// <summary>Whether the row of <paramref name="key"/> came with, or holds, a copy that did not say what had been deleted under it.</summary>
    private bool HoldsUntoldCopy(string key, in LwwValue<byte[]> row) =>
        _copiesUnderRows?.ContainsKey(key) == true || row.Timestamp <= _deletesUnknownUpTo;

    /// <summary>Whether a copy sent with <paramref name="stamp"/> is older than the one the row stands on.</summary>
    private bool IsOlderThanCopyUnder(string key, HybridLogicalClock stamp) =>
        _copiesUnderRows?.TryGetValue(key, out var newest) == true && stamp < newest
        && IsCrdtRow(key) && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone;

    /// <summary>
    /// The same for a copy that is read. One that was joined when it came has a stamp of this leaf. Also for one that says what had been deleted: the newer
    /// copy replaced it as a plain value would, and a leaf that owned the key before reads its first copies again while it runs (issue #7131).
    /// </summary>
    private bool IsOlderThanCopyUnder(in LatticeMutation copy) =>
        copy.JoinedAs is LatticeMergeMode.LwwRegister && IsOlderThanCopyUnder(copy.Key, copy.Timestamp);

    private Dictionary<string, HybridLogicalClock>? CaptureCopiesUnderRows()
    {
        if (_copiesUnderRows is not { Count: > 0 } held)
            return null;

        // Older copies lose to a delete or an ordinary value by their stamp.
        foreach (var key in held.Keys.Where(key => !DeclaresKey(key)
            || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || !IsCrdtRow(key)).ToArray())
            held.Remove(key);

        return held.Count > 0 ? new(held) : null;
    }
}
