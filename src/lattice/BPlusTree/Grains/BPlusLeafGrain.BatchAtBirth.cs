using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf that is born while an atomic batch on one of its keys is undecided (issue #7091). The batch's prepare is in the
/// log below the leaf's birth, and none of its pins keeps it there. The leaf reads the log from the start as long as it
/// can, because it may find the prepare, but it must be able to do without it:
/// <list type="bullet">
/// <item>Everything else it was given is in the log above its birth. Its row says so, so that a log trimmed up to there
/// does not make it refuse (<see cref="LogEndsBesideABatch"/>).</item>
/// <item>A value it has taken from that prepare is logged again before the commit is confirmed
/// (<see cref="NoteRowsOfOldPrepares"/>).</item>
/// </list>
/// <c>spec/wal/WalBatchAtBirth.tla</c> checks both.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Per batch, the keys whose value this activation has from a prepare that it may not find again.</summary>
    private Dictionary<Guid, HashSet<string>>? _valuesOfOldPrepares;

    /// <summary>
    /// What a leaf born beside an undecided batch stores as <see cref="State.LeafNodeState.LogEndsAtBirth"/>: where it would
    /// start to read without the batch, and never less than this leaf's own.
    /// </summary>
    private long[]? LogEndsBesideABatch(long[]? readFrom)
    {
        var known = state.State.LogEndsAtBirth;
        if (readFrom is null)
            return known;

        var ends = readFrom.AsSpan().ToArray();
        for (var partition = 0; partition < Math.Min(ends.Length, known?.Length ?? 0); partition++)
            ends[partition] = Math.Max(ends[partition], known![partition]);
        return ends;
    }

    /// <summary>
    /// Notes that the commit of <paramref name="batch"/> takes the value of <paramref name="key"/> from its prepare, for a
    /// batch that was open when the key moved here.
    /// </summary>
    private void NoteValueOfOldPrepare(Guid batch, string key)
    {
        if (_openElsewhere?.TryGetValue(key, out var open) != true || !open!.Contains(batch))
            return;

        _valuesOfOldPrepares ??= [];
        if (!_valuesOfOldPrepares.TryGetValue(batch, out var keys))
            _valuesOfOldPrepares[batch] = keys = new(StringComparer.Ordinal);
        keys.Add(key);
    }

    /// <summary>
    /// Hands the rows that have such a value to <see cref="LogRowsLeftByCommitsAsync"/>, which has to follow: they are logged
    /// as they are now. A repeat changes nothing. Each names the batch, so that an opening knows that its value has come.
    /// </summary>
    /// <returns>Whether there are any.</returns>
    private bool NoteRowsOfOldPrepares(Guid batch)
    {
        if (_valuesOfOldPrepares is null || !_valuesOfOldPrepares.Remove(batch, out var keys))
            return false;

        Dictionary<string, LwwValue<byte[]>> rows = new(StringComparer.Ordinal);
        foreach (var key in keys)
        {
            if (DeclaresKey(key) && Cache.TryGetRow(key, out var row))
                rows[key] = row;
        }

        var plain = PlainValuesOfACrdtTree(rows);
        foreach (var (key, row) in rows)
        {
            var kind = row.IsTombstone || plain?.Contains(key) == true
                ? LatticeMergeMode.LwwRegister
                : Cache.GetMergeMode(key) ?? ResolveMergeMode();
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, row, kind, row.IsTombstone ? null : DeleteToName(key, row)) with
            {
                TransactionId = batch,
                IsBackstop = true,
            });
        }

        return rows.Count > 0;
    }
}
