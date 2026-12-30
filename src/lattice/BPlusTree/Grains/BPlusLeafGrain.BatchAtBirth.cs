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
/// (<see cref="LogRowsOfOldPreparesAsync"/>). Until then, nothing it stores may say that the batch has ended here: its row
/// names the batch, and the witness of the key is held back.</item>
/// </list>
/// <c>spec/wal/WalBatchAtBirth.tla</c> checks both.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Per batch, the keys whose value this activation has from a prepare that it may not find again, until it is logged.</summary>
    private Dictionary<Guid, HashSet<string>>? _valuesOfOldPrepares;

    /// <summary>
    /// The witnesses of such keys that <see cref="FlushTerminalWitnessAsync"/> leaves waiting, with the stamp the row then had.
    /// Stored too early, one would let a read pass and a CRDT change be dropped although the value is gone with the prepare. They
    /// go once the value is logged, is in a snapshot that the store has kept, or was deleted. A snapshot has both, so it names them.
    /// </summary>
    private Dictionary<(Guid Batch, string Key), HybridLogicalClock>? _witnessesHeldBack;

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
    /// Those of <paramref name="keys"/> that the leaf still waits for <paramref name="batch"/> on since its birth, and whose
    /// prepare no pin of it keeps: its row has named the batch since then, or the prepare stands at or below
    /// <see cref="State.LeafNodeState.LogEndsAtBirth"/>. Every other prepare is above the leaf's pin until a snapshot has its value.
    /// A leaf that has not been opened again since its birth knows the batch by its marker alone.
    /// Call before the offsets of the prepares are forgotten.
    /// </summary>
    private List<string>? KeysOfOldPrepares(Guid batch, IEnumerable<string> keys)
    {
        if (!HasMarkers)
            return null;

        List<string>? old = null;
        foreach (var key in keys)
        {
            if (TryGetShadowedSagas(key, out var open) && open.Contains(batch) && (IsNamedSinceBirth(batch, key) || StandsBelowBirth(batch, key)))
                (old ??= []).Add(key);
        }

        return old;
    }

    private bool IsNamedSinceBirth(Guid batch, string key) =>
        state.State.BatchesOpenAtBirth is { } named && Array.Exists(named, open => open.Batch == batch && open.Key == key);

    private bool StandsBelowBirth(Guid batch, string key)
    {
        var partition = PartitionOfKey(key, _options?.WalPartitions ?? 1);
        return state.State.LogEndsAtBirth is { } ends && partition < ends.Length
            && _pendingTxOffsets?.TryGetValue((batch, partition), out var lowest) == true && lowest <= ends[partition];
    }

    /// <summary>The commit of <paramref name="batch"/> has given these keys their value. Call in the same turn.</summary>
    private void NoteValuesOfOldPrepares(Guid batch, List<string>? keys)
    {
        if (keys is null)
            return;

        _valuesOfOldPrepares ??= [];
        if (!_valuesOfOldPrepares.TryGetValue(batch, out var noted))
            _valuesOfOldPrepares[batch] = noted = new(StringComparer.Ordinal);
        foreach (var key in keys)
        {
            noted.Add(key);
            if (IsWitnessToBeStored(batch, key))
                (_witnessesHeldBack ??= [])[(batch, key)] = Cache.TryPeekRow(key, out var row, out _) ? row.Timestamp : default;
        }
    }

    /// <summary>
    /// Logs the rows that have such a value of <paramref name="batch"/>, as they are now. Only then does the leaf's row forget the
    /// batch for them, and their witness may be stored. If the append fails, all of that stays as it is: this activation has
    /// the value, a later one refuses reads of the key, and the end of the batch, which is not confirmed, is sent again.
    /// Each record names the batch, so that an opening knows that its value has come.
    /// </summary>
    private async ValueTask LogRowsOfOldPreparesAsync(Guid batch)
    {
        if (_valuesOfOldPrepares?.TryGetValue(batch, out var noted) != true)
            return;

        // A copy: while the append is under way another call can bring one more key of the batch.
        string[] keys = [.. noted!];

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
            (_rowsToTell ??= []).Add(RowLeftByCommit(key, row, kind, row.IsTombstone ? null : DeleteToNameHere(key, row)) with
            {
                TransactionId = batch,
                IsBackstop = true,
                DeleteScope = row.IsTombstone ? ScopeOfDelete(key, row.Timestamp) : kind != LatticeMergeMode.LwwRegister ? null : ScopeOfPlainRow(key),
            });
        }

        try
        {
            await LogRowsLeftByCommitsAsync();
        }
        catch
        {
            // Taken anew the next time: the rows may have changed by then.
            _rowsToTell?.RemoveAll(row => row.TransactionId == batch);
            throw;
        }

        foreach (var key in keys)
        {
            noted!.Remove(key);
            _witnessesHeldBack?.Remove((batch, key));
        }

        if (noted!.Count == 0)
            _valuesOfOldPrepares?.Remove(batch);
        KeepOpenAtBirth(open => open.Batch != batch || !keys.Contains(open.Key));
    }

    /// <summary>Whether the row still has to name the batch for this key: this activation has the value, and has not logged it.</summary>
    private bool HasValueToLog(Guid batch, string key) =>
        _valuesOfOldPrepares?.TryGetValue(batch, out var keys) == true && keys.Contains(key);

    /// <summary>Call with what was held back in the turn in which a snapshot copied the rows, once the store has kept it.</summary>
    private void LetWitnessesBeStored((Guid Batch, string Key)[]? copied)
    {
        foreach (var of in copied ?? [])
            _witnessesHeldBack?.Remove(of);
    }

    /// <summary>What a delete has removed is not missing, and must not come back with the end of the batch.</summary>
    private void LetWitnessesOfDeletedChangesBeStored()
    {
        foreach (var (of, heldAt) in _witnessesHeldBack ?? [])
        {
            if (WasRemovedSince(of.Key, heldAt))
                _witnessesHeldBack!.Remove(of);
        }
    }

    /// <summary>The rows are about to be read anew, and the prepares may be gone: what is held back is not known any more.</summary>
    private void ForgetValuesOfOldPrepares()
    {
        foreach (var ((batch, key), _) in _witnessesHeldBack ?? [])
            ForgetWitness(batch, key);
        _witnessesHeldBack = null;
        _valuesOfOldPrepares = null;
    }
}
