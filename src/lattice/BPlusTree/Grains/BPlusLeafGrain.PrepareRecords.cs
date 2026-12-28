using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #6972: the log records of the undecided prepares that this activation alone remembers.
/// <para>
/// A prepare is held in memory only, so until its saga ends its log record is what a later
/// activation rebuilds it from. A replayed prepare is clamped on, or recorded in the leaf's row
/// (issue #2165). One this activation wrote was neither: the live advance stands still while a
/// saga is pending, but a division stamps its donor's checkpoint without asking. The checkpoint
/// then passed the prepare, and one restart lost it.
/// </para>
/// <para>
/// So each such prepare keeps the partition and offset of its record, and every advance stops
/// below it (<see cref="MinUnresolvedPrepareOffsetForPartition"/>). A leaf that narrows also
/// records the ones it no longer declares in its row, in the write that narrows it: a replay
/// skips a record of a key the leaf does not declare, wherever its checkpoint stands, and the
/// leaf that now declares the key never held the prepare.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The most prepared data a division may put in the leaf's row, with the entries already
    /// there. A row the store refuses would leave the division half done and every later write of
    /// the row failing; Azure Table refuses one above about 960 KB. A leaf over the limit divides
    /// once its sagas have ended.
    /// </summary>
    internal const long MaxRecordedPrepareBytesToDivide = 256 * 1024;

    private Dictionary<Guid, Dictionary<(int Partition, long Offset), LatticeMutation>>? _prepareRecords;

    private bool _warnedDivisionAwaitsPrepares;

    /// <summary>The last division this activation tried waits for prepares (<see cref="DivisionAwaitsPrepares"/>).</summary>
    private bool _divisionAwaitsPrepares;

    /// <summary>Notes the record of a prepare this activation has appended and buffered.</summary>
    /// <param name="entry">The appended record; anything but a buffered prepare is ignored.</param>
    /// <param name="offset">The offset the append returned; -1, which holds the partition where it is, if none.</param>
    private void NotePrepareRecord(in WalRecord entry, long offset)
    {
        NoteCarriedPrepare(entry, offset);
        if (entry.IsPrepared && _pendingTx?.ContainsKey(entry.TransactionId) == true)
        {
            // The writer stamps the tree's merge mode on its own copy of the record.
            var prepare = WalRecordConverter.FromWalRecord(entry);
            var partition = OverrideHoldPartitionOf(entry, Math.Max(1, _options?.WalPartitions ?? 1));
            NoteHighestPrepare(partition, offset);
            NotePrepareRecord(
                partition,
                offset,
                prepare.Delta is null ? prepare : prepare with { Mode = ResolveMergeMode() });
        }
    }

    private void NotePrepareRecord(int partition, long offset, in LatticeMutation prepare)
    {
        var sagas = _prepareRecords ??= [];
        if (!sagas.TryGetValue(prepare.TransactionId, out var records))
            sagas[prepare.TransactionId] = records = [];
        records[(partition, offset)] = prepare;
    }

    /// <summary>The lowest offset at <paramref name="partition"/> of such a prepare the row does not record.</summary>
    private long? MinPrepareRecordOffset(int partition)
    {
        if (_prepareRecords is not { Count: > 0 } sagas)
            return null;

        long? min = null;
        foreach (var records in sagas.Values)
        {
            foreach (var at in records.Keys)
            {
                if (at.Partition == partition
                    && !(min <= at.Offset)
                    && !IsUnresolvedReplayWorkRecorded(partition, at.Offset))
                    min = Math.Max(0, at.Offset);
            }
        }

        return min;
    }

    /// <summary>
    /// Records in the row every such prepare whose key the leaf has stopped declaring. Called
    /// between narrowing the span and the write that persists it, and whatever
    /// <see cref="LatticeOptions.MaxDurableUnresolvedReplayWork"/> says: nothing else holds them.
    /// </summary>
    private void RecordPreparesOutsideSpan()
    {
        if (_prepareRecords is not { Count: > 0 } sagas)
            return;

        foreach (var records in sagas.Values)
        {
            foreach (var (at, prepare) in records)
            {
                if (at.Offset >= 0 && !DeclaresKey(prepare.Key))
                    EnsureUnresolvedPrepareRecorded(
                        at.Partition, at.Offset, prepare, _options?.MaxDurableUnresolvedReplayWork ?? 0);
            }
        }
    }

    /// <summary>
    /// Call once prepares of <paramref name="keys"/> are logged and held, before they are answered. An append that does not
    /// wait for them can have given their keys to a new leaf meanwhile (issue #7149). This leaf still holds them until the
    /// batch ends, and passes the values on, so its row records them, and the new leaf gets their markers: once the batch
    /// is decided, a read there must not show the old value.
    /// </summary>
    private ValueTask TellNewLeafOfPreparesAsync(IEnumerable<string> keys)
    {
        if (state.State.HighKeyExclusive is not { } high)
            return ValueTask.CompletedTask;
        List<string>? gone = null;
        foreach (var key in keys)
        {
            if (string.CompareOrdinal(key, high) >= 0)
                (gone ??= []).Add(key);
        }

        return gone is null ? ValueTask.CompletedTask : new(TellAsync(gone));

        async Task TellAsync(List<string> gone)
        {
            RecordPreparesOutsideSpan();
            await PersistAsync();
            for (var next = state.State.NextSibling; next is { } id && gone.Count > 0;)
            {
                var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(id);
                var link = await leaf.GetKeyRangeAndNextSiblingAsync();
                var here = link is { KeyRange.HighKeyExclusive: { } end, NextSibling: not null }
                    ? gone.FindAll(key => string.CompareOrdinal(key, end) < 0)
                    : gone;
                if (here.Count > 0)
                    await TransferShadowMarkersToSiblingAsync(leaf, here);
                gone = [.. gone.Except(here)];
                next = link.NextSibling;
            }
        }
    }

    /// <summary>
    /// Whether dividing at <paramref name="splitKey"/> would put more prepared data in the row
    /// than <see cref="MaxRecordedPrepareBytesToDivide"/>.
    /// </summary>
    private bool DivisionAwaitsPrepares(string splitKey)
    {
        if (_prepareRecords is not { Count: > 0 } sagas)
            return false;

        long moved = 0;
        foreach (var records in sagas.Values)
        {
            foreach (var (at, prepare) in records)
            {
                if (string.CompareOrdinal(prepare.Key, splitKey) >= 0
                    && !IsUnresolvedReplayWorkRecorded(at.Partition, at.Offset))
                    moved += PreparedBytes(prepare);
            }
        }

        if (moved == 0)
            return false;

        foreach (var entry in state.State.UnresolvedReplayWork ?? [])
            moved += PreparedBytes(entry.Mutation);
        if (moved <= MaxRecordedPrepareBytesToDivide)
            return false;

        if (!_warnedDivisionAwaitsPrepares)
        {
            _warnedDivisionAwaitsPrepares = true;
            ResolveLogger()?.LogWarning(
                "Leaf {LeafId} holds {Bytes} bytes of undecided atomic writes that a division at '{SplitKey}' would move to its "
                + "row; it divides once they are decided (issue #6972).",
                context.GrainId, moved, splitKey);
        }

        return true;
    }

    /// <summary>
    /// Has the division watchdog ask for a division that waited for prepares. Called wherever that
    /// wait can end: a saga ends on this leaf, however it does, or a drive records a prepare in the
    /// row. No write need follow: a leaf an online resize filled may never get one. If other prepares
    /// still hold the division back it declines again, and the next of them to end asks again.
    /// </summary>
    private void ResumeDivisionThatAwaitedPrepares()
    {
        if (!_divisionAwaitsPrepares)
            return;

        _divisionAwaitsPrepares = false;

        // Also if the watchdog had given up on it while it waited.
        _divisionOwed = true;
        _divisionWatchdogRequests = 0;
        TryArmDivisionWatchdog(TimeSpan.Zero);
    }

    // The constant covers an entry's other fields, about 100 bytes in the stored row.
    private static long PreparedBytes(in LatticeMutation mutation) =>
        128 + (2L * mutation.Key.Length) + (mutation.Value?.Length ?? 0) + (mutation.Delta?.Length ?? 0);
}