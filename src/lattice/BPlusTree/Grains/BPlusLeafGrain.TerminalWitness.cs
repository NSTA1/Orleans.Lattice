using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The durable applied-terminal witness (issue #4545): which keys each saga's
/// terminal settled on this leaf without a marked prepare stamp.
/// <para>
/// A destination-side shadow marker gates a migrated row while its saga is
/// committed (or its decision is masked) and the saga's terminal has not
/// settled the key here. A marker that arrives after the terminal - a delayed
/// shadow forward or sweep replay, after a reactivation, or routed by key to a
/// split sibling that never saw the terminal - would then gate the key until
/// the registry forgets the saga. A marker carrying the saga's marked prepare
/// stamp is released by the read gate's self-check, because a key the terminal
/// settled at that stamp holds a row at or above it. The witness covers the
/// rest: keys settled without such a stamp (a CRDT fold, an unmarked drain, a
/// backstop that carried no stamp) and keys an abort discarded. A key it
/// records is not marked, not carried across a split, and not gated.
/// </para>
/// <para>
/// The witness is kept in memory, per (saga, key), and made durable in this
/// leaf's own sidecar row (<see cref="ILeafTerminalWitnessGrain"/>), never in the
/// leaf state: it is written only when it has changed, and always before a
/// state write, so no persisted projection checkpoint can pass a terminal whose
/// witness is not durable - the write-ahead log, which replay reads past that
/// checkpoint, holds it until then. A failed sidecar write fails the state
/// write with it. Entries are pruned once the registry reads their saga as
/// absent, when every marker for it passes through anyway; nothing else ever
/// removes one, so the witness has no cap and no eviction.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Minimum interval between two prune passes of the witness on one activation.</summary>
    internal static readonly TimeSpan TerminalWitnessPruneInterval = TimeSpan.FromMinutes(1);

    private Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? _terminalWitness;
    private Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? _pendingWitnessAdds;
    private HashSet<Guid>? _pendingWitnessRemoves;

    /// <summary>The batches among them that were aborted. Nothing of them is in a row.</summary>
    private HashSet<Guid>? _abortedBatches;

    /// <summary>What sidecar writes that are under way store. They can overlap.</summary>
    private List<Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>>? _witnessAddsBeingStored;

    /// <summary>How many keys a snapshot carries at most, about 60 KB. With more the sidecar is written first.</summary>
    internal const int MaxWitnessKeysInSnapshot = 1_000;
    private bool _terminalWitnessHydrated;
    private long _lastTerminalWitnessPruneTicks;

    /// <summary>Test seam: replaces <see cref="TerminalWitnessPruneInterval"/> on this activation.</summary>
    internal TimeSpan? TerminalWitnessPruneIntervalOverride { get; set; }

    /// <summary>The sidecar grain, or <see langword="null"/> for a leaf without a Guid key.</summary>
    private ILeafTerminalWitnessGrain? TerminalWitnessSidecar =>
        context.GrainId.TryGetGuidKey(out var leafKey, out _)
            ? grainFactory.GetGrain<ILeafTerminalWitnessGrain>(leafKey)
            : null;

    /// <summary>Whether a change to the witness still has to reach the sidecar.</summary>
    internal bool HasPendingTerminalWitness =>
        _pendingWitnessAdds is { Count: > 0 } || _pendingWitnessRemoves is { Count: > 0 };

    /// <summary>
    /// Loads the sidecar into the index once per activation, before the first
    /// lookup. Every caller is a rare path - a marker install, a shadowed read,
    /// a split - so this costs one call per activation that ever needs it.
    /// </summary>
    internal async ValueTask EnsureTerminalWitnessHydratedAsync()
    {
        if (_terminalWitnessHydrated)
            return;

        var persisted = TerminalWitnessSidecar is { } sidecar ? await sidecar.LoadAsync() : null;
        if (_terminalWitnessHydrated)
            return;
        _terminalWitnessHydrated = true;
        if (persisted is not { Length: > 0 })
            return;

        foreach (var witness in persisted)
        {
            if (witness.Keys is null || (_pendingWitnessRemoves?.Contains(witness.TransactionId) ?? false))
                continue;
            NoteMarks(witness);
            var set = GetOrAddWitness(ref _terminalWitness, witness.TransactionId, witness.RecordedAtTicks);
            foreach (var key in witness.Keys)
            {
                if (!string.IsNullOrEmpty(key))
                    set.Add(key);
            }
        }
    }

    /// <summary>Whether the snapshot that this leaf opened from was taken by a silo of v10.6.0.</summary>
    private bool _isSnapshotOfOlderSilo;

    /// <summary>The batches whose witness is in doubt (<see cref="AppliedTerminalWitness.IsInDoubt"/>), by key.</summary>
    private Dictionary<string, HashSet<Guid>>? _batchesInDoubt;

    /// <summary>
    /// Call before an opening from a snapshot reads its log, in a tree that declares a CRDT kind.
    /// A silo of v10.6.0 takes a snapshot that claims the prepare of an open batch, lets go of the prepare once it has added the change in memory, and stores the witness (issue #7131). If it stops then, no row that is stored has the change, nor has any
    /// snapshot that the next silo takes from there. So all witnesses are in doubt that lie beside a snapshot of that version. This leaf's own snapshots say which still are. A tree that declares no kind gets the whole value with the batch's end.
    /// </summary>
    private async ValueTask DoubtWitnessesOfOlderSiloAsync()
    {
        if (!_isSnapshotOfOlderSilo || !IsCrdtTree)
            return;
        await EnsureTerminalWitnessHydratedAsync();
        var latest = 0L;
        foreach (var (batch, witness) in _terminalWitness ?? [])
        {
            if (_abortedBatches?.Contains(batch) == true || _pendingWitnessAdds?.ContainsKey(batch) == true)
                continue;
            NoteMarks(new(batch, [.. witness.Keys], witness.RecordedAtTicks) { IsInDoubt = true });
            latest = Math.Max(latest, witness.RecordedAtTicks);
        }

        // What is deleted from now on is deleted after them, whatever the other silo's clock said.
        if (latest > 0)
            AdvanceProjectionClock(new() { WallClockTicks = latest });
    }

    /// <summary>
    /// Whether the row of <paramref name="key"/> may lack the change that the witness says was added. It does not count as settled then: the batch's end adds it once more, which changes nothing if the row has it. Not if the key was deleted or overwritten
    /// since.
    /// </summary>
    private bool IsInDoubt(Guid batch, string key)
    {
        if (_batchesInDoubt?.GetValueOrDefault(key)?.Contains(batch) != true || _terminalWitness?.TryGetValue(batch, out var witness) != true || !witness.Keys.Contains(key)
            || _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) == true || IsSettledChangeReadAgain(batch, key, out _) || NotedDeleteUnder(key)?.WallClockTicks >= witness.RecordedAtTicks)
            return false;
        return !Cache.TryPeekRow(key, out var row, out _) || row.Timestamp.WallClockTicks < witness.RecordedAtTicks || !(row.IsTombstone || HasReplacedWhatIsOlder(key, row));
    }

    /// <summary>Whether all is over with the batch's change of <paramref name="key"/> here, so that it is not added when it comes once more.</summary>
    private bool IsOverForGood(Guid batch, string key) => IsTerminalWitnessed(batch, key) && !IsInDoubt(batch, key);

    /// <summary>The doubts that a snapshot names, the newest first. One whose batch ended long ago is of no use any more. Beyond the limit the witness counts as true again, as without this.</summary>
    private IEnumerable<(Guid Batch, string Key)> DoubtsForSnapshot() => (_batchesInDoubt ?? [])
        .SelectMany(static doubted => doubted.Value.Select(batch => (Batch: batch, doubted.Key))).Where(doubted => IsInDoubt(doubted.Batch, doubted.Key))
        .OrderByDescending(doubted => _terminalWitness![doubted.Batch].RecordedAtTicks).Take(MaxWitnessKeysInSnapshot);

    /// <summary>The newest end that an opening from a snapshot of v10.6.0 has read of a batch that this leaf has nothing of, neither a prepare nor a witness.</summary>
    private (Guid Batch, HybridLogicalClock At)? _endWithoutWitness;

    /// <summary>The same of batches that it has a prepare of. The snapshot can claim another prepare of theirs, in another part of the log.</summary>
    private List<(Guid Batch, HybridLogicalClock At)>? _endsOfBatchesHere;

    private void NoteEndWithoutWitness(Guid batch, HybridLogicalClock at)
    {
        if (!_isSnapshotOfOlderSilo || !IsCrdtTree || _terminalWitness?.ContainsKey(batch) == true)
            return;
        if (_pendingTx?.ContainsKey(batch) == true)
            (_endsOfBatchesHere ??= []).Add((batch, at));
        else if (!(_endWithoutWitness?.At >= at))
            _endWithoutWitness = (batch, at);
    }

    /// <summary>What batches had staged as the whole value of a key, and an opening has carried out. Until it has read all it cannot say whether a change is missing below.</summary>
    private List<(Guid Batch, string Key, LwwValue<byte[]> Value)>? _stagedValuesCarriedOut;

    private void NoteStagedValueCarriedOut(Guid batch, string key, in LwwValue<byte[]> staged)
    {
        if (_batchesInDoubt is not null || (_isSnapshotOfOlderSilo && IsCrdtTree))
            (_stagedValuesCarriedOut ??= []).Add((batch, key, staged));
    }

    /// <summary>The same with those that an earlier opening has left in the leaf's row.</summary>
    private IEnumerable<(Guid Batch, string Key, LwwValue<byte[]> Value)> StagedValuesOfEndedBatches() => (_stagedValuesCarriedOut ?? [])
        .Concat((state.State.UnresolvedReplayWork ?? []).Select(static left => left.Mutation)
            .Where(prepare => prepare is { IsPrepared: true, IsTombstone: false, Delta: not null } && IsSettledChangeReadAgain(prepare.TransactionId, prepare.Key, out _))
            .Select(static prepare => (prepare.TransactionId, prepare.Key, new LwwValue<byte[]> { Value = prepare.Value, Timestamp = prepare.Timestamp })));

    /// <summary>
    /// Call once an opening has carried out what it has read. That silo can also stop before it has stored the witness. The log has the batch's end then, and this leaf has nothing of the batch for the key: it may be one that does not change it, or one whose
    /// change is missing. So the newest such end is in doubt for each key that another batch had changed and that was not deleted or overwritten since. It is in no stored witness, only in this leaf's own snapshots.
    /// </summary>
    private void DoubtEndWithoutWitness()
    {
        List<(Guid Batch, HybridLogicalClock At)> ends = [.. _endsOfBatchesHere ?? []];
        if (_endWithoutWitness is { } unknown)
            ends.Add(unknown);
        (_endWithoutWitness, _endsOfBatchesHere) = (null, null);
        if (ends.Count == 0)
            return;
        ends.Sort(static (one, other) => other.At.CompareTo(one.At));
        var keys = (_pendingTx ?? []).SelectMany(open => open.Value.Where(change => IsCrdtChange(open.Key, change.Key)).Select(static change => (change.Key, change.Value.Timestamp)))
            .Concat(StagedValuesOfEndedBatches().Select(static ended => (ended.Key, ended.Value.Timestamp)))
            .Where(staged => !(NotedDeleteUnder(staged.Key) > staged.Timestamp)
                && !(Cache.TryPeekRow(staged.Key, out var row, out _) && row.Timestamp > staged.Timestamp && (row.IsTombstone || HasReplacedWhatIsOlder(staged.Key, row))))
            .Select(static staged => staged.Key).ToHashSet(StringComparer.Ordinal);
        foreach (var key in keys)
        {
            var (batch, at) = ends.Find(end => !IsTerminalWitnessed(end.Batch, key) && _pendingTx?.GetValueOrDefault(end.Batch)?.ContainsKey(key) != true);
            if (batch == Guid.Empty)
                continue;
            NoteMarks(new(batch, [key], at.WallClockTicks) { IsInDoubt = true });
            GetOrAddWitness(ref _terminalWitness, batch, at.WallClockTicks).Add(key);
        }
    }

    /// <summary>The same as <see cref="IsAnotherChangeMissing"/> for the batches that an opening has carried out before it had read all. It has added their changes alone.</summary>
    private async ValueTask JoinStagedValuesOverMissingChangesAsync()
    {
        if (_batchesInDoubt is { Count: > 0 })
        {
            var kind = ResolveMergeMode();
            foreach (var (batch, key, staged) in StagedValuesOfEndedBatches().ToList())
            {
                if (staged.Value is { Length: > 0 } value && IsAnotherChangeMissing(batch, key) && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && !(NotedDeleteUnder(key) > staged.Timestamp))
                    StoreJoined(batch, key, kind, value, row);
            }

            // This leaf's next snapshot can be from before that.
            await LogRowsLeftByCommitsAsync();
        }

        _stagedValuesCarriedOut = null;
    }

    private void StoreJoined(Guid batch, string key, LatticeMergeMode kind, byte[] value, in LwwValue<byte[]> row)
    {
        if (!TryJoinCrdtStateIntoRow(key, kind, value, out var joined) || joined.AsSpan().SequenceEqual(row.Value))
            return;
        var sum = row with { Value = joined, Timestamp = row.Timestamp with { Counter = row.Timestamp.Counter + 1 } };
        MergeIntoProjection(key, sum);
        Cache.SetMergeMode(key, kind);
        (_rowsToTell ??= []).Add(RowLeftByCommit(key, sum, kind, NotedDeleteUnder(key)) with { TransactionId = batch });
    }

    /// <summary>
    /// Whether the row of <paramref name="key"/> may lack the change of another batch. If that one's end is over, the value that <paramref name="batch"/> has staged on top of it is all that still holds the change. It can hold one that was recorded later:
    /// a reader sees a batch from its decision on.
    /// </summary>
    private bool IsAnotherChangeMissing(Guid batch, string key) => _batchesInDoubt?.GetValueOrDefault(key)?.Any(other => other != batch && IsInDoubt(other, key)) == true;

    /// <summary>
    /// Whether <paramref name="transactionId"/>'s terminal settled
    /// <paramref name="key"/> on this leaf without a marked prepare stamp - now,
    /// on an earlier activation, or on the donor this leaf was split from. Reads
    /// the index only: callers hydrate it first.
    /// </summary>
    internal bool IsTerminalWitnessed(Guid transactionId, string key) =>
        _terminalWitness is { } index
        && index.TryGetValue(transactionId, out var witness)
        && witness.Keys.Contains(key);

    /// <summary>What a record says of its batch besides the keys. Returns whether it is in doubt for a key for which this leaf did not know that.</summary>
    private bool NoteMarks(in AppliedTerminalWitness witness)
    {
        if (witness.IsAborted)
            (_abortedBatches ??= []).Add(witness.TransactionId);
        var isNew = false;
        foreach (var key in witness.IsInDoubt ? witness.Keys ?? [] : [])
        {
            _batchesInDoubt ??= new(StringComparer.Ordinal);
            if (!_batchesInDoubt.TryGetValue(key, out var batches))
                _batchesInDoubt[key] = batches = [];
            isNew |= batches.Add(witness.TransactionId);
        }

        return isNew;
    }

    /// <summary>Records that <paramref name="transactionId"/>'s terminal settled <paramref name="key"/> here.</summary>
    private void RecordTerminalWitness(Guid transactionId, string key)
    {
        if (transactionId == Guid.Empty || string.IsNullOrEmpty(key))
            return;
        AddWitnessKey(transactionId, key, DateTime.UtcNow.Ticks);
    }

    /// <summary>
    /// Records that <paramref name="transactionId"/>'s terminal settled every key
    /// in <paramref name="keys"/> here that <paramref name="include"/> admits.
    /// </summary>
    private void RecordTerminalWitness(Guid transactionId, IEnumerable<string> keys, Func<string, bool>? include = null)
    {
        if (transactionId == Guid.Empty)
            return;
        var now = DateTime.UtcNow.Ticks;
        foreach (var key in keys)
        {
            if (!string.IsNullOrEmpty(key) && (include is null || include(key)))
                AddWitnessKey(transactionId, key, now);
        }
    }

    private void AddWitnessKey(Guid transactionId, string key, long recordedAtTicks)
    {
        if (!GetOrAddWitness(ref _terminalWitness, transactionId, recordedAtTicks).Add(key))
            return;
        GetOrAddWitness(ref _pendingWitnessAdds, transactionId, recordedAtTicks).Add(key);
        _pendingWitnessRemoves?.Remove(transactionId);
    }

    private bool IsWitnessToBeStored(Guid transactionId, string key) =>
        _pendingWitnessAdds?.TryGetValue(transactionId, out var pending) == true && pending.Keys.Contains(key);

    /// <summary>Of a witness that was never stored.</summary>
    private void ForgetWitness(Guid transactionId, string key)
    {
        RemoveFrom(_terminalWitness);
        RemoveFrom(_pendingWitnessAdds);

        void RemoveFrom(Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? map)
        {
            if (map?.TryGetValue(transactionId, out var known) == true && known.Keys.Remove(key) && known.Keys.Count == 0)
                map.Remove(transactionId);
        }
    }

    /// <summary>Takes the waiting witnesses, except those that are held back (issue #7091).</summary>
    private Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? TakeWitnessesToStore()
    {
        var adds = _pendingWitnessAdds;
        _pendingWitnessAdds = null;
        foreach (var (batch, key) in _witnessesHeldBack?.Keys.ToArray() ?? [])
        {
            if (adds?.TryGetValue(batch, out var waiting) != true || !waiting.Keys.Remove(key))
                continue;
            if (waiting.Keys.Count == 0)
                adds.Remove(batch);
            GetOrAddWitness(ref _pendingWitnessAdds, batch, waiting.RecordedAtTicks).Add(key);
        }

        return adds is { Count: > 0 } ? adds : null;
    }

    private static HashSet<string> GetOrAddWitness(
        ref Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? map,
        Guid transactionId,
        long recordedAtTicks)
    {
        map ??= new Dictionary<Guid, (HashSet<string>, long)>();
        if (map.TryGetValue(transactionId, out var existing))
            return existing.Keys;

        var keys = new HashSet<string>(StringComparer.Ordinal);
        map[transactionId] = (keys, recordedAtTicks);
        return keys;
    }

    /// <summary>
    /// Makes every change to the witness durable in the sidecar. Called before
    /// every state write: a throw fails that write, so a projection checkpoint
    /// never becomes durable past a terminal whose witness is not.
    /// </summary>
    internal async Task FlushTerminalWitnessAsync()
    {
        LetWitnessesOfDeletedChangesBeStored();
        if (!HasPendingTerminalWitness)
            return;

        var sidecar = TerminalWitnessSidecar;
        if (sidecar is null)
        {
            _pendingWitnessAdds = null;
            _pendingWitnessRemoves = null;
            return;
        }

        var adds = TakeWitnessesToStore();
        var removes = _pendingWitnessRemoves;
        _pendingWitnessRemoves = null;
        if (adds is null && removes is not { Count: > 0 })
            return;
        if (adds is not null)
            (_witnessAddsBeingStored ??= []).Add(adds);
        try
        {
            await sidecar.ApplyAsync(ToWitnesses(adds), removes is { Count: > 0 } ? removes.ToArray() : null);
        }
        catch
        {
            RestorePendingWitness(adds, removes);
            throw;
        }
        finally
        {
            if (adds is not null)
                _witnessAddsBeingStored!.Remove(adds);
        }
    }

    private bool HasManyUnstoredWitnesses => _pendingWitnessAdds?.Values.Sum(static witness => witness.Keys.Count) > MaxWitnessKeysInSnapshot;

    /// <summary>
    /// The witnesses the sidecar may not have yet, for a snapshot of these rows (issue #7141). It can be stored before the
    /// leaf's row, and claim the end of a batch. If the leaf stops then, an end that comes once more would bring back a
    /// change that was deleted. Call in the turn that copies the rows: a witness without the row would be as wrong.
    /// </summary>
    private AppliedTerminalWitness[]? CaptureUnstoredWitnesses()
    {
        Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? unstored = null;
        foreach (var adds in (_witnessAddsBeingStored ?? []).Append(_pendingWitnessAdds ?? []))
        {
            foreach (var (txid, witness) in adds)
                GetOrAddWitness(ref unstored, txid, witness.RecordedAtTicks).UnionWith(witness.Keys);
        }

        foreach (var (batch, key) in DoubtsForSnapshot())
            GetOrAddWitness(ref unstored, batch, _terminalWitness![batch].RecordedAtTicks).Add(key);

        return ToWitnesses(unstored);
    }

    /// <summary>Those of the snapshot the leaf opens from. The next write of its row stores them in the sidecar.</summary>
    private void AdoptWitnesses(AppliedTerminalWitness[]? witnesses)
    {
        foreach (var witness in witnesses ?? [])
        {
            NoteMarks(witness);
            foreach (var key in witness.Keys ?? [])
                AddWitnessKey(witness.TransactionId, key, witness.RecordedAtTicks);
        }
    }

    private void RestorePendingWitness(
        Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? adds,
        HashSet<Guid>? removes)
    {
        if (adds is not null)
        {
            foreach (var (txid, witness) in adds)
            {
                if (_pendingWitnessRemoves?.Contains(txid) ?? false)
                    continue;
                GetOrAddWitness(ref _pendingWitnessAdds, txid, witness.RecordedAtTicks).UnionWith(witness.Keys);
            }
        }

        if (removes is not null)
        {
            foreach (var txid in removes)
            {
                if (_pendingWitnessAdds is null || !_pendingWitnessAdds.ContainsKey(txid))
                    (_pendingWitnessRemoves ??= []).Add(txid);
            }
        }
    }

    private AppliedTerminalWitness[]? ToWitnesses(Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? map)
    {
        if (map is not { Count: > 0 })
            return null;

        var list = new AppliedTerminalWitness[map.Count];
        var i = 0;
        foreach (var (txid, witness) in map)
        {
            var keys = new string[witness.Keys.Count];
            witness.Keys.CopyTo(keys);
            list[i++] = new AppliedTerminalWitness(txid, keys, witness.RecordedAtTicks) { IsAborted = _abortedBatches?.Contains(txid) == true, IsInDoubt = _batchesInDoubt is not null && Array.Exists(keys, key => _batchesInDoubt.GetValueOrDefault(key)?.Contains(txid) == true) };
        }

        return list;
    }

    /// <summary>
    /// The witnesses for the keys at or above <paramref name="splitKey"/>, which a
    /// split moves to the new sibling, or <see langword="null"/> when there are
    /// none. The caller hydrates the index first.
    /// </summary>
    private AppliedTerminalWitness[]? CollectTerminalWitnessesForSibling(string splitKey)
    {
        if (_terminalWitness is not { Count: > 0 } index)
            return null;

        Dictionary<Guid, (HashSet<string> Keys, long RecordedAtTicks)>? moved = null;
        foreach (var (txid, witness) in index)
        {
            foreach (var key in witness.Keys)
            {
                if (string.CompareOrdinal(key, splitKey) >= 0)
                    GetOrAddWitness(ref moved, txid, witness.RecordedAtTicks).Add(key);
            }
        }

        return ToWitnesses(moved);
    }

    /// <summary>
    /// Whether <paramref name="current"/> names a (saga, key) pair that
    /// <paramref name="sent"/> does not, or says something else of its change.
    /// </summary>
    internal static bool HasWitnessNotIn(AppliedTerminalWitness[]? current, AppliedTerminalWitness[]? sent)
    {
        if (current is not { Length: > 0 })
            return false;
        if (sent is not { Length: > 0 })
            return true;

        var known = new Dictionary<(Guid, bool), HashSet<string>>();
        foreach (var witness in sent)
        {
            if (!known.TryGetValue((witness.TransactionId, witness.IsInDoubt), out var keys))
            {
                keys = new HashSet<string>(StringComparer.Ordinal);
                known[(witness.TransactionId, witness.IsInDoubt)] = keys;
            }

            keys.UnionWith(witness.Keys);
        }

        foreach (var witness in current)
        {
            if (!known.TryGetValue((witness.TransactionId, witness.IsInDoubt), out var keys))
                return true;
            foreach (var key in witness.Keys)
            {
                if (!keys.Contains(key))
                    return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Adopts a split donor's witnesses for the keys this sibling receives, as
    /// pending changes that the sibling's birth write makes durable. A union, so
    /// a recovery-path re-call is idempotent; the entries are copied, never
    /// retained, because the payload crosses the grain boundary without a deep
    /// copy.
    /// </summary>
    private bool AdoptTerminalWitnesses(AppliedTerminalWitness[]? witnesses)
    {
        if (witnesses is not { Length: > 0 })
            return false;

        var changed = false;
        foreach (var witness in witnesses)
        {
            if (witness.TransactionId == Guid.Empty || witness.Keys is null)
                continue;
            var isNewlyInDoubt = NoteMarks(witness);
            foreach (var key in witness.Keys)
            {
                if (string.IsNullOrEmpty(key) || (!isNewlyInDoubt && IsTerminalWitnessed(witness.TransactionId, key)))
                    continue;
                AddWitnessKey(witness.TransactionId, key, witness.RecordedAtTicks);
                if (isNewlyInDoubt)
                    GetOrAddWitness(ref _pendingWitnessAdds, witness.TransactionId, witness.RecordedAtTicks).Add(key);
                changed = true;
            }
        }

        return changed;
    }

    /// <summary>
    /// Best-effort prune: asks the registry about every witness recorded at
    /// least <see cref="TerminalWitnessPruneInterval"/> ago, at most once per
    /// interval, and drops those it reads as absent. An absent saga reads
    /// <see cref="TxStatus.InFlight"/>, and a shadow marker for an in-flight saga
    /// passes through the read gate, so a pruned witness can never be needed
    /// again. Any other answer, or a registry fault, keeps the witness. The drop
    /// reaches the sidecar with the next state write.
    /// </summary>
    internal async Task PruneTerminalWitnessAsync()
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId))
            return;

        // A leaf that has recorded nothing and never needed its witness this
        // activation is not made to load it just to prune: nothing it could hold
        // grows while the leaf records nothing.
        if (!_terminalWitnessHydrated && _terminalWitness is not { Count: > 0 })
            return;

        var now = DateTime.UtcNow.Ticks;
        var interval = (TerminalWitnessPruneIntervalOverride ?? TerminalWitnessPruneInterval).Ticks;
        if (now - _lastTerminalWitnessPruneTicks < interval)
            return;
        _lastTerminalWitnessPruneTicks = now;

        // Only a hydrated index knows what the sidecar holds. Hydrating costs one
        // load per activation, and only once something has been recorded or the
        // sidecar may hold entries from an earlier activation.
        try
        {
            await EnsureTerminalWitnessHydratedAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return;
        }

        if (_terminalWitness is not { Count: > 0 } index)
            return;

        List<Guid>? aged = null;
        foreach (var (txid, witness) in index)
        {
            if (now - witness.RecordedAtTicks >= interval)
                (aged ??= []).Add(txid);
        }

        if (aged is null)
            return;

        Dictionary<Guid, TxStatus> statuses;
        try
        {
            statuses = await GetBatchStatusesAsync(await GetRegistryTreeIdAsync() ?? treeId, aged);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var logger = ResolveLogger();
            if (logger is not null && logger.IsEnabled(LogLevel.Debug))
            {
                logger.LogDebug(ex, "Could not read saga decisions to prune the applied-terminal witness of tree '{TreeId}'; keeping it.", treeId);
            }

            return;
        }

        foreach (var txid in aged)
        {
            if (statuses.TryGetValue(txid, out var status) && status == TxStatus.InFlight
                && _terminalWitness!.Remove(txid))
            {
                _pendingWitnessAdds?.Remove(txid);
                _abortedBatches?.Remove(txid);
                (_pendingWitnessRemoves ??= []).Add(txid);
            }
        }
    }

    /// <summary>Deletes the sidecar row, for a leaf being removed.</summary>
    private Task ClearTerminalWitnessSidecarAsync() =>
        TerminalWitnessSidecar is { } sidecar ? sidecar.ClearAsync() : Task.CompletedTask;
}
