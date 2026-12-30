using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A batch prepares to delete a key, or to write it as a plain value, and somebody changes the key as a CRDT before the batch ends
/// (issue #7182). The row then holds amounts from before and after the prepare and has a newer stamp, so the batch's end found
/// nothing to do: the old amount stayed, and a confirmed value was lost.
/// <para>
/// So the leaf keeps the changes that come after the prepare. When the batch ends, its delete or value goes above the row, and
/// they are added to it once more, as if it had ended when it was prepared.
/// </para>
/// </summary>
/// <remarks>
/// A change that the leaf does not know of must not be lost. So the list notes which row it left after each change, and counts
/// only while that is there. Whatever else writes the row leaves another one, and the batch's end then leaves the
/// row alone, as before. So does a leaf that opens from a snapshot of the time between, and one that gets the key by a division.
/// The leaf waits with that snapshot for a while (<see cref="KeepsChangesBesideOpenBatch"/>).
/// <para>
/// Never with what another cluster has a part in. Each cluster would decide this for itself, and one cannot know what the other had
/// seen when the batch prepared, so the two would differ for good.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>More than this many changes beside one open batch are not kept.</summary>
    internal const int MaxChangesBesideBatch = 64;

    private sealed class ChangesBeside(Guid batch, HybridLogicalClock preparedAt)
    {
        internal Guid Batch { get; } = batch;

        /// <summary>The stamp of the prepare. One that is made again has a newer one, and what was changed until then came before it.</summary>
        internal HybridLogicalClock PreparedAt { get; } = preparedAt;

        /// <summary>The changes in their order. One of a batch has no expiry, and ends that of the row.</summary>
        internal List<(byte[] Delta, LatticeMergeMode Mode, long? ExpiresAtTicks)> Changes { get; } = [];

        /// <summary>The row that holds what was there before the prepare, and <see cref="Changes"/>.</summary>
        internal StoredRow Row { get; set; }

        internal bool IsGivenUp { get; set; }

        /// <summary>The delete or value of an earlier batch that lies under the row, if that ended meanwhile. It got a stamp above the row then, and is older all the same.</summary>
        internal HybridLogicalClock? EarlierUnder { get; set; }

        /// <summary>
        /// A later plain value that was in the row before any change was noted here. The batch does not replace it. But an older change that ended after it
        /// lies on it, and goes when the batch ends: the value comes back then, with <see cref="Changes"/> on top. Not a delete: a batch's delete takes the
        /// older change with it by the note of the row (<see cref="OpenDeleteAbove"/>), and a value that was deleted before its end takes nothing. On a leaf that was told of the batch it
        /// is what stays, and that can be the batch's own delete.
        /// </summary>
        internal LwwValue<byte[]>? LaterUnder { get; init; }

        /// <summary>Whether the row holds a change that was prepared before this batch, and ended since.</summary>
        internal bool HoldsOlder { get; set; }
    }

    /// <summary>
    /// Tells one stored row of a key from another. The number is new each time the row is stored. A leaf that reads its log again stores it without
    /// changing it, so then stamp and value say whether it is the same. An expiry can change without either.
    /// </summary>
    private readonly record struct StoredRow(HybridLogicalClock Stamp, long Number, long ExpiresAtTicks, byte[]? Value);

    /// <summary>The number of a row that another leaf has told of, or this one before it opened. Only its stamp is known.</summary>
    private const long ToldOnly = -1;

    private StoredRow? RowNow(string key) =>
        Cache.TryGetRow(key, out var row) && _keyDeliverySequences?.TryGetValue(key, out var number) == true ? new(row.Timestamp, number, row.ExpiresAtTicks, row.Value) : null;

    /// <summary>Whether the row is still the one that <paramref name="beside"/> left.</summary>
    private bool IsRowOf(ChangesBeside beside, string key) =>
        RowNow(key) is { } now && now.Stamp == beside.Row.Stamp && (beside.Row.Number == ToldOnly || (now.ExpiresAtTicks == beside.Row.ExpiresAtTicks
        && (now.Number == beside.Row.Number || (now.Value is not null && beside.Row.Value is not null && now.Value.AsSpan().SequenceEqual(beside.Row.Value)))));

    private Dictionary<(Guid Batch, string Key), ChangesBeside>? _changesBeside;

    /// <summary>Whether another cluster may have a part in this tree. Only one that declares its kind is replicated (<see cref="ReplicatesToOthers"/>).</summary>
    private bool MayBeReplicated => DeclaredMergeMode() is not null;

    /// <summary>The batches that are open and delete <paramref name="key"/> or write it as a plain value.</summary>
    private List<(Guid Batch, LwwValue<byte[]> Prepared)>? OpenReplacementsOf(string key)
    {
        var open = _batchesByKey.Of(key);
        if (open is null && _replacementsOpenElsewhere is not { Count: > 0 } && !IsReplacedByPrepareBeingLogged(key))
            return null;
        List<(Guid, LwwValue<byte[]>)> replacements = [];
        foreach (var batch in open ?? [])
        {
            if (_pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) == true && !IsCrdtChange(batch, key)
                && !WasChangeCancelled(batch, key) && !IsPrepareOfOtherShards(batch, key))
                replacements.Add((batch, prepared));
        }

        // Only the leaf the key came from has their prepares, and has told of them.
        foreach (var ((batch, of), at) in _replacementsOpenElsewhere ?? [])
        {
            if (of == key && _recentlyTerminal?.Contains(batch) != true && _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true)
                replacements.Add((batch, new() { Timestamp = at, IsTombstone = _preparesOpenElsewhere?.GetValueOrDefault((batch, key)).Deletes == true }));
        }

        replacements.AddRange(ReplacementsBeingLogged(key));
        return replacements;
    }

    /// <summary>
    /// What the row of a batch's change says of them. An opening may read the row before the ends of all, and does not know then which was still open.
    /// </summary>
    private DeleteScope? OpenBesideChange(string key) =>
        OpenReplacementsOf(key) is { Count: > 0 } open ? new() { OpenBatches = [.. open.Select(static one => one.Batch)] } : null;

    /// <summary>
    /// Call before a CRDT change stamped <paramref name="at"/>, a batch's with the stamp of its prepare, is added to the row, and
    /// <see cref="NoteChangeBeside"/> after, both in one turn. <see langword="null"/> if no open batch replaces the key.
    /// </summary>
    private List<(ChangesBeside Beside, bool IsAfter)>? OpenBatchesOver(string key, HybridLogicalClock at, string? origin)
    {
        if (MayBeReplicated)
            return null;
        List<(ChangesBeside, bool)>? over = null;
        foreach (var (batch, prepared) in OpenReplacementsOf(key) ?? [])
            Note(batch, prepared);
        return over;

        void Note(Guid batch, in LwwValue<byte[]> prepared)
        {
            var hasRow = Cache.TryPeekRow(key, out var row, out _);
            var isKnown = string.IsNullOrEmpty(prepared.OriginClusterId) && string.IsNullOrEmpty(origin) && !(hasRow && !string.IsNullOrEmpty(row.OriginClusterId))
                && at != prepared.Timestamp;
            var isAfter = at > prepared.Timestamp;
            var isLater = hasRow && row.Timestamp >= prepared.Timestamp && !HoldsOnlyWhatIsBelow(key, prepared.Timestamp);
            var isOnValue = isLater && !row.IsTombstone && Cache.GetMergeMode(key) is null;
            // An opening has not read the row yet that the list was told for.
            if (_changesBeside?.TryGetValue((batch, key), out var told) == true && told.Row.Number == ToldOnly && !(hasRow && row.Timestamp >= told.Row.Stamp))
                return;
            // A list without a change begins anew if the row is another one: an earlier batch that has ended may have stored it below this one.
            if (_changesBeside?.TryGetValue((batch, key), out var beside) != true || beside!.PreparedAt != prepared.Timestamp
                || (((!beside.IsGivenUp && beside.Changes.Count == 0) || isOnValue) && !IsRowOf(beside, key)))
            {
                (_changesBeside ??= [])[(batch, key)] = beside = new(batch, prepared.Timestamp)
                {
                    IsGivenUp = isLater && !isOnValue,
                    LaterUnder = isOnValue ? row : null,
                };
            }
            else if (!IsRowOf(beside, key))
            {
                beside!.IsGivenUp = true;
            }

            beside!.IsGivenUp |= !isKnown;
            (over ??= []).Add((beside, isAfter));
        }
    }

    /// <summary>
    /// The same for a row that a commit has left and logged, before it is read into the row. It holds what was there and what the commit
    /// <paramref name="added"/>, whose end comes later in the log.
    /// </summary>
    private List<(ChangesBeside Beside, bool IsAfter)>? OpenBatchesOverRowOf(in LatticeMutation left, out (byte[] Delta, LatticeMergeMode Mode) added)
    {
        added = default;
        var over = left.IsRowLeftByCommit && _pendingTxDeltas?.GetValueOrDefault(left.TransactionId)?.TryGetValue(left.Key, out added) == true
            && _pendingTx?.GetValueOrDefault(left.TransactionId)?.TryGetValue(left.Key, out var prepared) == true
            ? OpenBatchesOver(left.Key, prepared.Timestamp, prepared.OriginClusterId) : null;
        // A batch that had ended before the change did not take it out.
        var open = left.DeleteScope?.OpenBatches;
        over?.RemoveAll(one => one is { IsAfter: false, Beside.LaterUnder: not null } && open.AsSpan().Contains(one.Beside.Batch) != true);
        return over;
    }

    private void NoteChangeBeside(List<(ChangesBeside Beside, bool IsAfter)>? over, string key, byte[] delta, LatticeMergeMode mode, long? expiresAtTicks)
    {
        foreach (var (beside, isAfter) in over ?? [])
        {
            if (beside.IsGivenUp)
                continue;
            // What was prepared before the batch and ends first goes with what was there.
            if (isAfter && !beside.Changes.Exists(noted => noted.Mode == mode && noted.ExpiresAtTicks == expiresAtTicks && noted.Delta.AsSpan().SequenceEqual(delta)))
                beside.Changes.Add((delta, mode, expiresAtTicks));
            beside.HoldsOlder |= !isAfter;
            var row = RowNow(key);
            beside.IsGivenUp = row is null || beside.Changes.Count > MaxChangesBesideBatch;
            beside.Row = row.GetValueOrDefault();
        }
    }

    /// <summary>
    /// What was changed beside the <paramref name="batch"/> that ends now, if the row holds just that and what comes before the batch, and if it
    /// can be added to what the batch has <paramref name="prepared"/>. Not if a delete or a plain value lies under the row that is not older
    /// than that: it has replaced what the batch did. An opening meets that, as it reads a change before the ends of the batches it came after.
    /// </summary>
    private ChangesBeside? ChangesMadeBeside(Guid batch, string key, in LwwValue<byte[]> prepared)
    {
        if (_changesBeside?.TryGetValue((batch, key), out var beside) != true || beside is not { IsGivenUp: false, Changes: var changes }
            || beside.PreparedAt != prepared.Timestamp || !IsRowOf(beside, key) || MayBeReplicated
            || (beside.LaterUnder is null ? NotedDeleteUnder(key) is { } noted && noted >= prepared.Timestamp && noted != beside.EarlierUnder : !beside.HoldsOlder))
            return null;
        if (changes.Count == 0)
            return beside;
        var kind = changes[0].Mode;
        var under = beside.LaterUnder ?? prepared;
        return changes.TrueForAll(change => change.Mode == kind)
            && (under.IsTombstone || IsStateOf(ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId!), kind), under.Value)) ? beside : null;
    }

    /// <summary>Whether the open <paramref name="batch"/> changes the row when it ends, although the row has a newer stamp than its prepare.</summary>
    private bool ChangesNewerRow(Guid batch, string key) =>
        _changesBeside?.GetValueOrDefault((batch, key)) is { IsGivenUp: false } beside && (beside.LaterUnder is null || beside.HoldsOlder) && IsRowOf(beside, key);

    /// <summary>
    /// The lists of the batches that are open on <paramref name="key"/>, or being logged, and were prepared after <paramref name="ended"/>, which ends
    /// now and moves the row. What it stores comes before them, so give them the row it leaves, and its new stamp, with <see cref="FollowRow"/>.
    /// </summary>
    private List<ChangesBeside>? ListsOfLaterBatches(string key, HybridLogicalClock ended)
    {
        List<ChangesBeside>? later = null;
        if (_changesBeside is not { Count: > 0 } kept)
            return null;
        foreach (var (batch, prepared) in OpenReplacementsOf(key) ?? [])
        {
            if (prepared.Timestamp > ended && kept.TryGetValue((batch, key), out var beside) && !beside.IsGivenUp && IsRowOf(beside, key))
                (later ??= []).Add(beside);
        }

        return later;
    }

    private void FollowRow(List<ChangesBeside>? lists, string key, HybridLogicalClock ended)
    {
        foreach (var beside in lists ?? [])
        {
            beside.IsGivenUp = RowNow(key) is null;
            beside.Row = RowNow(key).GetValueOrDefault();
            beside.EarlierUnder = ended;
        }
    }

    /// <summary>
    /// For a leaf that gets the key, or opens from a snapshot: the row once the open <paramref name="batch"/> has ended, and the stamp of the row now.
    /// <see langword="null"/> if nothing was changed beside the batch: the stamps say it then.
    /// </summary>
    private (LwwValue<byte[]> Row, HybridLogicalClock On)? WhatStaysAfter(string key, Guid batch, in LwwValue<byte[]> prepared)
    {
        // The row goes with its note as a rule (InItsPlace). Not if a newer delete lies under it: no stamp says then that the batch's delete removes it.
        if (prepared.IsTombstone && HoldsOnlyWhatIsBelow(key, prepared.Timestamp) && Cache.TryPeekRow(key, out var older, out _) && !older.IsTombstone
            && InItsPlace(key, older).Timestamp is var place && place >= prepared.Timestamp)
            return (prepared, place);
        if (ChangesMadeBeside(batch, key, prepared) is not { } known || (known.LaterUnder is null && (known.Changes.Count == 0 || !(prepared.IsTombstone || prepared.Value is not null)))
            || !Cache.TryPeekRow(key, out var row, out _))
            return null;
        var left = known.LaterUnder ?? prepared;
        foreach (var (delta, mode, expiresAtTicks) in known.Changes)
            left = left with { Value = AddChange(key, delta, mode, left.IsTombstone ? null : left.Value), IsTombstone = false, ExpiresAtTicks = Math.Max(left.ExpiresAtTicks, expiresAtTicks ?? 0) };
        return (left, InItsPlace(key, row).Timestamp);
    }

    /// <summary>
    /// The lists of the batches that were prepared before <paramref name="ended"/>. What it has <paramref name="stored"/> is later than they are, and all
    /// that is on it now came after both.
    /// </summary>
    private void BeginAnewForEarlierBatches(string key, HybridLogicalClock ended, in LwwValue<byte[]> stored, ChangesBeside? beside)
    {
        if (_changesBeside is not { Count: > 0 } kept || RowNow(key) is not { } row)
            return;
        foreach (var (batch, prepared) in OpenReplacementsOf(key) ?? [])
        {
            if (prepared.Timestamp >= ended || batch == beside?.Batch || !kept.ContainsKey((batch, key)))
                continue;
            var anew = new ChangesBeside(batch, prepared.Timestamp) { LaterUnder = stored, Row = row };
            anew.Changes.AddRange(beside?.Changes ?? []);
            kept[(batch, key)] = anew;
        }
    }

    /// <summary>Call once the batch's delete or value has been stored above the row.</summary>
    private void AddChangesAgain(string key, ChangesBeside beside, in LwwValue<byte[]> before)
    {
        // Whatever was in the row and may have had no place there is gone, so the row is logged again.
        _keysInDoubt?.Remove(key);
        foreach (var (delta, mode, expiresAtTicks) in beside.Changes)
        {
            Cache.TryPeekRow(key, out var row, out _);
            NotePlainValueUnder(key, row);
            if (row.IsTombstone)
                NoteDeleteUnder(key, row.Timestamp);
            var stamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp);
            var folded = FoldPreparedCrdtDelta(key, delta, mode, stamp);
            StoreEntry(key, before with { Value = folded, Timestamp = stamp, ExpiresAtTicks = expiresAtTicks is { } expiry ? Math.Max(expiry, row.ExpiresAtTicks) : 0, IsMigrated = false });
            Cache.SetMergeMode(key, mode);
            AdvanceProjectionClock(stamp);
            PublishVersionAdvance(stamp);
        }

        if (beside.Changes.Count > 0)
            NoteRowLeftByCommit(beside.Batch, key, beside.Changes[^1].Mode, named: null);
    }

    private void ForgetChangesBeside(Guid batch)
    {
        if (_changesBeside is not { Count: > 0 } kept)
            return;
        foreach (var of in kept.Keys)
        {
            if (of.Batch == batch)
                kept.Remove(of);
        }

        StoreSnapshotThatHadToWait();
    }
}
