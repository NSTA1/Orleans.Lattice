using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Commits that an opening applies before it has read every delete (issue #7031). It holds the newest ones back, but only
/// so many (<see cref="RecentCommitsHeld"/>). One that a range delete overtook, and that stands before it in the log,
/// would be deleted with the row or hide what the delete had removed.
/// <para>
/// So a prepare names the newest delete under its key (<see cref="WalRecord.BuildsOnDelete"/>). A commit that lands above
/// one its prepare did not name logs the row it leaves. An opening then knows the delete from that record, and holds such
/// a commit back to the end.
/// </para>
/// </summary>
/// <remarks>
/// The model is <c>spec/wal/WalDeleteOrder.tla</c>, variant <c>EarlyCommits</c>. A leaf that stops between a commit and
/// that record, and a commit that a silo of v10.6.0 applied, leave the opening as it was.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The delete that each open CRDT change of a batch names, by batch and key.</summary>
    private Dictionary<Guid, Dictionary<string, HybridLogicalClock>>? _deletesUnderPrepares;

    /// <summary>
    /// The stamp each row had before an opening applied a commit to it ahead of the deletes, or the default if there was
    /// none. The commit gives the row a newer one, and what a delete removed is older than that. It speaks of what is still
    /// in the row, so it has to go with that:
    /// <list type="bullet">
    /// <item>A commit applied early sets it, unless there is one. The default says that nothing was there which a delete could have
    /// removed, and stays for the commits that follow: one of v10.6.0 does not say if it came after the delete.</item>
    /// <item>Any delete that takes the row's place ends it: of one key, of a range, of a batch, or one that a change names. A delete that the
    /// row outlives, being newer, leaves it.</item>
    /// <item>A plain value that takes the row's place has nothing older in it. The next change on it renews the stamp.</item>
    /// <item>A copy that is joined into the row leaves it: what the row held stays in there.</item>
    /// <item>A row that leaves with a division takes it along, and the new leaf reads on its own.</item>
    /// </list>
    /// </summary>
    private Dictionary<string, HybridLogicalClock>? _stampsBeforeEarlyCommits;

    /// <summary>The rows that commits have left above a delete their prepare did not name, until they are logged.</summary>
    private List<WalRecord>? _rowsToTell;

    /// <summary>
    /// The delete a CRDT change of <paramref name="key"/> that is prepared now has to name. If there is none its record names zero, since
    /// v10.6.0 says nothing at all. Notes nothing, as the change is not in the row yet.
    /// </summary>
    /// <param name="key">The key.</param>
    /// <param name="preparedAt">The stamp of the prepare, if an expired row is to count as deleted (<see cref="HadExpired"/>).</param>
    private HybridLogicalClock? DeleteUnderPrepare(string key, HybridLogicalClock preparedAt = default)
    {
        var known = NotedDeleteUnder(key);
        if (Cache.TryPeekRow(key, out var row, out _))
            return (row.IsTombstone || HasReplacedWhatIsOlder(key, row) || CountsAsDeleted(row, preparedAt)) && !(known >= row.Timestamp) ? row.Timestamp : known;

        foreach (var (passed, tombstone) in _recentDeletes ?? [])
        {
            if (!(known >= tombstone.Timestamp) && passed.DeleteScope!.Covers(passed, key))
                known = tombstone.Timestamp;
        }

        return known;
    }

    /// <summary>
    /// What the prepare of a CRDT change that is logged now names. One that a copy brings with its own stamp does not name what is newer than that: it was prepared before, and comes again
    /// or late, after the batch that replaced the row here has ended. Another cluster's stamp does not tell that, as its clock can be behind.
    /// </summary>
    private HybridLogicalClock NamedByChange(string key, HybridLogicalClock stamp, bool isCarried) =>
        (DeleteUnderPrepare(key, stamp) is { } delete && !(isCarried && delete > stamp && string.IsNullOrEmpty(LatticeOriginContext.Current)) ? delete : HybridLogicalClock.Zero) is var here
        && isCarried && LatticeTerminalMadeOnContext.Of(key) is { } madeOn && madeOn > here ? madeOn : here;

    private static HybridLogicalClock? DeleteNamed(Dictionary<string, HybridLogicalClock>? named, string key) =>
        named?.TryGetValue(key, out var delete) == true ? delete : null;

    private void NoteDeleteUnderPrepare(Guid batch, string key, HybridLogicalClock? delete)
    {
        if (delete is not { } named)
            return;
        _deletesUnderPrepares ??= [];
        if (!_deletesUnderPrepares.TryGetValue(batch, out var keys))
            _deletesUnderPrepares[batch] = keys = new(StringComparer.Ordinal);
        keys[key] = named;
    }

    /// <summary>
    /// What is older than the delete that the prepare names was gone when the change was made. The opening may not have
    /// read that delete yet. The same for a row that had expired at <paramref name="preparedAt"/>.
    /// </summary>
    private void DropWhatThePrepareWasMadeOn(Guid batch, string key, HybridLogicalClock? delete, HybridLogicalClock preparedAt)
    {
        var hasRow = Cache.TryPeekRow(key, out var before, out _);
        if (hasRow && CountsAsDeleted(before, preparedAt))
        {
            DropExpired(key, before);
            CancelChangesGoneWithRow(key, before.Timestamp);
            NoteExpiredRowRemoved(batch, key, before.Timestamp);
        }

        if (delete is not { } named || named == HybridLogicalClock.Zero)
            return;
        TakeBatchValueItWasMadeOn(key, named);
        if (Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone && (row.Timestamp < named || WasOlderBeforeEarlyCommit(key, named)))
            ReplaceWithDelete(key, named);
        // It may name a row that had expired. A later write with a new expiry has brought that back, and then nothing was deleted.
        if (!hasRow || before.IsTombstone || before.ExpiresAtTicks <= preparedAt.WallClockTicks || before.Timestamp <= named)
            NoteDeleteUnder(key, named);
    }

    /// <summary>The open changes that were prepared before the expired row was written, at <paramref name="writtenAt"/>, have gone with it, whenever their batches end. The delete that is logged does not name them as open.</summary>
    private void CancelChangesGoneWithRow(string key, HybridLogicalClock writtenAt)
    {
        foreach (var batch in _batchesByKey.Of(key)?.ToArray() ?? [])
        {
            if (IsCrdtChange(batch, key) && _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var change) == true && change.Timestamp < writtenAt)
                CancelChange(batch, key);
        }
    }

    /// <summary>
    /// The end of the <paramref name="batch"/> has removed an expired row. Logged as a delete at the row's stamp, before which the batches that had ended lie: an opening reads their ends only after all
    /// changes, and does not see otherwise what was in the row.
    /// </summary>
    private void NoteExpiredRowRemoved(Guid batch, string key, HybridLogicalClock stamp)
    {
        if (!_replayBarrierSatisfied)
            return;
        var scope = ScopeOfOpenBatches(key);
        (_rowsToTell ??= []).Add(RowLeftByCommit(key, LwwValue<byte[]>.Tombstone(stamp), LatticeMergeMode.LwwRegister, delete: null) with
        {
            TransactionId = batch, KnowsDeletes = false, DeleteScope = scope with { OpenBatches = [.. scope.OpenBatches ?? [], batch] },
        });
    }

    /// <summary>
    /// Whether the <paramref name="row"/> had expired when a batch's change was prepared at <paramref name="preparedAt"/>. It goes by the stamps alone, so that
    /// an open leaf, an opening, a backup and another owner of the key say the same. A row that was written after the prepare goes with its expiry, and the change with it.
    /// </summary>
    internal static bool HadExpired(in LwwValue<byte[]> row, HybridLogicalClock preparedAt) =>
        !row.IsTombstone && row.ExpiresAtTicks != 0 && row.ExpiresAtTicks <= preparedAt.WallClockTicks && row.Timestamp < preparedAt;

    /// <summary>
    /// The rule for two whole rows of a key that meet: a copy and the row here, or a row and a record of the log that tells one. If the <paramref name="older"/> had expired when the <paramref name="newer"/> was
    /// written, and that has no expiry, the older is not in it, since a row keeps the expiry of all it holds. Joined with it all the same, its expiry would hide the newer. So it adds nothing. A single change is no whole row: one
    /// that is made on an expired counter stays hidden with it.
    /// </summary>
    internal static bool HadExpiredBefore(in LwwValue<byte[]> older, in LwwValue<byte[]> newer) =>
        older.ExpiresAtTicks != 0 && newer is { ExpiresAtTicks: 0, IsTombstone: false } && HadExpired(older, newer.Timestamp);

    /// <summary><see cref="HadExpiredBefore"/>, in a tree that does not declare its kind (<see cref="CountsAsDeleted"/>).</summary>
    private bool AddsNothingTo(in LwwValue<byte[]> newer, in LwwValue<byte[]> older) => HadExpiredBefore(older, newer) && !MayBeReplicated;

    /// <summary>
    /// Whether a change that was prepared then starts from nothing (<see cref="HadExpired"/>). Not in a tree that declares its kind: another cluster may get the batch before the write with the expiry, and could
    /// not know. The change brings the row back there, as in v10.6.0 (<see cref="BringsExpiredBack"/>).
    /// </summary>
    private bool CountsAsDeleted(in LwwValue<byte[]> row, HybridLogicalClock preparedAt) => HadExpired(row, preparedAt) && !MayBeReplicated;

    /// <summary>
    /// Whether a change that was prepared then ends the expiry of the <paramref name="row"/>, in a tree that declares its kind. Also if the row is newer than the change: an opening that reads the log again finds
    /// the expiry first, and then the batch.
    /// </summary>
    internal static bool BringsExpiredBack(in LwwValue<byte[]> row, HybridLogicalClock preparedAt, bool isDeclared) =>
        isDeclared && !row.IsTombstone && row.ExpiresAtTicks <= preparedAt.WallClockTicks;

    /// <summary>Removes the row as a clean-up does: with a delete at the row's own stamp, which changes name from then on.</summary>
    private void DropExpired(string key, in LwwValue<byte[]> row)
    {
        ReplaceWithDelete(key, row.Timestamp);
        NoteDeleteUnder(key, row.Timestamp);
    }

    /// <summary>
    /// A direct change would stay hidden in the expired <paramref name="row"/>. But if the open change of a batch was prepared after the expiry, the key lives again with that, and both start from
    /// nothing. Returns whether the row was removed.
    /// </summary>
    private bool DropExpiredBelowOpenChange(string key, in LwwValue<byte[]> row, long expiresAtTicks)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (IsCrdtChange(batch, key) && _pendingTx!.GetValueOrDefault(batch)?.TryGetValue(key, out var change) == true
                && CountsAsDeleted(row, change.Timestamp) && expiresAtTicks <= change.Timestamp.WallClockTicks)
            {
                DropExpired(key, row);
                return true;
            }
        }

        // After a division the prepare is on the leaf that the key came from, and that has told when it was made.
        foreach (var ((_, of), (at, deletes)) in _preparesOpenElsewhere ?? [])
        {
            if (of == key && !deletes && CountsAsDeleted(row, at) && expiresAtTicks <= at.WallClockTicks)
            {
                DropExpired(key, row);
                return true;
            }
        }

        return false;
    }

    private bool WasOlderBeforeEarlyCommit(string key, HybridLogicalClock delete) =>
        _stampsBeforeEarlyCommits?.TryGetValue(key, out var before) == true && before != default && before < delete
        && !(Cache.TryPeekRow(key, out var row, out _) && HasReplacedWhatIsOlder(key, row));

    /// <summary>
    /// Whether a commit was applied to the row ahead of <paramref name="delete"/>, which <paramref name="change"/> names,
    /// so that the row's stamp does not tell what the delete removed. The row that a commit has left takes the place of
    /// one that does not know this delete.
    /// </summary>
    private bool HidesWhatWasDeleted(in LatticeMutation change, HybridLogicalClock? known, HybridLogicalClock delete) =>
        _stampsBeforeEarlyCommits?.ContainsKey(change.Key) == true && Cache.TryPeekRow(change.Key, out var row, out _) && !row.IsTombstone
        && (change.IsRowLeftByCommit ? !(known >= delete) : WasOlderBeforeEarlyCommit(change.Key, delete));

    /// <summary>Puts the tombstone in the row's place, also if the row is newer.</summary>
    private void ReplaceWithDelete(string key, HybridLogicalClock delete)
    {
        var isMigrated = Cache.TryPeekRow(key, out var row, out _) && row.IsMigrated;
        RemoveEntry(key);
        MergeIntoProjection(key, LwwValue<byte[]>.Tombstone(delete) with { IsMigrated = isMigrated });
    }

    /// <summary>
    /// Whether an opening has to hold this commit back to the end: a prepare of it is older than the newest delete known
    /// under its key, and does not name it. That delete, which says whether the batch came before it, may stand further
    /// on in the log. One that has been read, and is <paramref name="held"/> back, says that at once. A newer prepare came
    /// after the delete, also one of v10.6.0, which names none.
    /// </summary>
    private bool WaitsForDeleteItDoesNotName(Guid batch, List<DeferredTerminal> held)
    {
        if (_pendingTxDeltas?.TryGetValue(batch, out var changes) != true
            || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return false;
        var named = _deletesUnderPrepares?.GetValueOrDefault(batch);
        foreach (var key in changes!.Keys)
        {
            // The delete is the row itself if the leaf's snapshot is ahead of what it has read.
            var known = Cache.TryPeekRow(key, out var row, out _) && row.IsTombstone ? row.Timestamp : NotedDeleteUnder(key);
            if (known is { } delete && prepared!.TryGetValue(key, out var prepare) && prepare.Timestamp < delete
                && !(DeleteNamed(named, key) >= delete)
                && !held.Exists(read => read.Mutation.Timestamp == delete && IsScoped(read.Mutation) && read.Mutation.DeleteScope!.Covers(read.Mutation, key)))
                return true;
        }

        return false;
    }

    /// <summary>Call before an opening applies this commit ahead of deletes it has not read.</summary>
    private void NoteStampsBeforeEarlyCommit(Guid batch)
    {
        if (_pendingTxDeltas?.TryGetValue(batch, out var changes) != true)
            return;
        foreach (var key in changes!.Keys)
        {
            var isLive = Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone;
            if (_stampsBeforeEarlyCommits?.ContainsKey(key) != true)
                (_stampsBeforeEarlyCommits ??= new(StringComparer.Ordinal))[key] = isLive ? row.Timestamp : default;
        }
    }

    /// <summary>
    /// Call once a commit has added its change to the row of <paramref name="key"/>. If the row stands on a delete that
    /// the prepare did not name, or on a copy that did not say that the change was missing, it has to be logged, with <see cref="LogRowsLeftByCommitsAsync"/>. The record names the
    /// <paramref name="batch"/>, so that a reader can tell as well which open deletes come after the change.
    /// </summary>
    private void NoteRowLeftByCommit(Guid batch, string key, LatticeMergeMode kind, HybridLogicalClock? named)
    {
        var isNotInCopy = _changesNotInCopy?.Remove((batch, key)) == true;
        if (!_replayBarrierSatisfied)
            return;
        var delete = NotedDeleteUnder(key);
        if (((delete is null || named >= delete) && !isNotInCopy)
            || !Cache.TryGetRow(key, out var row) || row.IsTombstone || IsRowInDoubt(key))
            return;

        (_rowsToTell ??= []).Add(RowLeftByCommit(key, row, kind, delete) with { TransactionId = batch, DeleteScope = OpenBesideChange(key) });
    }

    /// <summary>The record of a row as a commit has left it. As maintenance, since views, backups and other regions get the change from the prepare and the commit.</summary>
    private WalRecord RowLeftByCommit(string key, in LwwValue<byte[]> row, LatticeMergeMode kind, HybridLogicalClock? delete) => new()
    {
        TreeId = state.State.TreeId ?? string.Empty,
        ShardIndex = state.State.ShardIndex ?? 0,
        Op = row.IsTombstone ? MutationKind.Delete : MutationKind.Set,
        Key = key,
        Value = row.IsTombstone ? null : row.Value,
        Timestamp = row.Timestamp,
        IsTombstone = row.IsTombstone,
        ExpiresAtTicks = row.IsTombstone ? 0 : row.ExpiresAtTicks,
        OriginClusterId = RowOrigin(row.OriginClusterId) ?? (string.IsNullOrEmpty(LocalOrigin) ? null : LatticeRowOrigin.LeafOnly),
        VectorClock = row.VectorClock,
        Category = MutationCategory.Maintenance,
        Mode = IsCrdtTree ? kind : LatticeMergeMode.LwwRegister,
        JoinedAs = kind == LatticeMergeMode.LwwRegister ? null : kind,
        BuildsOnDelete = delete,
        ReplacedAt = (row.IsTombstone ? row.Timestamp : delete) is { } noted && ReplacedAt(key, noted) is var at && at < noted ? at : null,
        KnowsDeletes = true,
        IsCarriedStamp = true, // Such a stamp is not measured against how far the log partition's clock has gone.
    };

    /// <summary>Logs the rows that commits have left. If that fails they are kept, and logged with the next commit or when this one is sent again.</summary>
    private async ValueTask LogRowsLeftByCommitsAsync()
    {
        if (_rowsToTell is not { Count: > 0 } rows)
            return;
        _rowsToTell = null;
        if (ResolveCommitLogWriter() is not { } writer)
            return;

        TellWhatStays(rows);
        IReadOnlyList<long> offsets;
        try
        {
            offsets = await AppendManyRoutedAsync(writer, rows, StampedRouting(WalRoutingStamp.None));
        }
        catch
        {
            (_rowsToTell ??= []).InsertRange(0, rows);
            throw;
        }

        foreach (var row in rows)
            NoteDeleteNamed(row.Key, row.BuildsOnDelete);
        MarkLiveAppendApplied(rows, offsets);
    }
}
