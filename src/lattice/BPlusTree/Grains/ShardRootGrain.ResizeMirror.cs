using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The online-resize mirror of a key-routed write, made at this copy's own
/// stamps (issue #4522).
/// <para>
/// A resize mirrors each write this shard applies onto the destination copy R,
/// which becomes authoritative at the swap. It used to forward the operation
/// itself, in parallel with the local apply, so R re-minted every mirrored
/// write on its own clock. R's clock does not order those writes against a
/// saga's prepare stamp P minted here: a plain write acknowledged here below P
/// could land on R above P and beat the saga's value there (a torn batch on R,
/// and once acknowledged a lost committed write); an unmarked mirrored prepare
/// fell back to R's dominating drain.
/// </para>
/// <para>
/// The mirror now runs after the local apply and reads back what the apply
/// stored, so R holds exactly this copy's history:
/// </para>
/// <list type="bullet">
/// <item><description>
/// A saga prepare is forwarded as the same operation carrying each key's
/// original prepare stamp, so R buckets it AT P and marks it, and R's leaf
/// clock merges past P.
/// </description></item>
/// <item><description>
/// Any other write is forwarded as the rows it left here - value, tombstone and
/// expiry at this copy's stamp - through a last-writer-wins merge, so R never
/// re-mints it. The merge advances R's leaf clock past each stamp, so a write R
/// mints after the swap still sorts above them. A typed CRDT delta apply and a
/// bulk append mirror this way too, and R joins a mirrored CRDT row into a CRDT
/// row it holds of its own rather than resolving last-writer-wins (issue #4618).
/// </description></item>
/// </list>
/// <para>
/// A merge already carries its rows' own stamps, so it forwards the operation
/// unchanged. A range delete is forwarded as the tombstones it left here (issue
/// #7062). R may not have the keys yet, and a range delete leaves nothing where
/// it finds no row, so the page of the copy that arrives later would bring them
/// back. With R on this copy's lineage, the stamps a saga's terminal carries are
/// carried to R too.
/// </para>
/// </summary>
internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// Mirrors the write this shard has just applied to <paramref name="keys"/>
    /// to the resize destination, at this copy's own stamps. A saga prepare is
    /// forwarded as <paramref name="preparedForward"/> carrying each key's
    /// original prepare stamp; any other write as the rows the apply stored. A
    /// no-op when no resize mirror is active. Throws when a prepared key's bucket
    /// cannot be found, so the write fails rather than mirror an unmarked
    /// prepare that R would stamp on its own clock. <paramref name="rowsWritten"/> is
    /// <see langword="false"/> for a write that reported it stored nothing, whose keys
    /// may have no row; any other key with no row fails the write, see
    /// <see cref="AppliedRowsAsync"/>.
    /// </summary>
    private async Task MirrorAppliedWritesAsync<TState>(
        IReadOnlyCollection<string> keys,
        TState preparedState,
        Func<IShardRootGrain, TState, Task> preparedForward,
        Func<TState, IReadOnlyList<TState>>? preparedSplitPerKey = null,
        bool rowsWritten = true)
    {
        if (keys.Count == 0 || TryGetShadowTarget() is null)
            return;

        var transactionId = LatticeTransactionContext.Current;
        if (LatticePreparedContext.Current && transactionId != Guid.Empty)
        {
            var stamps = await MirroredPrepareStampsAsync(transactionId, keys);
            if (stamps.Refused)
                return;

            using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
            using (LatticeOriginalPrepareStampContext.With(stamps.Stamps))
            {
                await TrackShadowForward(preparedState, preparedForward, preparedSplitPerKey);
            }

            return;
        }

        await MirrorAppliedRowsAsync(keys, missing: rowsWritten ? MissingRow.Fail : MissingRow.Omit);
    }

    /// <summary>
    /// Mirrors the rows this shard's leaves now hold for <paramref name="keys"/>
    /// to the resize destination, at this copy's own stamps. A no-op when no
    /// resize mirror is active. The write paths that carry no forwardable
    /// operation of their own - a typed CRDT delta apply, and the retry of a bulk
    /// append - mirror through it (issue #4618). <paramref name="joinCrdt"/>
    /// is passed to <see cref="MirrorRowsAsync"/>, and <paramref name="missing"/> to
    /// <see cref="AppliedRowsAsync"/>.
    /// </summary>
    private async Task MirrorAppliedRowsAsync(IReadOnlyCollection<string> keys, bool joinCrdt = true, MissingRow missing = MissingRow.Fail)
    {
        if (keys.Count == 0 || TryGetShadowTarget() is null)
            return;

        var rows = await AppliedRowsAsync(keys, missing);
        if (joinCrdt)
            await CopyBatch.SendAsync(rows.Values, int.MaxValue, copied => MirrorRowsAsync(copied));
        else
            await MirrorRowsAsync(ToRows(rows), joinCrdt: false);
    }

    private static Dictionary<string, LwwValue<byte[]>> ToRows(Dictionary<string, LwwEntry> entries) =>
        entries.ToDictionary(static entry => entry.Key, static entry => entry.Value.ToLwwValue(), StringComparer.Ordinal);

    /// <summary>
    /// Mirrors <paramref name="rows"/> - rows this shard has just stored, at its
    /// own stamps - to the resize destination through a whole-row merge. The
    /// merge joins a CRDT row into the destination's own (issue #4618): the
    /// destination folds a mirrored saga terminal at its own stamp, so a row
    /// stamped here below that fold can still carry a contribution the fold
    /// lacks, and a last-writer-wins merge would drop it. A bulk append passes
    /// <paramref name="joinCrdt"/> <see langword="false"/>: it stored its rows
    /// here last-writer-wins, so the destination applies them the same way. A
    /// no-op when no resize mirror is active.
    /// </summary>
    private async Task MirrorRowsAsync(Dictionary<string, LwwValue<byte[]>> rows, bool joinCrdt = true)
    {
        if (rows.Count == 0 || TryGetShadowTarget() is null)
            return;

        using (joinCrdt ? LatticeCrdtJoinMergeContext.BeginScope() : null)
        {
            await TrackShadowForward(
                rows,
                static (t, s) => t.MergeManyAsync(s),
                static s => ShadowForwardRefusal.PerEntry(s));
        }
    }

    /// <summary>
    /// The keys that a committed batch writes, with the stamps of its prepares if it deletes them or writes a plain value, and none if it changes them. <see langword="null"/> if there are none,
    /// or if no resize mirror is active and no split or move takes slots away.
    /// </summary>
    private Dictionary<string, HybridLogicalClock?>? WrittenByMirroredBatch(IReadOnlyDictionary<string, byte[]>? committedValues)
    {
        var isMirrored = HasShadowTarget();
        if (!isMirrored && state.State.SplitInProgress is null)
            return null;
        var changes = LatticeTerminalChangeContext.Current;
        Dictionary<string, HybridLogicalClock?>? written = null;
        foreach (var key in (committedValues?.Keys ?? Enumerable.Empty<string>()).Concat(LatticeTerminalDeleteContext.Current?.Keys ?? Enumerable.Empty<string>()))
        {
            if (!isMirrored && TryResolveSplitShadowTarget(key) is null)
                continue;
            if (changes?.ContainsKey(key) == true)
                (written ??= new(StringComparer.Ordinal))[key] = null;
            else if (LatticeOriginalPrepareStampContext.TryGetStamp(key, out var preparedAt))
                (written ??= new(StringComparer.Ordinal))[key] = preparedAt;
        }

        return written;
    }

    private Dictionary<Guid, HashSet<string>>? _rowsOwedToCopy;

    /// <summary>
    /// The keys that a committed batch has prepared here, if its end does not name them, as that of another cluster's batch in a tree that replicates. If such a batch deletes a key, and it ends before the sweep
    /// of the copy comes, the copy hears of the delete from nobody and keeps what was passed on to it before. Call before the end is applied, and send the rows after it (issue #7131).
    /// <see langword="null"/> if there are none, or the end names keys, or no resize mirror is active.
    /// </summary>
    private async Task<HashSet<string>?> KeysOfMirroredBatchWithoutValuesAsync(Guid transactionId, IReadOnlyDictionary<string, byte[]>? committedValues)
    {
        if (!HasShadowTarget() || !BPlusLeafGrain.SaysNoKeys(committedValues))
            return null;
        var prepared = await GetOriginalPrepareStampsAsync(transactionId, exhaustive: _affectedLeavesByTx?.ContainsKey(transactionId) != true);
        // An end that is told again, since the rows did not arrive, finds the prepares gone.
        var keys = _rowsOwedToCopy?.GetValueOrDefault(transactionId);
        if (prepared.Count == 0)
            return keys;
        keys ??= (_rowsOwedToCopy ??= [])[transactionId] = new(StringComparer.Ordinal);
        keys.UnionWith(prepared.Keys);
        return keys;
    }

    /// <summary>
    /// Call once a batch's end has been applied here and mirrored. If the key was written or changed directly while the batch was open, the row is newer than the prepare, and the end takes only
    /// a part out of it: what came before. The page of the copy may have been read before that, and the destination cannot tell from the row which part it is (issue #7131). So it gets what is
    /// left, as after any other write, and passes over a page that comes later.
    /// <para>
    /// A key that is deleted here stays deleted there, also if the batch has changed it: the delete can have come before the copy began, and a page has no deleted keys. By now another batch can have
    /// changed it since, so a row that stands on a delete or value goes too.
    /// </para>
    /// <para>
    /// A split or move reads the rows once more, so it needs that only for a key that is deleted here: the row is the same in every page, and no page tells that what was open on it is gone.
    /// </para>
    /// </summary>
    private async Task MirrorRowsNewerThanTheirBatchAsync(Dictionary<string, HybridLogicalClock?> preparedAt)
    {
        var rows = await AppliedRowsAsync(preparedAt.Keys, MissingRow.Omit);
        LwwEntry[] newer = [.. rows.Values.Where(row => preparedAt[row.Key] is { } at ? row.Timestamp > at : row.IsTombstone || row.DeletedUpTo > default(HybridLogicalClock))];
        await CopyBatch.SendAsync(newer, int.MaxValue, copied => MirrorRowsAsync(copied));
        if (state.State.SplitInProgress is null)
            return;
        LwwEntry[] moving = [.. newer.Where(row => row.IsTombstone && TryResolveSplitShadowTarget(row.Key) is not null)];
        // Another batch that is decided can have removed a change that the row still names as open, and nobody tells that again. So its leaf carries that out first, as for a resize. Not for a key that is not deleted: a page that is
        // read after that would no longer name the batch.
        if (moving.Length > 0)
        {
            Dictionary<string, LwwEntry> settled = new(StringComparer.Ordinal);
            await ReadAppliedRowsAsync([.. moving.Select(static row => row.Key)], settled, carriesOutDecided: true);
            moving = Array.ConvertAll(moving, row => settled.TryGetValue(row.Key, out var now) && now.IsTombstone ? now : row);
        }

        if (moving.Length > 0 && TryResolveSplitShadowTarget(moving[0].Key) is { } target)
            await ForwardWithDeadlineAsync(() => CopyBatch.SendAsync(moving, moving.Length, copied => target.MergeManyAsync(copied, isCrossShardMigration: true)));
    }

    /// <summary>
    /// Mirrors the tombstones a range delete has left on <paramref name="leaf"/> to the resize
    /// destination (issue #7062). Every tombstone of the range, not only those of this call: a
    /// repeated delete finds nothing left on a leaf whose first mirror failed. A no-op when no
    /// resize mirror is active.
    /// <para>
    /// <paramref name="walkEnds"/> says that the walk does not go on behind this leaf. The leaf may
    /// have divided while the delete was being logged, and then the next one holds the rest of the range.
    /// </para>
    /// </summary>
    private async Task MirrorRangeDeleteToCopyAsync(IBPlusLeafGrain leaf, string startInclusive, string endExclusive, bool walkEnds)
    {
        while (HasShadowTarget())
        {
            var page = await leaf.GetDeltaSinceAndNextSiblingAsync(new VersionVector());
            var deleted = new CopyBatch(0);
            foreach (var (key, row) in page.Delta.Entries)
            {
                if (row.IsTombstone && string.CompareOrdinal(key, startInclusive) >= 0 && string.CompareOrdinal(key, endExclusive) < 0)
                    deleted.Add(key, row, page.Delta);
            }

            if (deleted.Rows.Count > 0)
                await deleted.SendAsync(copied => MirrorRowsAsync(copied));
            if (!walkEnds || page.NextSibling is not { } next
                || page.KeyRange.HighKeyExclusive is not { } high || string.CompareOrdinal(high, endExclusive) >= 0)
                return;

            leaf = grainFactory.GetGrain<IBPlusLeafGrain>(next);
        }
    }

    /// <summary>
    /// The original prepare stamp of each of <paramref name="keys"/> this shard
    /// just prepared under <paramref name="transactionId"/>, or
    /// <see langword="null"/> stamps when none is marked (a CRDT-delta prepare
    /// folds at the terminal stamp, so it has none to carry).
    /// <para>
    /// <c>Refused</c> is set when the write is a forwarded prepare
    /// (<see cref="LatticeForwardedPrepareContext"/>) and no key holds a bucket:
    /// the leaf refused it because its saga had decided or been forgotten (issues
    /// #4445, #4632), so there is nothing to mirror, and the saga's terminal
    /// reaches the destination copy on its own. A coordinator's prepare is never
    /// refused, so a missing bucket there still throws.
    /// </para>
    /// </summary>
    private async Task<(Dictionary<string, HybridLogicalClock>? Stamps, bool Refused)> MirroredPrepareStampsAsync(
        Guid transactionId,
        IReadOnlyCollection<string> keys)
    {
        var buckets = await GetOriginalPrepareStampsAsync(transactionId, exhaustive: false);
        if (LatticeForwardedPrepareContext.Current && !keys.Any(buckets.ContainsKey))
            return (null, true);

        Dictionary<string, HybridLogicalClock>? stamps = null;
        foreach (var key in keys)
        {
            if (!buckets.TryGetValue(key, out var stamp))
            {
                throw new InvalidOperationException(
                    $"Shard '{context.GrainId}' found no prepared bucket for key '{key}' of transaction {transactionId} to mirror to the resize destination with its prepare stamp (issue #4522); the write is retried.");
            }

            if (stamp is { } p)
                (stamps ??= new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal))[key] = p;
        }

        return (stamps, false);
    }

    /// <summary>
    /// The distinct keys of <paramref name="entries"/>, in first-seen order, for
    /// a resize mirror - or an empty set when no mirror is active, so the steady
    /// state does not build a key set the mirror would discard unread.
    /// </summary>
    private IReadOnlyCollection<string> MirroredKeys(List<KeyValuePair<string, byte[]>> entries) =>
        HasShadowTarget() ? DistinctKeys(entries) : [];

    /// <summary>
    /// <paramref name="key"/> as the key set of a single-key resize mirror, or an
    /// empty set when no mirror is active.
    /// </summary>
    private IReadOnlyCollection<string> MirroredKey(string key) =>
        HasShadowTarget() ? [key] : [];

    /// <summary>
    /// The distinct keys of <paramref name="entries"/>, in first-seen order.
    /// </summary>
    private static List<string> DistinctKeys(List<KeyValuePair<string, byte[]>> entries)
    {
        var seen = new HashSet<string>(entries.Count, StringComparer.Ordinal);
        var keys = new List<string>(entries.Count);
        foreach (var entry in entries)
        {
            if (seen.Add(entry.Key))
                keys.Add(entry.Key);
        }

        return keys;
    }

    /// <summary>What <see cref="AppliedRowsAsync"/> does about a key with no row.</summary>
    private enum MissingRow
    {
        /// <summary>The caller has just stored the key: look again, then fail the write.</summary>
        Fail,

        /// <summary>
        /// An earlier call stored the key, and it may have been deleted and compacted since:
        /// look again, then omit it.
        /// </summary>
        OmitAfterRetry,

        /// <summary>The key may never have had a row: omit it.</summary>
        Omit,
    }

    /// <summary>
    /// The rows this shard's leaves hold for <paramref name="keys"/>, tombstones
    /// included, at their own stamps. <paramref name="onMissing"/> says what a key with no
    /// row means to the caller.
    /// <para>
    /// A row the caller has just stored is missing only because a leaf division is moving
    /// it. Once a resize's snapshot has passed a key its mirror is the only carrier of a
    /// later write, so skipping the row would lose an acknowledged write at the swap. A leaf
    /// answers for a row it has moved itself, but one from before issue #6959 does not, and
    /// during a rolling upgrade it can serve this shard. So a missing row is looked up again
    /// from the root, which finds it once the division is linked, for up to
    /// <see cref="LatticeOptions.LeafRetirementRetryDeadline"/>; then the write fails, and
    /// its caller retries it.
    /// </para>
    /// </summary>
    private async Task<Dictionary<string, LwwEntry>> AppliedRowsAsync(IReadOnlyCollection<string> keys, MissingRow onMissing)
    {
        var rows = new Dictionary<string, LwwEntry>(keys.Count, StringComparer.Ordinal);
        var missing = await ReadAppliedRowsAsync(keys, rows);
        if (missing is null || onMissing == MissingRow.Omit)
            return rows;

        var deadline = DateTime.UtcNow + LeafRetirementRetryDeadline;
        for (var attempt = 0; missing is not null; attempt++)
        {
            var remaining = deadline - DateTime.UtcNow;
            if (remaining <= TimeSpan.Zero)
            {
                if (onMissing == MissingRow.OmitAfterRetry)
                    return rows;

                throw new InvalidOperationException(
                    $"Shard '{context.GrainId}' found no row for {missing.Count} key(s) it had just stored, the first of them '{missing[0]}', so it could not mirror them to the resize destination (issue #6959); the write must be retried.");
            }

            await Task.Delay(NextLeafRetirementDelay(attempt, remaining));
            missing = await ReadAppliedRowsAsync(missing, rows);
        }

        return rows;
    }

    /// <summary>
    /// Adds the row each of <paramref name="keys"/> routes to into <paramref name="rows"/>,
    /// and returns the keys that had none, or <see langword="null"/>.
    /// </summary>
    private async Task<List<string>?> ReadAppliedRowsAsync(
        IReadOnlyCollection<string> keys, Dictionary<string, LwwEntry> rows, bool carriesOutDecided = false)
    {
        var reads = new List<(string Key, Task<LwwEntry?> Read)>(keys.Count);
        foreach (var key in keys)
        {
            var leafId = RootIsLeafTyped
                ? state.State.RootNodeId!.Value
                : await TraverseToLeafAsync(key);
            // A resize has its leaf carry out what is decided first. In a split the pages tell what is open, and the ends reach the new shard themselves.
            using (carriesOutDecided || HasShadowTarget() ? LatticeMirroredRowContext.BeginScope() : null)
                reads.Add((key, grainFactory.GetGrain<IBPlusLeafGrain>(leafId).GetRawEntryAsync(key)));
        }

        List<string>? missing = null;
        foreach (var (key, read) in reads)
        {
            if (await read is { } row)
                rows[key] = row;
            else
                (missing ??= []).Add(key);
        }

        return missing;
    }
}
