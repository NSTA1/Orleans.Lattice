using System.Runtime.InteropServices;
using System.Text;
using Orleans.Lattice.BPlusTree.State;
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
/// row alone, as before. A snapshot, the birth of a new leaf and the logged row
/// tell of the lists (<see cref="WhatStaysAfter"/>).
/// <para>
/// Not in a tree that may be replicated, nor for another cluster's batch. Each cluster would decide this for itself, and one cannot know what the
/// other had seen when the batch prepared, so the two would differ for good.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>More than this many changes beside one open batch are kept as their sum.</summary>
    internal const int MaxChangesBesideBatch = 64;

    /// <summary>
    /// A row's record says what stays only if it has no more than this then, with the row's value. The smallest record that a log's store takes is one of 64 KiB, in
    /// Azure Tables, and it refuses all of an append that has a larger one.
    /// </summary>
    internal const int MaxRecordBytesWithWhatStays = 48 * 1024;

    /// <summary>What a snapshot, or a frozen base, says of all keys of the leaf together.</summary>
    internal const int MaxBytesOfWhatStaysInSnapshot = 256 * 1024;

    private sealed class ChangesBeside(Guid batch, HybridLogicalClock preparedAt)
    {
        internal Guid Batch { get; } = batch;

        /// <summary>The stamp of the prepare. One that is made again has a newer one, and what was changed until then came before it.</summary>
        internal HybridLogicalClock PreparedAt { get; } = preparedAt;

        /// <summary>The changes in their order. One without an expiry, as all of batches are, leaves that of the row as it is.</summary>
        internal List<(byte[] Delta, LatticeMergeMode Mode, long ExpiresAtTicks)> Changes { get; } = [];

        /// <summary>The sum of earlier ones, if they were many, or if another leaf or a row that this one has read has told of them.</summary>
        internal LwwValue<byte[]>? Added { get; set; }

        /// <summary>The kind of value that <see cref="Added"/> is, if it was told.</summary>
        internal LatticeMergeMode? AddedAs { get; set; }

        internal bool HasChanges => Added is not null || Changes.Count > 0;

        /// <summary>Whether it says more than the stamps do.</summary>
        internal bool SaysMore => HasChanges || HoldsOlder || LaterUnder is not null || EarlierUnder is not null;

        internal bool IsTold { get; init; }

        /// <summary>The row that holds what was there before the prepare, and <see cref="Changes"/>.</summary>
        internal StoredRow Row { get; set; }

        internal bool IsGivenUp { get; set; }

        /// <summary>The delete or value of an earlier batch that lies under the row, if that ended meanwhile. It got a stamp above the row then, and is older all the same.</summary>
        internal HybridLogicalClock? EarlierUnder { get; set; }

        /// <summary>
        /// A later plain value or delete that was in the row before any change was noted here, or a row that the list does not know, which may be as new. The batch does not replace it. But an older change that ended after it
        /// lies on it, and goes when the batch ends: the value or delete comes back then, with <see cref="Changes"/> on top. On a leaf that was told of the batch it
        /// is what stays.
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
        Cache.TryGetRow(key, out var row) ? new(row.Timestamp, _keyDeliverySequences?.GetValueOrDefault(key) ?? 0, row.ExpiresAtTicks, row.Value) : null;

    /// <summary>Whether the row is still the one that <paramref name="beside"/> left.</summary>
    private bool IsRowOf(ChangesBeside beside, string key) =>
        RowNow(key) is { } now && now.Stamp == beside.Row.Stamp && (beside.Row.Number == ToldOnly || (now.ExpiresAtTicks == beside.Row.ExpiresAtTicks
        && (now.Number == beside.Row.Number || (now.Value is not null && beside.Row.Value is not null && now.Value.AsSpan().SequenceEqual(beside.Row.Value)))));

    private Dictionary<(Guid Batch, string Key), ChangesBeside>? _changesBeside;

    /// <summary>For <see cref="OpenBatchesOver"/> alone.</summary>
    private List<(Guid Batch, LwwValue<byte[]> Prepared)>? _replacementsOver;

    /// <summary>Whether another cluster may have a part in this tree. Only one that declares its kind is replicated (<see cref="ReplicatesToOthers"/>).</summary>
    private bool MayBeReplicated => DeclaredMergeMode() is not null;

    /// <summary>The batches that are open and delete <paramref name="key"/> or write it as a plain value.</summary>
    /// <param name="key">The key.</param>
    /// <param name="into">A list to use again. An opening asks for each change it reads, and very many batches can be on one key then.</param>
    private List<(Guid Batch, LwwValue<byte[]> Prepared)>? OpenReplacementsOf(string key, List<(Guid Batch, LwwValue<byte[]> Prepared)>? into = null)
    {
        var open = _batchesByKey.Of(key);
        if (open is null && _replacementsOpenElsewhere is not { Count: > 0 } && !IsReplacedByPrepareBeingLogged(key))
            return null;
        var replacements = into ?? [];
        replacements.Clear();
        foreach (var batch in open ?? [])
        {
            if (PreparedReplacement(batch, key) is { } prepared)
                replacements.Add((batch, prepared));
        }

        foreach (var (batch, at) in _replacementsOpenElsewhere?.Of(key) ?? [])
        {
            if (ReplacementElsewhere(batch, key, at) is { } prepared)
                replacements.Add((batch, prepared));
        }

        replacements.AddRange(ReplacementsBeingLogged(key));
        return replacements;
    }

    /// <summary>The same for one batch, without a look at the others: a snapshot asks for each batch, and very many can be on one key.</summary>
    private LwwValue<byte[]>? OpenReplacementOf(Guid batch, string key)
    {
        if (PreparedReplacement(batch, key) is { } prepared)
            return prepared;
        if (_replacementsOpenElsewhere?.TryGetValue((batch, key), out var at) == true && ReplacementElsewhere(batch, key, at) is { } elsewhere)
            return elsewhere;
        foreach (var (logged, value) in ReplacementsBeingLogged(key))
        {
            if (logged == batch)
                return value;
        }

        return null;
    }

    private LwwValue<byte[]>? PreparedReplacement(Guid batch, string key) =>
        _pendingTx?.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) == true && !IsCrdtChange(batch, key)
        && !WasChangeCancelled(batch, key) && !IsPrepareOfOtherShards(batch, key) ? prepared : null;

    /// <summary>Only the leaf the key came from has the prepare, and has told of it. This one can have read that in the log, which is not its own. It is open until its end has come for this key: one that has been here for another key says nothing.</summary>
    private LwwValue<byte[]>? ReplacementElsewhere(Guid batch, string key, HybridLogicalClock at) =>
        _pendingTx?.GetValueOrDefault(batch)?.ContainsKey(key) != true || IsPrepareOfOtherShards(batch, key)
            ? new() { Timestamp = at, IsTombstone = _preparesOpenElsewhere?.GetValueOrDefault((batch, key)).Deletes == true, IsMigrated = true } : null;

    /// <summary>
    /// What the row of a batch's change says of them, unless a value goes by the prepares. An opening may read the row before the ends of all, and does not know then which was still open.
    /// </summary>
    private DeleteScope? OpenBesideChange(string key) =>
        OpenReplacementsOf(key)?.FindAll(one => !GoesByPrepares(one.Batch, key)) is { Count: > 0 } open ? new() { OpenBatches = [.. open.Select(static one => one.Batch)] } : null;

    /// <summary>
    /// Call before a CRDT change stamped <paramref name="at"/>, a batch's with the stamp of its prepare, is added to the row, and
    /// <see cref="NoteChangeBeside"/> after, both in one turn. <see langword="null"/> if no open batch replaces the key.
    /// The change of another cluster's batch, <paramref name="theirs"/>, can have come after one of ours with an older stamp: the delete it was made on, <paramref name="named"/>, says so.
    /// A change that is read can say what it <paramref name="standsOn"/>. If that is a batch's, the batch had ended and had removed all that is older, so the batches before it have nothing left to do.
    /// An opening has all of them open, and they can be very many.
    /// A change that was passed on can say what had been <paramref name="removed"/> under it by a delete or plain value that is not here. A batch that was prepared before that does not replace it.
    /// </summary>
    private List<(ChangesBeside Beside, bool IsAfter)>? OpenBatchesOver(string key, HybridLogicalClock at, LwwValue<byte[]>? theirs = null, HybridLogicalClock? named = null, HybridLogicalClock? standsOn = null, HybridLogicalClock? removed = null)
    {
        if (MayBeReplicated)
            return null;
        if (OpenReplacementsOf(key, _replacementsOver ??= []) is not { Count: > 0 } open)
            return null;
        // Asked for every change that is written or read, so without a lambda: its closure would be made even if no batch is open.
        List<(ChangesBeside, bool)>? over = null;
        HybridLogicalClock from = default;
        foreach (var (batch, prepared) in open)
        {
            if (prepared.Timestamp == standsOn && string.IsNullOrEmpty(prepared.OriginClusterId) && (prepared.IsTombstone || GoesByPrepares(batch, key)))
                from = prepared.Timestamp;
        }

        foreach (var (batch, prepared) in open)
        {
            if (prepared.Timestamp >= from)
                Note(batch, prepared);
        }

        open.Clear();
        return over;

        void Note(Guid batch, in LwwValue<byte[]> prepared)
        {
            var hasRow = Cache.TryPeekRow(key, out var row, out _);
            var isKnown = string.IsNullOrEmpty(prepared.OriginClusterId) && at != prepared.Timestamp;
            var isAfter = theirs is { } change ? !IsBeforeBatchDelete(named, change, prepared) : at > prepared.Timestamp;
            var isLater = hasRow && row.Timestamp >= prepared.Timestamp && !HoldsOnlyWhatIsBelow(key, prepared.Timestamp);
            // A row that the list does not know may hold what is older than the batch. If the prepare was passed on to this leaf, the one it comes from knows, and passes on the row
            // that the batch leaves. This one must not store its own above that.
            var staysUnder = isLater && (!prepared.IsMigrated || row.IsTombstone || Cache.GetMergeMode(key) is null);
            var isReplaced = !isLater && removed > prepared.Timestamp;
            // An opening has not read the row yet that the list was told for.
            if (_changesBeside?.TryGetValue((batch, key), out var told) == true && told.Row.Number == ToldOnly && !(hasRow && row.Timestamp >= told.Row.Stamp))
                return;
            // A list without a change begins anew if the row is another one: an earlier batch that has ended may have stored it below this one.
            if (_changesBeside?.TryGetValue((batch, key), out var beside) != true || beside!.PreparedAt != prepared.Timestamp
                || (((!beside.IsGivenUp && !beside.HasChanges) || staysUnder) && !IsRowOf(beside, key)))
            {
                (_changesBeside ??= [])[(batch, key)] = beside = new(batch, prepared.Timestamp)
                {
                    // What is under an older change is not known then: that would have to come back.
                    IsGivenUp = (isLater && !staysUnder) || (isReplaced && !isAfter),
                    LaterUnder = staysUnder ? row : isReplaced ? LwwValue<byte[]>.Tombstone(removed!.Value) : null,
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
            ? OpenBatchesOver(left.Key, prepared.Timestamp, string.IsNullOrEmpty(prepared.OriginClusterId) ? null : prepared, DeleteNamedBy(left.TransactionId, left.Key), left.BuildsOnDelete) : null;
        return over;
    }

    private void NoteChangeBeside(List<(ChangesBeside Beside, bool IsAfter)>? over, string key, byte[] delta, LatticeMergeMode mode, long expiresAtTicks)
    {
        if (over is null)
            return;
        // An opening reads all changes before the first end, so very many batches can be over a change, most with the same list.
        ((byte[] Delta, LatticeMergeMode Mode, long ExpiresAtTicks)[] Changes, LwwValue<byte[]>? Before, LwwValue<byte[]>? Added)? summed = null;
        foreach (var (beside, isAfter) in over)
        {
            if (beside.IsGivenUp)
                continue;
            // What was prepared before the batch and ends first goes with what was there.
            if (isAfter && !IsNoted(beside.Changes))
                beside.Changes.Add((delta, mode, expiresAtTicks));
            beside.HoldsOlder |= !isAfter;
            var row = RowNow(key);
            beside.IsGivenUp = row is null;
            beside.Row = row.GetValueOrDefault();
            if (beside.Changes.Count <= MaxChangesBesideBatch)
                continue;
            if (summed is { } known && ReferenceEquals(known.Before?.Value, beside.Added?.Value) && known.Before?.ExpiresAtTicks == beside.Added?.ExpiresAtTicks
                && CollectionsMarshal.AsSpan(beside.Changes).SequenceEqual(known.Changes))
            {
                (beside.Added, beside.AddedAs) = (known.Added, mode);
            }
            else if (LeftBy(beside, key, null, beside.Row.Stamp) is { } sum)
            {
                summed = ([.. beside.Changes], beside.Added, sum.Added);
                (beside.Added, beside.AddedAs) = (sum.Added, sum.AddedAs);
            }
            else
            {
                beside.IsGivenUp = true;
            }

            beside.Changes.Clear();
        }

        // Also without a lambda.
        bool IsNoted(List<(byte[] Delta, LatticeMergeMode Mode, long ExpiresAtTicks)> changes)
        {
            foreach (var noted in changes)
            {
                if (noted.Mode == mode && noted.ExpiresAtTicks == expiresAtTicks && noted.Delta.AsSpan().SequenceEqual(delta))
                    return true;
            }

            return false;
        }
    }

    /// <summary>
    /// What was changed beside the <paramref name="batch"/> that ends now, if the row holds just that and what comes before the batch, and if it
    /// can be added to what the batch has <paramref name="prepared"/>. Not if a delete or a plain value lies under the row that is not older
    /// than that: it has replaced what the batch did. An opening meets that, as it reads a change before the ends of the batches it came after.
    /// </summary>
    private ChangesBeside? ChangesMadeBeside(Guid batch, string key, in LwwValue<byte[]> prepared)
    {
        if (ListOf(batch, key, prepared) is not { Changes: var changes } beside || beside is { LaterUnder: not null, HoldsOlder: false })
            return null;
        if (!beside.HasChanges)
            return beside;
        if ((changes.Count > 0 ? changes[0].Mode : beside.AddedAs ?? Cache.GetMergeMode(key)) is not { } kind)
            return null;
        var under = beside.LaterUnder ?? prepared;
        return changes.TrueForAll(change => change.Mode == kind)
            && (under.IsTombstone || under.Value is null || IsStateOf(ResolveCrdtShapeRegistry().TryGet(LogicalTreeId(state.State.TreeId!), kind), under.Value)) ? beside : null;
    }

    private ChangesBeside? ListOf(Guid batch, string key, in LwwValue<byte[]> prepared) =>
        _changesBeside?.GetValueOrDefault((batch, key)) is { IsGivenUp: false } beside && beside.PreparedAt == prepared.Timestamp && IsRowOf(beside, key) && !MayBeReplicated
        && !(beside is { LaterUnder: null, IsTold: false } && NotedDeleteUnder(key) is { } noted && noted >= prepared.Timestamp && noted != beside.EarlierUnder) ? beside : null;

    /// <summary>
    /// Whether the open <paramref name="batch"/> changes the row when it ends, although the row has a newer stamp than its prepare. Not if the row is a later delete:
    /// nothing older is in it. A read that waits for such a batch would wait for ever on a leaf that was only told of it.
    /// </summary>
    private bool ChangesNewerRow(Guid batch, string key) =>
        _changesBeside?.GetValueOrDefault((batch, key)) is { IsGivenUp: false } beside && IsRowOf(beside, key)
        && (beside.LaterUnder is null || (beside.HoldsOlder && Cache.TryPeekRow(key, out var row, out _) && !row.IsTombstone));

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
    /// For a leaf that gets the key, or opens from a snapshot: what the open <paramref name="batch"/> leaves of the row when it ends.
    /// <see langword="null"/> if that is not known: the stamps say it then.
    /// </summary>
    /// <param name="moves">Whether the row goes to another leaf, under the stamp of <see cref="InItsPlace(string, in LwwValue{byte[]})"/>.</param>
    private BatchOpenElsewhere? WhatStaysAfter(string key, Guid batch, in LwwValue<byte[]> prepared, bool moves)
    {
        // The row goes with its note as a rule. Not if a newer delete lies under it: no stamp says then that the batch's delete removes it.
        if (moves && prepared.IsTombstone && HoldsOnlyWhatIsBelow(key, prepared.Timestamp) && Cache.TryPeekRow(key, out var older, out _) && !older.IsTombstone
            && InItsPlace(key, older).Timestamp is var place && place >= prepared.Timestamp)
            return new(key, batch, null, ReplacesAt: prepared.Timestamp, Under: prepared, OnRow: place, HoldsOlder: true);
        return ListOf(batch, key, prepared) is { SaysMore: true } known && Cache.TryPeekRow(key, out var row, out _) ? LeftBy(known, key, null, (moves ? InItsPlace(key, row) : row).Timestamp) : null;
    }

    /// <summary>The same for all that are prepared here. An opening reads their prepares in the log again, but not what was changed beside them.</summary>
    private BatchOpenElsewhere[]? WhatStaysBesideOpenBatches()
    {
        List<BatchOpenElsewhere>? all = null;
        foreach (var ((batch, key), _) in _changesBeside ?? [])
        {
            if (DeclaresKey(key) && _pendingTx?.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) == true && WhatStaysAfter(key, batch, prepared, moves: false) is { } stays)
                (all ??= []).Add(stays);
        }

        // Of these the log has no prepare. A copied row named them, and that can be older than what an opening reads again.
        foreach (var ((batch, key), at) in _replacementsOpenElsewhere ?? Enumerable.Empty<KeyValuePair<(Guid Batch, string Key), HybridLogicalClock>>())
        {
            if (DeclaresKey(key) && ReplacementElsewhere(batch, key, at) is not null)
                (all ??= []).Add(Described(key, batch, null, moves: false));
        }

        return all is null ? null : Fitting(all, MaxBytesOfWhatStaysInSnapshot);
    }

    /// <summary>As many of <paramref name="told"/> as <paramref name="left"/> bytes take, each with its key and about what its stamps need. An opening finds out what it can of the others.</summary>
    private static BatchOpenElsewhere[] Fitting(List<BatchOpenElsewhere> told, long left) => [.. told.Where(one =>
    {
        var bytes = BytesOf(one);
        if (bytes > left)
            return false;
        left -= bytes;
        return true;
    })];

    /// <summary>About what a record needs for <paramref name="one"/>.</summary>
    private static long BytesOf(BatchOpenElsewhere one) => 96 + Encoding.UTF8.GetByteCount(one.Key) + (one.Under?.Value?.Length ?? 0) + (one.Added?.Value?.Length ?? 0);

    /// <summary>About what it needs for a batch that it only names as open.</summary>
    private const int BytesOfOpenBatch = 24;

    /// <summary>What <paramref name="beside"/> says of the row stamped <paramref name="on"/>, with one more change if there is <paramref name="also"/> one.</summary>
    private BatchOpenElsewhere? LeftBy(ChangesBeside beside, string key, (byte[] Delta, LatticeMergeMode Mode, long ExpiresAtTicks)? also, HybridLogicalClock on)
    {
        var kind = beside.Changes.Count > 0 ? beside.Changes[0].Mode : also?.Mode ?? beside.AddedAs ?? Cache.GetMergeMode(key);
        var sum = beside.Added;
        foreach (var (delta, mode, expiresAtTicks) in also is { } one ? beside.Changes.Append(one) : beside.Changes)
        {
            if (mode != kind)
                return null;
            sum = new() { Value = AddChange(key, delta, mode, sum?.Value), ExpiresAtTicks = Math.Max(expiresAtTicks, sum?.ExpiresAtTicks ?? 0) };
        }

        return new(key, beside.Batch, null, ReplacesAt: beside.PreparedAt, Under: beside.LaterUnder, OnRow: on, Added: sum, HoldsOlder: beside.HoldsOlder) { AddedAs = sum is null ? null : kind };
    }

    private byte[] JoinedStates(CrdtShape shape, byte[] state, byte[] other)
    {
        var joined = shape.DeserializeState(StripStateForFold(state));
        shape.MergeStates(joined, shape.DeserializeState(StripStateForFold(other)));
        return shape.SerializeState(joined);
    }

    /// <summary>
    /// The <paramref name="rows"/> are logged now. An opening reads each before the ends of the batches whose changes are in it, and finds only the row:
    /// it is told what each open batch leaves of it.
    /// </summary>
    private void TellWhatStays(List<WalRecord> rows)
    {
        for (var i = 0; i < rows.Count; i++)
        {
            var (key, stamp) = (rows[i].Key, rows[i].Timestamp);
            if (!MayBeReplicated && Cache.TryPeekRow(key, out var row, out _) && row.Timestamp == stamp && OpenReplacementsOf(key) is { Count: > 0 } open)
                rows[i] = Telling(rows[i], open.ConvertAll(one => (one, ListOf(one.Batch, key, one.Prepared) is { SaysMore: true } known ? LeftBy(known, key, null, stamp) : null)));
        }
    }

    /// <summary>The same for a row that is logged before it is there: a change stamped <paramref name="at"/> is added to the row as it is.</summary>
    private WalRecord TellWhatStays(in WalRecord record, HybridLogicalClock at, byte[] delta, LatticeMergeMode mode, HybridLogicalClock? removed = null)
    {
        if (OpenBatchesOver(record.Key, at, removed: removed) is not { Count: > 0 } over)
            return record;
        List<((Guid, LwwValue<byte[]>), BatchOpenElsewhere?)> told = [];
        foreach (var one in OpenReplacementsOf(record.Key) ?? [])
        {
            var (beside, isAfter) = over.Find(known => known.Beside.Batch == one.Batch);
            var left = beside is { IsGivenUp: false } ? LeftBy(beside, record.Key, isAfter ? (delta, mode, 0) : null, record.Timestamp) : null;
            told.Add((one, isAfter || left is not { } older ? left : older with { HoldsOlder = true }));
        }

        return Telling(record, told);
    }

    private static WalRecord Telling(in WalRecord record, List<((Guid Batch, LwwValue<byte[]> Prepared) Open, BatchOpenElsewhere? Stays)> told)
    {
        var key = record.Key;
        var known = told.FindAll(static one => string.IsNullOrEmpty(one.Open.Prepared.OriginClusterId))
            .ConvertAll(one => one.Stays ?? new BatchOpenElsewhere(key, one.Open.Batch, null, ReplacesAt: one.Open.Prepared.Timestamp));
        var said = Fitting(known, MaxRecordBytesWithWhatStays - (record.Value?.Length ?? 0) - (record.Delta?.Length ?? 0));
        return said.Length == 0 ? record : record with { DeleteScope = (record.DeleteScope ?? new()) with { WhatStays = said } };
    }

    /// <summary>An opening has read the row of <paramref name="left"/>.</summary>
    private void AdoptWhatStays(in LatticeMutation left)
    {
        if (left.DeleteScope?.WhatStays is not { } told || MayBeReplicated || RowNow(left.Key) is not { } row || row.Stamp != left.Timestamp)
            return;
        foreach (var one in told)
        {
            // At its birth the leaf was told of a newer row, which it reads later.
            var known = _changesBeside?.GetValueOrDefault((one.Batch, one.Key))?.Row;
            if (_recentlyTerminal?.Contains(one.Batch) != true && !(known is { Number: ToldOnly, Stamp: var toldOf } && toldOf > row.Stamp))
            {
                AdoptWhatStays(one, row);
                if (left.IsMerge)
                    NoteToldByCopy(one);
            }
        }
    }

    private void AdoptWhatStays(in BatchOpenElsewhere told, StoredRow row)
    {
        if (told is { ReplacesAt: { } preparedAt, OnRow: not null })
            (_changesBeside ??= [])[(told.Batch, told.Key)] = new(told.Batch, preparedAt) { LaterUnder = told.Under, Added = told.Added, AddedAs = told.AddedAs, IsTold = true, HoldsOlder = told.HoldsOlder, Row = row };
        else
            _changesBeside?.Remove((told.Batch, told.Key));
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
            var anew = new ChangesBeside(batch, prepared.Timestamp) { LaterUnder = stored, Added = beside?.Added, AddedAs = beside?.AddedAs, Row = row };
            anew.Changes.AddRange(beside?.Changes ?? []);
            kept[(batch, key)] = anew;
        }
    }

    /// <summary>Call once the batch's delete or value has been stored above the row.</summary>
    private void AddChangesAgain(string key, ChangesBeside beside, LwwValue<byte[]> last, LatticeMergeMode? kind)
    {
        // Whatever was in the row and may have had no place there is gone, so the row is logged again.
        _keysInDoubt?.Remove(key);
        kind = beside.AddedAs ?? kind;
        if (kind is { } told && beside.Added is { } added)
            Add(told, added.ExpiresAtTicks, (state, _) => state is null ? added.Value! : JoinedStates(RequireShape(key, told), state, added.Value!));
        foreach (var (delta, mode, expiresAtTicks) in beside.Changes)
            Add(mode, expiresAtTicks, (_, stamp) => FoldPreparedCrdtDelta(key, delta, mode, stamp));

        if (beside.HasChanges)
            NoteRowLeftByCommit(beside.Batch, key, beside.Changes.Count > 0 ? beside.Changes[^1].Mode : kind.GetValueOrDefault(), named: null);

        void Add(LatticeMergeMode mode, long expiresAtTicks, Func<byte[]?, HybridLogicalClock, byte[]> withIt)
        {
            Cache.TryPeekRow(key, out var row, out _);
            NotePlainValueUnder(key, row);
            if (row.IsTombstone)
                NoteDeleteUnder(key, row.Timestamp);
            var stamp = TreeShardConsolidationGrain.JustAbove(row.Timestamp);
            var folded = withIt(row.IsTombstone ? null : row.Value, stamp);
            StoreEntry(key, last with { Value = folded, Timestamp = stamp, ExpiresAtTicks = Math.Max(expiresAtTicks, row.ExpiresAtTicks) });
            Cache.SetMergeMode(key, mode);
            AdvanceProjectionClock(stamp);
            PublishVersionAdvance(stamp);
        }
    }

    private void ForgetChangesBeside(Guid batch, IEnumerable<string> keys)
    {
        foreach (var key in keys)
            _changesBeside?.Remove((batch, key));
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
    }
}
