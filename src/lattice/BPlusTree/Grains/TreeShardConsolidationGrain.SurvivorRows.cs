using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class TreeShardConsolidationGrain
{
    /// <summary>
    /// The longest an atomic batch is taken to stay open, from its first prepare until every shard
    /// has its outcome. A cross-tree batch decides within
    /// <see cref="LatticeCrossTreeTxGrain.PrepareDecideByDeadline"/>. A batch in one tree has no
    /// deadline, and ends within seconds unless a silo fails.
    /// </summary>
    internal static readonly TimeSpan LongestOpenBatch = TimeSpan.FromHours(1);

    /// <summary>
    /// A live row of the survivor whose key was not seen on the donor, or only as a tombstone that
    /// the drain cannot make win.
    /// </summary>
    /// <param name="Key">The key.</param>
    /// <param name="Timestamp">The row's stamp.</param>
    /// <param name="RefusesImports">
    /// Whether the survivor would refuse a migration import over it: the row is in no sealed slot
    /// and no import brought it.
    /// </param>
    /// <param name="MayBeReaped">
    /// Whether the donor can have reaped the key's delete: see <see cref="ReapCutoffTicks"/>.
    /// </param>
    private readonly record struct SurvivorRow(string Key, HybridLogicalClock Timestamp, bool RefusesImports, bool MayBeReaped);

    /// <summary>A row of the survivor that may have kept it from taking the donor's row for the key.</summary>
    /// <param name="Timestamp">The row's stamp.</param>
    /// <param name="IsCopy">
    /// Whether the row is a copy that is older than the donor's row, rather than a tombstone of the
    /// survivor's own. The survivor takes an import over it.
    /// </param>
    private readonly record struct RefusedImport(HybridLogicalClock Timestamp, bool IsCopy);

    /// <summary>
    /// Compares the survivor's rows for the folding slots with the frozen donor's while the final
    /// drain copies them, and has every live row whose key the donor does not hold tombstoned.
    /// <para>
    /// There are two kinds. A split leaves its source's rows for the moved slots in place, sealed;
    /// if the donor has since deleted such a key and compaction reaped the delete, nothing is left
    /// to drain over it (issue #5130). And an atomic batch of an older build left rows on a shard
    /// that did not own them, in no sealed slot (issue #6991).
    /// </para>
    /// <para>
    /// Both leaf chains are in key order, so the comparison follows the drain range by range and
    /// keeps about one batch of donor rows and one survivor leaf in memory. It reads a range only
    /// after the drain has copied it: a tombstone of a range delete that lands on the survivor in
    /// between then either is recorded in <see cref="RefusedImports"/>, because it refused the
    /// copied row, or lost to that row by its stamp.
    /// </para>
    /// <para>
    /// The comparison only names candidates.
    /// <see cref="TombstoneRowsTheDonorReapedAsync"/> asks the donor about each one again.
    /// </para>
    /// </summary>
    /// <param name="fold">The coordinator.</param>
    /// <param name="includeUnsealed">
    /// Whether rows in no sealed slot are candidates: see
    /// <see cref="TreeShardConsolidationState.CompareUnsealedRows"/>.
    /// </param>
    private sealed class SurvivorComparison(TreeShardConsolidationGrain fold, bool includeUnsealed)
    {
        private readonly List<LeafDeltaPage> _copied = [];
        private readonly List<SurvivorRow> _candidates = [];
        private readonly long _sealedRowCutoffTicks = fold.ReapCutoffTicks(TimeSpan.Zero);
        private readonly long _sealedOwnRowCutoffTicks = fold.TreeMarksCommittedCopies()
            ? fold.ReapCutoffTicks(TimeSpan.Zero, LongestOpenBatch)
            : fold.ReapCutoffTicks(TimeSpan.Zero);
        private readonly long _strayRowCutoffTicks = fold.ReapCutoffTicks(LatticeCrossTreeTxGrain.PrepareDecideByDeadline);
        private int _copiedRows;
        private bool _started;
        private GrainId? _survivorLeaf;

        /// <summary>Where to go on in <see cref="_survivorLeaf"/>, when part of it is compared.</summary>
        private string? _resumeFrom;

        /// <summary>
        /// Every tombstone the survivor holds for a folding slot that no import brought, and every
        /// copy it holds that is older than the row just copied from the donor: see
        /// <see cref="RestoreRowsWrittenAfterARangeDeleteAsync"/>.
        /// </summary>
        public Dictionary<string, RefusedImport> RefusedImports { get; } = new(StringComparer.Ordinal);

        /// <summary>The number of survivor leaves read.</summary>
        public int LeavesVisited { get; private set; }

        /// <summary>Starts over, because the drain does.</summary>
        public void Restart()
        {
            _copied.Clear();
            _copiedRows = 0;
            _candidates.Clear();
            RefusedImports.Clear();
            _started = false;
            _survivorLeaf = null;
            _resumeFrom = null;
        }

        /// <summary>
        /// Notes a donor leaf's rows, and returns whether <paramref name="limit"/> rows are waiting
        /// to be compared.
        /// </summary>
        public bool Add(LeafDeltaPage page, int limit)
        {
            _copied.Add(page);
            _copiedRows += page.Delta.Entries.Count;
            return _copiedRows >= limit;
        }

        /// <summary>Compares the range of the donor leaves noted so far. All of it must be copied.</summary>
        public Task CompareAsync()
        {
            var end = EndOf(_copied[^1]);
            return end is null ? Task.CompletedTask : CompareUpToAsync(end);
        }

        /// <summary>Compares the rest, once the drain has copied the donor's last leaf.</summary>
        public async Task CompleteAsync()
        {
            await CompareUpToAsync(end: null);
            await TombstoneCandidatesAsync();
        }

        private async Task CompareUpToAsync(string? end)
        {
            if (!_started)
            {
                _survivorLeaf = await (await fold.GetSurvivorAsync()).GetLeftmostLeafIdAsync();
                _started = true;
            }

            var slots = fold.DonorSlots;
            var vsc = fold.VirtualShardCount;
            while (_survivorLeaf is { } leafId)
            {
                var page = await fold.LeafOf(leafId)
                    .GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, vsc);
                LeavesVisited++;
                var wholeLeaf = end is null
                    || (page.NextSibling is not null
                        && (EndOf(page) is not { } pageEnd || string.CompareOrdinal(pageEnd, end) <= 0));
                foreach (var (key, row) in page.Delta.Entries)
                {
                    if (_resumeFrom is not null && string.CompareOrdinal(key, _resumeFrom) < 0) continue;
                    if (!wholeLeaf && string.CompareOrdinal(key, end) >= 0) continue;
                    Examine(page.Delta, key, row, vsc);
                }

                if (_candidates.Count >= fold.DrainBatchSize) await TombstoneCandidatesAsync();
                if (!wholeLeaf)
                {
                    // The rest of this leaf is read again once the drain has copied more.
                    _resumeFrom = end;
                    break;
                }

                _resumeFrom = null;
                _survivorLeaf = page.NextSibling;
            }

            _copied.Clear();
            _copiedRows = 0;
        }

        private void Examine(StateDelta leaf, string key, in LwwValue<byte[]> row, int vsc)
        {
            if (IsOwnTombstone(leaf, key, row, vsc))
            {
                RefusedImports[key] = new RefusedImport(row.Timestamp, IsCopy: false);
                return;
            }

            // The import would have replaced this copy, so it found something else: a tombstone of
            // the survivor's own, which a batch's commit has replaced since (issue #7071).
            var isSealed = IsSealed(leaf, key, vsc);
            if (row.IsMigrated && !isSealed && IsOlderThanCopiedRow(key, row))
            {
                RefusedImports[key] = new RefusedImport(row.Timestamp, IsCopy: true);
                return;
            }

            if (row.IsTombstone) return;
            if (!isSealed && !includeUnsealed) return;

            var candidate = new SurvivorRow(
                key,
                row.Timestamp,
                RefusesImports: !isSealed && !row.IsMigrated,
                MayBeReaped: row.Timestamp.WallClockTicks
                    <= (!isSealed ? _strayRowCutoffTicks : row.IsMigrated ? _sealedRowCutoffTicks : _sealedOwnRowCutoffTicks));
            foreach (var page in _copied)
            {
                if (page.Delta.Entries.TryGetValue(key, out var held)
                    && !IsRefusedDelete(candidate, held)
                    && !IsOutrankedDelete(candidate, held))
                {
                    return;
                }
            }

            _candidates.Add(candidate);
        }

        private bool IsOlderThanCopiedRow(string key, in LwwValue<byte[]> row)
        {
            foreach (var page in _copied)
            {
                if (page.Delta.Entries.TryGetValue(key, out var copied)) return copied.Timestamp > row.Timestamp;
            }

            return false;
        }

        private async Task TombstoneCandidatesAsync()
        {
            if (_candidates.Count == 0) return;
            LeavesVisited += await fold.TombstoneRowsTheDonorReapedAsync(_candidates);
            _candidates.Clear();
        }

        /// <summary>
        /// The key at which <paramref name="page"/>'s range ends, or, from a leaf that does not
        /// say, the key after its last row; <see langword="null"/> when it has none.
        /// </summary>
        private static string? EndOf(LeafDeltaPage page)
        {
            if (page.KeyRange.HighKeyExclusive is { } high) return high;
            string? last = null;
            foreach (var key in page.Delta.Entries.Keys)
            {
                if (last is null || string.CompareOrdinal(key, last) > 0) last = key;
            }

            return last is null ? null : last + '\0';
        }
    }

    /// <summary>
    /// The wall-clock tick at or below which a row may be a copy whose key the donor deleted and
    /// reaped.
    /// <para>
    /// Such a row is older than the delete, or the expiry, that removed the key from its owner,
    /// and compaction reaps neither before the grace period has passed. A younger row is something
    /// else: the owner may have lost the prepare it was given in an earlier migration, and the
    /// batch committed on the survivor before its values reached the owner.
    /// </para>
    /// <para>
    /// A row in no sealed slot must also be older than the longest deadline a batch is given to
    /// decide, however short the grace period is.
    /// </para>
    /// <para>
    /// A sealed row without the import mark is one that the survivor wrote before the slot was
    /// sealed, or the value of a batch that took its prepare here and has just committed (issue
    /// #7001; see <see cref="TreeMarksCommittedCopies"/>). The second is no older than
    /// <see cref="LongestOpenBatch"/>, so an older one goes even within the grace period.
    /// </para>
    /// <para>
    /// If the grace period was made longer less than one such period ago, or compaction was turned
    /// off, a row that is younger than the limit can be left in place.
    /// </para>
    /// </summary>
    /// <param name="minimumAge">The least age, if the grace period is shorter.</param>
    /// <param name="maximumAge">The greatest age, if the grace period is longer or endless.</param>
    private long ReapCutoffTicks(TimeSpan minimumAge, TimeSpan? maximumAge = null)
    {
        var age = Options.TombstoneGracePeriod;
        if (maximumAge is { } most && (age == Timeout.InfiniteTimeSpan || age > most)) age = most;
        if (age == Timeout.InfiniteTimeSpan) return long.MinValue;
        if (age < minimumAge) age = minimumAge;
        var now = Clock.GetUtcNow().UtcTicks;
        return age.Ticks >= now ? long.MinValue : now - age.Ticks;
    }

    /// <summary>
    /// Whether a value that a batch's commit stored on the survivor without a prepare is marked as
    /// an import, which tells it from a row the survivor wrote as the owner. It is where the last
    /// writer wins: such a value keeps its prepare's stamp. A CRDT value gets a stamp of the
    /// shard's own and no mark.
    /// </summary>
    private bool TreeMarksCommittedCopies() =>
        (Context.ActivationServices.GetService<ILatticeMergeModeResolver>()?.Resolve(TreeId) ?? LatticeMergeMode.LwwRegister)
            == LatticeMergeMode.LwwRegister;

    private IBPlusLeafGrain LeafOf(GrainId leafId) => grainFactory.GetGrain<IBPlusLeafGrain>(leafId);

    private int DrainBatchSize => Options.ConsolidationDrainBatchSize is > 0 and var size
        ? size
        : LatticeOptions.DefaultConsolidationDrainBatchSize;

    /// <summary>
    /// Whether <paramref name="held"/> is a newer delete of <paramref name="row"/> that the drain
    /// could not bring over. That happens to a CRDT row only: a batch stores one at a stamp of the
    /// shard's own.
    /// </summary>
    private static bool IsRefusedDelete(SurvivorRow row, in LwwValue<byte[]> held) =>
        row.RefusesImports && held.IsTombstone && held.Timestamp > row.Timestamp;

    /// <summary>
    /// Whether <paramref name="held"/> is a tombstone no newer than <paramref name="row"/>, although
    /// the donor owns the key. An earlier merge left it just above an old copy, after the real
    /// delete had been reaped; the survivor may hold a copy that is newer than that one and older
    /// than the delete.
    /// </summary>
    private static bool IsOutrankedDelete(SurvivorRow row, in LwwValue<byte[]> held) =>
        held.IsTombstone && held.Timestamp <= row.Timestamp;

    /// <summary>
    /// Whether <paramref name="row"/> may be the value of a batch that the donor still holds a
    /// prepare of. That value has the prepare's stamp, or a newer one of the shard's own. A row
    /// whose tombstone would still be older than the prepare is older than the batch: the batch's
    /// value wins over the tombstone, and if the batch aborts the key stays deleted.
    /// </summary>
    private static bool MayBeValueOf(in HybridLogicalClock prepare, SurvivorRow row) =>
        JustAbove(row.Timestamp) >= prepare;

    /// <summary>
    /// The oldest stamp that the value of <paramref name="prepare"/>'s batch can have on the
    /// survivor. A prepare with its original stamp gives it exactly. Any other was stamped when it
    /// reached the donor, which can be later than the prepare the survivor took, but not by more
    /// than the batch was open (issues #6996 and #7001).
    /// </summary>
    private static HybridLogicalClock OldestValueOf(in PendingMutationSnapshot prepare) =>
        prepare.StampIsOriginal
            ? prepare.Timestamp
            : new() { WallClockTicks = Math.Max(0, prepare.Timestamp.WallClockTicks - LongestOpenBatch.Ticks) };

    /// <summary>
    /// Tombstones each row of <paramref name="candidates"/> whose key the frozen donor does not
    /// hold as a live row, and returns the number of donor leaves read. All rules are in one table
    /// in <c>spec/shard-ownership/RefinementFold.md</c>, "When the clean-up removes a row".
    /// <para>
    /// The donor owns the folding slots and can no longer change, so holding nothing means the key
    /// was deleted or expired there and then reaped. So does a tombstone older than the row: see
    /// <see cref="IsOutrankedDelete"/>. A row too young for that is left alone, and so is one that
    /// <see cref="MayBeValueOf"/> an undecided batch. The
    /// donor is asked by descent, one leaf at a time. The leaf's prepares are read before its
    /// rows, so a commit that lands in between is seen in one of the two.
    /// </para>
    /// <para>
    /// Each tombstone is stamped just above the row it supersedes, so it covers that row and
    /// nothing written since. It lands through the drain's own migration import, or, where the
    /// survivor would refuse that, by last-writer-wins as maintenance. Idempotent: a re-run finds
    /// the tombstones and skips them.
    /// </para>
    /// </summary>
    private async Task<int> TombstoneRowsTheDonorReapedAsync(List<SurvivorRow> candidates)
    {
        candidates.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key));
        var slots = DonorSlots;
        var vsc = VirtualShardCount;
        var donor = await GetDonorAsync();
        var donorHasLeaves = await donor.GetLeftmostLeafIdAsync() is not null;
        var imports = new Dictionary<string, LwwValue<byte[]>>(StringComparer.Ordinal);
        var overOwnRows = new Dictionary<string, LwwValue<byte[]>>(StringComparer.Ordinal);
        var leavesRead = 0;
        GrainId? readLeaf = null;
        LeafDeltaPage held = default;
        // Per key, the oldest stamp that the value of a batch with a prepare for it can have.
        var prepared = new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
        foreach (var candidate in candidates)
        {
            if (donorHasLeaves
                && (readLeaf is null
                    || held.KeyRange.HighKeyExclusive is not { } high
                    || string.CompareOrdinal(candidate.Key, high) >= 0))
            {
                if (await donor.GetLeafIdForKeyAsync(candidate.Key) is not { } leafId) continue;
                if (leafId != readLeaf)
                {
                    var leaf = LeafOf(leafId);
                    prepared.Clear();
                    foreach (var prepare in await leaf.GetPendingMutationsForSlotsAsync(slots, vsc))
                    {
                        var stamp = OldestValueOf(prepare);
                        if (!prepared.TryGetValue(prepare.Key, out var oldest) || stamp < oldest) prepared[prepare.Key] = stamp;
                    }
                    held = await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, vsc);
                    readLeaf = leafId;
                    leavesRead++;
                }
            }

            if (prepared.TryGetValue(candidate.Key, out var preparedAt) && MayBeValueOf(preparedAt, candidate)) continue;
            if (!donorHasLeaves
                || !held.Delta.Entries.TryGetValue(candidate.Key, out var row)
                || IsOutrankedDelete(candidate, row))
            {
                if (!candidate.MayBeReaped) continue;
                var tombstone = LwwValue<byte[]>.Tombstone(JustAbove(candidate.Timestamp));
                if (candidate.RefusesImports)
                    overOwnRows[candidate.Key] = tombstone with { IsMigrated = true };
                else
                    imports[candidate.Key] = tombstone;
            }
            else if (IsRefusedDelete(candidate, row))
            {
                overOwnRows[candidate.Key] = row with { IsMigrated = true };
            }
        }

        var survivor = await GetSurvivorAsync();
        if (imports.Count > 0) await survivor.MergeManyAsync(imports, isCrossShardMigration: true);
        if (overOwnRows.Count > 0)
        {
            using (LatticeMaintenanceContext.BeginScope())
            {
                await survivor.MergeManyAsync(overOwnRows, isCrossShardMigration: false);
            }
        }

        if (imports.Count + overOwnRows.Count > 0)
        {
            Logger.LogInformation(
                "Consolidation {OperationId} on tree {TreeId} tombstoned {Count} key(s) that shard {Survivor} still held but shard {Donor}, which owns them, did not.",
                state.State.OperationId, TreeId, imports.Count + overOwnRows.Count, state.State.SurvivorShardIndex, state.State.DonorShardIndex);
        }

        return leavesRead;
    }
}
