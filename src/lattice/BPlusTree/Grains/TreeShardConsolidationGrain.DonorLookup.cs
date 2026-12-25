using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class TreeShardConsolidationGrain
{
    /// <summary>What the donor says about a key.</summary>
    private enum DonorAnswer
    {
        /// <summary>It cannot be told. The key must be taken for one the donor holds.</summary>
        Unknown,

        /// <summary>Every leaf that can hold the key was read, and none does.</summary>
        Absent,

        /// <summary>The donor holds a row for the key.</summary>
        Held,
    }

    /// <summary>
    /// Asks the frozen donor for single keys, in ascending order, and reads each leaf once for a run of
    /// neighbouring keys.
    /// <para>
    /// The leaf that the parent names is not always the one that holds the key (issue #7098). While a
    /// leaf divides, it declares its old range, but has handed some of its rows to its new leaf, and the
    /// parent learns of that one only after the division, at times much later. A leaf links its new
    /// leaf before it hands over a row, and the new leaf says from its birth where it begins. So a key
    /// is absent only if the next leaf begins after it, or there is none. Otherwise that leaf is
    /// asked as well. A next leaf that does not say where it begins was not made by a division, so it
    /// begins after the key: only bulk loads and appends of old releases made such leaves.
    /// </para>
    /// <para>
    /// The next leaf is the one that came with the rows, so it belongs to them: a division that starts
    /// later takes no row out of an answer that is already here. Where the next leaf begins is asked
    /// later, and can be, because that never changes.
    /// </para>
    /// <para>
    /// Both leaves can hold the key: a write that began before the division can end on the old one after
    /// the row has gone. So every leaf that can hold the key is read, and the newest row counts.
    /// </para>
    /// <para>
    /// Rows go from a leaf to the next one only, and are read in that order, so one that moves in between
    /// is seen. A prepare does not move with its key: see <see cref="SurvivorComparison"/>.
    /// </para>
    /// </summary>
    private sealed class DonorLookup(TreeShardConsolidationGrain fold, IShardRootGrain donor, int[] slots, int vsc)
    {
        private readonly List<GrainId> _leaves = [];
        private readonly List<LeafDeltaPage> _pages = [];

        /// <summary>Where the leaf after the last one read begins, once it was asked.</summary>
        private string? _nextBegins;
        private bool _nextAsked;

        /// <summary>The number of leaves read.</summary>
        public int LeavesRead { get; private set; }

        /// <summary>Looks <paramref name="key"/> up, which must not be below the one before.</summary>
        public async ValueTask<(DonorAnswer Answer, LwwValue<byte[]> Row)> FindAsync(string key)
        {
            if (_pages.Count == 0 || _pages[^1].KeyRange.HighKeyExclusive is not { } end || string.CompareOrdinal(key, end) >= 0)
            {
                if (await donor.GetLeafIdForKeyAsync(key) is not { } leafId) return default;
                if (!_leaves.Contains(leafId))
                {
                    _leaves.Clear();
                    _pages.Clear();
                    await ReadAsync(leafId);
                }
            }

            if (_pages[0].KeyRange.LowKeyInclusive is { } begin && string.CompareOrdinal(key, begin) < 0) return default;
            while (true)
            {
                var last = _pages[^1];
                var ends = last.KeyRange.HighKeyExclusive is { } high && string.CompareOrdinal(key, high) >= 0;
                if (last.NextSibling is not { } next) return Newest(key, isSure: !ends);
                if (!_nextAsked)
                {
                    _nextBegins = await fold.BeginOfAsync(next);
                    _nextAsked = true;
                }

                if (_nextBegins is null || string.CompareOrdinal(_nextBegins, key) > 0) return Newest(key, isSure: !ends);
                if (_leaves.Contains(next)) return Newest(key, isSure: false);
                await ReadAsync(next);
            }
        }

        /// <summary>
        /// The answer from the leaves read. A delete counts only if no other leaf can have a newer row.
        /// </summary>
        private (DonorAnswer Answer, LwwValue<byte[]> Row) Newest(string key, bool isSure)
        {
            var (found, newest) = (false, default(LwwValue<byte[]>));
            foreach (var page in _pages)
            {
                if (page.Delta.Entries.TryGetValue(key, out var row) && (!found || row.Timestamp > newest.Timestamp))
                    (found, newest) = (true, row);
            }

            if (found && (isSure || !newest.IsTombstone)) return (DonorAnswer.Held, newest);
            return (isSure ? DonorAnswer.Absent : DonorAnswer.Unknown, default);
        }

        private async Task ReadAsync(GrainId leafId)
        {
            _pages.Add(await fold.LeafOf(leafId).GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, vsc));
            _leaves.Add(leafId);
            _nextAsked = false;
            LeavesRead++;
        }
    }

    /// <summary>The key at which a leaf's range begins, or <see langword="null"/> when it does not say.</summary>
    private async ValueTask<string?> BeginOfAsync(GrainId leafId) =>
        (await LeafOf(leafId).GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive;
}
