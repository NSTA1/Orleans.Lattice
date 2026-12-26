using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7098: the swap compares the survivor's rows with the donor's while a leaf is dividing. Such
/// a leaf declares its old range, but some of its rows are on its new leaf already, and the parent does
/// not know that one yet. A key found there is not deleted.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    private const string RangeEnd = "t";
    private const string SplitAt = "m";

    /// <summary>The rows [m, t) are on the new leaf, or partly still on the old one.</summary>
    [Test]
    public async Task Swap_keeps_every_key_of_a_donor_leaf_that_is_dividing([Values] bool parentKnowsNewLeaf, [Values(1, 2, 100)] int batchSize)
    {
        var (kept, moved, notYetMoved, behind) = (SlotKey("a"), SlotKey("n"), SlotKey("q"), SlotKey("u"));
        var h = CreateDividingDonor(batchSize,
            new("old", null, RangeEnd, "new", [kept, notYetMoved]),
            new("new", SplitAt, RangeEnd, "last", [moved]),
            new("last", RangeEnd, null, null, [behind]));
        RouteDonor(h, key => IsBelow(key, parentKnowsNewLeaf ? SplitAt : RangeEnd) ? "old" : IsBelow(key, RangeEnd) ? "new" : "last");
        WireSurvivorRows(h, Copies(kept, moved, notYetMoved, behind));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.Empty);
        // The survivor still holds each older copy, so each row is given back once more (issue #7071).
        foreach (var key in new[] { kept, moved, notYetMoved, behind })
            Assert.That(merged.Count(m => m.Key == key), Is.EqualTo(2), key);
    }

    /// <summary>The division has ended, but its link to the parent is still owed.</summary>
    [Test]
    public async Task Swap_keeps_the_keys_of_a_new_leaf_the_parent_does_not_know([Values(1, 100)] int batchSize)
    {
        var (kept, moved) = (SlotKey("a"), SlotKey("n"));
        var h = CreateDividingDonor(batchSize,
            new("old", null, SplitAt, "new", [kept]),
            new("new", SplitAt, null, null, []) { LaterKeys = [moved] });
        RouteDonor(h, _ => "old");
        WireSurvivorRows(h, Copies(kept, moved));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.Empty);
    }

    /// <summary>
    /// The leaf is read whole, and divides before the clean-up asks for a key of its range that is
    /// deleted. The deleted key goes, and the moved ones stay.
    /// </summary>
    [Test]
    public async Task Swap_keeps_the_keys_of_a_donor_leaf_that_starts_to_divide_during_the_last_copy()
    {
        var (kept, moved, reaped) = (SlotKey("a"), SlotKey("n"), SlotKey("p"));
        var old = new DonorLeaf("old", null, null, null, [kept, moved]);
        var h = CreateDividingDonor(1, old, new("new", SplitAt, null, null, [moved]));
        RouteDonor(h, _ => "old");
        var reads = 0;
        WireSurvivorRows(h, Copies(kept, moved, reaped), onRead: _ =>
        {
            if (++reads == 1) (old.Next, old.Keys) = ("new", [kept]);
        });
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.EqualTo(new[] { reaped }));
    }

    /// <summary>Issues #5130 and #6991: a key whose delete the donor has forgotten goes, on either half.</summary>
    [Test]
    public async Task Swap_still_tombstones_a_reaped_key_in_the_range_of_a_dividing_donor_leaf([Values(1, 100)] int batchSize)
    {
        var (kept, moved) = (SlotKey("a"), SlotKey("n"));
        string[] reaped = [SlotKey("b"), SlotKey("p"), SlotKey("v")];
        var h = CreateDividingDonor(batchSize,
            new("old", null, RangeEnd, "new", [kept]),
            new("new", SplitAt, RangeEnd, "last", [moved]),
            new("last", RangeEnd, null, null, []));
        RouteDonor(h, key => IsBelow(key, RangeEnd) ? "old" : "last");
        WireSurvivorRows(h, Copies([kept, moved, .. reaped]));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.EquivalentTo(reaped));
    }

    /// <summary>
    /// An older write ends on the old leaf after the newer row has gone to the new one (issue #7047). If it
    /// is a delete, it does not count, and if it is a value, it does not hide a newer delete.
    /// </summary>
    [Test]
    public async Task Swap_takes_the_newest_row_when_both_halves_of_a_dividing_donor_leaf_hold_the_key(
        [Values] bool oldLeafHasTheDelete, [Values(1, 100)] int batchSize)
    {
        var (kept, both) = (SlotKey("a"), SlotKey("n"));
        var (older, copy, newer) = (Tombstone(500).Timestamp, OrphanStamp, Tombstone(1_500).Timestamp);
        var live = LwwValue<byte[]>.Create([1], oldLeafHasTheDelete ? copy : older);
        var h = CreateDividingDonor(batchSize,
            new("old", null, RangeEnd, "new", [kept]) { Rows = { [both] = oldLeafHasTheDelete ? Tombstone(500) : live } },
            new("new", SplitAt, RangeEnd, null, []) { Rows = { [both] = oldLeafHasTheDelete ? live : LwwValue<byte[]>.Tombstone(newer) } });
        RouteDonor(h, _ => "old");
        // A row the survivor wrote itself refuses an import, so the delete has to be brought over.
        WireSurvivorRows(h, new() { [both] = LwwValue<byte[]>.Create([7], copy) with { IsMigrated = oldLeafHasTheDelete } });
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        var deletes = merged.Where(m => m.Key == both && m.Row.IsTombstone && m.Row.Timestamp > copy).Select(m => (m.Row.Timestamp, m.AsImport));
        Assert.That(deletes.Where(d => !d.AsImport || oldLeafHasTheDelete).Select(d => d.Timestamp), Is.EqualTo(oldLeafHasTheDelete ? [] : new[] { newer }));
    }

    /// <summary>
    /// The leaves of an old bulk load do not say where they begin or end. A key whose delete the donor has
    /// forgotten goes there too, and nothing else does.
    /// </summary>
    [Test]
    public async Task Swap_tombstones_only_a_reaped_key_when_the_donors_leaves_do_not_say_where_they_begin(
        [Values] bool noLeafSaysWhereItEnds, [Values(1, 100)] int batchSize)
    {
        var (first, second, reaped) = (SlotKey("a"), SlotKey("n"), SlotKey("b"));
        var h = CreateDividingDonor(batchSize,
            new("old", null, noLeafSaysWhereItEnds ? null : SplitAt, "new", [first]), new("new", null, null, null, [second]));
        RouteDonor(h, key => IsBelow(key, SplitAt) ? "old" : "new");
        WireSurvivorRows(h, Copies(first, second, reaped));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.EqualTo(new[] { reaped }));
    }

    /// <summary>
    /// The division has ended, and the parent leads to the new leaf. The prepare of an open batch is still on
    /// the old one, and the survivor has the batch's value already.
    /// </summary>
    [Test]
    public async Task Swap_sees_a_prepare_that_stayed_on_the_donor_leaf_its_key_has_left([Values] bool divisionHasEnded, [Values(1, 100)] int batchSize)
    {
        var (kept, pending) = (SlotKey("a"), SlotKey("n"));
        var h = CreateDividingDonor(batchSize,
            new("old", null, divisionHasEnded ? SplitAt : null, "new", [kept]) { Prepared = pending }, new("new", SplitAt, null, null, []));
        RouteDonor(h, key => IsBelow(key, SplitAt) || !divisionHasEnded ? "old" : "new");
        WireSurvivorRows(h, Copies(kept, pending));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.Empty);
    }

    /// <summary>
    /// Whether the key is deleted cannot be told: the leaf ends before it, and no next leaf says that
    /// it begins there. The key stays.
    /// </summary>
    [TestCase("ends", Description = "no next leaf")]
    [TestCase("gap", Description = "the next leaf begins after the key")]
    [TestCase("silent", Description = "the next leaf does not say where it begins")]
    [TestCase("round", Description = "the next leaf is one that was read")]
    [TestCase("above", Description = "the parent names a leaf that begins after the key")]
    public async Task Swap_keeps_a_key_when_the_donors_chain_does_not_say_where_it_is(string chain)
    {
        var (kept, doubtful) = (SlotKey("a"), SlotKey("n"));
        DonorLeaf[] leaves = chain switch
        {
            "ends" => [new("old", null, SplitAt, null, [kept])],
            "gap" => [new("old", null, SplitAt, "next", [kept]), new("next", RangeEnd, null, null, [])],
            "silent" => [new("old", null, SplitAt, "next", [kept]), new("next", null, null, null, [])],
            "above" => [new("old", null, SplitAt, "next", [kept]), new("next", RangeEnd, null, null, [])],
            _ => [new("old", "a", SplitAt, "next", [kept]), new("next", SplitAt, "mz", "old", [])],
        };
        var h = CreateDividingDonor(100, leaves);
        if (chain == "round")
        {
            // The last copy must come to an end, so it sees the chain before it goes round.
            leaves[1].NextOnFirstRead = null;
            doubtful = SlotKey("p");
        }

        RouteDonor(h, _ => chain == "above" ? "next" : "old");
        // Without the other key: its copy would have the donor's rows walked once more, round and round.
        WireSurvivorRows(h, Copies(doubtful));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.Empty);
    }

    /// <summary>
    /// A range delete reaches the survivor after the old leaf's rows were compared and before the new
    /// leaf's are copied. Its tombstone refuses the donor's newer row, which must be given back.
    /// </summary>
    [Test]
    public async Task Swap_gives_a_newer_row_back_that_a_late_range_delete_refused_beside_a_dividing_donor_leaf()
    {
        var (kept, moved) = (SlotKey("a"), SlotKey("n"));
        var h = CreateDividingDonor(1, new("old", null, RangeEnd, "new", [kept]), new("new", SplitAt, RangeEnd, null, [moved]));
        RouteDonor(h, _ => "old");
        var rows = new Dictionary<string, LwwValue<byte[]>>();
        WireSurvivorRows(h, rows, onRead: reads =>
        {
            if (reads == 1) rows[moved] = Tombstone(1_999);
        });
        var restored = CaptureRestored(h);

        await h.Grain.SwapAsync();

        Assert.That(restored.Select(r => r.Key), Is.EqualTo(new[] { moved }));
    }

    /// <summary>
    /// The other side: a leaf of the survivor is dividing. An older copy on its new leaf, which refused
    /// the donor's newer row (issue #7071), is noticed, and the donor's row is given back.
    /// </summary>
    [Test]
    public async Task Swap_gives_a_newer_row_back_that_the_new_leaf_of_a_dividing_survivor_leaf_refused()
    {
        var (first, moved, last) = (SlotKey("a"), SlotKey("n"), SlotKey("u"));
        var h = CreateDividingDonor(1,
            new("one", null, "p", "two", [first, moved]), new("two", "p", null, null, [last]));
        RouteDonor(h, key => IsBelow(key, "p") ? "one" : "two");
        var older = LwwValue<byte[]>.Create([7], OrphanStamp) with { IsMigrated = true };
        WireDividingSurvivor(h, new() { [first] = older }, new() { [moved] = older }, new() { [last] = older });
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        // Once as a copy, and once more because the survivor still held the older one.
        Assert.That(merged.Count(m => m.Key == moved && !m.Row.IsTombstone), Is.EqualTo(2));
    }

    /// <summary>
    /// Issue #7104: a write lands on the old leaf after the key's older row has gone to the new one. The
    /// copy sends both rows, whichever is the newer, so the survivor can take the newer one or join them.
    /// </summary>
    [Test]
    public async Task Drain_sends_both_rows_when_both_halves_of_a_dividing_donor_leaf_hold_the_key(
        [Values] bool oldLeafHasTheNewer, [Values(1, 100)] int batchSize)
    {
        var both = SlotKey("n");
        var h = CreateDividingWithBothRows(both, oldLeafHasTheNewer, batchSize);
        var merged = CaptureMerges(h);

        await h.Grain.DrainAsync();

        Assert.That(merged.Where(m => m.Key == both).Select(m => m.Row.Timestamp), Is.EquivalentTo(new[] { OrphanStamp, Written }));
    }

    /// <summary>Issue #7104: the same when a row is given back that a range delete on the survivor refused.</summary>
    [Test]
    public async Task Swap_gives_back_both_rows_when_both_halves_of_a_dividing_donor_leaf_hold_the_key([Values] bool oldLeafHasTheNewer)
    {
        var both = SlotKey("n");
        var h = CreateDividingWithBothRows(both, oldLeafHasTheNewer, batchSize: 100);
        WireSurvivorRows(h, new() { [both] = Tombstone(500) });
        var restored = CaptureRestored(h);

        await h.Grain.SwapAsync();

        Assert.That(restored.Select(r => r.Value.Timestamp), Is.EquivalentTo(new[] { OrphanStamp, Written }));
    }

    private static Harness CreateDividingWithBothRows(string both, bool oldLeafHasTheNewer, int batchSize)
    {
        var (older, newer) = (LwwValue<byte[]>.Create([1], OrphanStamp), LwwValue<byte[]>.Create([2], Written));
        var h = CreateDividingDonor(batchSize,
            new("old", null, RangeEnd, "new", [SlotKey("a")]) { Rows = { [both] = oldLeafHasTheNewer ? newer : older } },
            new("new", SplitAt, RangeEnd, null, []) { Rows = { [both] = oldLeafHasTheNewer ? older : newer } });
        RouteDonor(h, _ => "old");
        return h;
    }

    /// <summary>One leaf of the donor, whose answers can change between two reads.</summary>
    private sealed class DonorLeaf(string name, string? low, string? high, string? next, string[] keys)
    {
        public string Name => name;
        public string? Low => low;
        public string? High => high;
        public string? Next { get; set; } = next;
        public string[] Keys { get; set; } = keys;

        /// <summary>Keys that only a second read finds, as if the drain had not come to this leaf.</summary>
        public string[] LaterKeys { get; init; } = [];

        /// <summary>Further rows, with a state of their own.</summary>
        public Dictionary<string, LwwValue<byte[]>> Rows { get; } = [];

        /// <summary>The key of a prepare that the leaf holds.</summary>
        public string? Prepared { get; init; }

        /// <summary>What the first read names as the next leaf, if it differs.</summary>
        public string? NextOnFirstRead { get; set; } = next;

        public int Reads { get; set; }
    }

    private static Harness CreateDividingDonor(int batchSize, params DonorLeaf[] leaves)
    {
        var h = CreateGrain(
            existingState: SwapStateComparingAllRows(),
            leafEntries: [new()],
            options: new LatticeOptions { ConsolidationDrainBatchSize = batchSize });
        foreach (var leaf in leaves)
        {
            var grain = Substitute.For<IBPlusLeafGrain>();
            LeafKeyRange Range() => new() { LowKeyInclusive = leaf.Low, HighKeyExclusive = leaf.High };
            grain.GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(_ =>
            {
                var first = leaf.Reads++ == 0;
                var next = first && leaf.NextOnFirstRead is null ? null : leaf.Next;
                var rows = (first ? leaf.Keys : [.. leaf.Keys, .. leaf.LaterKeys]).ToDictionary(k => k, _ => LwwValue<byte[]>.Create([1], Written));
                foreach (var (key, row) in leaf.Rows) rows[key] = row;
                return Task.FromResult(new LeafDeltaPage
                {
                    Delta = new StateDelta
                    {
                        Entries = rows,
                        Version = new VersionVector(),
                    },
                    KeyRange = Range(),
                    NextSibling = next is null ? null : LeafId(next),
                });
            });
            grain.GetKeyRangeAndNextSiblingAsync().Returns(_ => Task.FromResult(new LeafChainLink
            {
                KeyRange = Range(),
                NextSibling = leaf.Next is null ? null : LeafId(leaf.Next),
            }));
            List<PendingMutationSnapshot> prepares = leaf.Prepared is null ? [] :
                [new() { TransactionId = Guid.NewGuid(), Key = leaf.Prepared, Value = [1], Timestamp = OrphanStamp, StampIsOriginal = true }];
            grain.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(Task.FromResult(prepares));
            grain.GetPendingMutationsForSlotsAndNextSiblingAsync(Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(Task.FromResult(new LeafPendingMutationsPage { Mutations = [] }));
            h.Factory.GetGrain<IBPlusLeafGrain>(LeafId(leaf.Name)).Returns(grain);
        }

        h.Donor.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(LeafId(leaves[0].Name)));
        return h;
    }

    private static GrainId LeafId(string name) => GrainId.Create("leaf", $"dividing-{name}");

    private static void RouteDonor(Harness h, Func<string, string> leafOf)
    {
        // WireSurvivorRows sets a route of its own, for keys of another shape.
        h.Donor.GetLeafIdForKeyAsync(Arg.Is<string?>(k => k != null && k.Contains("-key-")))
            .Returns(call => Task.FromResult<GrainId?>(LeafId(leafOf(call.Arg<string?>()!))));
    }

    /// <summary>Three leaves [-, t), [m, t) and [t, -): the first is dividing into the second.</summary>
    private static void WireDividingSurvivor(
        Harness h, Dictionary<string, LwwValue<byte[]>> old, Dictionary<string, LwwValue<byte[]>> half, Dictionary<string, LwwValue<byte[]>> last)
    {
        (string Name, string? Low, string? High, string? Next, Dictionary<string, LwwValue<byte[]>> Rows)[] leaves =
            [("s-old", null, RangeEnd, "s-half", old), ("s-half", SplitAt, RangeEnd, "s-last", half), ("s-last", RangeEnd, null, null, last)];
        foreach (var leaf in leaves)
        {
            var grain = Substitute.For<IBPlusLeafGrain>();
            var link = new LeafChainLink
            {
                KeyRange = new LeafKeyRange { LowKeyInclusive = leaf.Low, HighKeyExclusive = leaf.High },
                NextSibling = leaf.Next is null ? null : LeafId(leaf.Next),
            };
            grain.GetKeyRangeAndNextSiblingAsync().Returns(Task.FromResult(link));
            grain.GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(_ => Task.FromResult(new LeafDeltaPage
                {
                    Delta = new StateDelta { Entries = new(leaf.Rows), Version = new VersionVector() },
                    KeyRange = link.KeyRange,
                    NextSibling = link.NextSibling,
                }));
            grain.GetPendingMutationsForSlotsAndNextSiblingAsync(Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(Task.FromResult(new LeafPendingMutationsPage { Mutations = [] }));
            h.Factory.GetGrain<IBPlusLeafGrain>(LeafId(leaf.Name)).Returns(grain);
        }

        h.Survivor.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(LeafId("s-old")));
    }

    private static Dictionary<string, LwwValue<byte[]>> Copies(params string[] keys) =>
        keys.ToDictionary(k => k, _ => LwwValue<byte[]>.Create([7], OrphanStamp) with { IsMigrated = true });

    private static bool IsBelow(string key, string bound) => string.CompareOrdinal(key, bound) < 0;

    /// <summary>A key in a folding slot that begins with <paramref name="prefix"/>.</summary>
    private static string SlotKey(string prefix)
    {
        for (var i = 0; ; i++)
        {
            var key = $"{prefix}-key-{i}";
            if (Array.IndexOf(DonorSlotsSorted, ShardMap.GetVirtualSlot(key, VirtualShardCount)) >= 0) return key;
        }
    }
}
