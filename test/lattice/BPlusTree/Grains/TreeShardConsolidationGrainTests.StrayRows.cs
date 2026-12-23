using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6991, coordinator side: before the survivor owns the folding slots, the swap tombstones
/// every live row it holds there for a key the frozen donor does not hold, sealed or not. The
/// comparison follows the final drain range by range.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task Swap_tombstones_an_unsealed_survivor_row_the_donor_does_not_hold(bool broughtByAnImport)
    {
        var (held, stray) = (KeyInDonorSlot(0), KeyInDonorSlot(1));
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [Entries(held)]);
        WireSurvivorRows(h, new()
        {
            [held] = LwwValue<byte[]>.Create([7], OrphanStamp),
            [stray] = LwwValue<byte[]>.Create([7], OrphanStamp) with { IsMigrated = broughtByAnImport },
        });
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        // The survivor refuses an import over a row that no import brought.
        var tombstones = merged.Where(m => m.Row.IsTombstone).ToArray();
        Assert.That(tombstones, Has.Length.EqualTo(1));
        Assert.That((tombstones[0].Key, tombstones[0].AsImport), Is.EqualTo((stray, broughtByAnImport)));
        Assert.That(tombstones[0].Row.Timestamp, Is.EqualTo(OrphanStamp with { Counter = OrphanStamp.Counter + 1 }));
        Assert.That(h.Log.Entries.LastIndexOf("survivor.MergeMany"), Is.LessThan(h.Log.IndexOf("survivor.ReclaimSlots")));
    }

    /// <summary>
    /// The owner lost the prepare it was given in an earlier merge, and the batch commits during
    /// this one: the survivor stores the value, and the owner has nothing yet. The key was not
    /// deleted, which the row's age shows.
    /// </summary>
    /// <remarks>
    /// A row in no sealed slot must be at least 30 minutes old. For a sealed one that an import
    /// brought the grace period alone counts.
    /// </remarks>
    [TestCase(24 * 60, 24 * 60 - 1, false, false)]
    [TestCase(24 * 60, 24 * 60 + 1, true, true)]
    [TestCase(10, 9, false, false)]
    [TestCase(10, 29, false, true)]
    [TestCase(10, 31, true, true)]
    [TestCase(-1, 24 * 60 * 365, false, false)]
    public async Task Swap_leaves_a_row_alone_that_is_too_young_for_its_delete_to_be_reaped(
        int graceMinutes, int rowAgeMinutes, bool unsealedGoes, bool sealedGoes)
    {
        foreach (var (isSealed, goes) in new[] { (false, unsealedGoes), (true, sealedGoes) })
        {
            Assert.That(
                await TombstonesAsync(graceMinutes, rowAgeMinutes, isSealed, isImport: true, LatticeMergeMode.LwwRegister),
                Is.EqualTo(goes),
                $"sealed: {isSealed}");
        }
    }

    /// <summary>
    /// Issue #7001. A sealed row that no import brought is from before the split, or the value that
    /// an open batch has just stored here, while the owner has lost the batch's prepare. The second
    /// is at most an hour old. A row whose delete is reaped is older than the grace period, so a
    /// shorter one counts. On a CRDT tree the two look the same at any age.
    /// </summary>
    [TestCase(24 * 60, 59, LatticeMergeMode.LwwRegister, false)]
    [TestCase(24 * 60, 61, LatticeMergeMode.LwwRegister, true)]
    [TestCase(1, 0, LatticeMergeMode.LwwRegister, false)]
    [TestCase(1, 2, LatticeMergeMode.LwwRegister, true)]
    [TestCase(-1, 59, LatticeMergeMode.LwwRegister, false)]
    [TestCase(-1, 61, LatticeMergeMode.LwwRegister, true)]
    [TestCase(24 * 60, 61, LatticeMergeMode.GCounter, false)]
    [TestCase(24 * 60, 24 * 60 + 1, LatticeMergeMode.GCounter, true)]
    public async Task Swap_leaves_a_sealed_row_alone_that_an_open_batch_may_just_have_stored(
        int graceMinutes, int rowAgeMinutes, LatticeMergeMode mode, bool isTombstoned) =>
        Assert.That(
            await TombstonesAsync(graceMinutes, rowAgeMinutes, isSealed: true, isImport: false, mode), Is.EqualTo(isTombstoned));

    /// <summary>
    /// Issues #6996 and #7001. The donor's prepare does not carry its original stamp. The batch's
    /// value on the survivor is then at most as much older than the prepare as a batch stays open.
    /// An older row is no value of that batch, whether it is undecided, aborted or long forgotten.
    /// </summary>
    [TestCase(61, true)]
    [TestCase(59, false)]
    [TestCase(0, false, Description = "the batch's value, and its commit has not reached the owner")]
    [TestCase(-5, false, Description = "the same, at a newer stamp of the survivor's own")]
    public async Task Swap_tombstones_a_row_much_older_than_a_prepare_without_its_original_stamp(int minutesBeforePrepare, bool isTombstoned)
    {
        var key = KeyInDonorSlot(1);
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [Entries(KeyInDonorSlot(0))]);
        var stamp = new HybridLogicalClock { WallClockTicks = h.Clock.GetUtcNow().UtcTicks - TimeSpan.FromDays(3).Ticks };
        WireSurvivorRows(h, new() { [key] = LwwValue<byte[]>.Create([7], stamp) }, sealedSlots: DonorSlotsSorted);
        h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("leaf", "donor-leaf-0")).GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => Task.FromResult(new List<PendingMutationSnapshot>
            {
                new()
                {
                    TransactionId = Guid.NewGuid(), Key = key, Value = [1],
                    Timestamp = new() { WallClockTicks = stamp.WallClockTicks + TimeSpan.FromMinutes(minutesBeforePrepare).Ticks },
                },
            }));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Any(m => m.Key == key && m.Row.IsTombstone), Is.EqualTo(isTombstoned));
    }

    /// <summary>Whether the swap tombstones the survivor's only row, whose key the donor does not hold.</summary>
    private static async Task<bool> TombstonesAsync(int graceMinutes, int rowAgeMinutes, bool isSealed, bool isImport, LatticeMergeMode mode)
    {
        var key = KeyInDonorSlot(0);
        var modes = Substitute.For<ILatticeMergeModeResolver>();
        modes.Resolve(TreeId).Returns(mode);
        var h = CreateGrain(
            existingState: SwapStateComparingAllRows(),
            leafEntries: [new()],
            options: new LatticeOptions
            {
                TombstoneGracePeriod = graceMinutes < 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromMinutes(graceMinutes),
            },
            mergeModes: modes);
        var stamp = new HybridLogicalClock { WallClockTicks = h.Clock.GetUtcNow().UtcTicks - TimeSpan.FromMinutes(rowAgeMinutes).Ticks };
        WireSurvivorRows(
            h, new() { [key] = LwwValue<byte[]>.Create([7], stamp) with { IsMigrated = isImport } }, sealedSlots: isSealed ? DonorSlotsSorted : null);
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        return merged.Any(m => m.Key == key && m.Row.IsTombstone);
    }

    [Test]
    public async Task Swap_brings_over_a_delete_that_the_survivors_own_row_refused()
    {
        var key = KeyInDonorSlot(0);
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [new() { [key] = Tombstone(2_000) }]);
        WireSurvivorRows(h, new() { [key] = LwwValue<byte[]>.Create([7], OrphanStamp) });
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => !m.AsImport).Select(m => (m.Key, m.Row.Timestamp)),
            Is.EqualTo(new[] { (key, Tombstone(2_000).Timestamp) }));
    }

    /// <summary>
    /// The donor's tombstone comes from an earlier merge, which put it just above an older copy
    /// after the real delete had been reaped. The donor owns the key, so it is deleted, and the
    /// survivor's newer copy must not win. A row young enough to be a value that a batch has just
    /// committed stays.
    /// </summary>
    [TestCase(true, false, 61, true)]
    [TestCase(true, false, 59, false)]
    [TestCase(true, true, 24 * 60 + 1, true)]
    [TestCase(false, true, 24 * 60 + 1, true)]
    [TestCase(true, true, 24 * 60 - 1, false)]
    [TestCase(false, true, 24 * 60 - 1, false)]
    public async Task Swap_tombstones_a_row_newer_than_the_donors_tombstone_unless_it_may_be_a_fresh_commit(
        bool isSealed, bool isImport, int rowAgeMinutes, bool isTombstoned)
    {
        var key = KeyInDonorSlot(0);
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [new() { [key] = Tombstone(500) }]);
        var stamp = new HybridLogicalClock { WallClockTicks = h.Clock.GetUtcNow().UtcTicks - TimeSpan.FromMinutes(rowAgeMinutes).Ticks };
        WireSurvivorRows(
            h, new() { [key] = LwwValue<byte[]>.Create([7], stamp) with { IsMigrated = isImport } }, sealedSlots: isSealed ? DonorSlotsSorted : null);
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Any(m => m.Key == key && m.Row.IsTombstone && m.Row.Timestamp > stamp), Is.EqualTo(isTombstoned));
    }

    /// <summary>
    /// At equal stamps the drain cannot bring the tombstone over a row that the survivor wrote
    /// itself and has not sealed.
    /// </summary>
    [Test]
    public async Task Swap_tombstones_a_row_with_the_stamp_of_the_donors_tombstone()
    {
        var key = KeyInDonorSlot(0);
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [new() { [key] = Tombstone(500) }]);
        WireSurvivorRows(h, new() { [key] = LwwValue<byte[]>.Create([7], Tombstone(500).Timestamp) });
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Any(m => !m.AsImport && m.Key == key && m.Row.IsTombstone && m.Row.Timestamp > Tombstone(500).Timestamp), Is.True);
    }

    /// <summary>
    /// The donor holds an undecided batch's prepare for a key it does not have. A row that cannot be
    /// the batch's value goes, or the key would come back if the batch aborts. The tombstone must
    /// stay older than the prepare, or it would hide the value if the batch commits.
    /// </summary>
    [TestCase(2, true, true)]
    [TestCase(1, true, false, Description = "the tombstone would have the prepare's own stamp")]
    [TestCase(0, true, false, Description = "the batch's value, committed here first")]
    [TestCase(-5, true, false, Description = "a committed CRDT value, at a newer stamp of the shard's own")]
    [TestCase(2, false, false, Description = "the prepare's stamp is not its original one")]
    public async Task Swap_tombstones_a_row_older_than_the_donors_prepare(int stampsBeforePrepare, bool isOriginal, bool isTombstoned)
    {
        var key = KeyInDonorSlot(1);
        var h = CreateGrain(existingState: SwapStateComparingAllRows(), leafEntries: [Entries(KeyInDonorSlot(0))]);
        var stamp = OrphanStamp;
        WireSurvivorRows(h, new() { [key] = LwwValue<byte[]>.Create([7], stamp) with { IsMigrated = true } }, sealedSlots: DonorSlotsSorted);
        h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("leaf", "donor-leaf-0")).GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => Task.FromResult(new List<PendingMutationSnapshot>
            {
                new()
                {
                    TransactionId = Guid.NewGuid(), Key = key, Value = [1], StampIsOriginal = isOriginal,
                    Timestamp = stamp with { Counter = stamp.Counter + stampsBeforePrepare },
                },
                // A later batch's prepare does not lift the first one's protection.
                new() { TransactionId = Guid.NewGuid(), Key = key, Value = [2], StampIsOriginal = true, Timestamp = stamp with { Counter = stamp.Counter + 50 } },
            }));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Any(m => m.Key == key && m.Row.IsTombstone), Is.EqualTo(isTombstoned));
    }

    /// <summary>A leaf's rows that still wait for a full batch are copied before they are compared.</summary>
    [Test]
    public async Task Swap_copies_a_range_before_it_reads_the_survivors_rows_for_it()
    {
        string[] keys = [KeyInDonorLeaf(0, 0), KeyInDonorLeaf(0, 1), KeyInDonorLeaf(0, 2)];
        var h = CreateGrain(
            existingState: SwapStateComparingAllRows(),
            leafEntries: [Entries(keys), Entries(KeyInDonorLeaf(1, 0))],
            options: new LatticeOptions { ConsolidationDrainBatchSize = 2 });
        StubDescentToDonorLeaves(h, 2);
        var merged = CaptureMerges(h);
        string[]? copiedAtFirstRead = null;
        WireSurvivorRows(h, new(), onRead: _ => copiedAtFirstRead ??= [.. merged.Select(m => m.Key)]);

        await h.Grain.SwapAsync();

        Assert.That(copiedAtFirstRead, Is.EquivalentTo(keys));
    }

    /// <summary>One batch per donor leaf, so the comparison stops inside the survivor's leaves.</summary>
    [Test]
    public async Task Swap_compares_leaves_that_divide_the_keys_differently()
    {
        string[] donorKeys = [KeyInDonorLeaf(0, 0), KeyInDonorLeaf(1, 0), KeyInDonorLeaf(2, 0)];
        string[] strays = [KeyInDonorLeaf(0, 1), KeyInDonorLeaf(1, 1), KeyInDonorLeaf(2, 1)];
        var h = CreateGrain(
            existingState: SwapStateComparingAllRows(),
            leafEntries: [.. donorKeys.Select(k => Entries(k))],
            options: new LatticeOptions { ConsolidationDrainBatchSize = 1 });
        StubDescentToDonorLeaves(h, 3);
        var rows = donorKeys.Concat(strays).ToDictionary(k => k, _ => LwwValue<byte[]>.Create([7], OrphanStamp) with { IsMigrated = true });
        // The first survivor leaf ends inside the donor's second.
        var middle = donorKeys[1];
        WireSurvivorChain(h,
            (new(rows.Where(r => string.CompareOrdinal(r.Key, middle) < 0)), middle),
            (new(rows.Where(r => string.CompareOrdinal(r.Key, middle) >= 0)), null));
        var merged = CaptureMerges(h);

        await h.Grain.SwapAsync();

        Assert.That(merged.Where(m => m.Row.IsTombstone).Select(m => m.Key), Is.EquivalentTo(strays));
    }

    /// <summary>
    /// A range delete's tombstone that reaches the survivor before the drain copies the key, but
    /// after the comparison has read an earlier part of the same leaf, refuses the copied row.
    /// </summary>
    [Test]
    public async Task Swap_sees_a_tombstone_that_lands_ahead_of_the_drain()
    {
        var (first, second) = (KeyInDonorLeaf(0, 0), KeyInDonorLeaf(1, 0));
        var row = LwwValue<byte[]>.Create([1], Written);
        var h = CreateGrain(
            existingState: SwapStateComparingAllRows(),
            leafEntries: [new() { [first] = row }, new() { [second] = row }],
            options: new LatticeOptions { ConsolidationDrainBatchSize = 1 });
        StubDescentToDonorLeaves(h, 2);
        var rows = new Dictionary<string, LwwValue<byte[]>>();
        WireSurvivorRows(h, rows, onRead: reads =>
        {
            if (reads == 1) rows[second] = Tombstone(1_999);
        });
        var restored = CaptureRestored(h);

        await h.Grain.SwapAsync();

        Assert.That(restored.Select(r => r.Key), Is.EqualTo(new[] { second }));
    }

    /// <summary>
    /// The reclaim or the map change can fail after the drain, and a caller cannot tell whether the
    /// map has moved. From then on clients may write rows that the donor never had.
    /// </summary>
    [Test]
    public async Task A_repeated_swap_leaves_a_row_alone_that_a_client_may_have_written()
    {
        var written = KeyInDonorSlot(1);
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.Drain), leafEntries: [Entries(KeyInDonorSlot(0))]);
        await h.Grain.DrainAsync();
        Assert.That((h.State.State.Phase, h.State.State.CompareUnsealedRows), Is.EqualTo((ShardConsolidationPhase.Swap, true)));
        h.Registry.ReassignSlotsAsync(TreeId, Arg.Any<int[]>(), Arg.Any<int>(), Arg.Any<ShardMap>(), Arg.Any<string>())
            .Returns(Task.FromException<ShardMap?>(new TimeoutException()));
        Assert.ThrowsAsync<TimeoutException>(() => h.Grain.SwapAsync());
        Assert.That(h.State.State.CompareUnsealedRows, Is.False);

        WireSurvivorRows(h, new() { [written] = LwwValue<byte[]>.Create([7], OrphanStamp) });
        var merged = CaptureMerges(h);
        Assert.ThrowsAsync<TimeoutException>(() => h.Grain.SwapAsync());

        Assert.That(merged.Select(m => m.Key), Does.Not.Contain(written));
    }

    [Test]
    public void A_final_drain_that_is_not_saved_may_still_compare_every_row()
    {
        var state = SwapStateComparingAllRows();
        var h = CreateGrain(existingState: state, leafEntries: [Entries(KeyInDonorSlot(0))]);
        state.ThrowOnWrite = new InvalidOperationException("storage");

        Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.SwapAsync());

        Assert.That(state.State.CompareUnsealedRows, Is.True);
    }

    private static FakePersistentState<TreeShardConsolidationState> SwapStateComparingAllRows()
    {
        var state = InFlightState(ShardConsolidationPhase.Swap);
        state.State.CompareUnsealedRows = true;
        return state;
    }

    /// <summary>A key in the <paramref name="ordinal"/>-th donor slot and in the range of a donor leaf.</summary>
    private static string KeyInDonorLeaf(int leaf, int ordinal)
    {
        for (var i = 0; ; i++)
        {
            var key = $"{DonorLeafResumeKey(leaf)}-{i}";
            if (ShardMap.GetVirtualSlot(key, VirtualShardCount) == DonorSlotsSorted[ordinal]) return key;
        }
    }

    private static void StubDescentToDonorLeaves(Harness h, int leaves)
    {
        for (var i = 0; i < leaves; i++)
        {
            var prefix = $"{DonorLeafResumeKey(i)}-";
            h.Donor.GetLeafIdForKeyAsync(Arg.Is<string?>(k => k != null && k.StartsWith(prefix)))
                .Returns(Task.FromResult<GrainId?>(GrainId.Create("leaf", $"donor-leaf-{i}")));
        }
    }

    private static void WireSurvivorRows(
        Harness h, Dictionary<string, LwwValue<byte[]>> rows, Action<int>? onRead = null, int[]? sealedSlots = null)
    {
        WireSurvivorLeaf(h, sealedSlots: null, rows: []);
        var reads = 0;
        h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("leaf", "survivor-leaf-0"))
            .Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ =>
            {
                var delta = new StateDelta
                {
                    Entries = new(rows),
                    Version = new VersionVector(),
                    MovedAwaySlots = sealedSlots,
                    MovedAwayVsc = sealedSlots is null ? null : VirtualShardCount,
                };
                onRead?.Invoke(++reads);
                return Task.FromResult(delta);
            });
    }

    private static void WireSurvivorChain(Harness h, params (Dictionary<string, LwwValue<byte[]>> Rows, string? High)[] leaves)
    {
        for (var i = 0; i < leaves.Length; i++)
        {
            var (rows, high) = leaves[i];
            var leaf = LeafSubstituteCombinedCalls.CreateComposed();
            leaf.Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(_ => Task.FromResult(new StateDelta { Entries = rows, Version = new VersionVector() }));
            leaf.GetNextSiblingAsync().Returns(Task.FromResult<GrainId?>(
                i + 1 < leaves.Length ? GrainId.Create("leaf", $"survivor-leaf-{i + 1}") : null));
            leaf.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange { HighKeyExclusive = high }));
            h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("leaf", $"survivor-leaf-{i}")).Returns(leaf);
        }

        h.Survivor.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(GrainId.Create("leaf", "survivor-leaf-0")));
    }

    /// <summary>Every row merged into the survivor, copied at the call.</summary>
    private static List<(string Key, LwwValue<byte[]> Row, bool AsImport)> CaptureMerges(Harness h)
    {
        var merged = new List<(string, LwwValue<byte[]>, bool)>();
        h.Survivor.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>()).Returns(call =>
        {
            var asImport = call.ArgAt<bool>(1);
            if (!asImport) Assert.That(LatticeMaintenanceContext.Current, Is.EqualTo(MutationCategory.Maintenance));
            foreach (var (key, row) in call.Arg<Dictionary<string, LwwValue<byte[]>>>()) merged.Add((key, row, asImport));
            h.Log.Record("survivor.MergeMany");
            return Task.CompletedTask;
        });
        return merged;
    }
}
