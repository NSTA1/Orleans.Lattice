using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6976, coordinator side: a range delete that ran inside the fold left the survivor
/// tombstones of its own, which refuse every later import of the key. The swap gives the
/// survivor back the donor's newer rows.
/// </summary>
public partial class TreeShardConsolidationGrainTests
{
    private static readonly HybridLogicalClock Written = new() { WallClockTicks = 2_000, Counter = 1 };

    [Test]
    public async Task Swap_gives_the_survivor_back_only_rows_newer_than_its_own_tombstones()
    {
        var (rewritten, deleted, imported) = (KeyInDonorSlot(0), KeyInDonorSlot(1), KeyInDonorSlot(2));
        var row = new LwwValue<byte[]>
        {
            Value = [1], Timestamp = Written, ExpiresAtTicks = 99, OriginClusterId = "site-x", VectorClock = new VersionVector(),
        };
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.Swap),
            leafEntries: [new() { [rewritten] = row, [deleted] = row, [imported] = row }]);
        WireSurvivorTombstones(h, new()
        {
            [rewritten] = Tombstone(1_999),
            [deleted] = Tombstone(2_001),
            [imported] = Tombstone(1_999) with { IsMigrated = true },
        });
        var restored = CaptureRestored(h);

        await h.Grain.SwapAsync();

        Assert.Multiple(() =>
        {
            Assert.That(restored, Is.EqualTo(new[] { KeyValuePair.Create(rewritten, row with { IsMigrated = true }) }));
            Assert.That(h.Log.IndexOf("survivor.Restore"), Is.GreaterThan(h.Log.IndexOf("survivor.ReclaimSlots")));
            Assert.That(h.Log.IndexOf("survivor.Restore"), Is.LessThan(h.Log.IndexOf("registry.ReassignSlots")));
        });
    }

    /// <summary>
    /// A batch commits on the survivor between the last copy and the comparison, so its value, or
    /// its delete, stands where the survivor's own tombstone was (issue #7071). It is marked as a
    /// copy. A row without that mark is the survivor's own, and stays whatever its stamp.
    /// </summary>
    [Test]
    public async Task Swap_imports_again_only_rows_newer_than_a_copy_the_survivor_holds([Values] bool batchDeletes)
    {
        var (written, newer, own) = (KeyInDonorSlot(0), KeyInDonorSlot(1), KeyInDonorSlot(2));
        var row = LwwValue<byte[]>.Create([1], Written);
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.Swap),
            leafEntries: [new() { [written] = row, [newer] = row, [own] = row }]);
        WireSurvivorTombstones(h, new()
        {
            [written] = Copy(1_999),
            [newer] = Copy(2_001),
            [own] = Copy(1_999) with { IsMigrated = false, Value = [2], IsTombstone = false },
        });
        var restored = CaptureRestored(h);
        var imported = CaptureImportedAfterTheReclaim(h);

        await h.Grain.SwapAsync();

        Assert.Multiple(() =>
        {
            Assert.That(imported, Is.EqualTo(new[] { KeyValuePair.Create(written, row with { IsMigrated = true }) }));
            Assert.That(restored, Is.Empty);
        });

        LwwValue<byte[]> Copy(long ticks) => (batchDeletes
            ? Tombstone(ticks)
            : LwwValue<byte[]>.Create([2], new HybridLogicalClock { WallClockTicks = ticks })) with { IsMigrated = true };
    }

    /// <summary>
    /// The donor's delete is newer than what the survivor holds, so a batch still open between the
    /// two must not find the older one (issue #7069).
    /// </summary>
    [Test]
    public async Task Swap_gives_the_survivor_back_a_delete_newer_than_its_own_tombstone_or_copy()
    {
        var (deletedAgain, copied, same) = (KeyInDonorSlot(0), KeyInDonorSlot(1), KeyInDonorSlot(2));
        var delete = LwwValue<byte[]>.Tombstone(Written);
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.Swap),
            leafEntries: [new() { [deletedAgain] = delete, [copied] = delete, [same] = delete }]);
        WireSurvivorTombstones(h, new()
        {
            [deletedAgain] = Tombstone(1_999),
            [copied] = LwwValue<byte[]>.Create([2], new HybridLogicalClock { WallClockTicks = 1_999 }) with { IsMigrated = true },
            [same] = delete,
        });
        var restored = CaptureRestored(h);
        var imported = CaptureImportedAfterTheReclaim(h);

        await h.Grain.SwapAsync();

        Assert.Multiple(() =>
        {
            Assert.That(restored, Is.EqualTo(new[] { KeyValuePair.Create(deletedAgain, delete with { IsMigrated = true }) }));
            Assert.That(imported, Is.EqualTo(new[] { KeyValuePair.Create(copied, delete with { IsMigrated = true }) }));
        });
    }

    /// <summary>
    /// A swap whose map change was made, but not its own note of that, runs again. The survivor
    /// has owned the slots since, and its rows are its own.
    /// </summary>
    [Test]
    public async Task Swap_that_is_repeated_after_the_map_change_gives_nothing_back()
    {
        var key = KeyInDonorSlot(0);
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.Swap),
            leafEntries: [new() { [key] = LwwValue<byte[]>.Create([1], Written) }]);
        WireSurvivorTombstones(h, new() { [key] = Tombstone(1_999) });
        h.PersistedMap = new ShardMap { Slots = new int[VirtualShardCount], Version = 2 };
        var restored = CaptureRestored(h);

        await h.Grain.SwapAsync();

        Assert.That(restored, Is.Empty);
    }

    [TestCase(true, false, false, false)]
    [TestCase(false, false, false, true)]
    [TestCase(true, true, false, true)]
    [TestCase(true, false, true, true)]
    public async Task Swap_leaves_a_key_deleted_that_a_committed_saga_deleted_on_the_survivor_first(
        bool committed, bool survivorStillHoldsIt, bool superseded, bool isRestored)
    {
        var key = KeyInDonorSlot(0);
        var saga = Guid.NewGuid();
        var prepare = new PendingMutationSnapshot
        {
            TransactionId = saga, Key = key, IsTombstone = true, Timestamp = OrphanStamp, SupersededByRow = superseded,
        };
        var h = CreateGrain(
            existingState: InFlightState(ShardConsolidationPhase.Swap),
            leafEntries: [new() { [key] = LwwValue<byte[]>.Create([1], Written) }]);
        var survivorLeaf = WireSurvivorTombstones(h, new() { [key] = Tombstone(1_999) });
        h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("leaf", "donor-leaf-0"))
            .GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => Task.FromResult(new List<PendingMutationSnapshot> { prepare }));
        survivorLeaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => Task.FromResult(survivorStillHoldsIt ? new List<PendingMutationSnapshot> { prepare } : []));
        var transactions = Substitute.For<ITxRegistryGrain>();
        transactions.GetStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>())
            .Returns(_ => Task.FromResult(new Dictionary<Guid, TxStatus> { [saga] = committed ? TxStatus.Committed : TxStatus.Aborted }));
        h.Factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(transactions);
        var restored = CaptureRestored(h);

        await h.Grain.SwapAsync();

        Assert.That(restored, Has.Count.EqualTo(isRestored ? 1 : 0));
    }

    private static LwwValue<byte[]> Tombstone(long ticks) =>
        LwwValue<byte[]>.Tombstone(new HybridLogicalClock { WallClockTicks = ticks });

    /// <summary>The rows merged into the survivor other than as an import, copied at the call.</summary>
    private static List<KeyValuePair<string, LwwValue<byte[]>>> CaptureRestored(Harness h)
    {
        var restored = new List<KeyValuePair<string, LwwValue<byte[]>>>();
        h.Survivor.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), false).Returns(call =>
        {
            Assert.That(LatticeMaintenanceContext.Current, Is.EqualTo(MutationCategory.Maintenance));
            Assert.That(LatticeCrdtJoinMergeContext.Current, Is.True, "a counter is joined with what the leaf read of it before (issue #7080)");
            restored.AddRange(call.Arg<Dictionary<string, LwwValue<byte[]>>>());
            h.Log.Record("survivor.Restore");
            return Task.CompletedTask;
        });
        return restored;
    }

    /// <summary>The rows imported into the survivor once it may serve the slots, copied at the call.</summary>
    private static List<KeyValuePair<string, LwwValue<byte[]>>> CaptureImportedAfterTheReclaim(Harness h)
    {
        var imported = new List<KeyValuePair<string, LwwValue<byte[]>>>();
        h.Survivor.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), true).Returns(call =>
        {
            if (h.Log.IndexOf("survivor.ReclaimSlots") >= 0)
            {
                imported.AddRange(call.Arg<Dictionary<string, LwwValue<byte[]>>>());
            }

            return Task.CompletedTask;
        });
        return imported;
    }

    private static IBPlusLeafGrain WireSurvivorTombstones(Harness h, Dictionary<string, LwwValue<byte[]>> rows)
    {
        WireSurvivorLeaf(h, sealedSlots: null, rows: []);
        var leaf = h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("leaf", "survivor-leaf-0"));
        leaf.Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => Task.FromResult(new StateDelta { Entries = rows, Version = new VersionVector() }));
        return leaf;
    }
}
