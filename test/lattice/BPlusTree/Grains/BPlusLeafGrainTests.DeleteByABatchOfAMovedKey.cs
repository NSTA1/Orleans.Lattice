using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The key moves to another leaf between the end of a change and the end of a batch's delete that was prepared after it
/// (issue #7162). The row's stamp is newer than the delete, and the new leaf has to delete it all the same.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_batchs_delete_finds_the_row_in_the_new_half_of_its_leaf(
        [Values] bool endReachesTheOldLeaf, [Values] bool oldLeafRestarts, [Values] bool newLeafRestarts)
    {
        var pair = new DividingPair();
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        foreach (var registry in new[] { pair.Donor.Registry, pair.Born.Registry })
        {
            registry.GetStatusAsync(a).Returns(Task.FromResult(TxStatus.Committed));
            registry.GetStatusForSettlementAsync(a).Returns(Task.FromResult(TxStatus.Committed));
        }

        pair.Donor.Sibling.ApplyTxTerminalAsync(b, true, Arg.Any<IReadOnlyDictionary<string, byte[]>>())
            .Returns(call => pair.Born.Grain.ApplyTxTerminalAsync(b, committed: true, call.ArgAt<IReadOnlyDictionary<string, byte[]>>(2)));
        pair.Donor.EditRow(row => row.ShardIndex = 0);
        await pair.Donor.ActivateAsync();
        await pair.Born.ActivateAsync();
        for (var i = 0; i < 6; i++)
            await pair.Donor.Grain.SetAsync($"m{i:D2}", DeferredWorkValue("neighbour"));
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(WholeRowKey, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        await StageOnAsync(pair.Donor.Grain, a, 2);
        await StageOnAsync(pair.Donor.Grain, b, null);
        var deleted = (await pair.Donor.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64)).Single(prepare => prepare.TransactionId == b).Timestamp;
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        if (oldLeafRestarts)
        {
            await pair.Donor.Grain.CaptureSnapshotAsync();
            pair.Donor.Crash();
            await pair.Donor.ActivateAsync();
        }

        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(WholeRowKey, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
        Assert.That(await pair.Born.Grain.GetAsync(WholeRowKey), Is.Not.Null, "precondition: the delete is not decided");
        if (newLeafRestarts)
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        foreach (var registry in new[] { pair.Donor.Registry, pair.Born.Registry })
        {
            registry.GetStatusAsync(b).Returns(Task.FromResult(TxStatus.Committed));
            registry.GetStatusForSettlementAsync(b).Returns(Task.FromResult(TxStatus.Committed));
        }

        // An end that goes to the new leaf brings the delete along, as that leaf need not have read its prepare.
        using (LatticeOriginalPrepareStampContext.With(endReachesTheOldLeaf ? null : new() { [WholeRowKey] = deleted }))
        using (LatticeTerminalDeleteContext.With(endReachesTheOldLeaf ? null : new() { [WholeRowKey] = false }))
            await (endReachesTheOldLeaf ? pair.Donor : pair.Born).Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await pair.Born.Grain.GetAsync(WholeRowKey), Is.Null, "the running leaf");

        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await pair.Born.Grain.GetAsync(WholeRowKey), Is.Null, "after it opened again");
    }

    /// <summary>
    /// The leaf divides while both batches are open. The new one has no prepare of either, and both ends come through the old one.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_keeps_its_place_in_the_order_when_the_leaf_divides_before_the_ends(
        [Values("a write follows the confirmed delete", "the ends come in order", "the ends come the other way round")] string story,
        [Values("no", "after the division", "between the ends")] string newLeafRestarts)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await StageOnAsync(pair.Donor.Grain, b, null, key);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
        await RestartAsync("after the division");

        decided.UnionWith([a, b]);
        int? expected = null;
        if (story.StartsWith("a write"))
        {
            expected = 4;
            await pair.Born.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", 4));
        }

        var inOrder = !story.EndsWith("round");
        await pair.Donor.Grain.ApplyTxTerminalAsync(inOrder ? a : b, committed: true);
        await RestartAsync("between the ends");
        await pair.Donor.Grain.ApplyTxTerminalAsync(inOrder ? b : a, committed: true);
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "the running leaf");

        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "after it opened again");

        async Task RestartAsync(string when)
        {
            if (when != newLeafRestarts)
                return;
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Task<int?> ReadAsync() => ReadCounterAsync(pair.Born.Grain, key);
    }

    /// <summary>Two leaves of a tree in which a batch is decided once <paramref name="decided"/> has it. The old one passes the ends on.</summary>
    private static async Task<DividingPair> PairWithBatchesAsync(HashSet<Guid> decided)
    {
        var pair = new DividingPair();
        TxStatus Status(Guid batch) => decided.Contains(batch) ? TxStatus.Committed : TxStatus.InFlight;
        foreach (var registry in new[] { pair.Donor.Registry, pair.Born.Registry })
        {
            registry.GetStatusAsync(Arg.Any<Guid>()).Returns(call => Task.FromResult(Status(call.ArgAt<Guid>(0))));
            registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(call => Task.FromResult(Status(call.ArgAt<Guid>(0))));
            registry.GetStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>()).Returns(call => Task.FromResult(call.ArgAt<IReadOnlyList<Guid>>(0).ToDictionary(static id => id, Status)));
        }

        pair.Donor.Sibling.ApplyTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>())
            .Returns(call => pair.Born.Grain.ApplyTxTerminalAsync(call.ArgAt<Guid>(0), call.ArgAt<bool>(1), call.ArgAt<IReadOnlyDictionary<string, byte[]>?>(2)));
        pair.Donor.EditRow(static row => row.ShardIndex = 0);
        await pair.WriteAsync();
        return pair;
    }

    private static async Task<int?> ReadCounterAsync(BPlusLeafGrain leaf, string key) =>
        await leaf.GetAsync(key) is { } value ? (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value : null;

    /// <summary>The new shard, or a resize's new tree, has the two prepares as well, and gets the row in a copy.</summary>
    [Test]
    public async Task A_batchs_delete_finds_the_row_that_a_copy_brought(
        [Values("shard", "resize")] string copy, [Values("before the copy", "after the copy")] string changeEndsThere, [Values] bool hadTheRow, [Values] bool opensAgain)
    {
        var (here, there) = (new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true }, new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true });
        await here.OpenAsync();
        await there.OpenAsync();
        here.Leaf.Registry.GetStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>()).Returns(call => Task.FromResult(call.ArgAt<IReadOnlyList<Guid>>(0).ToDictionary(static id => id, static _ => TxStatus.InFlight)));
        await here.WriteAsync(here.Key, 8);
        if (hadTheRow)
            await CopyAsync();
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(here.Leaf.Grain, a, 2, here.Key);
        await StageOnAsync(here.Leaf.Grain, b, null, here.Key);
        foreach (var prepare in await here.Leaf.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64))
        {
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [here.Key] = prepare.Timestamp });
            await StageOnAsync(there.Leaf.Grain, prepare.TransactionId, prepare.TransactionId == a ? 2 : null, here.Key);
        }

        here.Decide(a);
        there.Decide(a);
        await here.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        if (changeEndsThere.StartsWith("before"))
            await there.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        await CopyAsync();
        if (changeEndsThere.StartsWith("after"))
            await there.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await there.ReadAsync(here.Key), Is.EqualTo(10), "precondition: the copy has everything");
        there.Decide(b);
        await there.Leaf.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await there.ReadAsync(here.Key), Is.Null, "the running leaf");
        if (opensAgain)
        {
            await there.PadAsync();
            Assert.That(await ReadAfterAsync(there, "opens from the log", here.Key), Is.Null);
        }

        async Task CopyAsync()
        {
            if (copy == "shard")
            {
                var page = await here.Leaf.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 64)], 64);
                var batch = new CopyBatch(1);
                batch.Add(here.Key, page.Delta.Entries[here.Key], page.Delta);
                await batch.SendAsync(rows => there.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
                return;
            }

            using var join = LatticeCrdtJoinMergeContext.BeginScope();
            await CopyBatch.SendAsync([.. (await here.Leaf.Grain.GetLiveRawEntriesAsync()).Where(entry => entry.Key == here.Key)], 10,
                rows => there.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: false));
        }
    }

    /// <summary>A batch prepares to add <paramref name="amount"/> to the counter, or to delete it.</summary>
    private static async Task StageOnAsync(BPlusLeafGrain leaf, Guid batch, int? amount, string key = WholeRowKey)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        if (amount is { } added)
        {
            using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{added}", added));
            using var kind = LatticeStagedKindContext.With(key, LatticeMergeMode.GCounter);
            await PrepareAsync(leaf, batch, "staged"u8.ToArray(), key);
            return;
        }

        LatticeTransactionContext.Set(batch);
        using (LatticePreparedContext.BeginScope())
            await leaf.DeleteAsync(key);
        LatticeTransactionContext.Set(Guid.Empty);
    }
}
