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
        [Values("no", "after the division", "between the ends", "between the ends, and the registry has forgotten the first")] string newLeafRestarts)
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
        if (newLeafRestarts.EndsWith("first"))
        {
            pair.Born.Wal[0].GrowTo(Math.Max(1, pair.Born.Wal[0].NewestOffset + 1), _ => BuildTerminal(inOrder ? a : b, committed: true));
            decided.Remove(inOrder ? a : b);
        }

        await RestartAsync("between the ends");
        await pair.Donor.Grain.ApplyTxTerminalAsync(inOrder ? b : a, committed: true);
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "the running leaf");

        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "after it opened again");

        async Task RestartAsync(string when)
        {
            if (when != newLeafRestarts.Split(',')[0])
                return;
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Task<int?> ReadAsync() => ReadCounterAsync(pair.Born.Grain, key);
    }

    /// <summary>
    /// The new leaf does not hear of an abort, and has one more open delete then. The row is newer than that one and older
    /// than the next, which counts.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_on_a_new_leaf_is_not_hidden_by_an_aborted_one_before_it()
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, aborted, b) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await StageOnAsync(pair.Donor.Grain, aborted, null, key);
        await pair.DivideAsync();
        await pair.Donor.Grain.ApplyTxTerminalAsync(aborted, committed: false);
        await pair.Born.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", 4));
        await StageOnAsync(pair.Born.Grain, b, null, key);

        decided.UnionWith([a, b]);
        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        await pair.Born.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.Null);
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.Null, "opened again");
    }

    /// <summary>
    /// A random order of events, with a division in it. What began before it ends through the old leaf. The counter holds what
    /// was added since the last confirmed delete, as in <see cref="A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events"/>.
    /// </summary>
    [Test]
    public async Task A_counter_holds_what_was_added_since_a_batch_deleted_it_when_its_leaf_divides_at_any_point([Range(1, 60), Values(740, 968, 1029, 1057, 1102, 1147, 1483)] int seed)
    {
        const string key = "m06x";
        var random = new Random(seed * 7919);
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var story = new List<string>();
        var holds = new HashSet<int>();
        var open = new List<(BatchInAStory Batch, bool IsOfTheOldLeaf)>();
        var ending = new List<(BatchInAStory Batch, bool IsOfTheOldLeaf)>();
        var awaited = new HashSet<Guid>();
        var (divides, hasDivided, next, busy) = (random.Next(2, 9), false, 1, 1);
        for (var step = 0; step < 16; step++)
        {
            if (step == divides)
            {
                story.Add("divides");
                await pair.DivideAsync();
                Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
                hasDivided = true;
                await CheckAsync();
            }

            await StepAsync(random.Next(16));
        }

        foreach (var of in open.ToArray())
            Confirm(of);
        foreach (var of in ending)
            await EndAsync(of);
        await CheckAsync();
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        story.Add("opens");
        await CheckAsync();

        async Task StepAsync(int what)
        {
            var leaf = hasDivided ? pair.Born : pair.Donor;
            var isDeleteOpen = open.Exists(static of => of.Batch.Amount == 0);
            switch (what)
            {
                case <= 3 when isDeleteOpen:
                    return;
                case 0 or 1:
                    story.Add($"change {next}");
                    await leaf.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes($"r{next}", next));
                    holds.Add(next);
                    next *= 2;
                    break;
                case 2 or 3:
                    story.Add($"prepare {next}");
                    open.Add((new(Guid.NewGuid(), next, null), !hasDivided));
                    await StageOnAsync(leaf.Grain, open[^1].Batch.Id, next, key);
                    next *= 2;
                    break;
                case 4 or 5 when open.Count > 0:
                    Confirm(open[random.Next(open.Count)]);
                    break;
                case 6 or 7 when !isDeleteOpen:
                    story.Add("a batch prepares a delete");
                    open.Add((new(Guid.NewGuid(), 0, null), !hasDivided));
                    await StageOnAsync(leaf.Grain, open[^1].Batch.Id, null, key);
                    break;
                case 8 or 9 when ending.Count > 0:
                    await EndAsync(ending[random.Next(ending.Count)]);
                    break;
                case 10:
                    var how = new[] { "snapshot", "opens", "snapshot, opens" }[random.Next(3)];
                    story.Add(how);
                    if (how.StartsWith('s'))
                    {
                        leaf.OnSave = null;
                        await leaf.Grain.DriveStarvedCheckpointAsync();
                        leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
                    }

                    if (how.EndsWith("opens"))
                    {
                        leaf.Crash();
                        await leaf.ActivateAsync();
                    }

                    break;
                case 11:
                    story.Add("delete");
                    if (random.Next(2) == 0)
                        await leaf.Grain.DeleteAsync(key);
                    else
                        await DeleteRangeAsTheTreeAsync(leaf.Grain, "m06w", "m06y");
                    holds.Clear();
                    break;
                case 12:
                    story.Add("reads on");
                    await leaf.Grain.DriveStarvedCheckpointAsync();
                    break;
                case 13:
                    // A leaf reads its log while it serves, and need not read as far as the log goes by now.
                    story.Add("reads on, and meanwhile (");
                    var (calls, before) = (random.Next(1, 4), random.Next(4));
                    foreach (var log in leaf.Wal)
                    {
                        log.OnRead = async () =>
                        {
                            if (before-- > 0)
                                return;
                            while (calls-- > 0)
                                await StepAsync(random.Next(10));
                        };
                    }

                    await leaf.Grain.DriveStarvedCheckpointAsync();
                    foreach (var log in leaf.Wal)
                        log.OnRead = null;
                    story.Add(")");
                    break;
                case 14 when hasDivided && busy-- > 0:
                    // More than an opening leaf holds back until it has read all.
                    story.Add("70 batches end on another key");
                    for (var i = 0; i < 70; i++)
                    {
                        var other = Guid.NewGuid();
                        await StageOnAsync(leaf.Grain, other, 1 + i, key + "0");
                        decided.Add(other);
                        LogEnd(other);
                        await leaf.Grain.ApplyTxTerminalAsync(other, committed: true);
                    }

                    break;
                case 15 when hasDivided:
                    // As when the log was trimmed no further than another leaf allows, or the store refused what came after.
                    story.Add("opens from a snapshot that claims less");
                    leaf.OnSave = null;
                    await leaf.Grain.CaptureSnapshotAsync();
                    leaf.OnSave = static _ => LeafSnapshotSaveOutcome.Declined;
                    if (leaf.Stored is { } stored)
                        stored.SnapshotOffset = (stored.SnapshotOffsetsByPartition = [.. pair.BirthPins])[0];
                    leaf.Crash();
                    await leaf.ActivateAsync();
                    break;
                default:
                    return;
            }

            await CheckAsync();
        }

        void LogEnd(Guid batch) => pair.Born.Wal[0].GrowTo(Math.Max(1, pair.Born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));

        async Task CheckAsync()
        {
            int? read;
            try
            {
                read = await ReadCounterAsync((hasDivided ? pair.Born : pair.Donor).Grain, key);
            }
            catch (StaleShardRoutingException) when (hasDivided && awaited.Count > 0)
            {
                // The new leaf waits for a confirmed value that the old one passes on, and the caller asks again.
                return;
            }
            catch (System.Text.Json.JsonException)
            {
                Assert.Fail("shows a value that only a prepare has: " + string.Join(", ", story));
                throw;
            }
            catch (StaleShardRoutingException)
            {
                Assert.Fail("refused although nothing is on its way: " + string.Join(", ", story));
                throw;
            }

            Assert.That(read, Is.EqualTo(holds.Sum() is > 0 and var sum ? sum : (int?)null), string.Join(", ", story));
        }

        void Confirm((BatchInAStory Batch, bool IsOfTheOldLeaf) of)
        {
            var batch = of.Batch;
            story.Add(batch.Amount == 0 ? "the delete is confirmed" : $"{batch.Amount} is confirmed");
            decided.Add(batch.Id);
            open.Remove(of);
            ending.Add(of);
            if (of.IsOfTheOldLeaf)
                awaited.Add(batch.Id);
            if (batch.Amount == 0)
            {
                holds.Clear();
                open.ForEach(static earlier => earlier.Batch.IsDeleted = true);
            }
            else if (!batch.IsDeleted)
            {
                holds.Add(batch.Amount);
            }
        }

        async Task EndAsync((BatchInAStory Batch, bool IsOfTheOldLeaf) of)
        {
            story.Add($"end of {of.Batch.Amount}");
            if (random.Next(2) == 0)
                LogEnd(of.Batch.Id);
            await (of.IsOfTheOldLeaf ? pair.Donor : pair.Born).Grain.ApplyTxTerminalAsync(of.Batch.Id, committed: true);
            awaited.Remove(of.Batch.Id);
        }
    }

    /// <summary>Two leaves of a tree in which a batch is decided once <paramref name="decided"/> has it. The old one passes the ends on.</summary>
    private static async Task<DividingPair> PairWithBatchesAsync(HashSet<Guid> decided, DividingPair? pair = null)
    {
        pair ??= new();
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

    /// <summary>The old leaf hands a decided batch on without its end, as when the new one asks for it.</summary>
    private static async Task CarryOutAsync(DividingPair pair, Guid batch)
    {
        pair.Donor.Registry.GetStatusForTerminalAsync(batch).Returns(TxStatus.Committed);
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(call => pair.Born.Grain.ApplyPreparedReplayCommitAsync(call.ArgAt<Guid>(0), call.ArgAt<List<PendingMutationSnapshot>>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3)));
        await pair.Donor.Grain.CarryOutCommittedBatchAsync(batch);
        await pair.Donor.Sibling.Received(1).ApplyPreparedReplayCommitAsync(batch, Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>());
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
