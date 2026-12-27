using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_leaf_that_reads_its_log_again_adds_no_change_that_was_in_a_row_it_was_given_and_was_deleted_since(
        [Values("before the division", "before the delete", "with the delete")] string changeEnds,
        [Values("one key", "batch", "range")] string delete,
        [Values("while it reads", "before it reads", "after it has read once")] string isDeleted, [Values] bool endInLog, [Values] bool snapshot)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b, born) = (Guid.NewGuid(), Guid.NewGuid(), pair.Born);
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        if (changeEnds == "before the division")
            await EndAsync(a, pair.Donor.Grain);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");
        if (changeEnds == "before the delete")
            await EndAsync(a, pair.Donor.Grain);
        if (changeEnds == "with the delete")
            decided.Add(a);
        if (isDeleted == "after it has read once")
            await born.Grain.DriveStarvedCheckpointAsync();
        var isGone = false;
        if (isDeleted == "while it reads")
        {
            var wal = born.Wal[WalPartitionHash.Compute(key, born.Wal.Length)];
            foreach (var log in born.Wal)
                log.OnRead = async () =>
                {
                    if (isGone)
                        return;
                    isGone = true;
                    await DeleteAsync();
                };
            await born.Grain.DriveStarvedCheckpointAsync();
            Assert.That(isGone, "precondition: it has read its log");
            foreach (var log in born.Wal)
                log.OnRead = null;
        }
        else
        {
            await DeleteAsync();
        }

        await CheckAsync("deleted");
        if (changeEnds == "with the delete")
            await EndAsync(a, pair.Donor.Grain);
        await CheckAsync("ended");
        for (var i = 0; i < 2; i++)
        {
            if (snapshot)
                born.OnSave = null;
            await born.Grain.DriveStarvedCheckpointAsync();
            await CheckAsync("read again");
            born.Crash();
            await born.ActivateAsync();
            await CheckAsync("opened again");
        }

        async Task DeleteAsync()
        {
            if (delete == "one key")
            {
                await born.Grain.DeleteAsync(key);
            }
            else if (delete == "range")
            {
                await DeleteRangeAsTheTreeAsync(born.Grain, "m06w", "m06y");
            }
            else
            {
                await StageOnAsync(born.Grain, b, null, key);
                await EndAsync(b, born.Grain);
            }
        }

        async Task EndAsync(Guid batch, BPlusLeafGrain leaf)
        {
            decided.Add(batch);
            if (endInLog)
                born.Wal[0].GrowTo(Math.Max(1, born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
            await leaf.ApplyTxTerminalAsync(batch, committed: true);
        }

        async Task CheckAsync(string when) => Assert.That(await ReadCounterAsync(born.Grain, key), Is.Null, when);
    }

    /// <summary>
    /// The snapshot has the delete, but claims a position from before the change that was in the moved row. More batches have ended
    /// since than the leaf holds back, so it applies the change's end before it has read the delete.
    /// </summary>
    [Test]
    public async Task A_leaf_that_opens_from_before_a_change_in_a_row_it_was_given_does_not_add_it_to_the_delete(
        [Values("one key", "batch")] string delete, [Values(0, 70)] int batchesBetween, [Values(0, 1)] int partition, [Values("opens", "opens, ends not logged", "online snapshot")] string how)
    {
        var key = Enumerable.Range('a', 26).Select(static letter => $"m06{(char)letter}").First(it => WalPartitionHash.Compute(it, 2) == partition);
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b, born) = (Guid.NewGuid(), Guid.NewGuid(), pair.Born);
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await EndAsync(a, pair.Donor.Grain);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");
        for (var i = 0; i < batchesBetween; i++)
        {
            var other = Guid.NewGuid();
            await StageOnAsync(born.Grain, other, 1 + i, key + "z");
            await EndAsync(other, born.Grain);
        }

        if (delete == "batch")
        {
            await StageOnAsync(born.Grain, b, null, key);
            await EndAsync(b, born.Grain);
        }
        else
        {
            await born.Grain.DeleteAsync(key);
        }

        if (how == "online snapshot")
        {
            born.Map = ShardMap.CreateDefault(1, 1);
            born.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(born.Map));
            var frozen = await born.Grain.FreezeProjectionAsync(CancellationToken.None);
            frozen.FrontierPerPartition = [.. born.Row.BirthReadPositions!];
            var rows = await born.Grain.FoldTailOntoFrozenAsync(frozen, [.. born.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(rows.Where(row => row.Key == key && !row.Value.IsTombstone), Is.Empty);
            return;
        }

        born.OnSave = null;
        await born.Grain.CaptureSnapshotAsync();
        Assert.That(born.Stored, Is.Not.Null, "precondition: a snapshot");
        born.Stored!.SnapshotOffset = (born.Stored.SnapshotOffsetsByPartition = [.. born.Row.BirthReadPositions!])[0];
        born.Crash();
        await born.ActivateAsync();
        Assert.That(await ReadCounterAsync(born.Grain, key), Is.Null);

        async Task EndAsync(Guid batch, BPlusLeafGrain leaf)
        {
            decided.Add(batch);
            if (how != "opens, ends not logged")
                born.Wal[0].GrowTo(Math.Max(1, born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
            await leaf.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// A batch was open when the row was copied, and the new leaf has not heard of it, or only what v10.6.0 tells. It reads the
    /// prepare below the copy and may take it for one that is in the row. The confirmed change must come all the same.
    /// </summary>
    [Test]
    public async Task A_change_that_was_open_when_the_row_moved_is_added_to_a_delete_also_if_nobody_told(
        [Values("this build", "v10.6.0", "nobody")] string told, [Values] bool range, [Values] bool readsWhileOpen,
        [Values("passes the end on", "opens and hands the change on")] string oldLeaf, [Values] bool newLeafRestarts)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, born) = (Guid.NewGuid(), pair.Born);
        if (told != "this build")
        {
            pair.Donor.Sibling.InitializeSiblingAsync(Arg.Any<SiblingInitialization>()).Returns(call =>
            {
                pair.Births.Add(call.ArgAt<SiblingInitialization>(0) with { BatchesOpenElsewhere = null, BatchesOpenAtBirth = null, SettledChangesOfDeletedKeys = null });
                return born.Grain.InitializeSiblingAsync(pair.Births[^1]);
            });
        }

        if (told == "nobody")
            pair.Donor.Sibling.MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>()).Returns(Task.CompletedTask);
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(call => born.Grain.ApplyPreparedReplayCommitAsync(call.ArgAt<Guid>(0), call.ArgAt<List<PendingMutationSnapshot>>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3)));
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");

        if (range)
            await DeleteRangeAsTheTreeAsync(born.Grain, "m06w", "m06y");
        else
            await born.Grain.DeleteAsync(key);
        if (readsWhileOpen)
            await born.Grain.DriveStarvedCheckpointAsync();
        decided.Add(a);
        if (oldLeaf.StartsWith("passes"))
        {
            await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        }
        else
        {
            pair.Donor.Crash();
            await pair.Donor.ActivateAsync();
        }

        await born.Grain.DriveStarvedCheckpointAsync();
        Assert.That(await ReadCounterAsync(born.Grain, key), Is.EqualTo(2));
        if (newLeafRestarts)
        {
            born.Crash();
            await born.ActivateAsync();
            Assert.That(await ReadCounterAsync(born.Grain, key), Is.EqualTo(2), "opened again");
        }
    }

    /// <summary>The new leaf has no prepare of its own, only word of the delete, and the changes come many at a time.</summary>
    [Test]
    public async Task Changes_made_many_at_a_time_come_after_a_batchs_delete_that_is_confirmed_and_on_its_way(
        [Values("changes", "a batch's changes")] string made, [Values] bool opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (b, c) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(pair.Donor.Grain, b, null, key);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");
        decided.Add(b);

        if (made == "changes")
        {
            await pair.Born.Grain.ApplyCrdtDeltaManyAsync([new(key, GCounterDeltaBytes("r4", 4))], LatticeMergeMode.GCounter);
        }
        else
        {
            using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
            using (LatticeAtomicBatchContext.With((1, 0), new Dictionary<string, int> { [key] = 0 }, new Dictionary<string, byte[]> { [key] = GCounterDeltaBytes("r4", 4) }))
            using (LatticeStagedKindContext.With(key, LatticeMergeMode.GCounter))
            {
                LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
                LatticeTransactionContext.Set(c);
                using (LatticePreparedContext.BeginScope())
                    await pair.Born.Grain.SetManyAsync([new(key, "staged"u8.ToArray())]);
                LatticeTransactionContext.Set(Guid.Empty);
            }

            decided.Add(c);
            await pair.Born.Grain.ApplyTxTerminalAsync(c, committed: true);
        }

        await pair.Donor.Grain.ApplyTxTerminalAsync(b, committed: true);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(4));
        if (opensAgain)
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
            Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(4), "opened again");
        }
    }

    /// <summary>The key was deleted before it moved, so only a tombstone came. The change that it had deleted is read below it, and the delete not yet.</summary>
    [Test]
    public async Task A_leaf_that_was_given_a_tombstone_does_not_add_a_change_from_before_it([Values] bool isLater)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        it.Decide(batch);
        var clock = await it.Leaf.Grain.GetClockAsync();
        var log = it.Leaf.Wal[1];
        log.GrowTo(log.NewestOffset + 1, _ => new LatticeMutation
        {
            Kind = MutationKind.Set, TreeId = MaterialiserTreeId, Key = it.Key, Value = "staged"u8.ToArray(), Delta = GCounterDeltaBytes("r2", 2), StagedAs = LatticeMergeMode.GCounter,
            TransactionId = batch, IsPrepared = true, PrepareStampOriginal = true, Timestamp = Steps(clock, isLater ? 9 : 1), ShardIndex = 0,
        });
        await it.Leaf.Grain.MergeEntriesAsync(new() { [it.Key] = LwwValue<byte[]>.Tombstone(Steps(clock, 5)) });
        await it.Leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(isLater ? 2 : null));
    }
}
