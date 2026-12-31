using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A batch deletes a key that another cluster changes, or changes a key that another cluster deletes (issue #7162). Both have to end with the same, also after an opening.</summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The change or the delete comes from another cluster, whose clock may be ahead or behind (#7174). The delete is stamped above
    /// what it met, so an opening that applies both ends once more must not lift the change above it. What the other cluster adds
    /// after the delete stays, also with an older stamp.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_removes_an_older_change_although_one_of_the_two_comes_from_another_cluster(
        [Values(-30, 0, 30)] int clockOfOther, [Values] bool deleteIsTheirs, [Values] bool written, [Values("nothing", "theirs", "a write")] string addsLater, [Values(0, 70)] int batchesAfter, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from the log, which has no ends", "opens from a snapshot that claims less", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (written)
            await it.WriteAsync(it.Key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await FromAsync(!deleteIsTheirs, () => it.PrepareAsync(a, 2));
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        }

        await EndAsync(a);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(written ? 10 : 2), "precondition");
        await FromAsync(deleteIsTheirs, () => StageDeleteAsync(it, b, it.Key));
        await EndAsync(b);
        if (addsLater == "a write")
        {
            await it.WriteAsync(it.Key, 4);
        }
        else if (addsLater == "theirs")
        {
            var c = Guid.NewGuid();
            using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
                await FromAsync(true, () => it.PrepareAsync(c, 4));
            await EndAsync(c);
        }

        await it.GoOnAsync(batchesAfter);
        await it.PadAsync();
        var open = await it.ReadAsync(it.Key);
        if (!deleteIsTheirs || clockOfOther > 0)
            Assert.That(open, Is.EqualTo(addsLater == "nothing" ? null : 4), "the open leaf");
        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == it.Key).Value;
            Assert.That(row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : (int?)null, Is.EqualTo(open));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open));

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            if (!how.EndsWith("no ends"))
                it.LogEnd(batch, committed: true);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        async Task FromAsync(bool theirs, Func<Task> prepare)
        {
            using var origin = LatticeOriginContext.With(theirs ? "west" : null);
            using var stamp = LatticeHlcOverrideContext.With(theirs && clockOfOther != 0 ? new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(clockOfOther).Ticks } : null);
            await prepare();
        }
    }

    /// <summary>
    /// Batches of two clusters run side by side: one changes the key, the other deletes it. Whether the change is deleted with the key
    /// goes by the stamps of the prepares, in any order of the ends. The open leaf and an opening say the same.
    /// </summary>
    [Test]
    public async Task Batches_of_two_clusters_that_run_side_by_side_leave_the_same_after_an_opening(
        [Values] bool deleteIsTheirs, [Values(-30, 0, 30)] int clockOfOther, [Values] bool changeEndsFirst, [Values] bool written, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        if (written)
            await it.WriteAsync(it.Key, 8);
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        }

        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await FromAsync(!deleteIsTheirs, () => it.PrepareAsync(a, 2));
        await FromAsync(deleteIsTheirs, () => StageDeleteAsync(it, b, it.Key));
        foreach (var batch in changeEndsFirst ? new[] { a, b } : [b, a])
            await it.CommitAsync(batch);
        await it.PadAsync();
        var open = await it.ReadAsync(it.Key);
        Assert.That(open, Is.EqualTo(!deleteIsTheirs || clockOfOther >= 0 ? null : written ? 10 : 2), "the open leaf");

        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            var row = rows.FirstOrDefault(row => row.Key == it.Key).Value;
            Assert.That(row is { IsTombstone: false, Value: { } value } ? it.Decode(value) : (int?)null, Is.EqualTo(open));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(open));

        async Task FromAsync(bool theirs, Func<Task> prepare)
        {
            using var origin = LatticeOriginContext.With(theirs ? "west" : null);
            using var stamp = LatticeHlcOverrideContext.With(theirs && clockOfOther != 0 ? new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(clockOfOther).Ticks } : null);
            await prepare();
        }
    }

    /// <summary>
    /// One cluster's batch changes a key and the other's deletes it, neither having seen the other. Each cluster gets the other's batch
    /// at some point beside its own (1 the change is prepared, 2 the delete, ( the change ends, ) the delete ends). Both keep the same.
    /// </summary>
    [Test]
    public async Task Two_clusters_end_the_same_when_one_deletes_what_the_other_changes([ValueSource(nameof(OrdersInTwoClusters))] (string Changes, string Deletes, int? Left) order, [Values] bool opens)
    {
        var (changes, deletes) = (new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true }, new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true });
        await changes.OpenAsync();
        await deletes.OpenAsync();
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        Dictionary<Guid, HybridLogicalClock> stamps = [];
        // The older one is prepared first.
        var changeIsOlder = order.Left is null;
        await StepAsync(changeIsOlder ? changes : deletes, changeIsOlder ? '1' : '2', isTheirs: false);
        var older = stamps.Values.Single().WallClockTicks;
        Assert.That(SpinWait.SpinUntil(() => DateTimeOffset.UtcNow.UtcTicks > older, TimeSpan.FromSeconds(5)), "the clock moves on");
        await StepAsync(changeIsOlder ? deletes : changes, changeIsOlder ? '2' : '1', isTheirs: false);
        await PlayAsync(changes, order.Changes, own: '1');
        await PlayAsync(deletes, order.Deletes, own: '2');
        foreach (var it in new[] { changes, deletes })
        {
            await it.PadAsync();
            Assert.That(opens ? await ReadAfterAsync(it, "opens from the log", it.Key) : await it.ReadAsync(it.Key), Is.EqualTo(order.Left), it == changes ? "where it is changed" : "where it is deleted");
        }

        async Task PlayAsync(DeletedBatchLeaf it, string steps, char own)
        {
            foreach (var step in steps.Where(step => step != own))
                await StepAsync(it, step, isTheirs: step is '1' or '2');
        }

        async Task StepAsync(DeletedBatchLeaf it, char step, bool isTheirs)
        {
            var batch = step is '1' or '(' ? a : b;
            if (step is '(' or ')')
            {
                await it.CommitAsync(batch);
                return;
            }

            using var origin = LatticeOriginContext.With(isTheirs ? "west" : null);
            using var stamp = LatticeHlcOverrideContext.With(isTheirs ? stamps[batch] : null);
            if (step == '1')
                await StageOnAsync(it.Leaf.Grain, batch, 1, it.Key);
            else
                await StageDeleteAsync(it, batch, it.Key);
            if (!isTheirs)
                stamps[batch] = (await it.Leaf.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64)).Single(prepare => prepare.TransactionId == batch).Timestamp;
        }
    }

    /// <summary>
    /// A tree is replicated as plain values, and batches put counter changes into it (issue #7094). Another cluster removes the key, or writes it
    /// plain. What had ended here before is gone, also when the leaf opens. A batch that is still open then is not.
    /// </summary>
    [Test]
    public async Task What_another_cluster_removes_does_not_come_back_with_an_opening(
        [Values("a delete", "a range delete", "a plain write")] string by, [Values] bool changeIsTheirs, [Values("a batch had ended", "a batch is open", "both", "a batch had ended, and a change follows")] string story, [Values] bool isLate, [Values(0, 1)] int readLast,
        [Values("open", "opens from the log", "opens from a snapshot that claims less", "opens from a snapshot", "is rebuilt", "online snapshot", "is folded")] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { UndeclaredIn = "west" };
        await it.OpenAsync();
        var (ended, open, later) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        if (story != "a batch is open")
        {
            await StageAsync(ended, 1);
            await it.CommitAsync(ended);
        }

        if (story is "a batch is open" or "both")
            await StageAsync(open, 2);
        // A late one was made before the change had got its stamp here, and leaves the row alone.
        if (!isLate)
            stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var removal = by == "a plain write" ? LwwValue<byte[]>.Create(GCounterState(("r8", 8)), stamp) : LwwValue<byte[]>.Tombstone(stamp);
        Dictionary<string, LwwValue<byte[]>> rows = new() { [it.Key] = removal with { OriginClusterId = "east" } };
        if (by == "a range delete")
            rows[it.Neighbour] = rows[it.Key];
        await it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: false);
        if (story is "a batch is open" or "both")
            await it.CommitAsync(open);
        if (story.EndsWith("follows"))
        {
            await StageAsync(later, 4);
            await it.CommitAsync(later);
        }

        await it.PadAsync();
        var expected = (isLate && story != "a batch is open" ? 1 : by == "a plain write" ? 8 : 0) + (story is "a batch is open" or "both" ? 2 : 0) + (story.EndsWith("follows") ? 4 : 0);
        Assert.That(await it.ReadAsync(it.Key) ?? 0, Is.EqualTo(expected), "the open leaf");
        if (how == "is rebuilt")
            await RebuildAsync(it);
        var now = how switch
        {
            "open" or "is rebuilt" => await it.ReadAsync(it.Key),
            "is folded" => await FoldFromStartAsync(it),
            _ => await ReadAfterAsync(it, how, it.Key),
        };
        Assert.That(now ?? 0, Is.EqualTo(expected));

        async Task StageAsync(Guid batch, int amount)
        {
            using var origin = LatticeOriginContext.With(changeIsTheirs ? "east" : null);
            await StageOnAsync(it.Leaf.Grain, batch, amount, it.Key);
        }
    }

    /// <summary>A silo of an older build has logged the other cluster's removal, and does not say what had ended before. The change comes back then, as it did.</summary>
    [Test]
    public async Task What_another_cluster_removes_is_read_as_before_from_an_older_log([Values] bool isDelete)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { UndeclaredIn = "west" };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, batch, 1, it.Key);
        await it.CommitAsync(batch);
        var stamp = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var removal = isDelete ? LwwValue<byte[]>.Tombstone(stamp) : LwwValue<byte[]>.Create(GCounterState(("r8", 8)), stamp);
        await it.Leaf.Grain.MergeManyAsync(new() { [it.Key] = removal with { OriginClusterId = "east" } }, isCrossShardMigration: false);
        Assert.That(it.Leaf.Wal[1].Records.Count(static record => record is { IsMerge: true, DeleteScope: not null }), Is.EqualTo(1), "precondition: the record says it now");
        it.Leaf.Wal[1].Rewrite(static record => record with { DeleteScope = null });
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(isDelete ? 1 : 9));
    }

    private static IEnumerable<(string, string, int?)> OrdersInTwoClusters()
    {
        // The change is older. Where it is made it comes first, and where the key is deleted it can come at any time before the delete has ended.
        foreach (var changes in new[] { "1(2)", "12()", "12)(" })
            foreach (var deletes in new[] { "21()", "21)(" })
                yield return (changes, deletes, null);
        // The delete is older.
        foreach (var changes in new[] { "12()", "12)(", "1(2)" })
            foreach (var deletes in new[] { "2)1(", "21()", "21)(" })
                yield return (changes, deletes, 1);
    }

    /// <summary>
    /// A batch has prepared a change, and the leaf divides. A second batch deletes the key on the new leaf, which has only a note of the first
    /// one (issue #7179). The older change is gone with the key, in any order of the ends and from any cluster.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_finds_a_change_that_is_open_on_the_leaf_the_key_came_from([Values] bool changeIsTheirs, [Values] bool deleteIsTheirs, [Values] bool changeEndsFirst, [Values("stays open", "opens", "opens, and the registry has forgotten")] string then)
    {
        const string key = "m06x", neighbour = "m06y";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeOriginContext.With(changeIsTheirs ? "west" : null))
        {
            await StageOnAsync(pair.Donor.Grain, a, 1, key);
            await StageOnAsync(pair.Donor.Grain, a, 1, neighbour);
        }

        await pair.DivideAsync();
        using (LatticeOriginContext.With(deleteIsTheirs ? "west" : null))
            await StageOnAsync(pair.Born.Grain, b, null, key);
        foreach (var batch in changeEndsFirst ? new[] { a, b } : [b, a])
        {
            decided.Add(batch);
            pair.Born.Wal[0].GrowTo(Math.Max(1, pair.Born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
            await (batch == a ? pair.Donor : pair.Born).Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        if (then.EndsWith("forgotten"))
            decided.Clear();
        if (then != "stays open")
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Assert.That((await ReadCounterAsync(pair.Born.Grain, key), await ReadCounterAsync(pair.Born.Grain, neighbour)), Is.EqualTo(((int?)null, (int?)1)));
    }
}
