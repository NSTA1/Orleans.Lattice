using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Another cluster's batch is open on a key when a division moves it. The old leaf has its prepare and passes it on once the
/// batch ends. What was confirmed on the new leaf meanwhile is newer and stays.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch of the other cluster adds <paramref name="added"/>, or stages a plain <paramref name="value"/>, or a delete. As the
    /// receiving side stages it: a change's value holds all that the other cluster ever added.
    /// </summary>
    private static async Task StageOfPeerAsync(BPlusLeafGrain leaf, Guid batch, string key, HybridLogicalClock at, int before = 0, int added = 0, string? value = null)
    {
        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
        using var origin = LatticeOriginContext.With("peer");
        using var stamp = LatticeHlcOverrideContext.With(at);
        if (added > 0)
        {
            var change = GCounterDeltaBytes("peer", before + added);
            using var delta = LatticeDeltaContext.With(change);
            using var kind = LatticeStagedKindContext.With(key, LatticeMergeMode.GCounter);
            var shape = CrdtShape.ForGCounter();
            var whole = shape.CreateEmpty();
            shape.MergeDelta(whole, shape.DeserializeDelta(change));
            await PrepareAsync(leaf, batch, shape.SerializeState(whole), key);
            return;
        }

        if (value is not null)
        {
            await PrepareAsync(leaf, batch, DeferredWorkValue(value), key);
            return;
        }

        LatticeTransactionContext.Set(batch);
        using (LatticePreparedContext.BeginScope())
            await leaf.DeleteAsync(key);
        LatticeTransactionContext.Set(Guid.Empty);
    }

    [Test]
    public async Task What_is_confirmed_after_a_division_stays_when_another_clusters_older_batch_ends(
        [Values("a change", "a change, and prepares the next", "a plain value", "a delete")] string theirs, [Values("nothing", "a delete", "a batch's delete")] string between,
        [Values("a batch's change", "a change", "a plain value", "a batch's plain value")] string ours, [Values(30, -30)] int peerIsAhead, [Values] bool opensAgain, [Values] bool wasWritten)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        if (wasWritten)
            await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOfPeerAsync(pair.Donor.Grain, first, key, PeerClock(), added: theirs.StartsWith("a change") ? 100 : 0, value: theirs == "a plain value" ? "theirs" : null);
        if (between == "a delete")
            await pair.Donor.Grain.DeleteAsync(key);
        else if (between == "a batch's delete")
            await BatchOfOursAsync(pair.Donor.Grain, batch => StageOnAsync(pair.Donor.Grain, batch, null, key));
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");

        var born = pair.Born.Grain;
        var isPlain = ours.EndsWith("plain value");
        await (ours switch
        {
            "a batch's change" => BatchOfOursAsync(born, batch => StageOnAsync(born, batch, 5, key)),
            "a change" => born.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r5", 5)),
            "a plain value" => born.SetAsync(key, DeferredWorkValue("ours")),
            _ => BatchOfOursAsync(born, StagePlainAsync),
        });
        await AssertOursAsync("after our write");

        var hasNext = theirs.EndsWith("the next");
        if (hasNext)
            await StageOfPeerAsync(born, second, key, PeerClock(), before: 100, added: 100);
        await EndAsync(pair.Donor.Grain, first, "peer");
        await AssertOursAsync("after the end of the peer's first batch");
        // Over a plain value its change is a newer plain value.
        if (hasNext && isPlain)
            return;
        if (hasNext)
        {
            await EndAsync(born, second, "peer");
            await AssertOursAsync("after the end of the peer's second batch");
        }

        if (opensAgain)
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
            await AssertOursAsync("after an opening");
        }

        HybridLogicalClock PeerClock() => new() { WallClockTicks = DateTimeOffset.UtcNow.AddSeconds(peerIsAhead).UtcTicks };

        async Task StagePlainAsync(Guid batch)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(born, batch, DeferredWorkValue("ours"), key);
        }

        async Task BatchOfOursAsync(BPlusLeafGrain leaf, Func<Guid, Task> stage)
        {
            var batch = Guid.NewGuid();
            await stage(batch);
            await EndAsync(leaf, batch, cluster: null);
        }

        async Task EndAsync(BPlusLeafGrain leaf, Guid batch, string? cluster)
        {
            decided.Add(batch);
            pair.Born.Wal[0].GrowTo(Math.Max(1, pair.Born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
            using var origin = LatticeOriginContext.With(cluster);
            await leaf.ApplyTxTerminalAsync(batch, committed: true);
        }

        async Task AssertOursAsync(string when)
        {
            var value = await pair.Born.Grain.GetAsync(key);
            Assert.That(value, Is.Not.Null, when);
            if (isPlain)
                Assert.That(value, Is.EqualTo(DeferredWorkValue("ours")), when);
            else
                Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(value!)).Increments.GetValueOrDefault("r5"), Is.EqualTo(5), when);
        }
    }

    /// <summary>
    /// A delete has removed the change of a batch that is still open, the leaf divides, and the delete's tombstone is cleaned up.
    /// The change is not handed on as the value it was staged with, on any way.
    /// </summary>
    [Test]
    public async Task A_change_that_a_batch_has_deleted_does_not_come_back_on_the_new_leaf(
        [Values("peer", null)] string? cluster, [Values("ends", "is asked for", "is swept", "is in an online snapshot")] string how, [Values] bool isCleanedUp, [Values] bool opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var change = Guid.NewGuid();
        if (cluster is null)
            await StageOnAsync(pair.Donor.Grain, change, 100, key);
        else
            await StageOfPeerAsync(pair.Donor.Grain, change, key, new() { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks }, added: 100);
        var delete = Guid.NewGuid();
        await StageOnAsync(pair.Donor.Grain, delete, null, key);
        decided.Add(delete);
        await pair.Donor.Grain.ApplyTxTerminalAsync(delete, committed: true);
        if (how == "is swept")
        {
            var swept = (await pair.Donor.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64)).Single(prepare => prepare.TransactionId == change);
            Assert.That((swept.IsTombstone, swept.Value), Is.EqualTo((true, (byte[]?)null)), "as a delete");
            return;
        }

        if (how == "is in an online snapshot")
        {
            var frozen = await pair.Donor.Grain.FreezeProjectionAsync(CancellationToken.None);
            Assert.That(frozen.Pending.Single(prepare => prepare.TransactionId == change).Value.IsTombstone, Is.True, "as a delete");
            return;
        }

        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");
        if (isCleanedUp)
        {
            await pair.Born.Grain.CompactTombstonesAsync(TimeSpan.FromSeconds(-60));
            Assert.That(pair.Born.Grain.EntriesForTest.ContainsKey(key), Is.False, "precondition: the tombstone is gone");
        }

        decided.Add(change);
        using (LatticeOriginContext.With(cluster))
        {
            if (how == "ends")
                await pair.Donor.Grain.ApplyTxTerminalAsync(change, committed: true);
            else
                await pair.Donor.Grain.CarryOutCommittedBatchAsync(change);
        }

        if (opensAgain)
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        Assert.That(await pair.Born.Grain.GetAsync(key), Is.Null);
    }

    /// <summary>The other cluster's plain value or delete is newer than what we wrote before it, whether or not the key has moved.</summary>
    [Test]
    public async Task Another_clusters_newer_value_replaces_ours([Values] bool divides, [Values] bool isDelete, [Values(30, 0)] int peerIsAhead, [Values] bool opensAgain)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.SetAsync(key, DeferredWorkValue("ours"));
        var batch = Guid.NewGuid();
        var at = HybridLogicalClock.Tick(await pair.Donor.Grain.GetClockAsync());
        await StageOfPeerAsync(pair.Donor.Grain, batch, key, at with { WallClockTicks = at.WallClockTicks + TimeSpan.FromSeconds(peerIsAhead).Ticks }, value: isDelete ? null : "theirs");
        if (divides)
            await pair.DivideAsync();
        decided.Add(batch);
        using (LatticeOriginContext.With("peer"))
            await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);
        var leaf = divides ? pair.Born : pair.Donor;
        if (opensAgain)
        {
            pair.Born.Wal[0].GrowTo(Math.Max(1, pair.Born.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
            leaf.Crash();
            await leaf.ActivateAsync();
        }

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(isDelete ? null : DeferredWorkValue("theirs")));
    }
}
