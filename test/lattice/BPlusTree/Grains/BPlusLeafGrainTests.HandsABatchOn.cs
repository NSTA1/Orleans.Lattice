using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An old leaf that opens hands a batch that has ended on to the leaves its keys went to, one after the other (#7162). The
/// leaves on the way logged the batch's prepare again. The owner knew that the batch had ended, but on its next opening it
/// read those copies behind the delete that had removed the change.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string KeyHandedOn = "m06x";

    /// <summary>A leaf on the way, the owner behind it, and a batch that has added 2 to the owner's counter.</summary>
    private static async Task<(DividingPair Pair, HashSet<Guid> Decided, Guid Batch, List<PendingMutationSnapshot> Prepares)> BatchThatEndedAtTheOwnerAsync(bool hasEnded = true)
    {
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(KeyHandedOn, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(KeyHandedOn, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: moved");
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(call => pair.Born.Grain.ApplyPreparedReplayCommitAsync(call.ArgAt<Guid>(0), call.ArgAt<List<PendingMutationSnapshot>>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3)));
        var batch = Guid.NewGuid();
        decided.Add(batch);
        if (!hasEnded)
        {
            var (shape, delta) = (CrdtShape.ForGCounter(), GCounterDeltaBytes("r2", 2));
            var sum = shape.CreateEmpty();
            shape.MergeDelta(sum, shape.DeserializeDelta(delta));
            return (pair, decided, batch,
            [
                new()
                {
                    TransactionId = batch, Key = KeyHandedOn, Value = shape.SerializeState(sum), Delta = delta, Mode = LatticeMergeMode.GCounter,
                    Timestamp = HybridLogicalClock.Tick(await pair.Born.Grain.GetClockAsync()), StampIsOriginal = true,
                },
            ]);
        }

        decided.Remove(batch);
        await StageOnAsync(pair.Born.Grain, batch, 2, KeyHandedOn);
        var prepares = await pair.Born.Grain.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, 64)], 64);
        decided.Add(batch);
        await pair.Born.Grain.ApplyTxTerminalAsync(batch, committed: true);
        return (pair, decided, batch, [.. prepares]);
    }

    private static async Task DeleteHandedOnKeyAsync(DividingPair pair, HashSet<Guid> decided, string delete)
    {
        if (delete == "one key")
        {
            await pair.Born.Grain.DeleteAsync(KeyHandedOn);
        }
        else if (delete == "range")
        {
            await DeleteRangeAsTheTreeAsync(pair.Born.Grain, KeyHandedOn, KeyHandedOn + "\0");
        }
        else
        {
            var batch = Guid.NewGuid();
            await StageOnAsync(pair.Born.Grain, batch, null, KeyHandedOn);
            decided.Add(batch);
            await pair.Born.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }

        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.Null, "precondition: deleted");
    }

    private static int PreparesLogged(DividingPair pair, Guid batch, string? key = null) =>
        pair.Born.Wal.Sum(wal => wal.Records.Count(record => record.IsPrepared && record.TransactionId == batch && (key is null || record.Key == key)));

    [Test]
    public async Task A_deleted_change_stays_deleted_when_an_old_leaf_hands_its_batch_on_once_more(
        [Values("one key", "range", "batch")] string delete, [Values(1, 3)] int times)
    {
        var (pair, decided, batch, prepares) = await BatchThatEndedAtTheOwnerAsync();
        await DeleteHandedOnKeyAsync(pair, decided, delete);
        var before = PreparesLogged(pair, batch);
        pair.Born.OnSave = null;
        await pair.Born.Grain.DriveStarvedCheckpointAsync();
        Assert.That(pair.Born.Stored, Is.Not.Null, "precondition: the snapshot has the delete");

        for (var i = 0; i < times; i++)
            await pair.Donor.Grain.ApplyPreparedReplayCommitAsync(batch, prepares, prepares[0].Timestamp);
        Assert.That(PreparesLogged(pair, batch), Is.EqualTo(before), "nobody logs it again");
        await pair.Donor.Sibling.Received(times).ApplyPreparedReplayCommitAsync(batch, Arg.Any<List<PendingMutationSnapshot>>(), prepares[0].Timestamp, Arg.Any<int>());

        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.Null);
    }

    /// <summary>The list of ended batches forgets one once the registry has. An old leaf can open later than that.</summary>
    [Test]
    public async Task A_deleted_change_stays_deleted_when_its_batch_is_handed_on_after_all_have_forgotten_it(
        [Values("one key", "range", "batch")] string delete, [Values] bool isWrittenAgain)
    {
        var (pair, decided, batch, prepares) = await BatchThatEndedAtTheOwnerAsync();
        await DeleteHandedOnKeyAsync(pair, decided, delete);
        if (isWrittenAgain)
            await pair.Born.Grain.ApplyCrdtDeltaAsync(KeyHandedOn, LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", 4));
        pair.Born.OnSave = null;
        await pair.Born.Grain.DriveStarvedCheckpointAsync();
        decided.Remove(batch);
        pair.Born.Crash();
        pair.Born.Witnesses.Clear();
        pair.Born.Stored!.UnstoredWitnesses = null;
        await pair.Born.ActivateAsync();

        await pair.Donor.Grain.ApplyPreparedReplayCommitAsync(batch, prepares, prepares[0].Timestamp);
        int? right = isWrittenAgain ? 4 : null;
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(right));
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(right), "opened again");
    }

    /// <summary>The owner was told of the batch and never of its end. An ordinary delete does not reach its change then, however late it comes.</summary>
    [Test]
    public async Task A_change_that_is_still_open_at_the_owner_is_added_after_all_have_forgotten_its_batch([Values("one key", "range")] string delete)
    {
        var (pair, decided, batch, prepares) = await BatchThatEndedAtTheOwnerAsync(hasEnded: false);
        await pair.Born.Grain.MarkSagaShadowAsync(batch, [KeyHandedOn]);
        decided.Remove(batch);
        await DeleteHandedOnKeyAsync(pair, decided, delete);

        await pair.Donor.Grain.ApplyPreparedReplayCommitAsync(batch, prepares, prepares[0].Timestamp);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(2));
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(2), "opened again");
    }

    /// <summary>While the leaf on the way hands on one key, it divides and loses its own one to the new leaf.</summary>
    [Test]
    public async Task A_key_that_a_division_takes_while_another_is_handed_on_goes_on_as_well()
    {
        const string far = "x1";
        var pair = await PairWithBatchesAsync([]);
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(KeyHandedOn, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        pair.Donor.EditRow(row => (row.HighKeyExclusive, row.NextSibling) = ("t", ((IGrainBase)pair.Donor.Sibling).GrainContext.GrainId));
        pair.Donor.Crash();
        await pair.Donor.ActivateAsync();
        var handedFar = new List<string>();
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(async call =>
            {
                var given = call.ArgAt<List<PendingMutationSnapshot>>(1);
                if (given[0].Key != far)
                {
                    await pair.Born.Grain.ApplyPreparedReplayCommitAsync(call.ArgAt<Guid>(0), given, call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3));
                    return;
                }

                handedFar.AddRange(given.Select(static one => one.Key));
                for (var i = 0; i < 8 && pair.Donor.Row.HighKeyExclusive == "t"; i++)
                    await pair.Donor.Grain.SetAsync($"a{i}", new byte[1024]);
            });
        var batch = Guid.NewGuid();
        var (shape, delta) = (CrdtShape.ForGCounter(), GCounterDeltaBytes("r2", 2));
        var sum = shape.CreateEmpty();
        shape.MergeDelta(sum, shape.DeserializeDelta(delta));
        var prepare = new PendingMutationSnapshot
        {
            TransactionId = batch, Key = KeyHandedOn, Value = shape.SerializeState(sum), Delta = delta, Mode = LatticeMergeMode.GCounter,
            Timestamp = HybridLogicalClock.Tick(await pair.Donor.Grain.GetClockAsync()), StampIsOriginal = true,
        };

        await pair.Donor.Grain.ApplyPreparedReplayCommitAsync(batch, [prepare with { Key = far }, prepare], prepare.Timestamp);
        Assert.That(string.CompareOrdinal(KeyHandedOn, pair.Donor.Row.HighKeyExclusive), Is.GreaterThanOrEqualTo(0), "precondition: the division took the key");
        Assert.That(handedFar, Is.EqualTo(new[] { far }));
        Assert.That((PreparesLogged(pair, batch), PreparesLogged(pair, batch, KeyHandedOn)), Is.EqualTo((1, 1)));
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(10));
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(10), "opened again");
    }

    /// <summary>The leaf on the way, or the owner, stops before or after the owner has stored the change. The old leaf sends it again.</summary>
    [Test]
    public async Task A_change_that_is_handed_on_arrives_once_whatever_stops_on_the_way(
        [Values("before the owner", "after the owner", "the owner after it", "nothing")] string stops, [Values] bool withAKeyOfItsOwn)
    {
        const string own = "a0x";
        var (pair, _, batch, prepares) = await BatchThatEndedAtTheOwnerAsync(hasEnded: false);
        Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(8), "precondition");
        if (withAKeyOfItsOwn)
            prepares.Add(prepares[0] with { Key = own });

        var failures = stops == "nothing" ? 0 : 1;
        pair.Donor.Sibling.ApplyPreparedReplayCommitAsync(Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(async call =>
            {
                var fails = failures-- > 0;
                if (fails && stops == "before the owner")
                    throw new IOException("stopped");
                await pair.Born.Grain.ApplyPreparedReplayCommitAsync(call.ArgAt<Guid>(0), call.ArgAt<List<PendingMutationSnapshot>>(1), call.ArgAt<HybridLogicalClock>(2), call.ArgAt<int>(3));
                if (!fails)
                    return;
                if (stops == "the owner after it")
                {
                    pair.Born.Crash();
                    await pair.Born.ActivateAsync();
                }

                throw new IOException("the answer was lost");
            });

        if (stops != "nothing")
            Assert.That(() => pair.Donor.Grain.ApplyPreparedReplayCommitAsync(batch, prepares, prepares[0].Timestamp), Throws.InstanceOf<IOException>(), "the old leaf keeps the batch");
        await pair.Donor.Grain.ApplyPreparedReplayCommitAsync(batch, prepares, prepares[0].Timestamp);

        Assert.That(PreparesLogged(pair, batch, KeyHandedOn), Is.EqualTo(1), "the owner logs it");
        Assert.That(PreparesLogged(pair, batch, own), Is.EqualTo(withAKeyOfItsOwn ? 1 : 0), "and the leaf on the way its own");
        await CheckAsync("open");
        pair.Born.Crash();
        await pair.Born.ActivateAsync();
        pair.Donor.Crash();
        await pair.Donor.ActivateAsync();
        await CheckAsync("opened again");

        async Task CheckAsync(string when)
        {
            Assert.That(await ReadCounterAsync(pair.Born.Grain, KeyHandedOn), Is.EqualTo(10), when);
            Assert.That(await ReadCounterAsync(pair.Donor.Grain, own), Is.EqualTo(withAKeyOfItsOwn ? 2 : null), when);
        }
    }
}
