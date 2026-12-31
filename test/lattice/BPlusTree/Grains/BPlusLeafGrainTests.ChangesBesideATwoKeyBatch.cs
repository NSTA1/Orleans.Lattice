using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch deletes a counter, or writes it as a plain value. Before it ends, the leaf divides, and the new one is told of that. Something is added there, and that stays. The batch has a
    /// second key, which it prepares on the new leaf. That one is carried out first: by a plain write that comes before the batch's end, as the first thing of that end, or by an end that comes in two parts.
    /// </summary>
    [Test]
    public Task What_was_added_beside_a_batch_stays_although_the_batch_has_another_key_here(
        [Values] bool deletes, [Values("write", "part of the end", "none", "no second key")] string first, [Values] bool isAddedLate, [Values] bool opensBefore, [Values] bool opensBetween) => OneTurnAtATimeAsync(async () =>
    {
        HashSet<Guid> decided = [];
        var pair = await PairWithBatchesAsync(decided);
        const string key = "m06x";
        var other = key + "0";
        await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        var batch = Guid.NewGuid();
        if (deletes)
            await StageOnAsync(pair.Donor.Grain, batch, null, key);
        else
            await StageValueAsync(pair.Donor.Grain, key, 4);
        await pair.DivideAsync();
        Assert.That(string.CompareOrdinal(key, pair.Born.Row.LowKeyInclusive), Is.GreaterThanOrEqualTo(0), "precondition: the counter has moved");
        if (!isAddedLate)
            await pair.Born.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r32", 32));
        if (first != "no second key")
            await StageOnAsync(pair.Born.Grain, batch, 1, other);
        if (opensBefore)
            await OpenAsync();

        decided.Add(batch);
        if (first == "write")
            await pair.Born.Grain.SetAsync(other, GCounterState(("r64", 64)));
        else if (first == "part of the end")
            await pair.Born.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [other] = GCounterState(("r1", 1)) });
        if (isAddedLate)
            await pair.Born.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r32", 32));
        if (opensBetween)
            await OpenAsync();
        await pair.Donor.Grain.ApplyTxTerminalAsync(batch, committed: true);

        var expected = deletes ? 32 : 36;
        using var all = Assert.EnterMultipleScope();
        Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(expected), "the open leaf");
        for (var opening = 1; opening <= 3; opening++)
        {
            await OpenAsync();
            Assert.That(await ReadCounterAsync(pair.Born.Grain, key), Is.EqualTo(expected), $"after, opening {opening}");
        }

        async Task OpenAsync()
        {
            pair.Born.Crash();
            await pair.Born.ActivateAsync();
        }

        async Task StageValueAsync(BPlusLeafGrain leaf, string of, int amount)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var order = LatticeAtomicBatchContext.With((1, 0), null, null, null);
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
            await PrepareAsync(leaf, batch, GCounterState(($"r{amount}", amount)), of);
        }
    });
}
