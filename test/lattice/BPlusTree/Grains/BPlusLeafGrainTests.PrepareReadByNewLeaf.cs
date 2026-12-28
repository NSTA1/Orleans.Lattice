using System.Collections;
using System.Reflection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides while a batch is open, and stops on the way. The new leaf then reads the log from its start and has the batch's
/// prepare itself. The log may lose that prepare, so the new leaf logs the value once the batch has ended.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<(StoryBatch Batch, string? Right)> StageBesideDivisionAsync(StoryShard shard, string what)
    {
        if (what is not "value over a counter")
            return await StageAsync(shard, what);
        await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        var batch = new StoryBatch(1);
        batch.Values[KeyThatMoves] = [2];
        return (batch, "2");
    }

    /// <summary>Divides the leaf, which stops after so many calls and row writes. Returns whether it did.</summary>
    private static async Task<bool> DivideWithStopAsync(StoryShard shard, DeferredWorkLeaf leaf, string prefix, int stopAfter)
    {
        var leaves = shard.Leaves.Count;
        shard.Cut(stopAfter, leaf.Crash);
        for (var more = 0; shard.Leaves.Count == leaves || leaf.IsGone || leaf.Row.SplitState == SplitState.SplitInProgress; more++)
        {
            Assert.That(more, Is.LessThan(20), "the leaf divides");
            try
            {
                await shard.Root.SetAsync($"{prefix}{(char)(97 + more)}", [1]);
            }
            catch (IOException)
            {
                shard.Heal();
            }
        }

        var struck = shard.WasCut;
        shard.Heal();
        return struck;
    }

    private static DeferredWorkLeaf OwnerOfKeyThatMoves(StoryShard shard) => shard.Leaves.Values.Single(static leaf =>
        (leaf.Row.LowKeyInclusive is not { } low || string.CompareOrdinal(low, KeyThatMoves) <= 0)
        && (leaf.Row.HighKeyExclusive is not { } high || string.CompareOrdinal(KeyThatMoves, high) < 0));

    private static bool HasPrepareOf(DeferredWorkLeaf leaf, StoryBatch batch) =>
        ((IDictionary?)typeof(BPlusLeafGrain).GetField("_pendingTx", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(leaf.Grain))?.Contains(batch.Id) == true;

    [Test]
    public Task Value_of_a_prepare_the_new_leaf_has_read_itself_is_there_after_a_crash(
        [Values("new value", "known value", "delete", "new counter", "known counter", "new set", "value over a counter")] string what,
        [Values(0, 2)] int oldLeafOpens, [Values] bool dividesAgain, [Values] bool stopsInGoodOrder) => OneTurnAtATimeAsync(async () =>
    {
        var newLeafHadThePrepare = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var takesSnapshots = true;
            var shard = new StoryShard(maxLeafKeys: 6) { OnSave = () => takesSnapshots ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined };
            await shard.OpenRootAsync();
            foreach (var known in new[] { "a1", "a2", "x1", "x3" })
                await shard.Root.SetAsync(known, [1]);
            var (batch, right) = await StageBesideDivisionAsync(shard, what);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            var old = shard.Leaves.Values.Single();
            await old.Grain.DriveStarvedCheckpointAsync();
            await old.Grain.CaptureSnapshotAsync();
            struck = await DivideWithStopAsync(shard, old, "a3", calls);
            takesSnapshots = false;
            var owner = OwnerOfKeyThatMoves(shard);
            await owner.Grain.DriveStarvedCheckpointAsync();
            newLeafHadThePrepare |= owner != old && HasPrepareOf(owner, batch);
            if (dividesAgain)
            {
                await DivideWithStopAsync(shard, owner, "m1", stopAfter: 3);
                owner = OwnerOfKeyThatMoves(shard);
                await owner.Grain.DriveStarvedCheckpointAsync();
            }

            shard.Trim();

            var logged = shard.Wal.Sum(static wal => wal.NewestOffset);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: false);
            await shard.EndAsync(batch, logs: true);
            Assert.That(shard.Wal.Sum(static wal => wal.NewestOffset) - logged, Is.EqualTo(owner == old ? 1 : 2), "the end, and the value once if the key has moved");
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls");
            for (var opening = 0; opening < oldLeafOpens; opening++)
            {
                old.Crash();
                await shard.ReopenAsync(old);
            }

            if (stopsInGoodOrder)
            {
                takesSnapshots = true;
                await ((IGrainBase)owner.Grain).OnDeactivateAsync(new(DeactivationReasonCode.ShuttingDown, "the silo stops"), CancellationToken.None);
            }

            owner.Crash();
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls, and the new leaf after the end");
            owner.Crash();
            await shard.ReopenAsync(owner);
            await owner.Grain.DriveStarvedCheckpointAsync();
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), "and once more");
        }

        Assert.That(newLeafHadThePrepare, Is.True, "precondition: the new leaf has read the prepare");
    });
}
