using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Another cluster's batch is staged here, and a caller here may write or delete the key after that. The batch ends later. The write is newer, so it stays.
/// Without one the batch takes effect. Its end brings no values, so only a leaf that has the prepare knows them, and the leaf may have divided or opened
/// again meanwhile (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    // v the other cluster's batch is staged, V it ends, t the write here, D the leaf divides and the key moves, | all leaves stop and open again.
    [Test]
    public Task What_another_clusters_batch_leaves_goes_by_its_stamp_also_after_a_division_and_an_opening(
        [Values("vD|tV", "vDt|V", "vtD|V", "vtDV", "vDtV", "v|tV", "vt|V", "v|tDV", "vD|t|V", "vtDV|", "vD|V", "vDV", "v|DV", "v|V", "vDV|", "vD|V|", "vtDL|", "vDtL|", "vtL|", "vDL|", "vL|", "vtDL||", "vDL||")] string order, [Values] bool isWrittenHere, [Values] bool isBatchDelete, [Values(LatticeMergeMode.LwwRegister, null)] LatticeMergeMode? declared, [Values] bool hasSnapshots) => OneTurnAtATimeAsync(async () =>
    {
        const string key = "q50";
        var shard = new StoryShard(maxLeafKeys: 6, declared) { RowInterval = static () => TimeSpan.Zero, ClusterId = "here", OnSave = () => hasSnapshots ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined };
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("a10", [1]);
        await shard.Root.SetAsync("z20", [1]);
        await shard.Root.SetAsync(key, [8]);
        var batch = new StoryBatch(4) { Values = { [key] = isBatchDelete ? [] : [16] } };
        if (isBatchDelete)
            batch.Deletes.Add(key);
        foreach (var step in order)
        {
            switch (step)
            {
                case 'v':
                    using (LatticeOriginContext.With("west"))
                    using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetClockAsync())))
                        Assert.That(await shard.PrepareAsync(batch), Is.True);
                    break;
                case 't':
                    if (isWrittenHere)
                        await shard.Root.SetAsync(key, [4]);
                    else
                        await shard.Root.DeleteAsync(key);
                    break;
                case 'D':
                    for (var filler = 0; shard.Leaves.Count == 1; filler++)
                        await shard.Root.SetAsync($"a{filler:D2}", [1]);
                    break;
                case '|':
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                    {
                        leaf.Crash();
                        await shard.ReopenAsync(leaf);
                    }

                    break;
                case 'L': // the end is logged, and the silo stops before a leaf hears of it
                    await shard.DecideAsync(batch, committed: true);
                    shard.Wal[0].GrowTo(Math.Max(1, shard.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch.Id, committed: true) with { OriginClusterId = "west" });
                    break;
                default:
                    using (LatticeOriginContext.With("west"))
                    {
                        await shard.DecideAsync(batch, committed: true);
                        // As the receiver of the other cluster's records ends it: without values, at the stamp the end has there.
                        using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetClockAsync())))
                            await shard.Root.AppendTxTerminalAsync(batch.Id, committed: true, committedValues: null, CancellationToken.None);
                    }

                    break;
            }
        }

        Assert.That(await shard.Root.GetAsync(key), Is.EqualTo(!order.Contains('t') ? (isBatchDelete ? null : new byte[] { 16 }) : isWrittenHere ? [4] : null));
    });
}
