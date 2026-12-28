using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>The end of a batch is logged with the row it leaves. Whoever reads that record has to know what kind of value the row holds.</summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The key had no row before the batch. The record that the new leaf logs at the end says that it is a counter or a set, and an
    /// opening has to know that: a leaf that stops while it divides joins the row with the copies it has sent.
    /// </summary>
    [Test]
    public Task What_a_batch_has_created_survives_a_stop_anywhere_in_the_next_division(
        [Values("new counter", "new set", "new value", "value over a counter")] string what, [Values("never", "before the end", "after the end")] string newLeafOpens, [Values(1, 3, 4, 100)] int firstStop) => OneTurnAtATimeAsync(async () =>
    {
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6) { OnSave = static () => LeafSnapshotSaveOutcome.Declined };
            await shard.OpenRootAsync();
            foreach (var known in new[] { "a1", "a2", "x1", "x3" })
                await shard.Root.SetAsync(known, [1]);
            var (batch, right) = await StageNewAsync(shard);
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            var old = shard.Leaves.Values.Single();
            await old.Grain.DriveStarvedCheckpointAsync();
            await DivideAsync(shard, old, "a3", firstStop);
            var owner = OwnerIn(shard);
            if (newLeafOpens is "before the end")
            {
                owner.Crash();
                await shard.ReopenAsync(owner);
            }

            await owner.Grain.DriveStarvedCheckpointAsync();
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
            if (newLeafOpens is "after the end")
            {
                owner.Crash();
                await shard.ReopenAsync(owner);
            }

            await owner.Grain.DriveStarvedCheckpointAsync();
            struck = await DivideAsync(shard, owner, "m1", calls);
            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls");
            foreach (var leaf in shard.Leaves.Values.ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }

            Assert.That(await HeldAsync(shard, what), Is.EqualTo(right), $"stopped after {calls} calls, and every leaf opened again");
        }

        async Task<(StoryBatch Batch, string? Right)> StageNewAsync(StoryShard shard)
        {
            if (what is not "value over a counter")
                return await StageAsync(shard, what);
            await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
            var batch = new StoryBatch(1);
            batch.Values[KeyThatMoves] = [2];
            return (batch, "2");
        }

        static DeferredWorkLeaf OwnerIn(StoryShard shard) => shard.Leaves.Values.Single(static leaf =>
            (leaf.Row.LowKeyInclusive is not { } low || string.CompareOrdinal(low, KeyThatMoves) <= 0)
            && (leaf.Row.HighKeyExclusive is not { } high || string.CompareOrdinal(KeyThatMoves, high) < 0));

        // The leaf stops after so many calls and row writes, and goes on. Returns whether it did stop.
        static async Task<bool> DivideAsync(StoryShard shard, DeferredWorkLeaf leaf, string prefix, int stopAfter)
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
    });

    /// <summary>
    /// The record of a row that a batch has created is read, by a leaf that opens or rebuilds, or for an online copy of the tree. The row is
    /// of the kind the record names. v10.6.0 and records of plain values name none, and then the row is a plain one, as before.
    /// </summary>
    [Test]
    public async Task Row_read_from_the_record_of_a_batch_has_the_kind_that_the_record_names(
        [Values] LatticeMergeMode kind, [Values] bool isNamed, [Values("opened", "rebuilt", "copied")] string way)
    {
        var record = new LatticeMutation
        {
            Kind = MutationKind.Set, Key = "k", Value = [1], Timestamp = new() { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks }, TransactionId = Guid.NewGuid(),
            IsBackstop = true, KnowsDeletes = isNamed, TreeId = MaterialiserTreeId, Mode = LatticeMergeMode.LwwRegister, JoinedAs = isNamed ? kind : null,
        };
        LatticeMergeMode? named = isNamed && kind != LatticeMergeMode.LwwRegister ? kind : null;
        if (way is "copied")
        {
            var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new()) { Shard = 0 };
            folder.Apply(record);
            Assert.That((folder.Entries["k"].Value, folder.GetMode("k")), Is.EqualTo((record.Value, named)));
            return;
        }

        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].GrowTo(1, _ => record);
        await leaf.ActivateAsync();
        if (way is "rebuilt")
        {
            await leaf.Grain.RebuildProjectionFromWalAsync();
            await leaf.ActivateAsync();
        }

        Assert.That(leaf.Grain.EntriesForTest["k"].Value, Is.EqualTo(record.Value));
        Assert.That(leaf.Grain.CacheForTest.GetMergeMode("k"), Is.EqualTo(named));
    }
}
