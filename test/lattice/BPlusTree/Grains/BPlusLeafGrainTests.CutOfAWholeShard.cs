using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A consistent snapshot of a whole shard, made as <see cref="ShardRootGrain.CaptureSnapshotBaselineAsync(Guid, CancellationToken)"/>
/// makes it: every leaf is frozen, every leaf adds its tail, and the rows of all are joined. A leaf that has handed a key on
/// and still holds a prepare of it must not decide that key. Two rows with one stamp are told apart by their bytes, so
/// each case runs with the writers' names in both orders.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)>> SnapshotOfShardAsync(StoryShard shard)
    {
        var gate = new SnapshotDecisionGate(Guid.NewGuid(), MaterialiserTreeId);
        await shard.Registry.AcquireCaptureGateAsync(gate.Token, TxRegistryCaptureGateMode.Gate, TimeSpan.FromMinutes(5));
        List<(DeferredWorkLeaf Leaf, LeafBaselineFreeze Freeze)> frozen = [];
        for (var next = await shard.Root.GetLeftmostLeafIdAsync(); next is { } id;)
        {
            var leaf = shard.LeafOf(id);
            var page = await leaf.Grain.FreezeProjectionAndNextSiblingAsync(CancellationToken.None);
            frozen.Add((leaf, page.Freeze));
            next = page.NextSibling;
        }

        long[] heads = [.. shard.Wal.Select(static wal => wal.NewestOffset + 1)];
        var union = new Dictionary<string, (LwwValue<byte[]> Value, LatticeMergeMode? Mode)>(StringComparer.Ordinal);
        foreach (var (leaf, freeze) in frozen)
            ShardRootGrain.FoldRowsIntoUnion(await leaf.Grain.FoldTailOntoFrozenGatedAsync(freeze, heads, gate, CancellationToken.None), union, new(MaterialiserTreeId, new()));
        await shard.Registry.ReleaseCaptureGateAsync(gate.Token);
        return union;
    }

    /// <summary>b prepares, D the leaf divides and the key moves, 2 decides, S the leaf stores a snapshot, | all leaves open again, i an increase.</summary>
    [Test]
    public Task Snapshot_of_a_shard_has_a_key_that_moved_beside_an_open_batch_as_a_read_shows_it(
        [Values("bD2", "bD|2", "bD2|", "Sb2D", "SbD2", "b2SD", "bDi2", "bD2i", "bD")] string order,
        [Values("A", "z")] string first, [Values] bool wasPlainValue, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6);
        await shard.OpenRootAsync();
        foreach (var known in new[] { "a1", "a2", "z1" })
            await shard.Root.SetAsync(known, [1]);
        var key = KeyIn('q', partition);
        if (wasPlainValue)
            await shard.Root.SetAsync(key, GCounterState((first, 8)));
        else
            await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes(first, 8));
        var donor = shard.Leaves.Values.Single();
        var batch = new StoryBatch(2);
        foreach (var step in order)
        {
            switch (step)
            {
                case 'b':
                    batch.Changes[key] = (GCounterDeltaBytes("m", 2), LatticeMergeMode.GCounter);
                    batch.Values[key] = Joined(await shard.Root.GetAsync(key), batch.Changes[key].Delta);
                    Assert.That(await shard.PrepareAsync(batch), Is.True);
                    break;
                case 'D':
                    for (var i = 0; donor.Row.HighKeyExclusive is null; i++)
                        await shard.Root.SetAsync($"b{i:D2}", [1]);
                    Assert.That(string.CompareOrdinal(key, donor.Row.HighKeyExclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key has moved");
                    break;
                case '2':
                    await shard.DecideAsync(batch, committed: true);
                    break;
                case 'S':
                    await donor.Grain.CaptureSnapshotAsync();
                    await donor.Grain.DriveStarvedCheckpointAsync();
                    break;
                case '|':
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                        await OpenAsync(shard, leaf);
                    break;
                case 'i':
                    await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("n", 32));
                    break;
            }
        }

        var snapshot = await SnapshotOfShardAsync(shard);

        var right = 8 + (order.Contains('2') ? 2 : 0) + (order.Contains('i') ? 32 : 0);
        Assert.That(snapshot.TryGetValue(key, out var row) ? Amount(row.Value.Value) : null, Is.EqualTo(right));
        Assert.That(await ReadAsync(), Is.EqualTo(right), "and so does a read");

        static long? Amount(byte[]? held) => held is null ? null : ((GCounter)CrdtShape.ForGCounter().DeserializeState(held)).Value;

        async Task<long?> ReadAsync()
        {
            for (var asked = 0; ; asked++)
            {
                try
                {
                    return Amount(await shard.Root.GetAsync(key));
                }
                catch (StaleShardRoutingException) when (asked < 12)
                {
                    // A caller that is sent away asks again, as LatticeGrain does.
                    shard.Clock.Advance(TimeSpan.FromSeconds(2));
                    await Task.Delay(25);
                }
            }
        }
    });
}
