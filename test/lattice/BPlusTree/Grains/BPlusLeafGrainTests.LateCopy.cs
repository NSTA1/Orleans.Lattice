using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public sealed partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A shard merge or split copies a counter, publishes the new map, and copies once more. In
    /// between the new owner deletes the counter and increases it. The old owner's row is unchanged.
    /// </summary>
    [Test]
    public async Task Late_copy_of_a_deleted_counter([Values("none", "single", "range")] string delete, [Values] bool increasedBefore, [Values] bool increasedAfter)
    {
        var grain = CreateCrdtGrain(new FakePersistentState<LeafNodeState>());
        var shape = CrdtShape.ForGCounter();
        var old = shape.CreateEmpty();
        shape.MergeDelta(old, shape.DeserializeDelta(GCounterDeltaBytes("old", 1)));
        var row = LwwValue<byte[]>.Create(shape.SerializeState(old), HybridLogicalClock.Tick(default));
        Task CopyAsync() => grain.MergeManyAsync(new() { ["k"] = row }, isCrossShardMigration: true);
        await CopyAsync();
        if (increasedBefore)
            await grain.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("before", 10));
        if (delete == "single")
            await grain.DeleteAsync("k");
        else if (delete == "range")
            await grain.DeleteRangeAsync("a", "z");
        if (increasedAfter)
            await grain.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, GCounterDeltaBytes("after", 100));

        await CopyAsync();

        var held = grain.EntriesForTest["k"];
        long? sum = held.IsTombstone ? null : System.Text.Json.JsonDocument.Parse(held.Value!).RootElement.GetProperty("Increments").EnumerateObject().Sum(p => p.Value.GetInt64());
        long? expected = delete == "none" ? 1 + (increasedBefore ? 10 : 0) + (increasedAfter ? 100 : 0) : increasedAfter ? 100 : null;
        Assert.That(sum, Is.EqualTo(expected));
    }
}
