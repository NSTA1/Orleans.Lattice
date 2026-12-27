using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides while a batch is open, and the batch is confirmed. Until its end has brought the value to the new leaf, a
/// read there is refused and asked again (issue #7117), also if another batch has prepared the key or a delete came between.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_read_waits_for_a_confirmed_value_beside_another_batch(
        [Values("value", "version", "exists", "many", "raw", "conditional", "entries", "count")] string read,
        [Values("prepares a change", "prepares a delete", "has deleted the key")] string other, [Values] bool hasRow)
    {
        const string key = "m06x";
        var decided = new HashSet<Guid>();
        var pair = await PairWithBatchesAsync(decided);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        if (hasRow)
            await pair.Donor.Grain.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8));
        await StageOnAsync(pair.Donor.Grain, a, 2, key);
        await pair.DivideAsync();
        var born = pair.Born.Grain;
        if (other == "has deleted the key")
            await born.DeleteAsync(key);
        else
            await StageOnAsync(born, b, other == "prepares a change" ? 4 : null, key);
        Assert.That(await ReadAsync(), Is.EqualTo(hasRow && !other.StartsWith("has")), "nothing is confirmed");

        decided.Add(a);
        // A count need not wait if the key has a value anyway.
        if (read is "exists" or "count" && hasRow && !other.StartsWith("has"))
            Assert.That(await ReadOrRefuseAsync(), Is.Not.False);
        else
            Assert.That(await ReadOrRefuseAsync(), Is.Null, "refused");

        await pair.Donor.Grain.ApplyTxTerminalAsync(a, committed: true);
        Assert.That(await ReadAsync(), Is.True, "the value has come");
        Assert.That(await ReadCounterAsync(born, key), Is.EqualTo(hasRow && !other.StartsWith("has") ? 10 : 2));

        async Task<bool?> ReadOrRefuseAsync()
        {
            try
            {
                return await ReadAsync();
            }
            catch (StaleShardRoutingException)
            {
                return null;
            }
        }

        async Task<bool> ReadAsync() => read switch
        {
            "value" => await born.GetAsync(key) is not null,
            "version" => (await born.GetWithVersionAsync(key)).Value is not null,
            "exists" => await born.ExistsAsync(key),
            "many" => (await born.GetManyAsync([key])).ContainsKey(key),
            "raw" => (await born.GetVisibleRawEntriesAsync([key]))[0] is { } row && !row.ToLwwValue().IsTombstone,
            "conditional" => (await born.SetIfVersionAsync(key, [1], new() { WallClockTicks = 1 })).CurrentVersion != HybridLogicalClock.Zero,
            "entries" => (await LatticeMissingValueContext.AskAsync(() => born.GetEntriesAsync("m06w", "m06y"))).Count > 0,
            _ => await LatticeMissingValueContext.AskAsync(() => born.CountAsync("m06w", "m06y")) > 0,
        };
    }
}
