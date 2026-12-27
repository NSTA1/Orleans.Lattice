using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// An increase is still being logged when its leaf opens on another silo, whose clock is behind (issue #7082). It lands
/// in the log with a stamp the leaf does not know, and a delete that the leaf makes afterwards has an older one.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int LateAmount = 16;

    /// <summary>The record of an increase that another activation of the leaf has stamped <paramref name="ahead"/> of the time.</summary>
    private static async Task<LatticeMutation> LateIncreaseAsync(LatticeMergeMode mode, TimeSpan ahead)
    {
        var other = CounterLeaf(mode, undeclared: true);
        await other.OpenAsync();
        using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTime.UtcNow.Add(ahead).Ticks }))
            await other.WriteAsync(other.Key, LateAmount);
        return (await LogOfAsync(other, 1)).Single(record => record.Key == other.Key);
    }

    private static void Land(DeletedBatchLeaf it, LatticeMutation late)
    {
        var log = it.Leaf.Wal[1];
        log.GrowTo(log.NewestOffset + 1, _ => late);
    }

    [Test]
    public async Task A_deleted_amount_stays_deleted_beside_a_late_increase_of_a_silo_whose_clock_was_ahead(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode,
        [Values("one key", "range logged in 0", "range logged in 1")] string delete,
        [Values("before the delete", "after the delete", "after the next increase")] string lands,
        [Values("none", "older than the late one", "newer than the late one")] string next,
        [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: true, range: delete != "one key", rangeIn: delete.EndsWith('0') ? 0 : 1);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 2);
        await it.WriteAsync(it.Key, 4);
        var late = await LateIncreaseAsync(mode, TimeSpan.FromSeconds(30));
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (lands == "before the delete")
            Land(it, late);

        await it.DeleteAsync();
        Assert.That(it.Leaf.Grain.EntriesForTest[it.Key].Timestamp, Is.LessThan(late.Timestamp), "precondition: the increase is newer than the delete");
        if (lands == "after the delete")
            Land(it, late);
        if (next != "none")
        {
            HybridLogicalClock? ahead = next.StartsWith("newer") ? new() { WallClockTicks = DateTime.UtcNow.AddSeconds(60).Ticks } : null;
            using (ahead is { } stamp ? LatticeHlcOverrideContext.With(stamp) : null)
                await it.WriteAsync(it.Key, 1);
        }

        if (lands == "after the next increase")
            Land(it, late);
        int? open = next == "none" ? null : 1;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(open), "the open leaf");
        await it.PadAsync();

        var read = await ReadAfterAsync(it, how, it.Key);

        // The increase had begun before the delete, so it may count or not. Only the order in the key's own part of the log
        // says whether it came first, and a range delete can stand in another.
        var withLate = (open ?? 0) + LateAmount;
        if (delete != "one key")
            Assert.That(read, Is.EqualTo(open).Or.EqualTo(withLate));
        else
            Assert.That(read, Is.EqualTo(lands == "before the delete" ? open : withLate));
    }
}
