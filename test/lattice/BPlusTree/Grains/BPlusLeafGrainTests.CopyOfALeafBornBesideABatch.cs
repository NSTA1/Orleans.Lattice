using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf is born while a batch is open on its key, and knows the batch by name. The key is written directly before the batch ends, so the end leaves nothing in the row: only the stored witness says that
/// it is over. If the leaf opens again and its rows are copied, it must not name the batch as open. In the new shard no read of the key would go through any more (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The batch writes 4 (v), deletes (r) or adds 2 (p), and the leaf divides (H: the key goes to the new leaf, I: it stays). Then the key is written (w: 16), increased (a: 1) or deleted (d), and all
    /// shards open again (!) before or after the batch's end, and between the steps of the copy. W: so much later that the registry has forgotten the batch, and the witness is gone.
    /// </summary>
    [Test]
    public Task A_key_can_be_read_after_a_copy_of_a_leaf_that_was_born_beside_a_batch(
        [Values("vHuwf!c!|!g!>", "vHwuf!c!|!g!>", "vIuwf!c!|!g!>", "vH!uwf!c!|!g!>", "vHuw!f!c!|!g!>", "vHuwfc!|!g!>", "vHuwf!cw!|!g!>", "vHuwf!c!|!W!g!>", "vHuwf!W!c!|!g!>", "vHuwf!c|g>", "vHuwfc|g>",
            "rHuwf!c!|!g!>", "rHwuf!c!|!g!>", "pHqwe!c!|!g!>", "pHwqe!c!|!g!>", "vHuaf!c!|!g!>", "rHuaf!c!|!g!>", "pHqae!c!|!g!>", "pHaqe!c!|!g!>", "vHudf!c!|!g!>", "rHduf!c!|!g!>", "pHqde!c!|!g!>")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, maxLeafKeys: 6, storesRowsLate: true);
        int? expected = order.Contains('w') ? order[0] == 'p' ? 18 : 16 : order.Contains('d') ? null : order[0] switch { 'v' => 5, 'r' => 1, _ => 11 };
        await StaysAsync(from, to, "m11k", expected, opens: true);
    });

    /// <summary>
    /// The leaf asks its store for the witness once when its rows are copied, not once for each page, and an opening does not ask. If the store does not answer, the page fails and names nothing.
    /// The next try asks again.
    /// </summary>
    [Test]
    public Task A_leaf_that_was_born_beside_a_batch_asks_once_for_the_witness_when_its_rows_are_copied([Values(0, 1)] int failures, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, _) = await CopyBesideBatchesAsync("vHuwfc", "m11k", isResize: true, maxLeafKeys: 6, storesRowsLate: true);
        var home = from.LeafOf((await from.Root.GetLeafIdForKeyAsync("m11k"))!.Value);
        // The first opening finds the batch's end in the log, but the snapshot that it stores names the batch.
        Crash(from);
        await home.ActivateAsync();
        Crash(from);
        var before = home.WitnessLoads;
        home.WitnessLoadsThatFail = before + failures;
        await home.ActivateAsync();
        Assert.That(home.WitnessLoads, Is.EqualTo(before), "an opening");

        for (var i = 0; i < failures; i++)
            Assert.That(ReadPageAsync, Throws.InstanceOf<TimeoutException>());
        for (var page = 0; page < 3; page++)
            Assert.That((await ReadPageAsync())!.Contains("m11k") ? "named" : "nothing", Is.EqualTo("nothing"), $"page {page}");
        Assert.That(home.WitnessLoads, Is.EqualTo(before + failures + 1));

        // The keys that the page names an open batch for.
        async Task<string[]> ReadPageAsync() => isResize
            ? [.. (await home.Grain.GetLiveRawEntriesAndNextSiblingAsync()).Entries.Where(static row => row.OpenChanges is { Length: > 0 }).Select(static row => row.Key)]
            : [.. ((await home.Grain.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 64)], 64)).Delta.OpenChanges ?? []).Where(static named => named.Value is { Length: > 0 }).Select(static named => named.Key)];
    });
}
