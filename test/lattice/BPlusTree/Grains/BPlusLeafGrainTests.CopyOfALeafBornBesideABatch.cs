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
        // A change that was decided (q) before the write is replaced by it, as on a leaf that has not divided. One decided after it is added.
        int? expected = order.Contains('w') ? order[0] == 'p' && order.IndexOf('w') < order.IndexOf('q') ? 18 : 16 : order.Contains('d') ? null : order[0] switch { 'v' => 5, 'r' => 1, _ => 11 };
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

    /// <summary>
    /// The leaf opens between the batch's decision and its end, or the batch deletes a key that never existed. Then all that the leaf still knows of it is the stamp of its prepare, and no more that it
    /// was a value or a delete. A name with a stamp is never that of a change, and the copy must not say so.
    /// </summary>
    [Test]
    public Task A_key_can_be_read_after_a_copy_of_a_leaf_that_knows_only_the_stamp_of_a_batchs_prepare(
        [Values("vHdu!f!c!|!g!>", "vHwu!f!c!|!g!>", "vHwu!fc!|!g!>", "rHwu!f!c!|!g!>", "vHwu!fc|g>", "vHw!uf!c!|!g!>", "vHwu!!f!c!|!g!>", "rHuwf!c!|!g!>")] string order, [Values] bool startsEmpty) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, maxLeafKeys: 6, storesRowsLate: true, startsEmpty: startsEmpty);
        await StaysAsync(from, to, "m11k", order.Contains('w') ? 16 : startsEmpty ? 4 : null, opens: true);
    });

    /// <summary>
    /// A change of an older batch (p) and the delete or value of a newer one (X) are open when the new shard's leaf divides, and the newer one ends first, so the change never counts. The leaf then reads
    /// its log anew and stores a snapshot (T). The snapshot has to say which of the two removes the other's change: an opening that knew only their names refused the key, and then added the change.
    /// </summary>
    [Test]
    public Task An_older_change_stays_removed_if_the_leaf_reads_its_log_anew_after_a_division(
        [Values("pc|g>wXqhuTe", "pc|g>wXqhuTef", "pc|g>wXqhuT", "pc|g>wXhquTe", "pc|g>dXqhuTe")] string order, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, maxLeafKeys: 6);
        await StaysAsync(from, to, "m11k", isDelete ? null : 4, opens: true);
    });

    /// <summary>
    /// A value or delete (X) is open while the key is deleted and copied, and is decided. The new shard's leaf has divided (h), and then reads its log anew (t): the copied row's record names every batch that was open where it
    /// was logged, and says of this one what it replaces. Taken for a change that has not come, it hid the key until the next opening.
    /// </summary>
    [Test]
    public Task A_key_can_be_read_after_the_leaf_has_read_its_log_anew_beside_a_decided_value(
        [Values("XpHdc|g>hquet", "XpHdc|g>huqet", "XpHdc|g>hqeut", "XpHdc|g>hquetf", "XpHdc|g>hqetuf")] string order, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, maxLeafKeys: 6);
        await StaysAsync(from, to, "m11k", 2, opens: true, isTrimmed: true);
    });

    /// <summary>
    /// The new shard's leaf has divided (h) since the sweep told it of the batch, and the key was written, so the end brings no value for it and only says that the key was left out. The leaf that has the key
    /// now has to hear that.
    /// </summary>
    [Test]
    public Task An_end_that_only_leaves_a_key_out_reaches_the_leaf_that_has_the_key_since_a_division(
        [Values("vHwc|hg>uTf", "rHwc|hg>uTf", "vHwc|hg>Tuf", "vHwc|g>huTf", "vwc|g>huf")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, maxLeafKeys: 6);
        await StaysAsync(from, to, "m11k", 16, opens: true);
    });

    /// <summary>
    /// The shard has given the key's slot away when the batch ends. An opening passes over what the end logs for the key, and its snapshot claims to have read it. So the end is not confirmed before the witness
    /// is stored: if the slot comes back, nothing else says that the batch is over. As long as the shard has the slot the record is enough, and the end makes no call for it.
    /// </summary>
    [Test]
    public Task An_end_stores_the_witness_of_a_key_whose_slot_is_away([Values("vHc|g>", "rHc|g>", "pHc|g>")] string order, [Values] bool isAway) => OneTurnAtATimeAsync(async () =>
    {
        StoryBatch? batch = null;
        var (from, _) = await CopyBesideBatchesAsync(order, "m11k", isResize: false, maxLeafKeys: 6, storesRowsLate: true, whenDone: open => batch = open[order[0] == 'p' ? 'q' : 'u']);
        var home = from.LeafOf((await from.Root.GetLeafIdForKeyAsync("m11k"))!.Value);
        if (isAway)
            await home.Grain.MarkSlotsMovedAwayAsync([.. Enumerable.Range(0, 64)], 64);
        await from.DecideAsync(batch!, committed: true);

        await from.EndAsync(batch!, logs: true);

        Assert.That(home.Witnesses.GetValueOrDefault(batch!.Id)?.Contains("m11k") == true, Is.EqualTo(isAway));
    });

    /// <summary>
    /// The new shard's leaf divides (h) beside a change that was passed on to it. The new leaf has never read that prepare: it stands in the log below its birth. A delete or plain write there has to say all the same
    /// that it came after it. A backup reads the whole log, and brought the deleted amount back. The last letter deletes the key on the new shard (D) or writes 16 (W), and without an e the end comes after that.
    /// </summary>
    [Test]
    public Task A_backup_does_not_bring_back_a_change_that_was_removed_on_a_leaf_born_beside_it(
        [Values("pc|g>hqeD", "pc|hg>qeD", "pch|g>qeD", "pc|g>hqD", "pc|g>hqeW", "pc|hg>qeW", "pch|g>qeW")] string story, [Values] bool startsEmpty) => EachWayAsync(async isResize =>
    {
        StoryBatch? batch = null;
        var (order, isWritten) = (story[..^1], story[^1] == 'W');
        var (_, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, maxLeafKeys: 6, startsEmpty: startsEmpty, whenDone: open => batch = open['q']);

        if (isWritten)
            await to.Root.SetAsync("m11k", GCounterState(("r16", 16)));
        else
            await to.Root.DeleteAsync("m11k");
        if (!order.EndsWith('e'))
            await to.EndAsync(batch!, logs: true);

        long? expected = isWritten ? 16 : null;
        Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(expected), "the leaf");
        Assert.That(FoldOf(to.Wal, "m11k", clusterId: "here") is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : (long?)null, Is.EqualTo(expected), "a backup");
        Crash(to);
        Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(expected), "the leaf after an opening");
    });
}
