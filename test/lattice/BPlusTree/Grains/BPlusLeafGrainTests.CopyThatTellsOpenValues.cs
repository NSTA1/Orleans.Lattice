using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A copied row says which batches are open that write its key or delete it, and what each leaves of it (issue #7131). The letters are those of <c>CopyBesideBatchesAsync</c>. In all orders the key
/// holds 8 first, p is a batch that adds 2, X one that writes 4 or deletes the key, and a adds 1. The coordinator reads a page at g, and it arrives at the next &gt;.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>Both batches are decided before the sweep, or before the copy's leaf stores a snapshot (T). The 8 does not count again, whoever opens.</summary>
    [Test]
    public Task What_a_decided_batch_replaced_does_not_come_back_in_the_copy(
        [Values("Xupqc|g>ef", "Xupqc|g>fe", "Xupqc|g>!ef", "Xupqc|g>e!f", "Xcpq|aguTef>", "Xcpq|aguT>ef", "cpqX|gaTuf>e", "Xacpq|guTef>", "pcXu|qfe", "pcXu|qef", "pcXu|g>qe", "pcXu|qe", "pXuc|qe", "pXuc|qef")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>A page and a write that the source passes on cross, and a page comes twice. The end comes before, between and after them.</summary>
    [Test]
    public Task What_a_copy_says_of_an_open_value_counts_only_for_the_row_that_is_there(
        [Values("Xc|ga>uf", "Xc|g>auf", "Xc|ag>uf", "Xc|guf>", "Xc|gau>f", "Xc|gauf>", "Xac|g>uf", "Xac|guf>", "Xac|g>g>uf", "Xac|g>ag>uf", "Xac|gag>uf", "Xac|g>g>auf", "Xac|g>ugf>", "Xac|g>guf>",
            "pXc|gaq>euf", "pXc|gqe>auf", "pXac|qeg>uf", "pXac|gqe>uf", "pXac|g>qeuf", "Xapc|gqe>uf", "Xapc|g>ufqe")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// The sweep does not bring a value that a newer row is over, so the new shard knows of it from the row alone. It ends before the page comes, after the last one, after an opening, and after a snapshot (T).
    /// </summary>
    [Test]
    public Task A_batch_that_only_a_copied_row_names_ends_in_the_copy(
        [Values("Xac|g>uf", "Xac|gu>f", "Xac|guf>", "Xac|g>!uf", "Xac|g>u!f", "Xac|g>Tuf", "Xac|g>T!uf", "Xac|g>uTf", "Xac|g>T!u!f", "Xac|g>aTuf", "Xac|g>T!auf")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// The batch ends while the page is on its way, and the leaf opens before the page comes. So it has only the log to say that the end was here.
    /// </summary>
    [Test]
    public Task A_page_that_comes_after_an_end_and_an_opening_does_not_bring_back_what_the_batch_replaced(
        [Values("Xac|guf!>", "Xc|guf!>", "Xc|gauf!>", "pXac|guf!>", "Xacpq|guef!>", "Xacpq|guf!e>", "Xac|gu!f!>")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// The key was deleted (d) while the value was open, and an increase (p) was made on that. A copy brings no deleted key, so the new shard hears of the delete from the increase alone. The value was replaced: only the 2 counts.
    /// </summary>
    [Test]
    public Task An_open_change_says_in_the_copy_which_delete_it_was_made_on(
        [Values("Xdpc|g>qeuf", "Xdpc|g>ufqe", "Xdpc|gqe>uf", "Xdpc|gqeuf>", "Xdpqc|g>euf", "Xdpqc|g>ufe", "Xdpc|g>qTeuf", "Xdpc|g>qeT!uf", "Xdpc|g>T!qe!uf")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, expected: 2);

    /// <summary>
    /// An older change (p) ends on a value (w: 16) that was written over a newer open batch, and goes when that ends. The end names no key, as a resized tree tells it to the shards that its slots have moved to since.
    /// </summary>
    [Test]
    public Task An_end_that_names_no_key_takes_the_older_change_out_of_the_copy(
        [Values("pXwc|g>qeuf", "pXwc|g>qe!uf", "pXwc|g>qeT!uf")] string order, [Values] bool isDelete, [Values] bool isResize) =>
        ReadsAsTheSourceAsync(order, isDelete, isResize, endsBringValues: false, expected: 16);

    /// <summary>
    /// The batch is over for all, and the copy's leaf has forgotten that: its log was trimmed (T), and it has opened. Then a page comes that was read before. The key can be read, and the next copy does not hand the batch on.
    /// </summary>
    [Test]
    public Task A_batch_that_is_over_is_not_handed_on_by_the_next_copy(
        [Values("aXc|g>gbT!>", "aXc|ag>gbT!>", "Xac|g>gbT!>", "Xac|gb!>", "Xac|g>gufT!>", "Xac|gb>")] string order, [Values] bool isDelete, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, tellsAll: false);
        Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(await AmountAsync(from, "m11k")));

        var leaf = to.LeafOf((await to.Root.GetLeafIdForKeyAsync("m11k"))!.Value).Grain;
        var (row, page) = ((await leaf.GetLiveRawEntriesAndNextSiblingAsync()).Entries.Find(static row => row.Key == "m11k"), (await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 64)], 64)).Delta);

        Assert.That((row.OpenReplacements, page.OpenReplacements), Is.EqualTo(((BatchOpenElsewhere[]?)null, (Dictionary<string, BatchOpenElsewhere[]>?)null)));
    });

    /// <summary>A side that is on an older build says nothing of the open values, or does not read it. What the stamps can tell is right as it was.</summary>
    [Test]
    public Task An_older_build_on_either_side_leaves_the_copy_to_the_stamps(
        [Values("Xc|g>uf", "Xc|guf>", "Xcuf|g>", "Xufc|g>", "Xcu|g>f", "pXc|g>qeuf", "pqeXc|g>uf", "Xufpc|g>qe")] string order, [Values("source", "target")] string old,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, old == "target" ? [LatticeEventConstants.CopyOpenReplacementsRequestContextKey] : null, isSourceOld: old == "source");

    /// <summary>
    /// The batch has ended in the copy, and its leaf has opened while the move is on (!). Then the key is deleted where it comes from (d). The row that the end left there is no newer write of the copy's own.
    /// </summary>
    [Test]
    public Task A_key_that_is_deleted_after_a_batch_has_ended_does_not_come_back_in_the_copy(
        [Values("Xca|uf!dg>", "cXa|uf!g>d", "cXa|guf!>d", "cXa|guf!d>", "Xca|guf!>d", "cXa|g>uf!d", "cXa|uf!dg>g>", "Xca|g>uf!dg>", "cXa|g>uf!dg>g>")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, isGone: true);

    /// <summary>
    /// The same value is written before and after the batch's prepare, and a page that was read between the two comes after the second. It says that the batch replaces the first, which is not the row that is here.
    /// </summary>
    [Test]
    public Task A_page_of_the_older_of_two_equal_writes_says_nothing_of_the_newer(
        [Values("cwX|gw>uf", "cwX|gwu>f", "cwX|gw>g>uf", "cwX|gwg>uf", "cw|Xgw>uf", "wcX|gw>uf", "caX|ga>uf", "caX|gau>f", "caX|ga>g>uf", "ca|Xga>uf", "acX|ga>uf")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, expected: order.Contains('w') ? 16 : null);

    private static Task ReadsAsTheSourceAsync(string order, bool isDelete, bool isResize, string[]? leftOut = null, bool isSourceOld = false, bool endsBringValues = true, long? expected = null, bool isGone = false) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, leftOut: leftOut, tellsAll: false, isSourceOld: isSourceOld, endsBringValues: endsBringValues);
        var written = order.IndexOf('X');
        var added = (order.IndexOf('p') > written ? 2 : 0) + (order[written..].Contains('a') ? 1 : 0); // the same amount of the same writer, however often
        expected ??= isGone || (isDelete && added == 0) ? null : (isDelete ? 0 : 4) + added;
        for (var i = 0; i < 3; i++)
        {
            Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((expected, expected)), $"after {i} openings");
            Crash(from, to);
        }
    });
}
