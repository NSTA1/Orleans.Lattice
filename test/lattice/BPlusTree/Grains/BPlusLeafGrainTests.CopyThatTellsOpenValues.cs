using Orleans.Lattice.BPlusTree;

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

    /// <summary>A side that is on an older build says nothing of the open values, or does not read it. What the stamps can tell is right as it was.</summary>
    [Test]
    public Task An_older_build_on_either_side_leaves_the_copy_to_the_stamps(
        [Values("Xc|g>uf", "Xc|guf>", "Xcuf|g>", "Xufc|g>", "Xcu|g>f", "pXc|g>qeuf", "pqeXc|g>uf", "Xufpc|g>qe")] string order, [Values("source", "target")] string old,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, old == "target" ? [LatticeEventConstants.CopyOpenReplacementsRequestContextKey] : null, isSourceOld: old == "source");

    private static Task ReadsAsTheSourceAsync(string order, bool isDelete, bool isResize, string[]? leftOut = null, bool isSourceOld = false) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, leftOut: leftOut, tellsAll: false, isSourceOld: isSourceOld);
        var written = order.IndexOf('X');
        var added = (order.IndexOf('p') > written ? 2 : 0) + (order[written..].Contains('a') ? 1 : 0); // the same amount of the same writer, however often
        long? expected = isDelete && added == 0 ? null : (isDelete ? 0 : 4) + added;
        for (var i = 0; i < 3; i++)
        {
            Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((expected, expected)), $"after {i} openings");
            Crash(from, to);
        }
    });
}
