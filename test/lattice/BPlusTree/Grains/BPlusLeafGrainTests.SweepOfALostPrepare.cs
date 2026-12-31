using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch writes a key or deletes it and is open, and somebody writes the key directly after that. The batch has lost, so its prepare did not travel with a move or a resize. If a change that is
/// older than the batch is open on the key too, the batch still removes that change when it ends. The new shard has to know it then (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// An older batch increases by 2 (p), a newer one writes 4 or deletes the key (X), then the key is written (w: 16), increased (a: 1) or deleted (d). The move has begun, and asks for the open prepares after that. The ends come
    /// before the page of rows is read, while it is on its way, and after it. In the last five the batch is decided before the move asks for its prepare.
    /// </summary>
    [Test]
    public Task A_batch_that_lost_to_a_write_still_removes_an_older_change_in_the_copy(
        [Values("pXcw|gqeuf>", "pXcw|gqe>uf", "pXcw|g>qeuf", "pXcw|g>ufqe", "pXcw|guf>qe", "pXcw|quefg>", "pXcw|g>!qeuf", "pXcw|gqe>!uf", "pXcw|g>quef",
            "pXca|gqeuf>", "pXca|g>qeuf", "pXca|g>ufqe", "pXca|gqe>uf", "pXcd|gqeuf>", "pXcd|g>qeuf",
            "pXcuw|g>qef", "pXcuw|g>qg>ef", "pXcuw|gq>ef", "pXcwu|g>qef", "pXcwu|g>qg>fe")] string order,
        [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize);
        await StaysAsync(from, to, "m11k", order.Contains('w') ? 16 : order.Contains('d') ? null : isDelete ? 1 : 5, opens: true);
    });

    /// <summary>The newer batch is aborted (b), and the older change stays.</summary>
    [Test]
    public Task An_older_change_stays_in_the_copy_if_the_batch_that_would_remove_it_is_aborted(
        [Values("pXcw|gqeb>", "pXcw|gqe>b", "pXcw|g>qeb", "pXcw|g>bqe", "pXcw|gb>qe", "pXcw|bqeg>", "pXcw|g>!bqe", "pXcw|g>b!qe")] string order,
        [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize);
        await StaysAsync(from, to, "m11k", 18, opens: true);
    });

    /// <summary>The batch is aborted while the page is on its way. The row stays as it is.</summary>
    [Test]
    public Task A_row_that_arrives_after_the_batch_on_it_was_aborted_is_taken_as_it_is(
        [Values("Xc|gb>", "cX|gb>", "Xc|g>b", "Xca|gb>", "cXa|gb>", "Xc|gb>!", "cXa|g>b", "Xca|gb!>", "Xac|gb>", "Xac|gb>!", "Xac|g>b", "Xaac|gb>", "Xac|bg>", "pcXqe|gb>", "pcX|qegb>", "pcX|qgeb>", "pcX|qegb>!", "cpXqe|gb>", "cpX|qegb>")] string order, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", order.Contains('a') ? 9 : order.Contains('p') ? 10 : 8, opens: true);
    });
}
