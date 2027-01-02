using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides while batches are open, and a copy of the tree is made afterwards. The prepares are still on the old leaf, and what was deleted since is
/// known only to the new one. The copy gets no deletes, so the old leaf must not hand it what they removed (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The steps are those of <see cref="CopyBesideBatchesAsync"/>: the counter holds 8, p a batch adds 2 (q decided, e ended), r another deletes the key and v writes the
    /// plain value 4 (u, f), H the leaf divides and the key moves, ! all leaves open again, d a caller deletes.
    /// </summary>
    [Test]
    // The delete's prepare is on the old leaf, or the new one has it alone.
    [TestCase("prHuqf|g>", null)]
    [TestCase("prHuf|g>q", null)]
    [TestCase("pHqruf|g>", null)]
    [TestCase("pHruf|g>q", null)]
    // All leaves have read their logs again.
    [TestCase("pruH!qf|g>", null)]
    [TestCase("prHuf!q|g>", null)]
    [TestCase("pHruf!|g>q", null)]
    // A batch's plain value, and a change alone, under a caller's delete.
    [TestCase("vHd!u|g>", null)]
    [TestCase("vHd|g>u", null)]
    [TestCase("pHa!qd|g>", null)]
    // The end is told later too.
    [TestCase("prHuqf|g>e", null)]
    [TestCase("pHruf|g>qe", null)]
    // What came after the delete stays: the change was prepared later, or a caller's delete found the batch open.
    [TestCase("rpHuqf|g>e", 2)]
    [TestCase("rpHuf!q|g>e", 2)]
    [TestCase("rHpuf|g>qe", 2)]
    [TestCase("pHdq|g>e", 2)]
    [TestCase("pHd!|g>qe", 2)]
    [TestCase("pHd|g>qe", 2)]
    public Task A_copy_does_not_get_what_a_delete_removed_after_the_leaf_divided(string order, int? expected) => OneTurnAtATimeAsync(async () =>
    {
        foreach (var isResize in new[] { true, false })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, maxLeafKeys: 8);
            await StaysAsync(from, to, "m11k", expected, opens: true);
        }
    });

    /// <summary>The key has moved twice, so the leaf that is asked passes the question on.</summary>
    [Test]
    public Task A_copy_does_not_get_what_a_delete_removed_two_leaves_on([Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(opensAgain ? "pHHruf!|g>q" : "pHHruf|g>q", "m11k", isResize: true, maxLeafKeys: 8);
        await StaysAsync(from, to, "m11k", null, opens: true);
    });
}
