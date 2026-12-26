using NSubstitute;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>Issue #7095: a bulk append gives its leaves no parent until it attaches them.</summary>
    [Test]
    public async Task Leaf_that_the_tree_does_not_lead_to_never_divides_and_divides_once_it_is_attached(
        [Values("unreachable", "undecided", "no answer")] string answer, [Values] bool parentIsSet)
    {
        var attached = false;
        var leaf = await LeafOverItsLimitAsync(_ => EndsAt("m"), () => attached ? DescentVerdict.Reachable : answer switch
        {
            "unreachable" => DescentVerdict.Unreachable,
            "undecided" => DescentVerdict.Undecided,
            _ => throw new TimeoutException("no answer"),
        });

        for (var i = 0; i < 3; i++) await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(Divisions(leaf), Is.Zero);
        Assert.That(leaf.Stored, Is.Not.Null, "its snapshots are stored all the same");

        leaf.ShardRoot.ClearReceivedCalls();
        if (parentIsSet) await leaf.Grain.SetParentAsync(GrainId.Create("internal", "parent"));
        else attached = true;
        await leaf.Grain.CaptureSnapshotAsync();
        await leaf.Grain.CaptureSnapshotAsync();

        Assert.That(Divisions(leaf), Is.GreaterThan(0));
        await leaf.ShardRoot.Received(parentIsSet ? 0 : 1).GetDescentVerdictAsync(leaf.Id, "m");
    }
}
