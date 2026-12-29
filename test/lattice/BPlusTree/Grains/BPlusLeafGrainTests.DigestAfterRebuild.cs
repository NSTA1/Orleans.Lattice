using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A rebuild empties a leaf and closes it. The parent keeps the digest of the rows that the leaf had, and is told once the leaf has read them again (issue #7039).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The leaf still owes its parent a digest when it is rebuilt: nobody has written since it got that parent, or since the last report was lost. All its
    /// rows are in its snapshot, so the next opening changes none, and nothing but the rebuild says that a report is due.
    /// </summary>
    [Test]
    public async Task A_rebuilt_leaf_tells_its_parent_its_rows_and_never_that_it_has_none(
        [Values("nothing", "the report after it got its parent", "the report of a row")] string owes, [Values] bool closesInOrder, [Values] bool isInSnapshot)
    {
        var reports = new List<ChildDigestSnapshot>();
        var isLost = false;
        var parent = Substitute.For<IBPlusInternalGrain>();
        parent.OnChildDigestPublishedAsync(Arg.Any<GrainId>(), Arg.Any<ChildDigestSnapshot>()).Returns(call =>
        {
            if (isLost)
                return Task.FromException(new TimeoutException("the report is lost"));
            reports.Add(call.ArgAt<ChildDigestSnapshot>(1));
            return Task.CompletedTask;
        });
        var leaf = new DeferredWorkLeaf
        {
            WritesLog = true, Timers = [], OnSave = _ => isInSnapshot ? LeafSnapshotSaveOutcome.Kept : LeafSnapshotSaveOutcome.Declined,
            Connect = (factory, _) => factory.GetGrain<IBPlusInternalGrain>(Arg.Any<GrainId>()).Returns(parent),
        };
        await leaf.ActivateAsync();
        await leaf.Grain.SetParentAsync(LeafTestParentId);
        for (var i = 0; i < 4; i++)
            await leaf.Grain.SetAsync($"k-{i}", [1]);
        isLost = owes == "the report of a row";
        if (isLost)
            await leaf.Grain.SetAsync("k-4", [1]);
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await RunTimersAsync();
        isLost = false;
        if (owes == "the report after it got its parent")
        {
            await leaf.Grain.SetParentAsync(GrainId.Create("internal", "another"));
            reports.Add(await leaf.Grain.GetChildDigestSnapshotAsync());
        }

        var held = await leaf.Grain.GetChildDigestSnapshotAsync();
        var before = reports.Count;

        await leaf.Grain.RebuildProjectionFromWalAsync();
        await RunTimersAsync();
        if (closesInOrder)
            await ((IGrainBase)leaf.Grain).OnDeactivateAsync(new DeactivationReason(DeactivationReasonCode.ApplicationRequested, "rebuilt"), CancellationToken.None);
        leaf.Crash();
        Assert.That(reports.Skip(before), Is.Empty, "the leaf has no rows to speak of until it has read them again");

        leaf.Timers.Clear();
        await leaf.ActivateAsync();
        await RunTimersAsync();

        Assert.That(await leaf.Grain.GetAsync("k-3"), Is.Not.Null);
        Assert.That((reports[^1].EntryCount, Convert.ToHexString(reports[^1].Hash!)), Is.EqualTo((held.EntryCount, Convert.ToHexString(held.Hash!))));

        Task RunTimersAsync() => RunOneShotTimersAsync(leaf);
    }

    /// <summary>
    /// The rebuilt leaf has no row left: its snapshot is empty, and the log is trimmed. The parent hears that, but only from the opening that has looked.
    /// The row is the one that v10.6.0 leaves behind after a rebuild, too.
    /// </summary>
    [Test]
    public async Task A_rebuilt_leaf_without_rows_tells_its_parent_so_once_it_has_looked([Values] bool isRebuilt)
    {
        var reports = new List<ChildDigestSnapshot>();
        var parent = Substitute.For<IBPlusInternalGrain>();
        parent.OnChildDigestPublishedAsync(Arg.Any<GrainId>(), Arg.Do<ChildDigestSnapshot>(reports.Add)).Returns(Task.CompletedTask);
        var leaf = new DeferredWorkLeaf { Timers = [], Connect = (factory, _) => factory.GetGrain<IBPlusInternalGrain>(Arg.Any<GrainId>()).Returns(parent) };
        leaf.EditRow(row =>
        {
            row.ParentId = LeafTestParentId;
            row.ProjectionCheckpointOffset = isRebuilt ? -1 : 0;
            row.ProjectionCheckpointOffsetsByPartition = isRebuilt ? null : [0, 0];
        });

        await leaf.ActivateAsync();
        await RunOneShotTimersAsync(leaf);

        Assert.That(reports.Select(static report => report.EntryCount), Is.EqualTo(isRebuilt ? new[] { 0L } : []), "an ordinary opening that finds nothing new says nothing");
    }

    private static async Task RunOneShotTimersAsync(DeferredWorkLeaf leaf)
    {
        foreach (var timer in leaf.Timers!.Where(static timer => timer.Options.Period == Timeout.InfiniteTimeSpan).ToArray())
            await timer.Turn(CancellationToken.None);
    }
}
