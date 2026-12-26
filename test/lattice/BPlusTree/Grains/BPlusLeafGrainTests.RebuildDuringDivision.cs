using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6994. A division reads the rows it moves from the cache, after several calls to other
/// grains. A rebuild empties the cache, so it waits for the division, and an activation it has
/// emptied never divides.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly byte[] RebuildDivisionValue = DeferredWorkValue(new string('x', 512));

    [Test]
    public Task Rebuild_waits_for_a_division_and_reports_the_leafs_new_successor([Values] bool divisionOutlastsTheWait) => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await ActivateOneRowShortOfDividingAsync(divisionOutlastsTheWait ? TimeSpan.FromMilliseconds(100) : TimeSpan.FromSeconds(20));
        var (setUp, release) = HoldSiblingSetUp(leaf);
        var division = leaf.Grain.SetAsync(DeferredWorkKey(0, 9), RebuildDivisionValue);
        await setUp.WaitAsync(TimeSpan.FromSeconds(10));

        var rebuild = leaf.Grain.RebuildProjectionAndNextSiblingAsync();
        if (divisionOutlastsTheWait)
        {
            var refusal = await FaultOfAsync(rebuild.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(refusal is not null && ShardActivationRetry.IsRetryableSaturation(refusal), Is.True, "the tree's rebuild call retries it");
            Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(0)), Is.EqualTo(RebuildDivisionValue), "a refused rebuild changes nothing");
        }

        release.SetResult();
        var split = await division;
        var link = await (divisionOutlastsTheWait ? leaf.Grain.RebuildProjectionAndNextSiblingAsync() : rebuild);

        Assert.That(split, Is.Not.Null, "precondition: the leaf divided");
        Assert.That(
            (link.NextSibling, link.KeyRange.HighKeyExclusive),
            Is.EqualTo(((GrainId?)split!.NewSiblingId, split.PromotedKey)),
            "the shard's walk goes on from here, so it must not pass over the new sibling");
        var moved = leaf.Sibling.ReceivedCalls()
            .Where(call => call.GetMethodInfo().Name == nameof(IBPlusLeafGrain.MergeEntriesAsync))
            .SelectMany(call => ((Dictionary<string, LwwValue<byte[]>>)call.GetArguments()[0]!).Keys);
        Assert.That(moved, Is.Not.Empty, "it moved its rows");
    });

    /// <summary>
    /// The rebuilt activation lives on for the calls that already run on it. The cache then holds
    /// what an overlapping drive put back, or nothing at all when a division is to be resumed.
    /// </summary>
    [Test]
    public Task Rebuilt_activation_neither_starts_nor_resumes_a_division([Values] bool resumes) => OneTurnAtATimeAsync(async () =>
    {
        var leaf = await ActivateOneRowShortOfDividingAsync();
        if (resumes)
        {
            leaf.Sibling.InitializeSiblingAsync(Arg.Any<SiblingInitialization>()).Returns(Task.FromException(new IOException("the sibling's silo is gone")));
            Assert.That(await FaultOfAsync(leaf.Grain.SetAsync(DeferredWorkKey(0, 9), RebuildDivisionValue)), Is.InstanceOf<IOException>());
            leaf.Sibling.InitializeSiblingAsync(Arg.Any<SiblingInitialization>()).Returns(Task.CompletedTask);
        }

        await leaf.Grain.RebuildProjectionFromWalAsync();
        leaf.Sibling.ClearReceivedCalls();
        for (var i = 0; i < (resumes ? 1 : 8); i++)
            await leaf.Grain.SetAsync(DeferredWorkKey(1, i), RebuildDivisionValue);

        Assert.That(leaf.Sibling.ReceivedCalls().Select(call => call.GetMethodInfo().Name), Has.None.EqualTo(nameof(IBPlusLeafGrain.InitializeSiblingAsync)));
        Assert.That(leaf.Row.HighKeyExclusive, Is.Null, "the leaf still owns its whole range");
    });

    /// <summary>Awaits the call: a throw assertion blocks the one turn the leaf needs to go on.</summary>
    private static async Task<Exception?> FaultOfAsync(Task call)
    {
        try
        {
            await call;
            return null;
        }
        catch (Exception fault)
        {
            return fault;
        }
    }

    private static async Task<DeferredWorkLeaf> ActivateOneRowShortOfDividingAsync(TimeSpan? waitBudget = null)
    {
        var leaf = new DeferredWorkLeaf { MaxLeafBytes = 2400, WritesLog = true, LogHasBegun = true, WaitBudget = waitBudget ?? LatticeOptions.DefaultLeafReplayBarrierWaitBudget };
        await leaf.ActivateAsync();
        for (var i = 0; i < 4; i++)
            Assert.That(await leaf.Grain.SetAsync(DeferredWorkKey(0, i), RebuildDivisionValue), Is.Null, "precondition");
        return leaf;
    }

    private static (Task SetUp, TaskCompletionSource Release) HoldSiblingSetUp(DeferredWorkLeaf leaf)
    {
        var setUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        leaf.Sibling.InitializeSiblingAsync(Arg.Any<SiblingInitialization>()).Returns(_ =>
        {
            setUp.TrySetResult();
            return release.Task;
        });
        return (setUp.Task, release);
    }
}
