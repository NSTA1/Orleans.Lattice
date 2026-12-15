using System.Reflection;
using Orleans.Concurrency;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The reshard status reads are interleaved, so an administrator's status read
/// is not held behind a phase turn such as a shrink's serial consolidation
/// calls (issue 6757), and answer from the state as last persisted.
/// </summary>
public partial class TreeReshardGrainTests
{
    [TestCase(nameof(ITreeReshardGrain.GetProgressAsync))]
    [TestCase(nameof(ITreeReshardGrain.IsIdleAsync))]
    public void Status_read_is_interleaved(string method)
    {
        var info = typeof(ITreeReshardGrain).GetMethod(method)!;

        Assert.That(info.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
            "a status read must not queue behind an in-flight reshard phase");
    }

    [Test]
    public async Task An_interleaved_status_read_does_not_report_a_reshard_whose_intent_write_is_still_pending()
    {
        var (grain, state, _, _) = CreateGrain(physicalShardCount: 2);
        Assert.That(await grain.IsIdleAsync(), Is.True, "precondition: no reshard in flight");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        state.BeforeWrite = async () => { entered.TrySetResult(); await release.Task; };
        state.ThrowOnWrite = new InvalidOperationException("storage unavailable");

        var starting = grain.ReshardAsync(6);
        await entered.Task;

        Assert.That(state.State.InProgress, Is.True, "precondition: the intent is applied in memory");
        var idleWhileHeld = await grain.IsIdleAsync();
        var progressWhileHeld = await grain.GetProgressAsync();

        release.SetResult();
        Assert.ThrowsAsync<InvalidOperationException>(() => starting);

        Assert.Multiple(() =>
        {
            Assert.That(idleWhileHeld, Is.True, "an intent that may still be rolled back must not be reported");
            Assert.That(progressWhileHeld, Is.EqualTo(new ReshardProgress(false, 0, 0)));
            Assert.That(state.State.InProgress, Is.False, "the write failed and the intent was reverted");
        });
    }

    [Test]
    public async Task An_interleaved_status_read_reports_a_reshard_once_its_intent_write_succeeds()
    {
        var (grain, _, _, _) = CreateGrain(physicalShardCount: 2);
        Assert.That(await grain.IsIdleAsync(), Is.True, "precondition: no reshard in flight");

        await grain.ReshardAsync(6);
        var idle = await grain.IsIdleAsync();
        var progress = await grain.GetProgressAsync();

        Assert.Multiple(() =>
        {
            Assert.That(idle, Is.False);
            Assert.That(progress, Is.EqualTo(new ReshardProgress(true, 6, 2)));
        });
    }
}
