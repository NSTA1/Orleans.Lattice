using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class LatticeGrainTests
{
    // --- Compaction reminder registration tests ---

    private static ITombstoneCompactionGrain SetupCompactionGrain(IGrainFactory factory, string treeId)
    {
        var compaction = Substitute.For<ITombstoneCompactionGrain>();
        factory.GetGrain<ITombstoneCompactionGrain>(treeId, Arg.Any<string>())
            .Returns(compaction);
        return compaction;
    }

    [Test]
    public async Task SetAsync_CallsEnsureReminderAsync()
    {
        const string treeId = "compaction-set";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);

        await grain.SetAsync("k1", [1, 2, 3]);

        await compaction.Received(1).EnsureReminderAsync();
    }

    [Test]
    public async Task DeleteAsync_CallsEnsureReminderAsync()
    {
        const string treeId = "compaction-delete";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);

        await grain.DeleteAsync("k1");

        await compaction.Received(1).EnsureReminderAsync();
    }

    [Test]
    public async Task GetAsync_DoesNotCallEnsureReminderAsync()
    {
        const string treeId = "compaction-get";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);

        await grain.GetAsync("k1");

        await compaction.DidNotReceive().EnsureReminderAsync();
    }

    [Test]
    public async Task SetAsync_WhenCompactionDisabled_DoesNotCallEnsureReminderAsync()
    {
        const string treeId = "compaction-disabled";
        var (grain, factory) = CreateGrain(treeId, new LatticeOptions
        {
            TombstoneGracePeriod = Timeout.InfiniteTimeSpan
        });
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);

        await grain.SetAsync("k1", [1, 2, 3]);

        await compaction.DidNotReceive().EnsureReminderAsync();
    }

    [Test]
    public async Task SetAsync_SecondCall_DoesNotCallEnsureReminderAgain()
    {
        const string treeId = "compaction-dedup";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);

        await grain.SetAsync("k1", [1]);
        await grain.SetAsync("k2", [2]);

        await compaction.Received(1).EnsureReminderAsync();
    }

    // --- #6562: the compaction-reminder bootstrap must not gate the write ---

    private static readonly TimeSpan NonBlockingCeiling = TimeSpan.FromSeconds(10);

    [Test]
    public async Task SetAsync_completes_while_compaction_reminder_ensure_never_completes()
    {
        const string treeId = "compaction-stalled-set";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        compaction.EnsureReminderAsync().Returns(_ => stalled.Task);

        var call = grain.SetAsync("k1", [1]);

        var settled = await Task.WhenAny(call, Task.Delay(NonBlockingCeiling));
        Assert.That(settled, Is.SameAs(call),
            "A stalled compaction-grain activation must not hold the caller's write (#6562).");
        await call;

        stalled.SetResult();
    }

    [Test]
    public async Task DeleteAsync_completes_while_compaction_reminder_ensure_never_completes()
    {
        const string treeId = "compaction-stalled-delete";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        compaction.EnsureReminderAsync().Returns(_ => stalled.Task);

        var call = grain.DeleteAsync("k1");

        var settled = await Task.WhenAny(call, Task.Delay(NonBlockingCeiling));
        Assert.That(settled, Is.SameAs(call),
            "A stalled compaction-grain activation must not hold the caller's delete (#6562).");
        await call;

        stalled.SetResult();
    }

    [Test]
    public async Task SetAsync_succeeds_when_compaction_reminder_ensure_fails_and_next_write_retries()
    {
        const string treeId = "compaction-failed-ensure";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);
        compaction.EnsureReminderAsync()
            .Returns(_ => Task.FromException(new TimeoutException("compaction grain stalled")));

        await grain.SetAsync("k1", [1]);
        await grain.SetAsync("k2", [2]);

        await compaction.Received(2).EnsureReminderAsync();
    }

    [Test]
    public async Task SetAsync_does_not_issue_a_second_ensure_while_one_is_in_flight()
    {
        const string treeId = "compaction-in-flight";
        var (grain, factory) = CreateGrain(treeId);
        SetupShardRoot(factory);
        var compaction = SetupCompactionGrain(factory, treeId);
        var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        compaction.EnsureReminderAsync().Returns(_ => stalled.Task);

        await grain.SetAsync("k1", [1]);
        await grain.SetAsync("k2", [2]);

        await compaction.Received(1).EnsureReminderAsync();
        stalled.SetResult();
    }
}
