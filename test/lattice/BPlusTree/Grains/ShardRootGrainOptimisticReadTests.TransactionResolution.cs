using System.Reflection;
using Orleans.Concurrency;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The quiesce guard's transaction-resolution calls: an atomic-write saga's
/// split-forward closure, original-prepare-stamp read-back and terminal on each
/// shard it touched. As serial turns, one saga's calls queued behind every other
/// saga's on a shared shard root, and those four rounds were most of a saga's time
/// under multi-silo load. They interleave with one another and with writes, but stay
/// atomic against every serial turn (split, fold and resize transitions).
/// </summary>
public sealed partial class ShardRootGrainOptimisticReadTests
{
    private static readonly string[] TransactionResolutionMethods =
    [
        nameof(IShardRootGrain.GetSplitForwardTargetsAsync),
        nameof(IShardRootGrain.GetSplitForwardSlotsAsync),
        nameof(IShardRootGrain.GetOriginalPrepareStampsAsync),
        nameof(IShardRootGrain.AppendTxTerminalAsync),
    ];

    private static MethodInfo ShardRootMethod(string name) => ShardRootMethods(name)[0];

    private static MethodInfo[] ShardRootMethods(string name) =>
        [.. typeof(IShardRootGrain).GetMethods().Where(m => m.Name == name)];

    [TestCaseSource(nameof(TransactionResolutionMethods))]
    public void Saga_resolution_calls_interleave_and_are_classified_exclusive_of_serial_turns(string methodName)
    {
        // Orleans honours [AlwaysInterleave] on the interface only. Without it the
        // runtime runs the call as a non-reentrant request, one at a time per shard
        // root, and sagas sharing the shard queue behind one another again.
        Assert.Multiple(() =>
        {
            foreach (var method in ShardRootMethods(methodName)) AssertInterleaves(methodName, method);
        });
    }

    private static void AssertInterleaves(string methodName, MethodInfo method)
    {
        Assert.Multiple(() =>
        {
            Assert.That(method.IsDefined(typeof(AlwaysInterleaveAttribute), inherit: true), Is.True,
                $"{methodName} must interleave, or every saga waits for every other saga's call on the shard.");
            Assert.That(ShardRootGrain.ClassifyIncomingTurn(QuiesceCallContext(methodName, () => Task.CompletedTask, method).Request),
                Is.EqualTo(ShardRootGrain.IncomingTurnKind.TransactionResolution),
                $"{methodName} must stay atomic against split, fold and resize serial turns.");
        });
    }

    [Test]
    public async Task Transaction_resolutions_overlap_each_other_and_point_writes()
    {
        var (grain, _, _, _) = CreateGrain();
        var filter = (IIncomingGrainCallFilter)grain;
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pointWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var invoked = new List<string>();

        var first = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.AppendTxTerminalAsync), () => terminal.Task,
            ShardRootMethod(nameof(IShardRootGrain.AppendTxTerminalAsync))));
        var write = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.SetAsync), () => pointWrite.Task));
        var others = TransactionResolutionMethods
            .Select(name => filter.Invoke(QuiesceCallContext(name, () =>
            {
                invoked.Add(name);
                return Task.CompletedTask;
            }, ShardRootMethod(name))))
            .ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(invoked, Is.EquivalentTo(TransactionResolutionMethods),
                "No saga's resolution call waits for another's, or for a point write.");
            Assert.That(grain.TransactionResolutionsInFlight, Is.EqualTo(1));
            Assert.That(grain.InterleavedPointWritesInFlight, Is.EqualTo(1));
        });

        terminal.SetResult();
        pointWrite.SetResult();
        await Task.WhenAll(others.Append(first).Append(write));
        Assert.That(grain.TransactionResolutionsInFlight, Is.Zero);
    }

    [Test]
    public async Task Serial_turn_waits_for_in_flight_transaction_resolutions_to_drain()
    {
        var (grain, _, _, _) = CreateGrain();
        var filter = (IIncomingGrainCallFilter)grain;
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readBack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var serialInvoked = false;

        var t1 = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.AppendTxTerminalAsync), () => terminal.Task,
            ShardRootMethod(nameof(IShardRootGrain.AppendTxTerminalAsync))));
        var t2 = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.GetOriginalPrepareStampsAsync), () => readBack.Task,
            ShardRootMethod(nameof(IShardRootGrain.GetOriginalPrepareStampsAsync))));
        var serial = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.EnterRejectPhaseAsync), () =>
        {
            serialInvoked = true;
            return Task.CompletedTask;
        }));

        terminal.SetResult();
        await t1;
        Assert.That(serialInvoked, Is.False, "A split transition must not start part-way through a saga's read-back.");

        readBack.SetResult();
        await t2;
        await serial;
        Assert.That(serialInvoked, Is.True);
    }

    [Test]
    public async Task Transaction_resolution_waits_while_a_serial_turn_is_active()
    {
        var (grain, _, _, _) = CreateGrain();
        var filter = (IIncomingGrainCallFilter)grain;
        var serialBody = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<string>();

        var serial = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.CompleteSplitAsync), () =>
        {
            order.Add("split");
            return serialBody.Task;
        }));
        var resolutions = TransactionResolutionMethods
            .Select(name => filter.Invoke(QuiesceCallContext(name, () =>
            {
                order.Add(name);
                return Task.CompletedTask;
            }, ShardRootMethod(name))))
            .ToArray();

        Assert.That(order, Is.EqualTo(new[] { "split" }),
            "A terminal, read-back or closure read must not start inside a split, fold or resize transition.");

        serialBody.SetResult();
        await serial;
        await Task.WhenAll(resolutions);
        Assert.That(order.Skip(1), Is.EquivalentTo(TransactionResolutionMethods));
    }

    [Test]
    public async Task Faulted_transaction_resolution_still_releases_a_waiting_serial_turn()
    {
        var (grain, _, _, _) = CreateGrain();
        var filter = (IIncomingGrainCallFilter)grain;
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var serialInvoked = false;

        var call = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.AppendTxTerminalAsync), () => terminal.Task,
            ShardRootMethod(nameof(IShardRootGrain.AppendTxTerminalAsync))));
        var serial = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.EnterRejectPhaseAsync), () =>
        {
            serialInvoked = true;
            return Task.CompletedTask;
        }));

        terminal.SetException(new InvalidOperationException("leaf apply failed"));
        Assert.ThrowsAsync<InvalidOperationException>(() => call);
        await serial;

        Assert.That(serialInvoked, Is.True);
        Assert.That(grain.TransactionResolutionsInFlight, Is.Zero);
    }

    [Test]
    public async Task Deactivation_waits_for_an_in_flight_transaction_resolution_and_later_ones_still_run()
    {
        var (grain, _, _, _) = CreateGrain();
        var filter = (IIncomingGrainCallFilter)grain;
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterInvoked = false;

        var inFlight = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.AppendTxTerminalAsync), () => terminal.Task,
            ShardRootMethod(nameof(IShardRootGrain.AppendTxTerminalAsync))));
        var deactivate = filter.Invoke(QuiesceCallContext(
            nameof(IShardRootGrain.ForceDeactivateAsync), () => grain.ForceDeactivateAsync()));

        Assert.That(grain.DeactivationRequested, Is.False,
            "Deactivation must not be requested while a terminal's leaf fan-out still needs this activation.");

        terminal.SetResult();
        await inFlight;
        await deactivate;
        Assert.That(grain.DeactivationRequested, Is.True);

        // Unlike a point write it is never refused: its callers (sagas, replication
        // apply, split sweeps, the resize mirror) do not retry a deactivation refusal.
        await filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.AppendTxTerminalAsync), () =>
        {
            laterInvoked = true;
            return Task.CompletedTask;
        }, ShardRootMethod(nameof(IShardRootGrain.AppendTxTerminalAsync))));
        Assert.That(laterInvoked, Is.True);
    }

    [Test]
    public async Task Resolution_admitted_after_deactivation_was_requested_still_excludes_serial_turns_but_not_the_deactivation()
    {
        var (grain, _, _, _) = CreateGrain();
        var filter = (IIncomingGrainCallFilter)grain;
        var terminal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var serialInvoked = false;

        // An in-flight batch write defers the deactivation without excluding serial turns.
        var batchSlot = grain.BeginBatchWrite();
        await filter.Invoke(QuiesceCallContext(
            nameof(IShardRootGrain.ForceDeactivateAsync), () => grain.ForceDeactivateAsync()));
        Assert.That(grain.DeactivationRequested, Is.True);
        Assert.That(grain.DeactivationIssued, Is.False);

        var late = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.AppendTxTerminalAsync), () => terminal.Task,
            ShardRootMethod(nameof(IShardRootGrain.AppendTxTerminalAsync))));
        var serial = filter.Invoke(QuiesceCallContext(nameof(IShardRootGrain.CompleteSplitAsync), () =>
        {
            serialInvoked = true;
            return Task.CompletedTask;
        }));
        Assert.That(serialInvoked, Is.False,
            "The activation still serves calls until the deactivation is issued, so a split must not start inside a late terminal.");

        grain.EndBatchWrite(batchSlot);
        Assert.That(grain.DeactivationIssued, Is.True,
            "A terminal admitted after the request must not hold the deactivation, or a stream of them would hold it off.");

        terminal.SetResult();
        await late;
        await serial;
        Assert.That(serialInvoked, Is.True);
        Assert.That(grain.TransactionResolutionsInFlight, Is.Zero);
    }
}
