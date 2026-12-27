using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7154: a tree-write step of an atomic action sends its batch to a coordinator of its own.
/// When the step failed, the action took that for proof that nothing was written. But the batch can
/// have been committed with only the answer lost, or be committed later by its coordinator's
/// reminder. The action said that everything was undone, and the value stayed or came back.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class AtomicActionFaultedStepIntegrationTests
{
    private const byte Old = 7;
    private const byte Written = 1;
    private const byte Newer = 9;
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(25);

    private TestCluster _cluster = null!;

    /// <summary>What goes wrong with the step's batch.</summary>
    public enum Fault
    {
        /// <summary>The log refuses the batch; nothing of it is written, and it stays open.</summary>
        Refused,

        /// <summary>The log has the batch, but reports a storage fault; the batch stays open.</summary>
        OutcomeUnknown,

        /// <summary>The batch is committed, but the action never gets the answer.</summary>
        AnswerLost,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => Faults.Clear();

    [Test]
    public async Task An_undone_step_leaves_nothing_and_is_not_written_later([Values] Fault fault)
    {
        var id = $"undone-{fault}";
        var tree = await CreateAsync(id);
        Inject(id, fault);

        var outcome = await Action(id).ExecuteAsync(Plan(id)).WaitAsync(Patience);

        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        Assert.That(outcome.FailedStepIndex, Is.EqualTo(1));
        await AssertValuesAsync(tree, Old, "once the action says that it is undone");
        await tree.SetAsync("late", [Newer]);
        await RemindAsync(Batch(id));
        await RemindAsync(Batch(id));
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Newer), "after the batch's reminder");
    }

    [Test]
    public async Task A_batch_its_reminder_commits_before_the_action_asks_is_undone(
        [Values(Fault.Refused, Fault.OutcomeUnknown)] Fault fault)
    {
        var id = $"reminded-{fault}";
        var tree = await CreateAsync(id);
        Inject(id, fault);
        Faults.RemindBeforeCall[BatchKey(id)] = 2;

        var outcome = await Action(id).ExecuteAsync(Plan(id)).WaitAsync(Patience);

        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        await AssertValuesAsync(tree, Old, "the committed batch was undone");
    }

    [Test]
    public async Task An_action_that_stops_before_it_knows_goes_on_after_it_opens_again([Values] Fault fault)
    {
        var id = $"stopped-{fault}";
        var tree = await CreateAsync(id);
        Inject(id, fault);
        Faults.LoseAnswers[BatchKey(id)] = fault == Fault.AnswerLost ? 100 : 101;
        Faults.SkipLosses[BatchKey(id)] = fault == Fault.AnswerLost ? 0 : 1;

        Assert.ThrowsAsync<TimeoutException>(() => Action(id).ExecuteAsync(Plan(id)).WaitAsync(Patience));
        Assert.That(await Action(id).TryGetOutcomeAsync(), Is.Null, "it must not say undone while it does not know");

        Faults.Clear();
        await _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        await Action(id).AsReference<IRemindable>().ReceiveReminder("atomic-action-keepalive", default).WaitAsync(Patience);

        Assert.That((await Action(id).TryGetOutcomeAsync())?.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        await AssertValuesAsync(tree, Old, "after the action went on");
        await RemindAsync(Batch(id));
        await AssertValuesAsync(tree, Old, "after the batch's reminder");
    }

    [Test]
    public async Task An_error_from_before_the_coordinator_looked_is_no_proof()
    {
        // The batch was committed and has ended. The next calls fail before the coordinator has
        // read its stored result, so they say nothing about the batch.
        const string Id = "not-a-verdict";
        var tree = await CreateAsync(Id);
        Inject(Id, Fault.AnswerLost);
        Faults.FailLaterCalls[BatchKey(Id)] = new(
        [
            new LatticeSaturatedException("busy", Id, LatticeSaturationSource.WalAdmission),
            new InvalidOperationException("The stored state could not be read."),
            new OperationCanceledException("The silo is stopping."),
        ]);

        var outcome = await Action(Id).ExecuteAsync(Plan(Id)).WaitAsync(Patience);

        Assert.That(Faults.FailLaterCalls[BatchKey(Id)], Is.Empty, "all three were met");
        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        await AssertValuesAsync(tree, Old, "the committed batch was undone");
    }

    [Test]
    public async Task A_batch_that_fails_before_it_starts_still_ends_the_action()
    {
        // As when the tree is deleted after the action has read the old values.
        const string Id = "fails-before-start";
        var tree = await CreateAsync(Id);
        Faults.NeverPrepares[BatchKey(Id)] = 1;

        var outcome = await Action(Id).ExecuteAsync(Plan(Id)).WaitAsync(Patience);

        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        await AssertValuesAsync(tree, Old, "nothing was sent");
    }

    [Test]
    public async Task A_step_whose_batch_can_never_start_still_ends_the_action()
    {
        const string Id = "never-starts";
        var tree = await CreateAsync(Id);
        var plan = new AtomicActionPlanBuilder()
            .TreeWrite(Id, write => write.Upsert("first", [Written]))
            .TreeWrite(Id, write => write.Upsert("late", [Written]).Upsert("late", [Written]))
            .Build();

        var outcome = await Action(Id).ExecuteAsync(plan).WaitAsync(Patience);

        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        await AssertValuesAsync(tree, Old, "a key twice in one batch is an error of the caller");
    }

    [Test]
    public async Task An_undoing_batch_the_log_refuses_is_not_written_after_the_action_gave_up()
    {
        const string Id = "undoing-refused";
        var tree = await CreateAsync(Id);
        Faults.Writes[(Id, "late")] = (Fault.Refused, 1);
        Faults.Writes[(Id, "first")] = (Fault.Refused, 2, Old);

        Assert.ThrowsAsync<CompensationFailedException>(() => Action(Id).ExecuteAsync(Plan(Id)).WaitAsync(Patience));

        // The operator puts it right by hand.
        await tree.SetAsync("first", [Newer]);
        await RemindAsync(Undoing(Id));
        await RemindAsync(Undoing(Id));
        Assert.That((await tree.GetAsync("first"))![0], Is.EqualTo(Newer));
    }

    [Test]
    public async Task An_undoing_batch_whose_answers_were_lost_counts_as_done()
    {
        const string Id = "undoing-answer-lost";
        var tree = await CreateAsync(Id);
        Faults.Writes[(Id, "late")] = (Fault.Refused, 1);
        Faults.LoseAnswers[$"{Id}/op-{Id}::aa::0::comp"] = 2;

        var outcome = await Action(Id).ExecuteAsync(Plan(Id)).WaitAsync(Patience);

        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        await AssertValuesAsync(tree, Old, "both steps");
    }

    [Test]
    public async Task A_deleted_tree_does_not_keep_the_other_steps_from_being_undone(
        [Values(Fault.Refused, Fault.OutcomeUnknown)] Fault fault, [Values] bool purged)
    {
        // Until Clear, the coordinator passes the shard's refusal on, as a v10.6.0 silo does.
        var id = $"deleted-{fault}-{purged}";
        var (other, plan) = await CreateTwoTreesAsync(id);
        Inject(id, fault);
        Faults.LoseAnswers[BatchKey(id)] = 1;
        Faults.FailLaterCalls[BatchKey(id)] = new(Enumerable.Range(0, 100).Select(static _ => DeletedTree()));
        Assert.ThrowsAsync<InvalidOperationException>(() => Action(id).ExecuteAsync(plan).WaitAsync(Patience));
        Assert.That(await Action(id).TryGetOutcomeAsync(), Is.Null, "a refusal is no verdict");
        Assert.That((await other.GetAsync("first"))![0], Is.EqualTo(Written));

        Faults.Clear();
        await _cluster.Client.GetGrain<ILattice>(id).DeleteTreeAsync();
        if (purged) await _cluster.Client.GetGrain<ILattice>(id).PurgeTreeAsync();
        await RemindActionAsync(id);

        Assert.That((await Action(id).TryGetOutcomeAsync())?.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        Assert.That((await other.GetAsync("first"))![0], Is.EqualTo(Old));
    }

    [Test]
    public async Task A_tree_deleted_while_its_step_runs_does_not_keep_the_other_steps_from_being_undone([Values] bool prepared)
    {
        var id = $"deleted-meanwhile-{prepared}";
        var (other, plan) = await CreateTwoTreesAsync(id);
        Faults.Before[prepared ? (id, "write") : (BatchKey(id), "batch")] = () => _cluster.Client.GetGrain<ILattice>(id).DeleteTreeAsync();

        var outcome = await Action(id).ExecuteAsync(plan).WaitAsync(Patience);

        Assert.That(Faults.Before, Is.Empty, "the tree was deleted");
        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        Assert.That((await other.GetAsync("first"))![0], Is.EqualTo(Old));
    }

    [Test]
    public async Task A_batch_rolled_back_on_a_deleted_tree_is_not_written_once_the_tree_is_back(
        [Values(Fault.Refused, Fault.OutcomeUnknown)] Fault fault)
    {
        var id = $"recovered-{fault}";
        var (_, plan) = await CreateTwoTreesAsync(id);
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        Inject(id, fault);
        Faults.Before[(BatchKey(id), "verdict")] = () => tree.DeleteTreeAsync();
        var outcome = await Action(id).ExecuteAsync(plan).WaitAsync(Patience);
        Assert.That(Faults.Before, Is.Empty, "the tree was deleted");
        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));

        await tree.RecoverTreeAsync();
        for (var i = 0; i < 2; i++)
        {
            var late = Assert.ThrowsAsync<InvalidOperationException>(() => Batch(id).ExecuteAsync(id, [new("late", [Written])]).WaitAsync(Patience));
            Assert.That(late!.Message, Does.Contain(AtomicWriteGrain.RolledBackVerdict));
            await RemindAsync(Batch(id));
            Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Old));
        }

        Assert.That(await Batch(id).IsCompleteAsync(), "the shards of the recovered tree were told");
        await tree.SetAsync("late", [Newer]);
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Newer));
    }

    [Test]
    public async Task An_action_ends_when_the_tree_of_a_committed_step_was_deleted([Values] bool shardsWereTold)
    {
        // The step was written, so it counts as done, and a deleted tree cannot be undone. As for
        // any step whose undoing fails, the action stops there and names the step.
        var id = $"committed-{shardsWereTold}";
        var (other, plan) = await CreateTwoTreesAsync(id);
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        Faults.Before[shardsWereTold ? (BatchKey(id), "verdict") : (id, "commit")] = () => tree.DeleteTreeAsync();
        if (shardsWereTold) Inject(id, Fault.AnswerLost);

        var failed = Assert.ThrowsAsync<CompensationFailedException>(() => Action(id).ExecuteAsync(plan).WaitAsync(Patience));

        Assert.That(Faults.Before, Is.Empty, "the tree was deleted");
        Assert.That(failed!.StepIndex, Is.EqualTo(1));
        Assert.That((await Action(id).TryGetOutcomeAsync())?.Status, Is.EqualTo(AtomicActionStatus.CompensationFailed));
        Assert.That((await other.GetAsync("first"))![0], Is.EqualTo(Written), "steps before it are left to the operator");

        await tree.RecoverTreeAsync();
        await RemindAsync(Batch(id));
        await RemindAsync(_cluster.Client.GetGrain<IAtomicWriteGrain>($"{BatchKey(id)}::comp"));
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Written), "the undoing was given up for good");
    }

    [Test]
    public async Task A_step_undone_before_its_shards_were_told_of_the_commit_stays_undone([Values(1, 2, 5)] int refusals)
    {
        // The coordinator answers from the stored decision, so the action can write the old value
        // back while the shards have yet to hear of the commit. They hear of it afterwards.
        var id = $"told-late-{refusals}";
        var (other, plan) = await CreateTwoTreesAsync(id);
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        Faults.LoseAnswers[BatchKey(id)] = 1;
        Faults.RefuseEnds[id] = refusals;

        var outcome = await Action(id).ExecuteAsync(plan).WaitAsync(Patience);

        Assert.That(Faults.RefuseEnds[id], Is.LessThan(refusals), "a shard refused to be told");
        Assert.That(outcome.Status, Is.EqualTo(AtomicActionStatus.Compensated));
        Assert.That((await other.GetAsync("first"))![0], Is.EqualTo(Old));
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Old));

        Faults.Clear();
        await RemindAsync(Batch(id));
        Assert.That(await Batch(id).IsCompleteAsync(), "the shards were told");
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Old));
        await tree.SetAsync("late", [Newer]);
        await RemindAsync(Batch(id));
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(Newer));
    }

    [Test]
    public async Task A_caller_that_wants_the_batch_written_still_gets_the_refusal_of_a_deleted_tree()
    {
        const string Id = "ordinary-caller";
        var (_, plan) = await CreateTwoTreesAsync(Id);
        Faults.Before[(Id, "write")] = () => _cluster.Client.GetGrain<ILattice>(Id).DeleteTreeAsync();
        await Action(Id).ExecuteAsync(plan).WaitAsync(Patience);

        var refusal = Assert.ThrowsAsync<InvalidOperationException>(() => Batch(Id).ExecuteAsync(Id, [new("late", [Written])]).WaitAsync(Patience));

        Assert.That(refusal!.Message, Is.EqualTo(DeletedTree().Message));
    }

    private static InvalidOperationException DeletedTree() => new("This tree has been deleted and is no longer accessible.");

    private Task RemindActionAsync(string id) =>
        Action(id).AsReference<IRemindable>().ReceiveReminder("atomic-action-keepalive", default).WaitAsync(Patience);

    /// <summary>The action's first step writes to another tree than the second, which is named by <paramref name="id"/>.</summary>
    private async Task<(ILattice Other, AtomicActionPlan Plan)> CreateTwoTreesAsync(string id)
    {
        await CreateAsync(id);
        var other = await CreateAsync($"{id}-other");
        return (other, new AtomicActionPlanBuilder()
            .TreeWrite($"{id}-other", write => write.Upsert("first", [Written]))
            .TreeWrite(id, write => write.Upsert("late", [Written]))
            .Build());
    }

    private static void Inject(string id, Fault fault)
    {
        if (fault == Fault.AnswerLost) Faults.LoseAnswers[BatchKey(id)] = 1;
        else Faults.Writes[(id, "late")] = (fault, 1);
    }

    private static string BatchKey(string id) => $"{id}/op-{id}::aa::1";

    private IAtomicWriteGrain Batch(string id) => _cluster.Client.GetGrain<IAtomicWriteGrain>(BatchKey(id));

    private IAtomicWriteGrain Undoing(string id) => _cluster.Client.GetGrain<IAtomicWriteGrain>($"{id}/op-{id}::aa::0::comp");

    private IAtomicActionGrain Action(string id) => _cluster.Client.GetGrain<IAtomicActionGrain>($"op-{id}");

    private static AtomicActionPlan Plan(string id) => new AtomicActionPlanBuilder()
        .TreeWrite(id, write => write.Upsert("first", [Written]))
        .TreeWrite(id, write => write.Upsert("late", [Written]))
        .Build();

    /// <summary>Does what the reminder service does a minute after the call.</summary>
    private static Task RemindAsync(IAtomicWriteGrain batch) =>
        batch.AsReference<IRemindable>().ReceiveReminder(Faults.Keepalive, default).WaitAsync(Patience);

    private static async Task AssertValuesAsync(ILattice tree, byte expected, string when)
    {
        Assert.That((await tree.GetAsync("first"))![0], Is.EqualTo(expected), $"first, {when}");
        Assert.That((await tree.GetAsync("late"))![0], Is.EqualTo(expected), $"late, {when}");
    }

    private async Task<ILattice> CreateAsync(string id)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.Client.GetGrain<ILattice>(id);
        await tree.SetAsync("first", [Old]);
        await tree.SetAsync("late", [Old]);
        return tree;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(options => options.WalPartitions = 1);
            siloBuilder.AddLatticeAtomicAction(_ => { });
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IIncomingGrainCallFilter, Faults>();
        }
    }

    /// <summary>Injects the faults. Static because the silo runs in this process.</summary>
    private sealed class Faults : IIncomingGrainCallFilter
    {
        public const string Keepalive = "atomic-write-keepalive";

        /// <summary>The next batch writes of a key that fail; the value picks the action's write or its undoing.</summary>
        public static readonly ConcurrentDictionary<(string Tree, string Key), WriteFault> Writes = new();

        /// <summary>
        /// What happens once just before a tree's "write" is sent, a batch's first call ("batch") or
        /// second ("verdict"), or a tree's commit is stored ("commit"). It is waited for.
        /// </summary>
        public static readonly ConcurrentDictionary<(string Key, string Call), Func<Task>> Before = new();

        /// <summary>How many times a tree's shards refuse to be told how a batch ended.</summary>
        public static readonly ConcurrentDictionary<string, int> RefuseEnds = new();

        /// <summary>How many answers of a batch's coordinator are lost.</summary>
        public static readonly ConcurrentDictionary<string, int> LoseAnswers = new();

        /// <summary>How many answers arrive before the first is lost.</summary>
        public static readonly ConcurrentDictionary<string, int> SkipLosses = new();

        /// <summary>The call of a batch's coordinator which its reminder comes just before.</summary>
        public static readonly ConcurrentDictionary<string, int> RemindBeforeCall = new();

        /// <summary>The errors of the calls after the first, raised before the coordinator sees them.</summary>
        public static readonly ConcurrentDictionary<string, ConcurrentQueue<Exception>> FailLaterCalls = new();

        /// <summary>The coordinators that cannot start their batch, whatever is wrong with it.</summary>
        public static readonly ConcurrentDictionary<string, int> NeverPrepares = new();

        public static void Clear()
        {
            Before.Clear();
            RefuseEnds.Clear();
            FailLaterCalls.Clear();
            NeverPrepares.Clear();
            Writes.Clear();
            LoseAnswers.Clear();
            SkipLosses.Clear();
            RemindBeforeCall.Clear();
        }

        public async Task Invoke(IIncomingGrainCallContext context)
        {
            await RunBeforeAsync(context);
            if (context.Grain is ShardRootGrain && context.MethodName == nameof(IShardRootGrain.AppendTxTerminalAsync)
                && Take(RefuseEnds, context.TargetId.Key.ToString()!.Split('/')[0]) > 0)
            {
                throw new LatticeSaturatedException("refused", "tree", LatticeSaturationSource.WalAdmission);
            }

            if (context.Grain is AtomicWriteGrain && context.MethodName == nameof(IAtomicWriteGrain.ExecuteAsync))
            {
                await CoordinatorAsync(context);
            }
            else if (context.Grain is ShardRootGrain
                && context.MethodName is nameof(IShardRootGrain.SetManyAsync) or nameof(IShardRootGrain.SetManyPreparedAsync))
            {
                await ShardAsync(context);
            }
            else
            {
                await context.Invoke();
            }
        }

        private static async Task RunBeforeAsync(IIncomingGrainCallContext context)
        {
            var key = context.TargetId.Key.ToString()!;
            var call = context.Grain switch
            {
                LatticeGrain when context.MethodName.StartsWith("SetMany", StringComparison.Ordinal) => "write",
                AtomicWriteGrain when context.MethodName == nameof(IAtomicWriteGrain.ExecuteAsync) => RequestContext.Get(LatticeEventConstants.SagaDecisionDeadlineRequestContextKey) is 1L ? "verdict" : "batch",
                TxRegistryGrain when context.MethodName == nameof(ITxRegistryGrain.MarkCommittedAsync) => "commit",
                _ => null,
            };
            if (call is null) return;
            if (call == "commit") key = Before.Keys.FirstOrDefault(k => k.Call == call && key.EndsWith(k.Key, StringComparison.Ordinal)).Key ?? key;
            if (Before.TryRemove((key, call), out var before)) await before();
        }

        private static async Task CoordinatorAsync(IIncomingGrainCallContext context)
        {
            var key = context.TargetId.Key.ToString()!;
            if (!LoseAnswers.TryGetValue(key, out var toLose) || toLose == 0)
            {
                if (FailLaterCalls.TryGetValue(key, out var errors) && errors.TryDequeue(out var error)) throw error;
            }

            if (NeverPrepares.ContainsKey(key)
                && ((List<KeyValuePair<string, byte[]>>)context.Request.GetArgument(1)!).Count == 1)
            {
                throw new InvalidOperationException("The tree was deleted.");
            }

            if (Take(RemindBeforeCall, key) == 1)
            {
                await ((IRemindable)context.Grain).ReceiveReminder(Keepalive, default);
            }

            try
            {
                await context.Invoke();
            }
            finally
            {
                if (Take(SkipLosses, key) == 0 && Take(LoseAnswers, key) > 0)
                {
                    throw new TimeoutException("The answer was lost.");
                }
            }
        }

        private static async Task ShardAsync(IIncomingGrainCallContext context)
        {
            var tree = context.TargetId.Key.ToString()!.Split('/')[0];
            var entry = ((List<KeyValuePair<string, byte[]>>)context.Request.GetArgument(0)!)[0];
            if (!Writes.TryGetValue((tree, entry.Key), out var fault) || fault.Times == 0 || entry.Value[0] != fault.Value)
            {
                await context.Invoke();
                return;
            }

            Writes[(tree, entry.Key)] = fault with { Times = fault.Times - 1 };
            if (fault.Kind == Fault.OutcomeUnknown)
            {
                await context.Invoke();
                throw new LatticeSaturatedException("storage fault", tree, LatticeSaturationSource.WalStorageFault);
            }

            throw new LatticeSaturatedException("refused", tree, LatticeSaturationSource.WalAdmission);
        }

        /// <summary>What was left before this call, which takes one.</summary>
        private static int Take(ConcurrentDictionary<string, int> left, string key)
        {
            if (!left.TryGetValue(key, out var count) || count == 0) return 0;
            left[key] = count - 1;
            return count;
        }
    }

    private readonly record struct WriteFault(Fault Kind, int Times, byte Value = Written)
    {
        public static implicit operator WriteFault((Fault Kind, int Times) fault) => new(fault.Kind, fault.Times);

        public static implicit operator WriteFault((Fault Kind, int Times, byte Value) fault) => new(fault.Kind, fault.Times, fault.Value);
    }
}
