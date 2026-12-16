using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Unit coverage for <see cref="LatticeCrossTreeReceiverGrain"/>, the
/// receiver-side cross-tree visibility barrier. Drives the wait-set gate
/// against synthesized per-tree terminals so the all-or-nothing flip, frozen
/// wait-set validation, partial-replication scoping, abort verdict, and
/// idempotent redelivery paths are exercised without a silo.
/// </summary>
[TestFixture]
public partial class LatticeCrossTreeReceiverGrainTests
{
    private const string Origin = "cluster-a";
    private const string OperationId = "xop-recv-1";

    private static (LatticeCrossTreeReceiverGrain grain, FakePersistentState<CrossTreeReceiverState> state) CreateGrain(
        FakePersistentState<CrossTreeReceiverState>? existingState = null,
        IReadOnlyDictionary<string, string>? clusterIds = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("cross-tree-receiver", LatticeCrossTreeReceiverGrain.ComputeKey(Origin, OperationId)));

        var reminderRegistry = Substitute.For<IReminderRegistry>();
        reminderRegistry.GetReminder(Arg.Any<GrainId>(), Arg.Any<string>())
            .Returns(Task.FromResult<IGrainReminder?>(Substitute.For<IGrainReminder>()));

        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.CurrentValue.Returns(new LatticeOptions());

        var state = existingState ?? new FakePersistentState<CrossTreeReceiverState>();

        // Mirrors the core default resolver (uniform empty cluster id) unless a
        // test deliberately configures divergence.
        var clusterIdResolver = Substitute.For<ILatticeOriginClusterIdResolver>();
        clusterIdResolver.Resolve(Arg.Any<string>()).Returns(call =>
            clusterIds is not null && clusterIds.TryGetValue(call.Arg<string>(), out var id)
                ? id
                : string.Empty);

        var grain = new LatticeCrossTreeReceiverGrain(
            context, reminderRegistry, optionsMonitor, clusterIdResolver,
            new LoggerFactory().CreateLogger<LatticeCrossTreeReceiverGrain>(), state);
        return (grain, state);
    }

    private static CrossTreeReceiverTerminal Terminal(
        string treeId, bool committed, IReadOnlyList<string> waitSet, params int[] shards) => new()
    {
        OriginClusterId = Origin,
        OperationId = OperationId,
        TreeId = treeId,
        TransactionId = Guid.NewGuid(),
        Committed = committed,
        WaitSet = waitSet,
        ObservedSourceShards = shards.Length == 0 ? new[] { 1 } : shards,
        TerminalHlc = HybridLogicalClock.Zero,
    };

    // Mirrors Azure Table storage's key restriction: the Partition/Row key and
    // the request URL both reject the control chars 0x00-0x1F. The old key
    // encoding joined its two halves with the ASCII Unit Separator (0x1F), so
    // the receiver grain failed to activate (HTTP 400 "Invalid URL") on a real
    // Azure deployment - invisible to CI because in-memory storage has no such
    // restriction. A full key-restricted storage fake would need a TestCluster
    // (the fake persistent state does not see the grain key), which is
    // disproportionate to the invariant under test; the load-bearing property
    // is that ComputeKey never emits a control char, asserted directly below.
    private static bool ContainsControlChar(string value)
    {
        foreach (var c in value)
        {
            if (c <= '\u001f') return true;
        }
        return false;
    }

    [Test]
    public void ComputeKey_produces_a_key_free_of_control_characters()
    {
        // The live failure used exactly these shapes: a hyphenated cluster id
        // and a hyphenated operation id.
        var key = LatticeCrossTreeReceiverGrain.ComputeKey("latticeref2-eus2", "op-xtree-1");

        Assert.That(ContainsControlChar(key), Is.False,
            "the receiver grain key is carried into an Azure Table request URL and key columns, which reject control chars 0x00-0x1F");
        // NOTE: an ordinal check via the char overload - NUnit's Does.Not.Contain
        // (and String.Contains(string) under a culture-sensitive comparer) treats
        // the Unit Separator as an ignorable character, so it would match any
        // string; the char overload is ordinal and reports the truth.
        Assert.That(key.Contains('\u001f'), Is.False,
            "the key must not embed the ASCII Unit Separator that broke activation on Azure Table storage");
    }

    [Test]
    public void ComputeKey_is_unambiguous_across_tricky_boundary_inputs()
    {
        // The length prefix must keep the two halves distinguishable even when
        // the split point is ambiguous under a naive concatenation: here
        // ("a", "bc") and ("ab", "c") would both concatenate to "abc", and the
        // underscore separator itself appears inside a half.
        var pairs = new[]
        {
            ("a", "bc"),
            ("ab", "c"),
            ("a_b", "c"),
            ("a", "_bc"),
            ("1_x", "y"),
            ("1", "_xy"),
        };

        var keys = pairs
            .Select(p => LatticeCrossTreeReceiverGrain.ComputeKey(p.Item1, p.Item2))
            .ToList();

        Assert.That(keys.Distinct(StringComparer.Ordinal).Count(), Is.EqualTo(pairs.Length),
            "distinct (originClusterId, operationId) pairs must map to distinct keys regardless of the characters in either half");
    }

    [Test]
    public void ComputeKey_is_deterministic()
    {
        // The key is derived independently on every region and must match, so
        // the encoding must be a pure function of its two inputs.
        var first = LatticeCrossTreeReceiverGrain.ComputeKey("latticeref2-eus2", "op-xtree-1");
        var second = LatticeCrossTreeReceiverGrain.ComputeKey("latticeref2-eus2", "op-xtree-1");

        Assert.That(second, Is.EqualTo(first));
    }

    [Test]
    public void ComputeKey_rejects_empty_halves()
    {
        Assert.That(() => LatticeCrossTreeReceiverGrain.ComputeKey("", "op"), Throws.ArgumentException);
        Assert.That(() => LatticeCrossTreeReceiverGrain.ComputeKey("cluster", ""), Throws.ArgumentException);
    }

    [Test]
    public async Task NotifyTerminalAsync_first_of_two_trees_is_in_flight()
    {
        var (grain, _) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };

        var decision = await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));

        Assert.That(decision.Decided, Is.False, "barrier must stay pending until every wait-set tree arrives");
        Assert.That(decision.TreesToFinalize, Is.Empty);
        Assert.That(await grain.GetDecisionAsync(), Is.EqualTo(TxStatus.InFlight));
    }

    [Test]
    public async Task NotifyTerminalAsync_completes_when_every_tree_arrives_committed()
    {
        var (grain, _) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };

        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));
        var decision = await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, waitSet));

        Assert.That(decision.Decided, Is.True);
        Assert.That(decision.Committed, Is.True);
        Assert.That(decision.TreesToFinalize.Select(t => t.TreeId),
            Is.EquivalentTo(new[] { "orders", "inventory" }));
        Assert.That(await grain.GetDecisionAsync(), Is.EqualTo(TxStatus.Committed));
    }

    [Test]
    public async Task NotifyTerminalAsync_any_abort_makes_the_global_verdict_aborted()
    {
        var (grain, _) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };

        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));
        var decision = await grain.NotifyTerminalAsync(Terminal("inventory", committed: false, waitSet));

        Assert.That(decision.Decided, Is.True);
        Assert.That(decision.Committed, Is.False, "any participating tree's abort aborts the whole cross-tree batch");
        Assert.That(await grain.GetDecisionAsync(), Is.EqualTo(TxStatus.Aborted));
    }

    [Test]
    public async Task NotifyTerminalAsync_single_tree_wait_set_completes_on_first_terminal()
    {
        // Partial replication: only one participant tree is replicated here, so
        // the wait set is a singleton and the barrier flips on the first
        // terminal - the cross-tree batch is still valid on the present subset.
        var (grain, _) = CreateGrain();
        var waitSet = new[] { "orders" };

        var decision = await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));

        Assert.That(decision.Decided, Is.True);
        Assert.That(decision.Committed, Is.True);
        Assert.That(decision.TreesToFinalize.Single().TreeId, Is.EqualTo("orders"));
    }

    [Test]
    public async Task NotifyTerminalAsync_keeps_the_frozen_wait_set_when_a_later_terminal_carries_a_shrunk_one()
    {
        // Issue #4692: tree 'orders' stopped being replicated here between the
        // two terminals, so 'inventory' arrives with a wait set of one. The
        // frozen wait set stands, and 'orders' has already arrived.
        var (grain, state) = CreateGrain();
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, new[] { "orders", "inventory" }));

        var decision = await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, new[] { "inventory" }));

        Assert.Multiple(() =>
        {
            Assert.That(decision.Decided, Is.True, "a drifted wait set must not fail the terminal on every retry");
            Assert.That(decision.Committed, Is.True);
            Assert.That(decision.TreesToFinalize.Select(t => t.TreeId), Is.EquivalentTo(new[] { "orders", "inventory" }));
            Assert.That(state.State.WaitSet, Is.EqualTo(new[] { "inventory", "orders" }), "the frozen wait set is never recomputed");
        });
    }

    [Test]
    public async Task NotifyTerminalAsync_keeps_the_frozen_wait_set_when_a_later_terminal_carries_a_grown_one()
    {
        var (grain, state) = CreateGrain();
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, new[] { "orders", "inventory" }));

        var decision = await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, new[] { "orders", "inventory", "ledger" }));

        Assert.Multiple(() =>
        {
            Assert.That(decision.Decided, Is.True, "a tree named only by a recomputed wait set is never waited for");
            Assert.That(state.State.WaitSet, Is.EqualTo(new[] { "inventory", "orders" }));
        });
    }

    [Test]
    public async Task NotifyTerminalAsync_admits_a_tree_that_joined_after_the_freeze_and_waits_for_the_rest()
    {
        // 'ledger' became replicated here after the wait set froze. Its own
        // arrival joins it; the barrier still waits for 'inventory'.
        var (grain, state) = CreateGrain();
        var frozen = new[] { "orders", "inventory" };
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, frozen));

        var joined = await grain.NotifyTerminalAsync(Terminal("ledger", committed: true, new[] { "orders", "inventory", "ledger" }));
        var completed = await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, frozen));

        Assert.Multiple(() =>
        {
            Assert.That(joined.Decided, Is.False, "the joining tree adds nothing to wait for but does not complete the barrier");
            Assert.That(completed.Decided, Is.True);
            Assert.That(completed.TreesToFinalize.Select(t => t.TreeId), Is.EquivalentTo(new[] { "orders", "inventory", "ledger" }));
            Assert.That(state.State.WaitSet, Is.EqualTo(new[] { "inventory", "ledger", "orders" }));
        });
    }

    [Test]
    public async Task NotifyTerminalAsync_finalizes_a_tree_that_joined_after_the_barrier_decided()
    {
        var (grain, _) = CreateGrain();
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, new[] { "orders" }));

        var late = await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, new[] { "orders", "inventory" }));

        Assert.Multiple(() =>
        {
            Assert.That(late.Decided, Is.True);
            Assert.That(late.Committed, Is.True);
            Assert.That(late.TreesToFinalize.Select(t => t.TreeId), Does.Contain("inventory"),
                "the late tree is materialized with the operation's verdict, not left delegated with undrained buckets");
        });
    }

    [Test]
    public async Task NotifyParticipantAbsentAsync_decides_on_the_remaining_trees_once_they_have_all_arrived()
    {
        // Issue #4692: 'inventory' stopped being replicated here before its
        // terminal arrived, so it never will.
        var (grain, state) = CreateGrain();
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, new[] { "orders", "inventory" }));

        var decision = await grain.NotifyParticipantAbsentAsync("inventory");

        Assert.Multiple(() =>
        {
            Assert.That(decision.Decided, Is.True, "the barrier must not wait for ever for a tree that will never arrive");
            Assert.That(decision.Committed, Is.True);
            Assert.That(decision.TreesToFinalize.Select(t => t.TreeId), Is.EqualTo(new[] { "orders" }));
            Assert.That(state.State.WaitSet, Is.EqualTo(new[] { "orders" }));
        });
    }

    [Test]
    public async Task NotifyParticipantAbsentAsync_never_decides_vacuously_when_it_drops_the_only_waited_for_tree()
    {
        // Issue #4741: a barrier whose only wait-set tree has not arrived. Its
        // drop (decommission, or a not-enrolled terminal) must not decide
        // Committed over zero arrivals, or a later aborted terminal of the same
        // tree - re-added and re-bootstrapped while the origin still holds the
        // operation - is finalized with that fabricated commit.
        var existing = new FakePersistentState<CrossTreeReceiverState>();
        existing.State = new CrossTreeReceiverState
        {
            OriginClusterId = Origin,
            OperationId = OperationId,
            WaitSet = ["orders"],
        };
        var (grain, state) = CreateGrain(existing);

        var dropped = await grain.NotifyParticipantAbsentAsync("orders");
        var status = await grain.GetStatusAsync();
        var reAdded = await grain.NotifyTerminalAsync(Terminal("orders", committed: false, new[] { "orders" }));

        Assert.Multiple(() =>
        {
            Assert.That(dropped.Decided, Is.False, "an empty remainder must not decide the barrier");
            Assert.That(status.Opened, Is.False, "the barrier is cleared to unopened");
            Assert.That(reAdded.Decided, Is.True);
            Assert.That(reAdded.Committed, Is.False,
                "the re-added tree's aborted terminal must decide the barrier, never a vacuous commit");
            Assert.That(reAdded.TreesToFinalize.Select(t => t.TreeId), Is.EqualTo(new[] { "orders" }));
        });
    }

    [Test]
    public async Task AbandonAsync_clears_an_open_barrier_without_deciding_it()
    {
        // Issue #4742: an origin's decommission abandons its barrier whole.
        var (grain, state) = CreateGrain();
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, new[] { "orders", "inventory" }));

        var abandoned = await grain.AbandonAsync();
        var status = await grain.GetStatusAsync();
        var again = await grain.AbandonAsync();

        Assert.Multiple(async () =>
        {
            Assert.That(abandoned, Is.True);
            Assert.That(status.Opened, Is.False, "the barrier is cleared to unopened");
            Assert.That(status.Decided, Is.False, "abandoning decides nothing");
            Assert.That(await grain.GetDecisionAsync(), Is.EqualTo(TxStatus.InFlight),
                "an abandoned sub-saga resolves as in flight, so its buckets abort on every tree alike");
            Assert.That(state.RecordExists, Is.False);
            Assert.That(again, Is.False, "a barrier holding no state has nothing to abandon");
        });
    }

    [Test]
    public async Task NotifyParticipantAbsentAsync_keeps_waiting_for_the_other_trees()
    {
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory", "ledger" };
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));

        var absent = await grain.NotifyParticipantAbsentAsync("inventory");
        var completed = await grain.NotifyTerminalAsync(Terminal("ledger", committed: false, waitSet));

        Assert.Multiple(() =>
        {
            Assert.That(absent.Decided, Is.False);
            Assert.That(completed.Decided, Is.True);
            Assert.That(completed.Committed, Is.False, "the usual rule decides: commit iff every remaining arrival committed");
            Assert.That(state.State.WaitSet, Is.EqualTo(new[] { "ledger", "orders" }));
        });
    }

    [Test]
    public async Task NotifyParticipantAbsentAsync_leaves_an_arrived_tree_an_unknown_tree_and_a_decided_barrier_alone()
    {
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));

        var arrived = await grain.NotifyParticipantAbsentAsync("orders");
        var unknown = await grain.NotifyParticipantAbsentAsync("ledger");
        await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, waitSet));
        var writes = state.WriteCount;
        var decided = await grain.NotifyParticipantAbsentAsync("inventory");

        Assert.Multiple(() =>
        {
            Assert.That(arrived.Decided, Is.False, "an arrived tree is never removed");
            Assert.That(unknown.Decided, Is.False);
            Assert.That(decided.Decided, Is.True);
            Assert.That(decided.TreesToFinalize, Has.Count.EqualTo(2), "a decided barrier is unchanged");
            Assert.That(state.State.WaitSet, Is.EqualTo(new[] { "inventory", "orders" }));
            Assert.That(state.WriteCount, Is.EqualTo(writes));
        });
    }

    [Test]
    public async Task NotifyParticipantAbsentAsync_on_a_barrier_that_never_opened_persists_nothing()
    {
        var (grain, state) = CreateGrain();

        var decision = await grain.NotifyParticipantAbsentAsync("orders");

        Assert.Multiple(() =>
        {
            Assert.That(decision.Decided, Is.False);
            Assert.That(state.WriteCount, Is.Zero, "the tree and operation are peer-supplied, so an unopened barrier keeps no state");
        });
    }

    [Test]
    public async Task NotifyTerminalAsync_is_idempotent_on_redelivery_after_decided()
    {
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };
        var ordersTerminal = Terminal("orders", committed: true, waitSet);

        await grain.NotifyTerminalAsync(ordersTerminal);
        await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, waitSet));
        var writesAfterDecision = state.WriteCount;

        // Redelivery of an already-recorded terminal re-heals materialization
        // without re-persisting (the decision is durable).
        var redelivered = await grain.NotifyTerminalAsync(ordersTerminal);

        Assert.That(redelivered.Decided, Is.True);
        Assert.That(redelivered.Committed, Is.True);
        Assert.That(redelivered.TreesToFinalize, Has.Count.EqualTo(2),
            "a redelivered terminal returns the full finalize set so every tree re-heals");
        Assert.That(state.WriteCount, Is.EqualTo(writesAfterDecision),
            "a post-decision redelivery must not write state again");
    }

    [Test]
    public async Task NotifyTerminalAsync_persists_before_returning()
    {
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };

        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));

        Assert.That(state.WriteCount, Is.GreaterThanOrEqualTo(1),
            "the arrival must be durable before the notify acks (the registration that precedes it is linearized against it)");
    }

    [Test]
    public async Task NotifyTerminalAsync_wait_set_match_is_order_insensitive()
    {
        var (grain, _) = CreateGrain();

        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, new[] { "orders", "inventory" }));
        // Same set, different order - must be accepted, not treated as drift.
        var decision = await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, new[] { "inventory", "orders" }));

        Assert.That(decision.Decided, Is.True);
        Assert.That(decision.Committed, Is.True);
    }

    [Test]
    public async Task GetDecisionAsync_reflects_durable_state_on_reactivation()
    {
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };
        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));
        await grain.NotifyTerminalAsync(Terminal("inventory", committed: true, waitSet));

        // A fresh activation over the same persisted state resolves the verdict.
        var (reactivated, _) = CreateGrain(existingState: state);
        Assert.That(await reactivated.GetDecisionAsync(), Is.EqualTo(TxStatus.Committed));
    }

    [Test]
    public async Task GetDecisionAsync_stays_in_flight_when_the_deciding_write_fails()
    {
        // The decision must not be observable until it is durable: if the
        // completing terminal's WriteStateAsync throws, a concurrent reader
        // (and any redelivery short-circuit) must still see InFlight, so the
        // per-tree registry never durably caches a verdict a crash could lose.
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };

        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));
        state.ThrowOnWrite = new InvalidOperationException("simulated storage fault");

        Assert.ThrowsAsync<InvalidOperationException>(() =>
            grain.NotifyTerminalAsync(Terminal("inventory", committed: true, waitSet)));

        Assert.That(await grain.GetDecisionAsync(), Is.EqualTo(TxStatus.InFlight),
            "a decision whose persist failed must read InFlight, not the in-memory verdict");
    }

    [Test]
    public async Task NotifyTerminalAsync_redelivery_redrives_persist_after_a_failed_deciding_write()
    {
        // After the deciding write fails, the next (redelivered) terminal must
        // re-drive the persist rather than short-circuit on the non-durable
        // in-memory decision - and only then publish the verdict.
        var (grain, state) = CreateGrain();
        var waitSet = new[] { "orders", "inventory" };

        await grain.NotifyTerminalAsync(Terminal("orders", committed: true, waitSet));
        var inventory = Terminal("inventory", committed: true, waitSet);
        state.ThrowOnWrite = new InvalidOperationException("simulated storage fault");
        Assert.ThrowsAsync<InvalidOperationException>(() => grain.NotifyTerminalAsync(inventory));

        // ThrowOnWrite self-cleared after the first throw; the redelivered
        // terminal now persists successfully and publishes the decision.
        var decision = await grain.NotifyTerminalAsync(inventory);

        Assert.That(decision.Decided, Is.True);
        Assert.That(decision.Committed, Is.True);
        Assert.That(await grain.GetDecisionAsync(), Is.EqualTo(TxStatus.Committed));
    }
}
