using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Span admission on the saga terminal (issue #4335). A leaf split that
/// narrows a donor's span while a saga's prepared bucket is still on the
/// donor leaves prepared keys the donor no longer declares. The terminal
/// must not drain those keys into the donor - that stores a second row for
/// the key in the shard's chain, over-counting and breaking the ordered scan
/// - but re-deliver them as a backstop to the leaf that declares them. A
/// committed-values backstop routed to the donor by a stale descent is
/// re-routed the same way.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly GrainId StrandedSuccessorId = GrainId.Create("leaf", "stranded-successor");

    [TearDown]
    public void ClearStrandedPreparedAmbientContext()
    {
        LatticeTransactionContext.Set(Guid.Empty);
        LatticeOriginContext.Current = null;
    }

    private static (BPlusLeafGrain Grain, FakePersistentState<LeafNodeState> State, IBPlusLeafGrain Successor) CreateNarrowableDonor()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var successor = Substitute.For<IBPlusLeafGrain>();
        var grain = CreateGrain(
            state,
            leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [StrandedSuccessorId] = successor });
        return (grain, state, successor);
    }

    private static void NarrowTo(FakePersistentState<LeafNodeState> state, string highKeyExclusive)
    {
        state.State.HighKeyExclusive = highKeyExclusive;
        state.State.NextSibling = StrandedSuccessorId;
    }

    [Test]
    public async Task ApplyTxTerminalAsync_commit_forwards_stranded_prepared_key_instead_of_draining_it()
    {
        var (grain, state, successor) = CreateNarrowableDonor();
        var txid = Guid.NewGuid();
        await PreparedSetAsync(grain, txid, "a", [1]);
        await PreparedSetAsync(grain, txid, "x", [2]);
        NarrowTo(state, "m");

        await grain.ApplyTxTerminalAsync(txid, committed: true, committedValues: null);

        Assert.That(grain.EntriesForTest["a"].Value, Is.EqualTo(new byte[] { 1 }),
            "An in-span prepared key still drains locally.");
        Assert.That(grain.EntriesForTest.ContainsKey("x"), Is.False,
            "A prepared key the donor no longer declares must not be drained into it.");
        await successor.Received(1).ApplyTxTerminalAsync(
            txid,
            true,
            Arg.Is<IReadOnlyDictionary<string, byte[]>?>(d =>
                d != null && d.Count == 1 && d["x"].SequenceEqual(new byte[] { 2 })));
    }

    [Test]
    public async Task ApplyTxTerminalAsync_commit_forwards_stranded_key_with_committed_value()
    {
        var (grain, state, successor) = CreateNarrowableDonor();
        var txid = Guid.NewGuid();
        await PreparedSetAsync(grain, txid, "x", [2]);
        NarrowTo(state, "m");

        var committed = new Dictionary<string, byte[]>(StringComparer.Ordinal) { ["x"] = [7] };
        await grain.ApplyTxTerminalAsync(txid, committed: true, committed);

        Assert.That(grain.EntriesForTest.ContainsKey("x"), Is.False);
        await successor.Received(1).ApplyTxTerminalAsync(
            txid,
            true,
            Arg.Is<IReadOnlyDictionary<string, byte[]>?>(d =>
                d != null && d.Count == 1 && d["x"].SequenceEqual(new byte[] { 7 })));
    }

    [Test]
    public async Task ApplyTxTerminalAsync_backstop_forwards_out_of_span_committed_value()
    {
        var (grain, state, successor) = CreateNarrowableDonor();
        NarrowTo(state, "m");
        var txid = Guid.NewGuid();

        var committed = new Dictionary<string, byte[]>(StringComparer.Ordinal)
        {
            ["a"] = [1],
            ["x"] = [2],
        };
        await grain.ApplyTxTerminalAsync(txid, committed: true, committed);

        Assert.That(grain.EntriesForTest["a"].Value, Is.EqualTo(new byte[] { 1 }));
        Assert.That(grain.EntriesForTest.ContainsKey("x"), Is.False,
            "A backstop key routed here by a stale descent must not be stored outside the span.");
        await successor.Received(1).ApplyTxTerminalAsync(
            txid,
            true,
            Arg.Is<IReadOnlyDictionary<string, byte[]>?>(d => d != null && d.Count == 1 && d.ContainsKey("x")));
    }

    /// <summary>A division takes one of the keys while its value is being logged here: the leaf that has it now gets it.</summary>
    [Test]
    public async Task ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_goes_to_the_owner([Values] bool deletes, [Values] bool withStamp)
    {
        var state = new FakePersistentState<LeafNodeState>();
        var successor = Substitute.For<IBPlusLeafGrain>();
        List<string> sent = [];
        successor.When(s => s.ApplyTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>())).Do(call =>
        {
            foreach (var (key, value) in call.ArgAt<IReadOnlyDictionary<string, byte[]>>(2))
                sent.Add($"{key}={value[0]} at {StampOf(key)}");
            foreach (var key in LatticeTerminalDeleteContext.Current?.Keys ?? Enumerable.Empty<string>())
                sent.Add($"{key} deleted at {StampOf(key)}");
        });
        static HybridLogicalClock? StampOf(string key) => LatticeOriginalPrepareStampContext.TryGetStamp(key, out var carried) ? carried : null;
        HybridLogicalClock? logged = null;
        List<string> loggedHere = [];
        var writer = Substitute.For<ICommitLogWriter>();
        writer.AppendAsync(Arg.Any<WalRecord>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            loggedHere.Add(call.ArgAt<WalRecord>(0).Key);
            if (call.ArgAt<WalRecord>(0) is { Key: "x" } record)
            {
                logged = record.Timestamp;
                NarrowTo(state, "m");
            }
            return Task.FromResult(0L);
        });
        var grain = CreateGrain(state, commitLog: writer, leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [StrandedSuccessorId] = successor });
        await grain.SetAsync("a", [9]);
        state.State.LowKeyInclusive = "";
        state.State.HighKeyExclusive = "zz";
        var txid = Guid.NewGuid();
        Dictionary<string, byte[]> values = deletes ? new() { ["a"] = [1] } : new() { ["a"] = [1], ["x"] = [2], ["y"] = [2] };
        loggedHere.Clear();

        var stamp = new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks };
        using (withStamp ? LatticeOriginalPrepareStampContext.With(new Dictionary<string, HybridLogicalClock> { ["a"] = stamp, ["x"] = stamp, ["y"] = stamp }) : null)
        using (LatticeTerminalDeleteContext.With(deletes ? new() { ["x"] = false, ["y"] = false } : null))
            await grain.ApplyTxTerminalAsync(txid, committed: true, values);

        Assert.That(grain.EntriesForTest["a"].Value, Is.EqualTo(new byte[] { 1 }));
        Assert.That(grain.EntriesForTest.ContainsKey("x"), Is.False, "not stored outside the range");
        Assert.That(logged == stamp, Is.EqualTo(withStamp));
        var outcome = deletes ? " deleted" : "=2";
        Assert.That(sent, Is.EquivalentTo(new[] { $"x{outcome} at {logged}", $"y{outcome} at {logged}" }), "at the stamp the log has x at");
        Assert.That(loggedHere, Is.EqualTo(new[] { "a", "x" }), "y had left before its turn");
        Assert.That(grain.IsTerminalWitnessed(txid, "x"), Is.False, "the owner settles it");
    }

    /// <summary>
    /// The new owner takes such a value once, whether or not it has a prepare of its own or settled the
    /// batch before. It holds it at the stamp in the log, records that the batch is settled there, and
    /// stamps what is written later above it.
    /// </summary>
    [Test]
    public async Task ApplyTxTerminalAsync_backstop_whose_key_moves_during_its_append_is_taken_once(
        [Values("nothing", "a prepare", "the value", "a later write")] string ownerHas, [Values] bool deletes)
    {
        var writer = Substitute.For<ICommitLogWriter>();
        List<WalRecord> ownersLog = [];
        writer.AppendAsync(Arg.Do<WalRecord>(ownersLog.Add), Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
        var owner = CreateGrain(replicaId: Guid.NewGuid().ToString("N"), commitLog: writer);
        var txid = Guid.NewGuid();
        Dictionary<string, byte[]> values = deletes ? [] : new() { ["x"] = [2] };
        async Task DeliverAsync(IBPlusLeafGrain leaf)
        {
            using (LatticeTerminalDeleteContext.With(deletes ? new() { ["x"] = false } : null))
                await leaf.ApplyTxTerminalAsync(txid, committed: true, values);
        }

        await owner.SetAsync("x", [1]);
        if (ownerHas == "a prepare" && deletes)
        {
            LatticeTransactionContext.Set(txid);
            using (LatticePreparedContext.BeginScope())
                await owner.DeleteAsync("x");
            LatticeTransactionContext.Set(Guid.Empty);
        }
        else if (ownerHas == "a prepare")
            await PreparedSetAsync(owner, txid, "x", [2]);
        else if (ownerHas != "nothing")
            await DeliverAsync(owner);
        if (ownerHas == "a later write")
            await owner.SetAsync("x", [3]);
        ownersLog.Clear();

        var state = new FakePersistentState<LeafNodeState>();
        HybridLogicalClock logged = default;
        var donorsWriter = Substitute.For<ICommitLogWriter>();
        donorsWriter.AppendAsync(Arg.Any<WalRecord>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            logged = call.ArgAt<WalRecord>(0).Timestamp;
            NarrowTo(state, "m");
            return Task.FromResult(0L);
        });
        var donor = CreateGrain(state, Guid.NewGuid().ToString("N"), commitLog: donorsWriter, leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [StrandedSuccessorId] = owner });
        state.State.LowKeyInclusive = "";
        state.State.HighKeyExclusive = "zz";
        state.State.Clock = new() { WallClockTicks = DateTime.UtcNow.AddMinutes(1).Ticks };

        await DeliverAsync(donor);
        if (ownerHas != "a prepare")
            await DeliverAsync(donor);

        byte[]? expected = ownerHas == "a later write" ? [3] : deletes ? null : [2];
        Assert.That(await owner.GetAsync("x"), Is.EqualTo(expected));
        Assert.That(owner.IsTerminalWitnessed(txid, "x"), Is.True);
        Assert.That(ownersLog.Select(static record => record.Timestamp), Is.EqualTo(ownerHas == "nothing" ? new[] { logged } : []));
        await owner.SetAsync("x", [4]);
        Assert.That(ownersLog[^1].Timestamp, Is.GreaterThan(ownerHas == "nothing" ? logged : default));
    }

    /// <summary>A second division takes a prepared key while the leaf waits for the owner of another one.</summary>
    [Test]
    public async Task ApplyTxTerminalAsync_prepared_key_that_moves_while_another_is_passed_on_goes_to_the_owner([Values] bool withValues)
    {
        var (grain, state, successor) = CreateNarrowableDonor();
        var txid = Guid.NewGuid();
        await PreparedSetAsync(grain, txid, "a", [1]);
        await PreparedSetAsync(grain, txid, "n", [2]);
        await PreparedSetAsync(grain, txid, "x", [3]);
        NarrowTo(state, "t");
        HashSet<string> sent = [];
        successor.When(s => s.ApplyTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>())).Do(call =>
        {
            foreach (var (key, value) in call.ArgAt<IReadOnlyDictionary<string, byte[]>>(2))
                sent.Add($"{key}={value[0]}");
            NarrowTo(state, "m");
        });

        await grain.ApplyTxTerminalAsync(txid, committed: true, withValues ? new Dictionary<string, byte[]> { ["a"] = [1], ["n"] = [2], ["x"] = [3] } : null);

        Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "a" }));
        Assert.That(sent, Is.EquivalentTo(new[] { "n=2", "x=3" }));
    }

    [Test]
    public async Task ApplyTxTerminalAsync_abort_discards_stranded_prepared_key_without_forwarding()
    {
        var (grain, state, successor) = CreateNarrowableDonor();
        var txid = Guid.NewGuid();
        await PreparedSetAsync(grain, txid, "x", [2]);
        NarrowTo(state, "m");

        await grain.ApplyTxTerminalAsync(txid, committed: false, committedValues: null);

        Assert.That(grain.EntriesForTest.ContainsKey("x"), Is.False);
        await successor.DidNotReceiveWithAnyArgs().ApplyTxTerminalAsync(default, default, default);
    }

    [Test]
    public async Task ApplyTxTerminalAsync_stranded_key_with_no_successor_fails_open_locally()
    {
        var state = new FakePersistentState<LeafNodeState>();
        var grain = CreateGrain(state);
        var txid = Guid.NewGuid();
        await PreparedSetAsync(grain, txid, "x", [2]);
        state.State.HighKeyExclusive = "m";

        await grain.ApplyTxTerminalAsync(txid, committed: true, committedValues: null);

        Assert.That(grain.EntriesForTest["x"].Value, Is.EqualTo(new byte[] { 2 }),
            "With no neighbour to forward to, the committed value is kept rather than lost.");
    }
}
