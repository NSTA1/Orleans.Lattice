using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6900: the first dispatch after a fresh prepare takes each key's original
/// prepare stamp from the prepares' own answers and skips the read-back round. Any
/// report that does not account for every entry on the bound copy, and every
/// dispatch that is not the transaction's first, falls back to the read-back, so
/// #4522's contract - the saga never commits without each key's stamp - holds
/// either way.
/// </summary>
public partial class AtomicWriteGrainTests
{
    private static ILatticePreparedDispatchGrain ReportStamps(ILattice lattice, string physicalTreeId, Dictionary<string, HybridLogicalClock?> stamps)
    {
        var dispatch = (ILatticePreparedDispatchGrain)lattice;
        dispatch.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .Returns(_ => Task.FromResult<PreparedDispatchReport?>(
                new PreparedDispatchReport { PhysicalTreeId = physicalTreeId, Stamps = new(stamps) }));
        return dispatch;
    }

    [Test]
    public async Task A_saga_whose_prepares_report_every_stamp_commits_carrying_them_with_no_read_back()
    {
        var tree = $"reported-{Guid.NewGuid():N}";
        using var recorder = new SlowPathRecorder(tree);
        var (grain, state, _, lattice, shard) = CreateGrain(treeId: tree, preparedDispatch: true);
        var dispatch = ReportStamps(lattice, tree, new() { ["a"] = StampP, ["b"] = null });
        var captured = CaptureBackstopStamps(shard);

        await grain.ExecuteAsync(tree, MakeEntries(("a", [1]), ("b", [2])));

        await dispatch.Received(1).SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await lattice.DidNotReceiveWithAnyArgs().SetManyAsync(default!, default);
        await shard.DidNotReceiveWithAnyArgs().GetOriginalPrepareStampsAsync(default, default);
        Assert.That(recorder.Reasons, Is.Empty, "the stamps never left the fast path");
        Assert.That(state.State.OriginalPrepareStampsPhysicalTreeId, Is.EqualTo(tree));
        Assert.That(state.State.OriginalPrepareStamps, Is.EquivalentTo(new Dictionary<string, HybridLogicalClock> { ["a"] = StampP }),
            "the reported stamps are persisted with the checkpoint, as read-back stamps are");
        var withA = captured.Where(c => c.Keys.Contains("a")).ToList();
        Assert.That(withA, Is.Not.Empty, "PRECONDITION: a delivery carried 'a' in its backstop");
        Assert.That(withA.All(c => c.Stamps is { } s && s["a"] == StampP), Is.True,
            "the backstop carries the reported stamp to the copy that minted it");
    }

    [Test]
    public async Task A_report_that_misses_a_key_falls_back_to_the_read_back()
    {
        var tree = $"reported-partial-{Guid.NewGuid():N}";
        using var recorder = new SlowPathRecorder(tree);
        var (grain, state, _, lattice, shard) = CreateGrain(treeId: tree, preparedDispatch: true);
        ReportStamps(lattice, tree, new() { ["a"] = StampP });
        var readBackP = new HybridLogicalClock { WallClockTicks = 6_000, Counter = 1 };
        StubReadBack(shard, new() { ["a"] = readBackP, ["b"] = readBackP });

        await grain.ExecuteAsync(tree, MakeEntries(("a", [1]), ("b", [2])));

        Assert.That(recorder.Reasons, Is.EqualTo(new[] { LatticeMetrics.PrepareStampReadBackUnreported }));
        await shard.Received().GetOriginalPrepareStampsAsync(Arg.Any<Guid>(), false);
        Assert.That(state.State.OriginalPrepareStamps!["b"], Is.EqualTo(readBackP),
            "the saga commits on the read-back, not on a partial report");
    }

    [Test]
    public async Task A_report_for_another_copy_falls_back_to_the_read_back()
    {
        var tree = $"reported-other-copy-{Guid.NewGuid():N}";
        using var recorder = new SlowPathRecorder(tree);
        var (grain, state, _, lattice, shard) = CreateGrain(treeId: tree, preparedDispatch: true);
        ReportStamps(lattice, ResizedCopyId, new() { ["a"] = StampP });
        StubReadBack(shard, new() { ["a"] = null });

        await grain.ExecuteAsync(tree, MakeEntries(("a", [1])));

        Assert.That(recorder.Reasons, Is.EqualTo(new[] { LatticeMetrics.PrepareStampReadBackUnreported }));
        Assert.That(state.State.OriginalPrepareStamps, Is.Null,
            "a stamp minted on another copy orders nothing on the bound one, so the read-back's answer stands");
    }

    [Test]
    public async Task A_routing_tier_that_predates_the_report_takes_the_batch_and_the_saga_reads_back()
    {
        var tree = $"reported-old-router-{Guid.NewGuid():N}";
        using var recorder = new SlowPathRecorder(tree);
        var (grain, state, _, lattice, shard) = CreateGrain(treeId: tree, preparedDispatch: true);
        ((ILatticePreparedDispatchGrain)lattice).SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .ThrowsAsync(new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " 'ol.lpx.setmanyprepared'"));
        StubReadBack(shard, new() { ["a"] = StampP });

        await grain.ExecuteAsync(tree, MakeEntries(("a", [1])));

        await lattice.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>());
        Assert.That(recorder.Reasons, Is.EqualTo(new[] { LatticeMetrics.PrepareStampReadBackUnreported }));
        Assert.That(state.State.OriginalPrepareStamps!["a"], Is.EqualTo(StampP));
        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
    }

    [Test]
    public async Task A_batch_retried_after_a_failed_dispatch_reads_its_stamps_back()
    {
        // The failed dispatch may have bucketed keys where the retry's report does
        // not reach, so only the first dispatch after the prepare may report.
        var tree = $"reported-retry-{Guid.NewGuid():N}";
        var (grain, state, _, lattice, shard) = CreateGrain(treeId: tree, preparedDispatch: true);
        var dispatch = (ILatticePreparedDispatchGrain)lattice;
        dispatch.SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>())
            .ThrowsAsync(new TimeoutException("prepare timed out"));
        StubReadBack(shard, new() { ["a"] = StampP });

        await grain.ExecuteAsync(tree, MakeEntries(("a", [1])));

        await dispatch.Received(1).SetManyPreparedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>());
        await lattice.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>());
        await shard.Received().GetOriginalPrepareStampsAsync(Arg.Any<Guid>(), false);
        Assert.That(state.State.OriginalPrepareStamps!["a"], Is.EqualTo(StampP));
    }

    [Test]
    public async Task A_saga_resumed_in_its_execute_phase_reads_its_stamps_back()
    {
        // Another activation may have dispatched the batch before this one took it
        // over, so the resumed dispatch never reports.
        var state = new FakePersistentState<AtomicWriteState>();
        state.State.Phase = AtomicWritePhase.Execute;
        state.State.TreeId = TreeId;
        state.State.Entries = MakeEntries(("a", [1]));
        state.State.PreValues = [new AtomicPreValue { Key = "a", Value = null, Existed = false }];
        state.State.AtomicBatchSize = 1;
        state.State.TransactionId = Guid.NewGuid();
        state.State.TouchedShards = [0];
        state.State.BoundPhysicalTreeId = TreeId;
        var (grain, _, _, lattice, shard) = CreateGrain(state, preparedDispatch: true);
        var dispatch = ReportStamps(lattice, TreeId, new() { ["a"] = StampP });
        StubReadBack(shard, new() { ["a"] = StampP });

        await grain.ReceiveReminder("atomic-write-keepalive", new TickStatus());

        await dispatch.DidNotReceiveWithAnyArgs().SetManyPreparedAsync(default!);
        await lattice.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>());
        await shard.Received().GetOriginalPrepareStampsAsync(Arg.Any<Guid>(), false);
    }
}
