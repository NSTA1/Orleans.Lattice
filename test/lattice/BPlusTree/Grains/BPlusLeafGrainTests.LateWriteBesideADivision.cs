using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7047: a write is stored on a leaf that is dividing, after a newer write of the same key has moved
/// to the new leaf. The old leaf still declares the key, so reads arrive there and its own row decides them.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>A leaf whose division has moved "x" to the new leaf and has not ended, and the new leaf.</summary>
    private sealed class LateWritePair
    {
        private static readonly HybridLogicalClock Now = new() { WallClockTicks = DateTime.UtcNow.Ticks };
        internal static readonly HybridLogicalClock Older = Now with { WallClockTicks = Now.WallClockTicks - TimeSpan.TicksPerMinute };
        internal static readonly HybridLogicalClock Newer = Now with { WallClockTicks = Now.WallClockTicks + TimeSpan.TicksPerHour };

        private readonly FakePersistentState<LeafNodeState> _state = new() { State = { TreeId = BackstopJoinTreeId } };

        internal BPlusLeafGrain Old { get; }
        internal BPlusLeafGrain New { get; }

        /// <summary>Runs once, while the old leaf waits for its log.</summary>
        internal Func<Task>? DuringAppend { get; set; }

        internal int Appends { get; private set; }

        internal LateWritePair(LatticeMergeMode mode = LatticeMergeMode.LwwRegister, bool isOnlyLeaf = false)
        {
            var writer = Substitute.For<ICommitLogWriter>();
            writer.AppendAsync(Arg.Any<WalRecord>(), Arg.Any<CancellationToken>()).Returns(async _ =>
            {
                await AppendedAsync();
                return -1L;
            });
            writer.AppendManyAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<CancellationToken>()).Returns(async call =>
            {
                await AppendedAsync();
                return (IReadOnlyList<long>)[.. call.ArgAt<IReadOnlyList<WalRecord>>(0).Select(static _ => -1L)];
            });
            New = CreateGrain(new() { State = { TreeId = BackstopJoinTreeId } }, "new", mergeModeResolver: new FixedMergeModeResolver(mode));
            Old = CreateGrain(_state, "old", commitLog: writer, mergeModeResolver: new FixedMergeModeResolver(mode),
                leafStubs: new Dictionary<GrainId, IBPlusLeafGrain> { [StrandedSuccessorId] = New });
            _state.State.LowKeyInclusive = isOnlyLeaf ? null : "";
        }

        private async Task AppendedAsync()
        {
            Appends++;
            var during = DuringAppend;
            DuringAppend = null;
            if (during is not null)
                await during();
        }

        internal void BeginDivision()
        {
            _state.State.SplitInFlight = true;
            _state.State.SplitKey = "m";
            _state.State.SplitSiblingId = _state.State.NextSibling = StrandedSuccessorId;
        }
    }

    private static readonly string[] LateWrites =
    [
        "a write", "a batch write", "a delete", "an untracked delete", "a replicated write", "a replicated delete", "an atomic batch",
        "an atomic batch that deletes", "an atomic batch that is handed on", "an atomic batch prepared here",
        "an atomic batch prepared here, with its values",
    ];

    [Test]
    public async Task Late_older_write_does_not_hide_the_newer_row_that_a_division_has_moved(
        [ValueSource(nameof(LateWrites))] string late, [Values] bool newerHasMoved, [Values] bool newerIsADelete, [Values] bool isOnlyLeaf)
    {
        var pair = new LateWritePair(isOnlyLeaf: isOnlyLeaf);
        var hadRow = late is "a delete" or "an untracked delete";
        if (hadRow)
            await pair.Old.SetAsync("x", [7]);
        var logged = pair.Appends;
        async Task DivideAsync()
        {
            pair.BeginDivision();
            if (hadRow)
            {
                await pair.New.MergeEntriesAsync(new() { ["x"] = pair.Old.EntriesForTest["x"] });
                pair.Old.EntriesForTest.Remove("x");
            }

            if (newerHasMoved)
                await pair.New.MergeEntriesAsync(new() { ["x"] = newerIsADelete ? LwwValue<byte[]>.Tombstone(LateWritePair.Newer) : LwwValue<byte[]>.Create([2], LateWritePair.Newer) });
        }

        var batch = Guid.NewGuid();
        var isPreparedHere = late.Contains("prepared here");
        if (isPreparedHere)
        {
            using (LatticeOriginalPrepareStampContext.With(new() { ["x"] = LateWritePair.Older }))
                await PreparedSetAsync(pair.Old, batch, "x", [1]);
            await DivideAsync();
        }
        else
        {
            pair.DuringAppend = DivideAsync;
        }

        switch (late)
        {
            case "a write":
                await pair.Old.SetAsync("x", [1]);
                break;
            case "a batch write":
                await pair.Old.SetManyAsync([new("a", [9]), new("x", [1])]);
                break;
            case "a delete":
                await pair.Old.DeleteTrackedAsync("x");
                break;
            case "an untracked delete":
                await pair.Old.DeleteAsync("x");
                break;
            case "a replicated write":
                await pair.Old.MergeManyAsync(new() { ["x"] = LwwValue<byte[]>.Create([1], LateWritePair.Older) });
                break;
            case "a replicated delete":
                await pair.Old.MergeManyAsync(new() { ["x"] = LwwValue<byte[]>.Tombstone(LateWritePair.Older) });
                break;
            case "an atomic batch that is handed on":
                await pair.Old.ApplyPreparedReplayCommitAsync(batch,
                    [new() { TransactionId = batch, Key = "x", Value = [1], Timestamp = LateWritePair.Older, StampIsOriginal = true }], LateWritePair.Older);
                break;
            default:
                var deletes = late == "an atomic batch that deletes";
                using (LatticeOriginalPrepareStampContext.With(isPreparedHere ? null : new() { ["x"] = LateWritePair.Older }))
                using (LatticeTerminalDeleteContext.With(deletes ? new() { ["x"] = false } : null))
                    await pair.Old.ApplyTxTerminalAsync(batch, committed: true,
                        deletes ? [] : late == "an atomic batch prepared here" ? null : new Dictionary<string, byte[]> { ["x"] = [1] });
                break;
        }

        byte[]? expected = newerHasMoved ? newerIsADelete ? null : [2] : late.Contains("delete") ? null : [1];
        Assert.That(await pair.Old.GetAsync("x"), Is.EqualTo(expected), "the old leaf, which still answers for the key");
        Assert.That(await pair.Old.ExistsAsync("x"), Is.EqualTo(expected is not null));
        Assert.That(await pair.New.GetAsync("x"), Is.EqualTo(expected), "the new leaf");
        Assert.That(pair.Old.EntriesForTest.ContainsKey("x"), Is.False, "the value is stored where the key is now");
        Assert.That(pair.Appends - logged, Is.EqualTo(1), "the old leaf logs the write once");
    }

    /// <summary>A key in the half that stays, and one whose row has not moved yet, are stored on the old leaf as before.</summary>
    [Test]
    public async Task Late_write_stays_on_the_dividing_leaf_while_its_key_is_there([Values("a", "x")] string key)
    {
        var pair = new LateWritePair();
        await pair.Old.SetAsync(key, [1]);
        pair.DuringAppend = () =>
        {
            pair.BeginDivision();
            return Task.CompletedTask;
        };

        await pair.Old.SetAsync(key, [2]);

        Assert.That(pair.Old.EntriesForTest[key].Value, Is.EqualTo(new byte[] { 2 }));
        Assert.That(pair.New.EntriesForTest, Is.Empty);
        Assert.That(await pair.Old.GetAsync(key), Is.EqualTo(new byte[] { 2 }));
    }

    /// <summary>
    /// The new leaf is born, but the old one is lost before it has stored that its chain names it. When it opens
    /// again it asks nobody for the key. So no value may have left it by then, although its snapshot
    /// covers the record. Found by the model DivisionReads.
    /// </summary>
    [Test]
    public async Task Late_write_is_still_read_when_its_leaf_is_lost_before_it_has_stored_the_new_leaf_in_its_chain()
    {
        var pair = new DividingPair();
        var (old, born) = (pair.Donor, pair.Born);
        old.Sibling.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns(call => born.Grain.MergeManyAsync(call.ArgAt<Dictionary<string, LwwValue<byte[]>>>(0), call.ArgAt<bool>(1)));
        old.Sibling.GetAsync(Arg.Any<string>()).Returns(call => born.Grain.GetAsync(call.ArgAt<string>(0)));
        await pair.WriteAsync();

        Task Held(Func<Task> write, out TaskCompletionSource letGo)
        {
            letGo = old.Writer!.HoldAppends = new();
            var writing = write();
            old.Writer.HoldAppends = null;
            return writing;
        }

        // The division waits for the earlier write, and lets the late one in meanwhile.
        var earlier = Held(() => old.Grain.SetAsync("a0", [1]), out var earlierGoes);
        var dividing = old.Grain.SetAsync("a1", new byte[4096]);
        var late = Held(() => old.Grain.SetAsync("m99", [2]), out var lateGoes);
        Assert.That((dividing.IsCompleted, old.Row.SplitInFlight), Is.EqualTo((false, false)), "precondition: the division waits");
        var (lateWasDone, isKept) = (false, false);
        old.OnRowWrite = () =>
        {
            if (old.State.State is not { SplitInFlight: true, NextSibling: not null })
                return;
            old.OnRowWrite = null;
            lateGoes.SetResult();
            lateWasDone = late.IsCompletedSuccessfully;
            isKept = old.Grain.EntriesForTest.ContainsKey("m99") && !born.Grain.EntriesForTest.ContainsKey("m99");
            old.Grain.CaptureSnapshotAsync().GetAwaiter().GetResult();
            old.Crash();
            throw new IOException("the silo is gone");
        };
        earlierGoes.SetResult();
        await earlier;
        await Assert.ThatAsync(() => dividing, Throws.InstanceOf<IOException>());
        Assert.That((lateWasDone, old.Row.SplitInFlight, old.Row.NextSibling), Is.EqualTo((true, true, (GrainId?)null)),
            "precondition: the late write was confirmed, and the stored row does not name the new leaf");
        Assert.That(isKept, Is.True, "the snapshot has the value: after the loss only this leaf is asked for it");

        await old.ActivateAsync();

        Assert.That(await old.Grain.GetAsync("m99"), Is.EqualTo(new byte[] { 2 }));
    }

    /// <summary>A counter whose row has moved with a newer change is not replaced by the late change alone.</summary>
    [Test]
    public async Task Late_counter_change_is_added_to_the_row_that_a_division_has_moved([Values] bool inBatch)
    {
        var pair = new LateWritePair(LatticeMergeMode.GCounter);
        await pair.New.ApplyCrdtDeltaAsync("x", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 5));
        pair.DuringAppend = () =>
        {
            pair.BeginDivision();
            return Task.CompletedTask;
        };

        if (inBatch)
            await pair.Old.ApplyTxTerminalAsync(Guid.NewGuid(), committed: true, new Dictionary<string, byte[]> { ["x"] = GCounterState(("r2", 1)) });
        else
            await pair.Old.ApplyCrdtDeltaAsync("x", LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 1));

        var read = await pair.Old.GetAsync("x");
        Assert.That(((GCounter)CrdtShape.ForGCounter().DeserializeState(read!)).Value, Is.EqualTo(6));
        Assert.That(pair.Old.EntriesForTest.ContainsKey("x"), Is.False);
    }
}
