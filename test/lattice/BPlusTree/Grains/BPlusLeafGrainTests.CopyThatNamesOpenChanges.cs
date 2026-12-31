using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A shard splits or a tree is resized, and this leaf gets the rows. A batch has changed a counter, and then the key was written or deleted. Whether the batch
/// was decided before that or was open, its end can come here before the copy of the row and after it. The copy says which it was.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// p passes the batch's prepare on, E ends it here (by its value alone if there was no p), C is the copy of the key, read after the write or delete.
    /// o is an older copy of the counter, r the same copy once more, w a later write on the old shard with its copy. b passes on another batch that is open at the write
    /// and ends here. x is a change made on this leaf, which has the key by then: it stays whatever copy still comes.
    /// Of two more nothing can be said by the copy, so the change counts: n is prepared on this leaf itself, and the copy is from a clock ahead; l was prepared
    /// on the old shard after the copy was read, and has overtaken it.
    /// v is a plain value that is written here, V one that a batch writes here: both are newer than every copy. A change that ends after v counts on top, unless it was over before the copy was read. V removes it, whenever it ends.
    /// o can also come last: what the write or delete has replaced does not come back with it.
    /// k is another such one, which ends here too. K is the same, but its end brings the value, so that the log has the row with both. R opens the leaf again from a snapshot: what it knew of its rows is gone.
    /// </summary>
    private static readonly string[] OrdersOfAnEndAndACopy = ["pCE", "pEC", "EC", "opCE", "opEC", "oEC", "pCrE", "pECr", "pCEr", "ECr", "pCEE", "pECE", "pCwE", "pEwC", "pbEC", "pbCE", "bEC",
        "pCxEr", "pCExr", "ECxr", "pCxE", "pbxCE", "pbxCrE", "pxCE", "pbCrE", "bpxCE", "nCE", "nCrE", "lCE", "lCrE", "lEC", "opxoEC", "opxoECr", "opxoCE",
        "pEkC", "pkEC", "pEkCr", "ClEw", "ClEwr", "pERC", "pERCr", "ERC", "oERC", "pRCE", "pCEo", "pECo", "CEo", "pCEoR", "pCERo", "pCwEo", "EKC", "pEKC", "KEC", "EKCr", "pvCE", "pvCEr", "pvCrE", "pvEC", "pVCE", "pVCEr", "pVEC"];

    [Test]
    public Task A_copy_says_whether_a_batchs_change_was_there_before_what_it_brings(
        [ValueSource(nameof(OrdersOfAnEndAndACopy))] string order, [Values("open", "decided", "not said")] string wasThen, [Values] bool isDelete, [Values] bool isResize,
        [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        if (order.StartsWith("ClE", StringComparison.Ordinal) && wasThen == "not said" && isResize)
            Assert.Ignore("A resize whose source is a silo of v10.6.0 replaces such a change, as v10.6.0 does.");
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        // All that comes from elsewhere is older than what this leaf writes.
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var (batch, other) = (Guid.NewGuid(), Guid.NewGuid());
        var isPassedOn = false;
        var (written, isWrittenAgain) = (Later(at, order.Contains('n') ? 60 : 3), false);
        foreach (var step in order)
        {
            switch (step)
            {
                case 'p':
                    isPassedOn = true;
                    await PassOnAsync(batch, 2, Later(at, 1));
                    break;
                case 'l':
                    isPassedOn = true;
                    await PassOnAsync(batch, 2, Later(at, 4));
                    break;
                case 'n':
                    isPassedOn = true;
                    using (LatticeDeltaContext.With(GCounterDeltaBytes("r2", 2)))
                    using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
                        await PrepareAsync(it.Leaf.Grain, batch, GCounterState(("r2", 2)), it.Key);
                    break;
                case 'b':
                    await PassOnAsync(other, 32, Later(at, 2));
                    await it.CommitAsync(other);
                    break;
                case 'E' when isPassedOn:
                    await it.CommitAsync(batch);
                    break;
                case 'E':
                    // A shard names every batch that is open to the new one, also one whose prepare it does not pass on.
                    if (order.StartsWith("CE", StringComparison.Ordinal) && wasThen != "decided")
                        await it.Leaf.Grain.MarkSagaShadowAsync(batch, [it.Key]);
                    await EndAsync(it, batch, (GCounterState(("p1", 1), ("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: Later(at, 1));
                    break;
                case 'k':
                    await PassOnAsync(other, 32, Later(at, 4));
                    await it.CommitAsync(other);
                    break;
                case 'v':
                    await it.Leaf.Grain.SetAsync(it.Key, await PlainAsync(LatticeMergeMode.GCounter, 128));
                    break;
                case 'V':
                    var replaces = Guid.NewGuid();
                    using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
                    using (LatticeAtomicBatchContext.With((1, 0), null, null, null))
                    {
                        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
                        await PrepareAsync(it.Leaf.Grain, replaces, await PlainAsync(LatticeMergeMode.GCounter, 128), it.Key);
                    }

                    await it.CommitAsync(replaces);
                    break;
                case 'K':
                    await EndAsync(it, other, (GCounterState(("r32", 32)), GCounterDeltaBytes("r32", 32)), stamp: Later(at, 4));
                    break;
                case 'R':
                    await it.PadAsync();
                    await StoreSnapshotAsync(it);
                    // Nothing is open after the end, so the snapshot has all there is and can claim it. The opening does not see the end again.
                    if (order.IndexOf('E') < order.IndexOf('R'))
                        it.Leaf.Stored!.SnapshotOffset = (it.Leaf.Stored.SnapshotOffsetsByPartition = [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset)])[0];
                    it.Leaf.Crash();
                    await it.Leaf.ActivateAsync();
                    break;
                case 'x':
                    await it.WriteAsync(it.Key, 64);
                    break;
                case 'o':
                    await CopyAsync(await PlainAsync(LatticeMergeMode.GCounter, 1), at, deletedUpTo: default(HybridLogicalClock), LatticeMergeMode.GCounter, [batch]);
                    break;
                case 'w':
                    isWrittenAgain = true;
                    await CopyAsync(await PlainAsync(LatticeMergeMode.GCounter, 16), Later(at, 5), Later(at, 5), kind: null, Names());
                    break;
                default:
                    var logged = it.Leaf.Wal[1].NewestOffset;
                    if (isDelete)
                        await CopyAsync(null, written, deletedUpTo: null, kind: null, Names());
                    else
                        await CopyAsync(await PlainAsync(LatticeMergeMode.GCounter, 8), written, written, kind: null, Names());
                    if (order == "pECr" && step == 'r' && wasThen == "open")
                        Assert.That(it.Leaf.Wal[1].NewestOffset, Is.EqualTo(logged + (isResize && isDelete ? 1 : 0)), "the same copy once more adds nothing, only the other key is logged");
                    break;
            }
        }

        // Such a row holds the old amount and the change made here in one, and nothing takes them apart. What is old in it stays. So it is with
        // the old amount and a change after an opening, and with a change that has ended on a plain value written here.
        var isUnderAChangeMadeHere = order.StartsWith("opxoE", StringComparison.Ordinal) || order is "pvEC";
        // What is not said is taken for open: an old amount too many, not a confirmed one lost. But a delete or value that is newer has replaced the change then.
        // And a delete or a plain value that names nothing removes every older change that has ended here. It comes from a silo of v10.6.0. The row it deleted or replaced there held the
        // change already, or had replaced it. If the change were kept, as for one that names the batch, the deleted key would come back in the copy for good, or the old amount be added to the
        // new value (issue #7131).
        var isPlainHere = order.Contains('v') || order.Contains('V');
        var sum = (isPlainHere ? 128 : isWrittenAgain ? 16 : isDelete ? 0 : 8) + ((wasThen == "decided" && !isUnderAChangeMadeHere && !order.Contains('n') && (!order.Contains('l') || isWrittenAgain)) || order.Contains('V') || IsRemoved('E', order.Contains('l') ? 4 : 1) ? 0 : 2) + ((order.Contains('b') && !IsRemoved('b', 2)) || order.Contains('k') || order.Contains('K') ? 32 : 0) + (order.Contains('x') ? 64 : 0)
            + (order.StartsWith("opxo", StringComparison.Ordinal) || (order == "oERC" && wasThen != "decided" && !IsRemoved('E', 1)) ? 1 : 0);
        int? expected = sum == 0 ? null : sum;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await ReadAgainAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf reads its log again");
        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup of the whole log");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);

        // Whether a delete or value that says nothing, and is newer than the change, comes after the change has ended here and before anything was written here.
        // The same value once more says nothing new.
        bool IsRemoved(char end, int preparedAt) => wasThen == "not said" && order.Contains(end) && order.TakeWhile(static step => step is not ('x' or 'v' or 'V')).Skip(order.IndexOf(end))
            .Any(step => preparedAt < step switch { 'C' => 3, 'r' when isDelete => 3, 'w' => 5, _ => 0 });

        // The other batch is open at the write in every order.
        Guid[]? Names() => wasThen == "not said" ? null : [.. wasThen == "open" ? new[] { batch } : [], .. order.Contains('b') ? new[] { other } : []];

        async Task PassOnAsync(Guid id, int amount, HybridLogicalClock stamp)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            using var stamps = LatticeOriginalPrepareStampContext.With(new() { [it.Key] = stamp });
            using var delta = LatticeDeltaContext.With(GCounterDeltaBytes($"r{amount}", amount));
            using var kind = LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter);
            await PrepareAsync(it.Leaf.Grain, id, GCounterState(($"r{amount}", amount)), it.Key);
        }

        async Task CopyAsync(byte[]? value, HybridLogicalClock stamp, HybridLogicalClock? deletedUpTo, LatticeMergeMode? kind, Guid[]? open)
        {
            var row = value is null ? LwwValue<byte[]>.Tombstone(stamp) : LwwValue<byte[]>.Create(value, stamp);
            using var join = isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null;
            LwwEntry[] copied = [new LwwEntry(it.Key, row, kind) { DeletedUpTo = deletedUpTo, OpenChanges = open }];
            // As a range delete that a resize passes on, which can be logged as one.
            if (isResize && value is null)
                copied = [.. copied, new LwwEntry(it.Key + "x", row) { OpenChanges = open is null ? null : [] }];
            await CopyBatch.SendAsync(copied, int.MaxValue, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        }
    });

    /// <summary>
    /// A batch's change is open where the key is written or deleted, and the copied row names the batch. Its prepare is never passed on. The new leaf opens again, once or twice, and only
    /// then hears of the end, which brings the change. It has been confirmed, so it counts, however old it is. If the row says that no batch was open, or says nothing, it does not.
    /// </summary>
    [Test]
    public Task A_change_that_a_copied_row_names_counts_although_the_leaf_opens_before_it_hears_of_the_end(
        [Values("open", "decided", "not said")] string wasThen, [Values] bool isDelete, [Values] bool isResize, [Values("", "L", "S", "LS", "SL", "BL", "BLL")] string opens, [Values] bool isDeclared) => OneTurnAtATimeAsync(async () =>
    {
        if (isDeclared && !isDelete)
            Assert.Ignore("No plain value is written where a counter is declared.");
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: !isDeclared);
        await it.OpenAsync();
        // B: the snapshot is older than the copy, and the log has the rest.
        if (opens.StartsWith('B'))
        {
            await it.PadAsync();
            await StoreSnapshotAsync(it);
        }

        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var batch = Guid.NewGuid();
        var written = Later(at, 3);
        var row = isDelete ? LwwValue<byte[]>.Tombstone(written) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), written);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(new LwwEntry(it.Key, row) { DeletedUpTo = isDelete ? null : written, OpenChanges = wasThen switch { "open" => [batch], "decided" => [], _ => null } },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        foreach (var opening in opens.TrimStart('B'))
        {
            await it.PadAsync();
            if (opening == 'S')
                await StoreSnapshotAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
        }

        await EndAsync(it, batch, (GCounterState(("p1", 1), ("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: Later(at, 1));

        int? expected = (isDelete, wasThen) switch { (true, "open") => 2, (true, _) => null, (false, "open") => 10, _ => 8 };
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        // Now the end stands in the log after the name. No read waits for it any more.
        foreach (var opening in "LSL")
        {
            await it.PadAsync();
            if (opening == 'S')
                await StoreSnapshotAsync(it);
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "it opens again");
        }
    });

    /// <summary>
    /// The end of a batch has been here, and only then a copied row comes that names the batch as open. The leaf stops at once, having stored nothing but its log. It opens again, finds the name
    /// there, and must not wait for an end that comes no more: every read of the key would be refused.
    /// </summary>
    [Test]
    public Task A_batch_that_has_ended_before_a_copied_row_names_it_is_not_waited_for([Values] bool isDelete, [Values] bool isResize, [Values] bool isDeclared, [Values] bool hadPrepare) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: !isDeclared);
        await it.OpenAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var batch = Guid.NewGuid();
        await EndAsync(it, batch, (GCounterState(("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: hadPrepare ? Later(at, 1) : null);
        var written = Later(at, 3);
        var row = isDelete ? LwwValue<byte[]>.Tombstone(written) : LwwValue<byte[]>.Create(GCounterState(("p1", 8)), written);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(new LwwEntry(it.Key, row, isDelete ? null : LatticeMergeMode.GCounter) { DeletedUpTo = isDelete ? null : default(HybridLogicalClock), OpenChanges = [batch], OpenChangesPreparedAt = [Later(at, 1)] },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        var expected = isDelete ? 2 : 10;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        for (var i = 0; i < 2; i++)
        {
            it.Leaf.Crash();
            await it.Leaf.ActivateAsync();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), $"opening {i + 1}");
        }
    });

    /// <summary>
    /// A joined row that names the open batches replaces all others if it is a copy. The row that a batch's own end leaves in the log names them too, and
    /// replaces nothing.
    /// </summary>
    [Test]
    public void Only_a_joined_copy_that_names_the_open_batches_counts_as_a_plain_write([Values] bool isCopy, [Values] bool names)
    {
        var logged = new LatticeMutation
        {
            TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = "k", Value = [1], JoinedAs = LatticeMergeMode.GCounter,
            IsMerge = isCopy, IsBackstop = !isCopy, DeleteScope = names ? new() { OpenBatches = [Guid.NewGuid()] } : null,
        };

        Assert.That(BPlusLeafGrain.IsPlainWrite(logged), Is.EqualTo(isCopy && names));
    }

    /// <summary>The key was written here as a plain value, after an older row of it was read elsewhere. The copy of that adds nothing, in a backup neither.</summary>
    [Test]
    public Task An_older_copy_is_not_added_to_a_plain_value_that_was_written_here(
        [Values] bool isResize, [Values] bool saysWhatIsOpen, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var older = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        await it.WriteAsync(it.Key, 4);
        await it.Leaf.Grain.SetAsync(it.Key, await PlainAsync(LatticeMergeMode.GCounter, 8));
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
        {
            var copied = new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 1), older), LatticeMergeMode.GCounter)
                { DeletedUpTo = default(HybridLogicalClock), OpenChanges = saysWhatIsOpen ? [] : null };
            await CopyBatch.SendAsync(copied, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        }

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8), "the open leaf");
        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(8), "a backup of the whole log");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(8), how);
    });

    /// <summary>
    /// A leaf divides while a batch's change is open, and the change ends on the new leaf. Then a shard move brings an older row of the key with an amount
    /// that this shard has not. The new leaf's row came from the division and not from that shard: the amount is added.
    /// </summary>
    [Test]
    public Task An_older_copy_is_joined_with_a_row_that_a_division_gave(
        [Values] bool existed, [Values] bool saysWhatIsOpen, [Values] bool isDeclared, [Values] bool opensBefore, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var older = Later(HybridLogicalClock.Tick(default), -60);
        var shard = new StoryShard(maxLeafKeys: 6, isDeclared ? mode : null) { RowInterval = static () => TimeSpan.Zero };
        await shard.OpenRootAsync();
        var key = Enumerable.Range(10, 90).Select(static i => $"q{i}").First(key => WalPartitionHash.Compute(key, 2) == partition);
        await shard.Root.SetAsync("a10", [1]);
        await shard.Root.SetAsync("z20", [1]);
        // Where a counter is declared it is increased, and nobody writes a plain value.
        if (existed)
            await (isDeclared ? shard.Root.ApplyCrdtDeltaAsync(key, mode, GCounterDeltaBytes("r8", 8)) : shard.Root.SetAsync(key, await PlainAsync(mode, 8)));
        var batch = new StoryBatch(4) { Values = { [key] = await PlainAsync(mode, 4) }, Changes = { [key] = (GCounterDeltaBytes("r4", 4), mode) } };
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        for (var filler = 0; shard.Leaves.Count == 1; filler++)
            await shard.Root.SetAsync($"a{filler:D2}", [1]);
        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        if (opensBefore)
            await OpenAsync();

        var copied = new LwwEntry(key, LwwValue<byte[]>.Create(GCounterState(("other", 128)), older), mode) { DeletedUpTo = existed ? default(HybridLogicalClock) : null, OpenChanges = saysWhatIsOpen ? [] : null };
        await CopyBatch.SendAsync(copied, rows => shard.Root.MergeManyAsync(rows, isCrossShardMigration: true));

        var expected = 132 + (existed ? 8 : 0);
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "the open leaf");
        await OpenAsync();
        Assert.That(await ReadAsync(), Is.EqualTo(expected), "after it opened again");

        async Task<int?> ReadAsync() => await shard.Root.GetAsync(key) is { } value ? CounterLeaf(mode, undeclared: true).Decode(value) : null;

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values.ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }
    });

    /// <summary>
    /// An open leaf reads its log again while a copy is being logged that replaces what this leaf has: an old amount, and a batch's change on top that was
    /// settled where the copy comes from. What it reads is not joined with the new row.
    /// </summary>
    [Test]
    public Task What_a_leaf_reads_again_while_a_copy_is_logged_is_not_added_to_it(
        [Values] bool isDelete, [Values] bool isWrittenMeanwhile, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (it, at) = await LeafOfANewShardAsync(undeclared: true, aheadBy: 0);
        var (old, batch) = (Guid.NewGuid(), Guid.NewGuid());
        await PassOnChangeOfPeerAsync(it, batch, Later(at, 1), 8);
        await EndOfPeersBatchAsync(it, batch);
        await EndAsync(it, old, (GCounterState(("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: at);
        var row = isDelete ? LwwValue<byte[]>.Tombstone(Later(at, 3)) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 7), Later(at, 3));
        TaskCompletionSource held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        it.Leaf.Writer!.HoldReplies = held;
        var copy = CopyFromOldShardAsync(it, row, isDelete ? null : row.Timestamp);
        it.Leaf.Writer.HoldReplies = null;
        Assert.That(copy.IsCompleted, Is.False, "precondition: the copy is being logged");
        await ReadAgainAsync(it);
        var write = isWrittenMeanwhile ? it.WriteAsync(it.Key, 32) : Task.CompletedTask;
        await Task.WhenAny(write, Task.Delay(50));
        held.SetResult();
        await copy;
        await write;

        var sum = (isDelete ? 0 : 7) + (isWrittenMeanwhile ? 32 : 0);
        int? expected = sum == 0 ? null : sum;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await ReadAgainAsync(it);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf reads its log again");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
    });

    /// <summary>
    /// A write lands here while a copy is being logged whose stamp is ahead of this leaf's clock. It came later, whether the copy replaces the row
    /// or leaves it as it is.
    /// </summary>
    [Test]
    public Task What_is_written_while_a_copy_from_a_clock_ahead_is_logged_counts(
        [Values("made anew", "stays", "taken as it is")] string row, [Values] bool isDelete, [Values] bool isPlainWrite, [Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        if (row == "stays" && !isDelete)
            Assert.Ignore("only a delete can leave the row");
        var (it, at) = await LeafOfANewShardAsync(undeclared: true, aheadBy: 0);
        var (open, ended) = (Guid.NewGuid(), Guid.NewGuid());
        var kept = 0;
        if (row != "taken as it is")
        {
            await PassOnChangeOfPeerAsync(it, ended, Later(at, -2), 8);
            await EndOfPeersBatchAsync(it, ended);
        }

        if (row == "stays")
        {
            await PassOnChangeOfPeerAsync(it, open, Later(at, -1), 2);
            await it.WriteAsync(it.Key, 64);
            kept = 72;
        }

        var stamp = Later(at, 60);
        var copied = isDelete ? LwwValue<byte[]>.Tombstone(stamp) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 7), stamp);
        TaskCompletionSource held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        it.Leaf.Writer!.HoldReplies = held;
        using var join = isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null;
        var copy = CopyBatch.SendAsync(
            new LwwEntry(it.Key, copied) { DeletedUpTo = isDelete ? null : stamp, OpenChanges = row == "stays" ? [ended] : [] },
            rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        it.Leaf.Writer.HoldReplies = null;
        Assert.That(copy.IsCompleted, Is.False, "precondition: the copy is being logged");
        var write = isPlainWrite ? it.Leaf.Grain.SetAsync(it.Key, await PlainAsync(LatticeMergeMode.GCounter, 16)) : it.WriteAsync(it.Key, 16);
        // A change waits where a batch's change may be replaced. All else lands at once.
        if (isPlainWrite || row == "taken as it is")
        {
            await write.WaitAsync(TimeSpan.FromSeconds(30));
        }
        else
        {
            await Task.Delay(50);
            Assert.That(write.IsCompleted, Is.False, "precondition: the change waits for the copy");
        }

        Assert.That(copy.IsCompleted, Is.False, "precondition: the copy is still being logged");
        held.SetResult();
        await copy;
        await write;
        if (row == "stays")
            await EndOfPeersBatchAsync(it, open);

        var expected = 16 + (isPlainWrite ? 0 : kept + (isDelete ? 0 : 7));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), how);
    });

    /// <summary>
    /// A change that ends on the leaf a division has made stays near its prepare. A range delete that took its stamp in between, and comes
    /// after the end, removes it, as it did when the change had the leaf's clock: then it told its caller to delete the key.
    /// </summary>
    [Test]
    public Task A_change_that_ends_on_a_new_leaf_goes_with_a_range_delete_that_is_on_its_way([Values] bool declared) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6, declared ? LatticeMergeMode.GCounter : null) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        await shard.Root.ApplyCrdtDeltaAsync("m5", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        var batch = new StoryBatch(2);
        batch.Changes["m5"] = (GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter);
        batch.Values["m5"] = GCounterState(("r1", 1), ("r2", 2));
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        var first = (await shard.Root.GetLeafIdForKeyAsync("m5"))!.Value;
        for (var i = 0; (await shard.Root.GetLeafIdForKeyAsync("m5"))!.Value == first && i < 20; i++)
            await shard.Root.ApplyCrdtDeltaAsync($"a{i:D2}", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync("m5"))!.Value).Grain;
        Assert.That(leaf.GetGrainId(), Is.Not.EqualTo(first), "precondition: the key is on a new leaf");
        var delete = HybridLogicalClock.Tick(await leaf.GetClockAsync());
        await shard.DecideAsync(batch, true);
        await shard.EndAsync(batch, logs: true);
        Assert.That(Held(await shard.Root.GetAsync("m5"), "known counter"), Is.EqualTo("3"), "precondition: the batch has ended");

        RangeDeleteResult result;
        using (LatticeHlcOverrideContext.With(delete))
        using (LatticeFreshStampContext.Begin())
            result = await leaf.DeleteRangeAsync("m0", "n");
        TestContext.Out.WriteLine($"told to delete by itself: {string.Join(",", result.NewerCrdtKeys ?? [])}");
        foreach (var key in result.NewerCrdtKeys ?? [])
            await shard.Root.DeleteAsync(key);
        Assert.That(await shard.Root.GetAsync("m5"), Is.Null);
    });

    private static async Task ReadAgainAsync(DeletedBatchLeaf it)
    {
        for (var partition = it.Leaf.Wal.Length - 1; partition >= 0; partition--)
        {
            var records = await LogOfAsync(it, partition);
            for (var offset = 0; offset < records.Count; offset++)
            {
                using var place = LatticeApplyOffsetContext.BeginScope(partition, offset);
                ((ILeafProjection)it.Leaf.Grain).Apply(records[offset]);
            }
        }
    }

    /// <summary>
    /// A delete, a batch's change of 2 and another batch's delete that is prepared after it, and a change of 32 beside both. Then a copied row comes that has the 32 and 128 more under the
    /// same stamp. Nothing says whether the 128 came after the open delete, so it stays. But the 2 is older, and goes with the delete although its batch ends after the copy.
    /// </summary>
    [Test]
    public async Task A_delete_removes_the_older_change_of_a_batch_that_ends_on_a_joined_copy([ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.Leaf.Grain.DeleteAsync(it.Key);
        var (change, delete) = (Guid.NewGuid(), Guid.NewGuid());
        await StageOnAsync(it.Leaf.Grain, change, 2, it.Key);
        await StageDeleteAsync(it, delete, it.Key);
        await it.WriteAsync(it.Key, 32);
        Assert.That(it.Leaf.Grain.CacheForTest.TryGetRow(it.Key, out var row), Is.True);

        await CopyBatch.SendAsync(new LwwEntry(it.Key, row with { Value = GCounterState(("r32", 32), ("r128", 128)) }) { MergeMode = LatticeMergeMode.GCounter },
            rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await it.CommitAsync(change);
        await it.CommitAsync(delete);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(160));
        Assert.That(it.Decode(FoldOf(it.Leaf.Wal, it.Key, clusterId: null)!), Is.EqualTo(160), "a backup of the whole log");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(160), how);
    }

    /// <summary>
    /// A copied row names the batch as open once its end has been here already, and the end is told again. If it says nothing of its keys it is the whole end. If it brings another key, it says that this one is
    /// left out: the old shard has a newer row for it. Nobody waits for the batch then, neither here nor after an opening.
    /// </summary>
    [Test]
    public Task An_end_that_is_told_again_ends_the_name([Values] bool saysItsKeys, [Values] bool standsOnADelete, [Values] bool isInSnapshot, [Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var other = DeferredWorkKey(1, 30);
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var batch = Guid.NewGuid();
        it.Decide(batch);
        await TellAsync();
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 3)), LatticeMergeMode.GCounter) { DeletedUpTo = standsOnADelete ? Later(at, 2) : default(HybridLogicalClock), OpenChanges = [batch] },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        // An end that said that this key is left out is remembered for it, and the row names a batch that is over.
        if (!saysItsKeys)
            Assert.That(async () => await it.ReadAsync(it.Key), Throws.TypeOf<StaleShardRoutingException>(), "precondition: the row names the batch");
        if (isInSnapshot)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        await TellAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(8), "the open leaf");
        for (var opening = 1; opening <= 3; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(8), $"{how}, opening {opening}");

        Task TellAsync()
        {
            // The shard logs the end each time before it tells its leaves.
            it.Leaf.Wal[0].GrowTo(Math.Max(1, it.Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true) with { EndsAllKeys = !saysItsKeys });
            using var replaced = LatticeTerminalReplacedContext.With(saysItsKeys ? [it.Key] : null);
            return it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, saysItsKeys ? new Dictionary<string, byte[]> { [other] = [1] } : null);
        }
    });

    /// <summary>
    /// A copied row names the batch as open. A later copy has a delete or plain value, or stands on one, and does not say what is open: there are too many. The batch may be one of them, so the leaf waits for it, and
    /// does so after an opening too. Its confirmed change counts.
    /// </summary>
    [Test]
    public Task A_copy_that_does_not_say_what_is_open_ends_no_name(
        [Values("a delete", "a plain value", "stands on a delete")] string then, [Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var batch = Guid.NewGuid();
        await SendAsync(LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 3)), LatticeMergeMode.GCounter, Later(at, 2), [batch]);
        it.Decide(batch);
        await SendAsync(then == "a delete" ? LwwValue<byte[]>.Tombstone(Later(at, 5)) : LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 16), Later(at, 5)),
            then == "stands on a delete" ? LatticeMergeMode.GCounter : null, Later(at, then == "stands on a delete" ? 4 : 5), names: null);

        await ReadAfterAsync(it, how, DeferredWorkKey(1, 30));
        await EndAsync(it, batch, (GCounterState(("p1", 1), ("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: Later(at, 1));
        // Its stamp is older than the delete, so without the name it would count as deleted.
        var expected = then == "a delete" ? 2 : 18;
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the end has come");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), $"{how}, after the end");

        async Task SendAsync(LwwValue<byte[]> row, LatticeMergeMode? kind, HybridLogicalClock? deletedUpTo, Guid[]? names)
        {
            using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
                await CopyBatch.SendAsync(new LwwEntry(it.Key, row, kind) { DeletedUpTo = deletedUpTo, OpenChanges = names }, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        }
    });

    /// <summary>
    /// A plain value has replaced a counter in another shard, and its copy says so by its own stamp. A third shard that had the key before logs an older plain value late. That one loses, and the key keeps its value.
    /// </summary>
    [Test]
    public Task An_older_value_of_another_shard_does_not_delete_the_copied_one([Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        await it.WriteAsync(it.Key, 8);
        var stamp = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), 3);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 16), stamp), LatticeMergeMode.LwwRegister) { DeletedUpTo = stamp, OpenChanges = [] },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, await PlainAsync(LatticeMergeMode.GCounter, 4)) with { Timestamp = at, ShardIndex = 1 });

        for (var opening = 1; opening <= 3; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(16), $"{how}, opening {opening}");
    });

    /// <summary>
    /// A copied row names the batch as open, and stands on a delete that is newer than the batch's change. The batch's end comes in parts, and the first is for another key. The leaf opens before the one for this key
    /// comes: that change has been confirmed and counts.
    /// </summary>
    [Test]
    public Task A_name_outlives_the_part_of_an_end_that_is_for_another_key([Values] bool isInSnapshot, [Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var other = DeferredWorkKey(1, 30);
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var batch = Guid.NewGuid();
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 3)), LatticeMergeMode.GCounter) { DeletedUpTo = Later(at, 2), OpenChanges = [batch] },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        it.Decide(batch);
        if (isInSnapshot)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        it.Leaf.Wal[0].GrowTo(Math.Max(1, it.Leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed: true));
        await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [other] = await PlainAsync(LatticeMergeMode.GCounter, 1) });

        await ReadAfterAsync(it, how, other);
        await EndAsync(it, batch, (GCounterState(("p1", 1), ("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: Later(at, 1));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(10), "the end has come");
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(10), $"{how}, after the end");
    });

    /// <summary>
    /// A batch changes two counters. This leaf has the prepare of one of them. It knows the other one's change only by its name, from the copied row. The batch is decided, and a plain write
    /// or a delete of the first key makes the leaf carry the batch out before its end comes. That end brings the change of the other key, which has been confirmed and counts.
    /// </summary>
    [Test]
    public Task A_change_known_by_name_counts_although_the_leaf_carried_the_batch_out_before_for_another_key(
        [Values("write", "delete", "none")] string first, [Values] bool isChangedHere, [Values] bool isInSnapshot, [Values] bool isResize, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var other = DeferredWorkKey(1, 30);
        var at = Later(HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()), -10);
        var batch = Guid.NewGuid();
        await StageOnAsync(it.Leaf.Grain, batch, 1, other);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(await PlainAsync(LatticeMergeMode.GCounter, 8), Later(at, 3)), LatticeMergeMode.GCounter) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [batch] },
                rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        it.Decide(batch);

        if (first == "write")
            await it.Leaf.Grain.SetAsync(other, await PlainAsync(LatticeMergeMode.GCounter, 64));
        else if (first == "delete")
            await it.Leaf.Grain.DeleteAsync(other);
        using var all = Assert.EnterMultipleScope();
        Assert.That(async () => await it.ReadAsync(it.Key), Throws.TypeOf<StaleShardRoutingException>(), "the batch is committed, and its change has not come");
        if (isChangedHere)
            await it.WriteAsync(it.Key, 32);
        // The snapshot names the batch for this key, and an opening after the end can start from it.
        if (isInSnapshot)
            await it.Leaf.Grain.CaptureSnapshotAsync();
        await EndAsync(it, batch, (GCounterState(("p1", 1), ("r2", 2)), GCounterDeltaBytes("r2", 2)), stamp: Later(at, 1));

        var expected = 10 + (isChangedHere ? 32 : 0);
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "the open leaf");
        await it.PadAsync();
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(expected), "a backup of the whole log");
        for (var opening = 1; opening <= 3; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(expected), $"{how}, opening {opening}");
    });
}
