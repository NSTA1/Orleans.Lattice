using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>What a batch's delete leaves of a counter, whatever the order in which prepares, ends and writes come, and after every way to open the leaf (issues #7162 and #7192).</summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A counter is changed between the prepare and the commit of a batch that deletes it. That change stays and the older one, of a batch too,
    /// is gone. Where the cluster replicates, the delete leaves the key alone with all that is in it. An opening finds the same.
    /// </summary>
    [Test]
    public async Task What_a_batchs_delete_leaves_of_a_counter_that_is_changed_beside_it_is_there_after_an_opening(
        [Values] bool replicates, [Values("before the delete", "after the change")] string olderEnds, [Values] bool logsEnds, [Values(0, 1)] int readLast,
        [Values("opens from the log", "opens from a snapshot", "is rebuilt", "is in a snapshot of the shard")] string how)
    {
        var it = replicates ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { ClusterId = "east" }
            : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, readLast) { Undeclared = true };
        await it.OpenAsync();
        LeafBaselineFreeze? frozen = null;
        if (how.EndsWith("shard"))
        {
            it.Leaf.Map = ShardMap.CreateDefault(1, 1);
            it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));
            frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
            logsEnds = true;
        }

        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        var left = replicates ? 9 : 8;
        using (LatticeStagedKindContext.With(it.Key, LatticeMergeMode.GCounter))
            await it.PrepareAsync(a, 1);
        if (olderEnds.StartsWith("before"))
            await EndAsync(a);
        await StageDeleteAsync(it, b, it.Key);
        await it.WriteAsync(it.Key, 8);
        if (olderEnds.StartsWith("after"))
            await EndAsync(a);
        await EndAsync(b);
        await it.PadAsync();
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(left), "the open leaf");

        if (frozen is not null)
        {
            var rows = await it.Leaf.Grain.FoldTailOntoFrozenAsync(frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], CancellationToken.None);
            Assert.That(it.Decode(rows.Single(row => row.Key == it.Key).Value.Value!), Is.EqualTo(left));
            return;
        }

        if (how == "is rebuilt")
            await RebuildAsync(it);
        Assert.That(how == "is rebuilt" ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(left));

        async Task EndAsync(Guid batch)
        {
            it.Decide(batch);
            if (logsEnds)
                it.LogEnd(batch, committed: true);
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true);
        }
    }

    /// <summary>
    /// The batch that deletes is confirmed, and before its end comes the older change ends over an ordinary delete and the leaf
    /// stops. Many batches have ended in between, so the opening applies the delete's end before it reads the row that the change left.
    /// </summary>
    [Test]
    public async Task A_batchs_delete_that_is_applied_early_removes_the_row_that_an_older_change_left([Values(0, 70)] int batchesBetween, [Values(0, 1)] int partition, [Values] bool isRebuilt)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        var key = DeferredWorkKey(partition, 30);
        await it.WriteAsync(key, 8);
        var (a, b) = (Guid.NewGuid(), Guid.NewGuid());
        using (LatticeStagedKindContext.With(key, LatticeMergeMode.GCounter))
            await it.PrepareAsync(a, 2, key);
        await StageDeleteAsync(it, b, key);
        await it.Leaf.Grain.DeleteAsync(key);
        it.Decide(a);
        it.Decide(b);
        it.LogEnd(b, committed: true);
        await it.GoOnAsync(batchesBetween);
        await it.Leaf.Grain.ApplyTxTerminalAsync(a, committed: true);
        it.LogEnd(a, committed: true);
        await it.PadAsync();

        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        if (isRebuilt)
            await RebuildAsync(it);
        Assert.That(await it.ReadAsync(key), Is.Null);
    }

    /// <summary>
    /// The same in a random order of events. A batch is confirmed at some point, and its end reaches the leaf and the log
    /// later, or more than once, or never. The leaf always holds what was added since the last confirmed delete, and a batch
    /// that was prepared before a batch's delete adds nothing after it. Without the repair about one seed in eight was wrong.
    /// </summary>
    [Test]
    public async Task A_counter_holds_what_was_added_since_a_batch_deleted_it_in_any_order_of_events(
        [Range(1, 120)] int seed, [Values] bool rarely)
    {
        var random = new Random(seed * 7919);
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, seed % 2) { Undeclared = true, WritesRowRarely = rarely };
        await it.OpenAsync();
        var story = new List<string>();
        var holds = new HashSet<int>();
        var open = new List<BatchInAStory>();
        var decided = new List<BatchInAStory>();
        var next = 1;
        var hasBeenBusy = false;
        async Task CheckAsync(string when)
        {
            var sum = holds.Sum();
            Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(sum == 0 ? null : (int?)sum), $"{when}: {string.Join(", ", story)}");
        }

        for (var step = 0; step < 14; step++)
            await StepAsync(isMeanwhile: false);

        async Task StepAsync(bool isMeanwhile)
        {
            var isDeleteOpen = open.Exists(static batch => batch.Staged is null);
            switch (isMeanwhile ? random.Next(11) : random.Next(17))
            {
                // What begins beside an undecided delete has no place in the order that is certain.
                case <= 3 when isDeleteOpen:
                    break;
                case 0 or 1:
                    story.Add($"change {next}");
                    await it.WriteAsync(it.Key, next);
                    holds.Add(next);
                    next *= 2;
                    break;
                case 2 or 3:
                    story.Add($"prepare {next}");
                    open.Add(new(Guid.NewGuid(), next, await StageAsync(it, next)));
                    await PrepareAsync(it, open[^1].Id, open[^1].Staged!.Value);
                    next *= 2;
                    break;
                case 4 when open.Count > 0:
                    var one = open[random.Next(open.Count)];
                    Confirm(one);
                    break;
                case 5 or 6 when !isDeleteOpen:
                    story.Add("a batch prepares a delete");
                    var delete = new BatchInAStory(Guid.NewGuid(), 0, null);
                    await StageDeleteAsync(it, delete.Id);
                    open.Add(delete);
                    if (random.Next(2) == 0)
                        Confirm(delete);
                    break;
                case 7 or 8 when decided.Count > 0:
                    var ending = decided[random.Next(decided.Count)];
                    story.Add($"end of {ending.Amount}");
                    await EndAsync(ending);
                    break;
                case 9 when decided.Count > 0:
                    var logged = decided[random.Next(decided.Count)];
                    story.Add($"end of {logged.Amount} is logged");
                    it.LogEnd(logged.Id, committed: true);
                    break;
                case 10:
                    story.Add("delete");
                    await it.Leaf.Grain.DeleteAsync(it.Key);
                    holds.Clear();
                    break;
                case 11:
                    story.Add("snapshot");
                    await StoreSnapshotAsync(it);
                    break;
                case 12:
                    story.Add("opens");
                    it.Leaf.Crash();
                    await it.Leaf.ActivateAsync();
                    break;
                case 13:
                    var reads = random.Next(2) == 0;
                    story.Add(reads ? "reads on" : "is rebuilt");
                    await (reads ? it.Leaf.Grain.DriveStarvedCheckpointAsync() : RebuildAsync(it));
                    break;
                case 14:
                    // A leaf reads its log while it serves, and need not read as far as the log goes by now.
                    story.Add("reads on, and meanwhile (");
                    var (calls, before) = (random.Next(1, 4), random.Next(3));
                    foreach (var log in it.Leaf.Wal)
                    {
                        log.OnRead = async () =>
                        {
                            if (before-- > 0)
                                return;
                            while (calls-- > 0)
                                await StepAsync(isMeanwhile: true);
                        };
                    }

                    await it.Leaf.Grain.DriveStarvedCheckpointAsync();
                    foreach (var log in it.Leaf.Wal)
                        log.OnRead = null;
                    story.Add(")");
                    break;
                case 15:
                    story.Add("opens from a snapshot that claims less");
                    await ReadAfterAsync(it, "opens from a snapshot that claims less", it.Key);
                    break;
                case 16 when !hasBeenBusy:
                    // More than an opening leaf holds back until it has read all.
                    story.Add("70 batches end on another key");
                    hasBeenBusy = true;
                    await it.GoOnAsync(70);
                    break;
            }

            await CheckAsync("open leaf");
        }

        await it.PadAsync();
        foreach (var way in new[] { "reads on", "opens from the log", "opens from a snapshot", "is rebuilt" })
        {
            if (way == "is rebuilt")
                await RebuildAsync(it);
            else
                await ReadAfterAsync(it, way, it.Key);
            await CheckAsync(way);
            foreach (var batch in decided)
                await EndAsync(batch);
            await CheckAsync(way + ", all ends again");
        }

        void Confirm(BatchInAStory batch)
        {
            story.Add(batch.Staged is null ? "the delete is confirmed" : $"{batch.Amount} is confirmed");
            it.Decide(batch.Id);
            decided.Add(batch);
            open.Remove(batch);
            if (batch.Staged is null)
            {
                holds.Clear();
                open.ForEach(static earlier => earlier.IsDeleted = true);
            }
            else if (!batch.IsDeleted)
            {
                holds.Add(batch.Amount);
            }
        }

        async Task EndAsync(BatchInAStory batch)
        {
            if (batch.Staged is { } staged && random.Next(2) == 0)
                await BPlusLeafGrainTests.EndAsync(it, batch.Id, staged);
            else
                await it.Leaf.Grain.ApplyTxTerminalAsync(batch.Id, committed: true);
        }
    }

    /// <summary>A batch that adds an amount, or one that deletes the key if nothing is staged.</summary>
    private sealed record BatchInAStory(Guid Id, int Amount, (byte[] Value, byte[] Delta)? Staged)
    {
        /// <summary>A batch's delete that was prepared later has been confirmed.</summary>
        internal bool IsDeleted { get; set; }
    }

    /// <summary>
    /// The key has 8 from a batch, a batch deletes it, and another batch adds 2 in between and ends first. In a tree that declares its kind the delete finds a
    /// newer row and removes nothing, as in v10.6.0 (issue #7192). An opening says the same: else a cluster whose silo has stopped would differ from the
    /// other one for good. In a tree that declares nothing the delete removes the 8.
    /// </summary>
    // g and b prepare the changes, v the delete, i adds 4 at once; a capital is the batch's end.
    [TestCase("gGvbBV", 10, 2)]
    [TestCase("gvGbBV", 10, 2)]
    [TestCase("gvbGBV", 10, 2)]
    [TestCase("igGvbBV", 14, 2)]
    [TestCase("giGvbBV", 14, 2)]
    [TestCase("gGvV", null, null)]
    [TestCase("gvVG", null, null)]
    public async Task What_a_batchs_delete_leaves_is_the_same_after_every_opening(string order, int? declared, int? undeclared)
    {
        foreach (var isDeclared in new[] { true, false })
        {
            foreach (var how in new[] { "stays open", "opens from the log", "opens from a snapshot", "online snapshot", "a backup of the whole log" })
            {
                var it = isDeclared ? new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { ClusterId = "here" }
                    : new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
                await it.OpenAsync();
                var batches = "gbv".ToDictionary(static name => name, static _ => Guid.NewGuid());
                foreach (var step in order)
                {
                    switch (step)
                    {
                        case 'i': await it.WriteAsync(it.Key, 4); break;
                        case 'g': await StageOnAsync(it.Leaf.Grain, batches[step], 8, it.Key); break;
                        case 'b': await StageOnAsync(it.Leaf.Grain, batches[step], 2, it.Key); break;
                        case 'v': await StageOnAsync(it.Leaf.Grain, batches[step], null, it.Key); break;
                        default: await it.CommitAsync(batches[char.ToLowerInvariant(step)]); break;
                    }
                }

                var shown = how switch
                {
                    "stays open" => await it.ReadAsync(it.Key),
                    "a backup of the whole log" => FoldOf(it.Leaf.Wal, it.Key, isDeclared ? "here" : null, declared: isDeclared ? LatticeMergeMode.GCounter : null) is { } value ? it.Decode(value) : null,
                    _ => await ReadAfterAsync(it, how, it.Key),
                };
                Assert.That(shown, Is.EqualTo(isDeclared ? declared : undeclared), $"declared: {isDeclared}, {how}");
            }
        }
    }

    /// <summary>
    /// A backup folds a log that v10.6.0 has written. Its records name neither the delete a change was made on nor the batches a delete had found open. The
    /// batch's end in the log says that its change was over before the delete, which another cluster's batch or a caller here made: it is gone. One that ended
    /// after the delete counts, as on a leaf of v10.6.0. So does one that was prepared after it, also if only another shard's end is there, whose clock is behind.
    /// </summary>
    [Test]
    public void A_backup_of_a_log_of_v10_6_0_leaves_out_what_had_ended_before_the_delete(
        [Values("another cluster's batch", "a caller here")] string by, [Values("before", "after", "prepared after, and another shard's clock is behind")] string ended, [Values(null, "here")] string? change)
    {
        static HybridLogicalClock At(int ticks) => new() { WallClockTicks = ticks };
        var (added, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        var shapes = new CrdtShapeRegistry();
        shapes.Register(MaterialiserTreeId, CrdtShape.ForGCounter());
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, shapes, localOriginClusterId: "here") { Shard = 0, DeclaredKind = LatticeMergeMode.GCounter };
        var isTheirs = by.StartsWith("another");
        LatticeMutation[] log =
        [
            new() { TreeId = MaterialiserTreeId, Kind = MutationKind.Set, Key = "k", Value = GCounterState(("old", 16), ("r8", 8)), Delta = GCounterDeltaBytes("r8", 8), Mode = LatticeMergeMode.GCounter, Timestamp = At(ended.StartsWith("prepared") ? 35 : 10), TransactionId = added, IsPrepared = true, PrepareStampOriginal = true, OriginClusterId = change },
            new() { TreeId = MaterialiserTreeId, Kind = MutationKind.Delete, Key = "k", IsTombstone = true, Mode = LatticeMergeMode.GCounter, Timestamp = At(30), OriginClusterId = isTheirs ? "west" : change, TransactionId = isTheirs ? deletes : Guid.Empty, IsBackstop = isTheirs, IsMigrated = isTheirs },
        ];
        LatticeMutation[] ends = [new() { TreeId = MaterialiserTreeId, Kind = MutationKind.TxCommit, Key = "0", TransactionId = added, Timestamp = At(ended == "after" ? 40 : 20), ShardIndex = ended.StartsWith("prepared") ? 1 : 0 }];

        foreach (var record in log)
            folder.Apply(record, 0, record.Timestamp.WallClockTicks);
        folder.CancelChangesBeforeDeletesOf(ends);
        foreach (var end in folder.InApplyOrder(ends))
            folder.Apply(end);

        var row = folder.Materialize().Single(static row => row.Key == "k");
        long? shown = row.Value.IsTombstone ? null : ((GCounter)CrdtShape.ForGCounter().DeserializeState(row.Value.Value!)).Value;
        Assert.That(shown, Is.EqualTo(ended == "before" ? null : (long?)8));
    }
}
