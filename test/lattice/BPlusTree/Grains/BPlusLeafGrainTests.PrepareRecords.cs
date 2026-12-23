using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6972. An undecided prepare the leaf appended itself is rebuilt from its log record, or
/// from the leaf's row once its key has moved, so no checkpoint may pass it before the row holds it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>Appends a leaf's own records to the partition logs its replays read.</summary>
    private sealed class DeferredWorkWriter(GrowingWal[] wal, bool reportsOffsets) : ICommitLogWriter
    {
        /// <summary>While set, an append lands and its reply waits.</summary>
        internal TaskCompletionSource? HoldReplies { get; set; }

        public async Task<long> AppendAsync(WalRecord entry, CancellationToken cancellationToken = default) =>
            (await AppendManyAsync([entry], cancellationToken))[0];

        private long Append(WalRecord entry)
        {
            var partition = wal[WalPartitionHash.Compute(entry.Key, wal.Length)];
            partition.GrowTo(Math.Max(1, partition.NewestOffset + 1), _ => WalRecordConverter.FromWalRecord(entry));
            return reportsOffsets ? partition.NewestOffset : -1L;
        }

        public async Task<IReadOnlyList<long>> AppendManyAsync(IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken = default)
        {
            var offsets = new long[entries.Count];
            for (var i = 0; i < offsets.Length; i++)
                offsets[i] = Append(entries[i]);
            if (HoldReplies is { } hold)
                await hold.Task;
            return offsets;
        }
    }

    private static Task PrepareAsync(BPlusLeafGrain grain, Guid saga, params string[] keys) =>
        PrepareAsync(grain, saga, DeferredWorkValue("saga"), keys);

    private static async Task PrepareAsync(BPlusLeafGrain grain, Guid saga, byte[] value, params string[] keys)
    {
        LatticeTransactionContext.Set(saga);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            if (keys.Length == 1)
                await grain.SetAsync(keys[0], value);
            else
                await grain.SetManyAsync([.. keys.Select(k => new KeyValuePair<string, byte[]>(k, value))]);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Checkpoint_hint_stops_below_every_undecided_prepare_the_leaf_appended(bool batch)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true };
        await leaf.ActivateAsync();
        var saga = Guid.NewGuid();
        var keys = new[] { DeferredWorkKey(1), DeferredWorkKey(1, 1) };
        if (batch)
            await PrepareAsync(leaf.Grain, saga, keys);
        else
            foreach (var key in keys)
                await PrepareAsync(leaf.Grain, saga, key);
        // The row records the first prepare only, as after a replay that read no further.
        leaf.State.State.UnresolvedReplayWork = [new UnresolvedReplayWorkEntry(1, 1, BuildPreparedSet(saga, keys[0], DeferredWorkValue("saga")))];

        await leaf.Grain.SetCheckpointOffsetHintsAsync([5, 5]);

        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(0), Is.EqualTo(5), "no prepare lies in this partition");
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(1), Is.EqualTo(1), "the second prepare's record is at offset 2");

        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: false);
        await leaf.Grain.SetCheckpointOffsetHintsAsync([5, 5]);
        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(1), Is.EqualTo(5), "nothing is left to hold it");
    }

    [Test]
    public async Task Prepare_whose_append_reported_no_offset_holds_its_partition()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, ReportsOffsets = false };
        await leaf.ActivateAsync();
        await PrepareAsync(leaf.Grain, Guid.NewGuid(), DeferredWorkKey(1));

        await leaf.Grain.SetCheckpointOffsetHintsAsync([5, 5]);

        Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(1), Is.EqualTo(-1));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Drive_passes_an_orphaned_prepare_the_leaf_appended_by_recording_it(bool divided)
    {
        // Issue #2183: a saga that never ends must not hold the log's trimming for good, whether
        // or not the leaf divided over its prepares, and although the leaf gets no more writes.
        var leaf = new DeferredWorkLeaf { WritesLog = true };
        if (divided)
        {
            (leaf, _, _) = await DivideOverPreparesAsync();
        }
        else
        {
            await leaf.ActivateAsync();
            await PrepareAsync(leaf.Grain, Guid.NewGuid(), "a", "z");
        }

        await leaf.Grain.DriveStarvedCheckpointAsync();

        for (var p = 0; p < DeferredWorkPartitions; p++)
        {
            var newest = leaf.Wal[p].Head - 1;
            Assert.That((leaf.Grain.GetCurrentCheckpointForPartition(p), leaf.Grain.DurableSnapshotCoverageForPartition(p)),
                Is.EqualTo((newest, newest)), $"the pin of partition {p} is the lower of the two");
        }

        Assert.That(leaf.Row.UnresolvedReplayWork?.Select(e => e.Mutation.Key), Is.EquivalentTo(new[] { "a", "z" }));
    }
    [TestCase(true)]
    [TestCase(false)]
    public async Task Division_records_a_moved_prepare_in_the_donors_row_until_its_saga_ends(bool committed)
    {
        var (leaf, saga, moved) = await DivideOverPreparesAsync();
        Assert.That(leaf.Row.UnresolvedReplayWork?.Select(e => e.Mutation.Key), Is.EqualTo(new[] { moved }),
            "the donor's replay skips a key it no longer declares; it still reads the one it kept");

        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.PendingTransactionCount, Is.EqualTo(1), "precondition: the donor rebuilt its prepares");
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed);

        await leaf.Sibling.Received(committed ? 1 : 0).ApplyTxTerminalAsync(
            saga, true, Arg.Is<IReadOnlyDictionary<string, byte[]>>(v => v.Count == 1 && v.ContainsKey(moved)));
        Assert.That(leaf.State.State.UnresolvedReplayWork?.Where(e => e.Mutation.Key == moved), Is.Null.Or.Empty);
    }

    [Test]
    public async Task Leaf_a_graft_narrows_records_the_prepares_it_stops_declaring()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true };
        await leaf.ActivateAsync();
        await PrepareAsync(leaf.Grain, Guid.NewGuid(), "a", "z");

        await leaf.Grain.NarrowHighKeyAsync("m", GrainId.Create("leaf", "graft"));
        await leaf.ActivateAsync();

        Assert.That(leaf.State.State.UnresolvedReplayWork?.Select(e => e.Mutation.Key), Has.Member("z"));
        Assert.That(leaf.Grain.PendingTransactionCount, Is.EqualTo(1));
    }
    /// <summary>A leaf that prepares its lowest and its highest key and then divides between them.</summary>
    private static async Task<(DeferredWorkLeaf Leaf, Guid Saga, string Moved)> DivideOverPreparesAsync()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafBytes = 1024 };
        await leaf.ActivateAsync();
        var saga = Guid.NewGuid();
        await PrepareAsync(leaf.Grain, saga, "a", "z");
        for (var i = 0; i < 6; i++)
            await leaf.Grain.SetAsync($"m{i}", new byte[256]);
        Assert.That(leaf.Row.HighKeyExclusive, Is.Not.Null, "precondition: the leaf divided");
        return (leaf, saga, "z");
    }

    /// <summary>
    /// The record is in the log before the leaf learns its offset. A division that read the log's
    /// heads in that gap must not give the leaf a checkpoint past it.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task Division_waits_for_a_prepare_whose_append_has_not_replied(bool batch)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafBytes = 1024 };
        await leaf.ActivateAsync();
        for (var i = 0; i < 3; i++)
            await leaf.Grain.SetAsync($"m{i}", new byte[256]);
        var saga = Guid.NewGuid();
        var replies = leaf.Writer!.HoldReplies = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var prepare = batch ? PrepareAsync(leaf.Grain, saga, "a", "z") : PrepareAsync(leaf.Grain, saga, "a");
        leaf.Writer.HoldReplies = null;
        var division = leaf.Grain.SetAsync("m3", new byte[512]);
        try
        {
            Assert.That((prepare.IsCompleted, division.IsCompleted, leaf.Row.HighKeyExclusive), Is.EqualTo((false, false, (string?)null)));
        }
        finally
        {
            replies.SetResult();
        }

        await Task.WhenAll(prepare, division);

        Assert.That(leaf.Row.HighKeyExclusive, Is.Not.Null, "precondition: the leaf divided");
        await leaf.ActivateAsync();
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);
        Assert.That(await leaf.Grain.GetAsync("a"), Is.EqualTo(DeferredWorkValue("saga")));
        await leaf.Sibling.Received(batch ? 1 : 0).ApplyTxTerminalAsync(
            saga, true, Arg.Is<IReadOnlyDictionary<string, byte[]>>(v => v.ContainsKey("z")));
    }

    /// <summary>
    /// The wait ends with the saga, or with the drive that records its prepares in the row: a saga
    /// that never ends must not stop the leaf dividing (issue #2183).
    /// </summary>
    [TestCase(true, 1, (int)BPlusLeafGrain.MaxRecordedPrepareBytesToDivide)]
    [TestCase(false, 1, (int)BPlusLeafGrain.MaxRecordedPrepareBytesToDivide)]
    [TestCase(true, 2048, 1)]
    public async Task Leaf_divides_only_once_the_prepares_it_would_record_fit_its_row(bool sagaEnds, int prepares, int valueBytes)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafBytes = 1024 };
        await leaf.ActivateAsync();
        var saga = Guid.NewGuid();
        await PrepareAsync(leaf.Grain, saga, new byte[valueBytes], [.. Enumerable.Range(0, prepares).Select(i => $"z{i:D4}")]);
        for (var i = 0; i < 6; i++)
            await leaf.Grain.SetAsync($"m{i}", new byte[256]);

        Assert.That(leaf.Row.HighKeyExclusive, Is.Null, "the row could not take the prepare");

        if (sagaEnds)
            await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);
        else
            await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.SetAsync("m6", new byte[256]);

        Assert.That(leaf.Row.HighKeyExclusive, Is.Not.Null);
        Assert.That(await leaf.Grain.GetAsync("m0"), Has.Length.EqualTo(256), "it took writes while it waited");
    }

    [Test]
    public async Task Moved_crdt_prepare_survives_a_restart_of_the_donor_with_its_delta()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafBytes = 1024, MergeMode = LatticeMergeMode.OrSet };
        await leaf.ActivateAsync();
        var saga = Guid.NewGuid();
        var (delta, state) = (SingleAddOrSetDelta("x", "r1"), await OrSetStateWithAsync("x", "r1"));
        using (LatticeDeltaContext.With(delta))
            await PrepareAsync(leaf.Grain, saga, state, "z");
        for (var i = 0; i < 6; i++)
            await leaf.Grain.SetAsync($"m{i}", new byte[256]);

        var recorded = leaf.Row.UnresolvedReplayWork!.Single().Mutation;
        Assert.That((recorded.Key, recorded.Mode, recorded.Delta), Is.EqualTo(("z", LatticeMergeMode.OrSet, delta)));
        await leaf.ActivateAsync();
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);
        await leaf.Sibling.Received(1).ApplyTxTerminalAsync(
            saga, true, Arg.Is<IReadOnlyDictionary<string, byte[]>>(v => v["z"].SequenceEqual(state)));
    }

    /// <summary>With the ledger turned off, a replayed prepare is not in the row until its key moves.</summary>
    [Test]
    public async Task Division_records_a_moved_prepare_that_was_replayed_with_the_ledger_off()
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, MaxLeafBytes = 1024, Cap = 0 };
        await leaf.ActivateAsync();
        var saga = Guid.NewGuid();
        await PrepareAsync(leaf.Grain, saga, "a", "z");
        await leaf.ActivateAsync();
        Assert.That(leaf.State.State.UnresolvedReplayWork, Is.Null.Or.Empty, "precondition: the ledger is off");
        for (var i = 0; i < 6; i++)
            await leaf.Grain.SetAsync($"m{i}", new byte[256]);
        await leaf.ActivateAsync();

        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);

        Assert.That(await leaf.Grain.GetAsync("a"), Is.EqualTo(DeferredWorkValue("saga")));
        await leaf.Sibling.Received(1).ApplyTxTerminalAsync(
            saga, true, Arg.Is<IReadOnlyDictionary<string, byte[]>>(v => v.ContainsKey("z")));
    }

    /// <summary>
    /// A drive records an undecided prepare and moves the checkpoint past it, both pending. The
    /// next drive does not read that partition again, because its read fails. The stop must not then save that
    /// checkpoint without the record.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task Stop_never_saves_a_checkpoint_past_an_undecided_prepare_it_does_not_record(bool driven)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, PersistInterval = TimeSpan.FromHours(1) };
        await leaf.ActivateAsync();
        var saga = Guid.NewGuid();
        await PrepareAsync(leaf.Grain, saga, DeferredWorkKey(1));
        if (driven)
        {
            // Partition 1 has less to read, so each drive reads it first.
            leaf.Wal[0].GrowTo(3, _ => BuildCommittedSet(DeferredWorkKey(0), DeferredWorkValue("v"), hlcPhysical: 100));
            await DriveFailingAtAsync(0);
            Assert.That(leaf.Grain.GetCurrentCheckpointForPartition(1), Is.EqualTo(1), "precondition: the first drive passed the prepare");
            Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition?[1] ?? -1, Is.EqualTo(-1), "precondition: and saved nothing");
            await DriveFailingAtAsync(1);
        }

        async Task DriveFailingAtAsync(int partition)
        {
            var failed = false;
            leaf.Wal[partition].OnRead = () => { failed = true; throw new IOException("the read failed"); };
            try { await leaf.Grain.DriveStarvedCheckpointAsync(); } catch (IOException) { }
            leaf.Wal[partition].OnRead = null;
            Assert.That(failed, Is.True, "precondition: the drive failed there");
        }
        await leaf.RestartAsync(cleanly: true);
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);

        Assert.That(await leaf.Grain.GetAsync(DeferredWorkKey(1)), Is.EqualTo(DeferredWorkValue("saga")));
    }
}
