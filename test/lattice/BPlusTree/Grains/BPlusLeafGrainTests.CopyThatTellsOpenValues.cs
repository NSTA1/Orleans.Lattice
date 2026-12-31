using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A copied row says which batches are open that write its key or delete it, and what each leaves of it (issue #7131). The letters are those of <c>CopyBesideBatchesAsync</c>. In all orders the key
/// holds 8 first, p is a batch that adds 2, X one that writes 4 or deletes the key, and a adds 1. The coordinator reads a page at g, and it arrives at the next &gt;.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>Both batches are decided before the sweep, or before the copy's leaf stores a snapshot (T). The 8 does not count again, whoever opens.</summary>
    [Test]
    public Task What_a_decided_batch_replaced_does_not_come_back_in_the_copy(
        [Values("Xupqc|g>ef", "Xupqc|g>fe", "Xupqc|g>!ef", "Xupqc|g>e!f", "Xcpq|aguTef>", "Xcpq|aguT>ef", "cpqX|gaTuf>e", "Xacpq|guTef>", "pcXu|qfe", "pcXu|qef", "pcXu|g>qe", "pcXu|qe", "pXuc|qe", "pXuc|qef")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>A page and a write that the source passes on cross, and a page comes twice. The end comes before, between and after them.</summary>
    [Test]
    public Task What_a_copy_says_of_an_open_value_counts_only_for_the_row_that_is_there(
        [Values("Xc|ga>uf", "Xc|g>auf", "Xc|ag>uf", "Xc|guf>", "Xc|gau>f", "Xc|gauf>", "Xac|g>uf", "Xac|guf>", "Xac|g>g>uf", "Xac|g>ag>uf", "Xac|gag>uf", "Xac|g>g>auf", "Xac|g>ugf>", "Xac|g>guf>",
            "pXc|gaq>euf", "pXc|gqe>auf", "pXac|qeg>uf", "pXac|gqe>uf", "pXac|g>qeuf", "Xapc|gqe>uf", "Xapc|g>ufqe")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// The sweep does not bring a value that a newer row is over, so the new shard knows of it from the row alone. It ends before the page comes, after the last one, after an opening, and after a snapshot (T).
    /// </summary>
    [Test]
    public Task A_batch_that_only_a_copied_row_names_ends_in_the_copy(
        [Values("Xac|g>uf", "Xac|gu>f", "Xac|guf>", "Xac|g>!uf", "Xac|g>u!f", "Xac|g>Tuf", "Xac|g>T!uf", "Xac|g>uTf", "Xac|g>T!u!f", "Xac|g>aTuf", "Xac|g>T!auf")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// The batch ends while the page is on its way, and the leaf opens before the page comes. So it has only the log to say that the end was here.
    /// </summary>
    [Test]
    public Task A_page_that_comes_after_an_end_and_an_opening_does_not_bring_back_what_the_batch_replaced(
        [Values("Xac|guf!>", "Xc|guf!>", "Xc|gauf!>", "pXac|guf!>", "Xacpq|guef!>", "Xacpq|guf!e>", "Xac|gu!f!>")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// The key was deleted (d) while the value was open, and an increase (p) was made on that. A copy brings no deleted key, so the new shard hears of the delete from the increase alone. The value was replaced: only the 2 counts.
    /// </summary>
    [Test]
    public Task An_open_change_says_in_the_copy_which_delete_it_was_made_on(
        [Values("Xdpc|g>qeuf", "Xdpc|g>ufqe", "Xdpc|gqe>uf", "Xdpc|gqeuf>", "Xdpqc|g>euf", "Xdpqc|g>ufe", "Xdpc|g>qTeuf", "Xdpc|g>qeT!uf", "Xdpc|g>T!qe!uf")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, expected: 2);

    /// <summary>
    /// An older change (p) ends on a value (w: 16) that was written over a newer open batch, and goes when that ends. The end names no key, as a resized tree tells it to the shards that its slots have moved to since.
    /// </summary>
    [Test]
    public Task An_end_that_names_no_key_takes_the_older_change_out_of_the_copy(
        [Values("pXwc|g>qeuf", "pXwc|g>qe!uf", "pXwc|g>qeT!uf")] string order, [Values] bool isDelete, [Values] bool isResize) =>
        ReadsAsTheSourceAsync(order, isDelete, isResize, endsBringValues: false, expected: 16);

    /// <summary>
    /// The batch is over for all, and the copy's leaf has forgotten that: its log was trimmed (T), and it has opened. Then a page comes that was read before. The key can be read, and the next copy does not hand the batch on.
    /// </summary>
    [Test]
    public Task A_batch_that_is_over_is_not_handed_on_by_the_next_copy(
        [Values("aXc|g>gbT!>", "aXc|ag>gbT!>", "Xac|g>gbT!>", "Xac|gb!>", "Xac|g>gufT!>", "Xac|gb>")] string order, [Values] bool isDelete, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, tellsAll: false);
        Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(await AmountAsync(from, "m11k")));

        var leaf = to.LeafOf((await to.Root.GetLeafIdForKeyAsync("m11k"))!.Value).Grain;
        var (row, page) = ((await leaf.GetLiveRawEntriesAndNextSiblingAsync()).Entries.Find(static row => row.Key == "m11k"), (await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 64)], 64)).Delta);

        Assert.That((row.OpenReplacements, page.OpenReplacements), Is.EqualTo(((BatchOpenElsewhere[]?)null, (Dictionary<string, BatchOpenElsewhere[]>?)null)));
    });

    /// <summary>A side that is on an older build says nothing of the open values, or does not read it. What the stamps can tell is right as it was.</summary>
    [Test]
    public Task An_older_build_on_either_side_leaves_the_copy_to_the_stamps(
        [Values("Xc|g>uf", "Xc|guf>", "Xcuf|g>", "Xufc|g>", "Xcu|g>f", "pXc|g>qeuf", "pqeXc|g>uf", "Xufpc|g>qe")] string order, [Values("source", "target")] string old,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, old == "target" ? [LatticeEventConstants.CopyOpenReplacementsRequestContextKey] : null, isSourceOld: old == "source");

    /// <summary>
    /// The batch has ended in the copy, and its leaf has opened while the move is on (!). Then the key is deleted where it comes from (d). The row that the end left there is no newer write of the copy's own.
    /// </summary>
    [Test]
    public Task A_key_that_is_deleted_after_a_batch_has_ended_does_not_come_back_in_the_copy(
        [Values("Xca|uf!dg>", "cXa|uf!g>d", "cXa|guf!>d", "cXa|guf!d>", "Xca|guf!>d", "cXa|g>uf!d", "cXa|uf!dg>g>", "Xca|g>uf!dg>", "cXa|g>uf!dg>g>")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, isGone: true);

    /// <summary>
    /// The same value is written before and after the batch's prepare, and a page that was read between the two comes after the second. It says that the batch replaces the first, which is not the row that is here.
    /// </summary>
    [Test]
    public Task A_page_of_the_older_of_two_equal_writes_says_nothing_of_the_newer(
        [Values("cwX|gw>uf", "cwX|gwu>f", "cwX|gw>g>uf", "cwX|gwg>uf", "cw|Xgw>uf", "wcX|gw>uf", "caX|ga>uf", "caX|gau>f", "caX|ga>g>uf", "ca|Xga>uf", "acX|ga>uf")] string order,
        [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, expected: order.Contains('w') ? 16 : null);

    /// <summary>
    /// The copy's leaf has opened (!), so it knows the open batch (X) from the record of the copied row alone. Then it divides (h), and the new leaf still knows what the end leaves of the row.
    /// </summary>
    [Test]
    public Task A_new_leaf_of_the_copy_knows_what_a_copied_row_has_told_before_an_opening(
        [Values("Xac|g>!huf", "Xac|g>!uhf", "Xac|g>!h!uf", "cXa|g>!huf", "Xac|g>!hhuf")] string order, [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize, maxLeafKeys: 4);

    /// <summary>
    /// The key was deleted (d) beside an older change (p) and a newer batch (X) that are both open. The end of X takes the change out. The copied delete says that too, and an opening (!) reads it there.
    /// </summary>
    [Test]
    public Task A_copied_delete_says_which_values_and_deletes_are_open([Values("pXdc|g>!ufqe", "pXdc|g>u!fqe", "pXdc|g>!uf!qe", "pXdc|g>ufqe")] string order, [Values] bool isDelete) =>
        ReadsAsTheSourceAsync(order, isDelete, isResize: false, isGone: true);

    /// <summary>
    /// An older change (p) has ended in the copy before the page comes, so the page is joined with it. The record of that row still says what the open batch (X) leaves of it, and an opening (!) reads it there: the older change goes.
    /// </summary>
    [Test]
    public Task A_page_that_is_joined_with_what_is_here_still_says_what_an_open_batch_leaves_of_it(
        [Values("pXac|qeg>!uf", "pXac|qeg>!u!f", "pXac|qeg>g>!uf", "pXac|qe!g>!uf", "pXac|qeg>T!uf", "pXac|gqe>!uf")] string order, [Values] bool isDelete, [Values] bool isResize) => ReadsAsTheSourceAsync(order, isDelete, isResize);

    /// <summary>
    /// Two shards share a log. In the other one the key was deleted while a batch was open that writes it or deletes it too, and the copied delete says so. An opening here reads that shard's own prepare of the batch as well,
    /// which is older than the delete. The batch is open all the same, and the next copy says it again.
    /// </summary>
    [Test]
    public Task A_batch_that_a_copied_delete_names_as_open_stays_open_beside_the_other_shards_prepare([Values] bool isDelete, [Values(0, 1, 2)] int openings) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (older, newer, at) = (Guid.NewGuid(), Guid.NewGuid(), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        Log(it.Leaf, 1, (isDelete ? BuildPreparedDelete(newer, it.Key) : BuildPreparedSet(newer, it.Key, GCounterState(("t", 4)))) with { Timestamp = Later(at, 3), ShardIndex = 1, PrepareStampOriginal = true });
        await PrepareChangeAsync(it, older, LatticeMergeMode.GCounter, 2, at, isPassedOn: true);
        var row = new LwwEntry(it.Key, LwwValue<byte[]>.Tombstone(Later(at, 5)), null)
        {
            OpenChanges = [older], OpenChangesPreparedAt = [at], OpenReplacements = [new(it.Key, newer, null, DeletedAt: isDelete ? Later(at, 3) : null, ReplacesAt: Later(at, 3))],
        };
        await CopyBatch.SendAsync(row, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));

        for (var i = 0; i < openings; i++)
            await OpenOnceMoreAsync(it);

        Assert.That((await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value.OpenReplacements?.Select(static one => one.Batch), Is.EqualTo(new[] { newer }));
    });

    /// <summary>
    /// A copied plain value (4) is newer than a batch's change (2), so it has replaced that. The key is increased here (32) before the batch's end comes, which still adds nothing.
    /// </summary>
    [Test]
    public Task A_change_that_is_older_than_a_copied_value_is_not_added_to_what_was_added_to_that_since([Values] bool opensBetween, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        await CopyBatch.SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("v", 4)), Later(at, 5)), null) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] },
            rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        await it.WriteAsync(it.Key, 32);
        if (opensBetween)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(36));
        it.LogCommit(batch);
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
        using (LatticeTerminalChangeContext.With(new() { [it.Key] = (GCounterDeltaBytes("b", 2), LatticeMergeMode.GCounter) }))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = GCounterState(("b", 2)) });

        for (var opening = 0; opening <= 2; opening++)
            Assert.That(opening == 0 ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(36), $"opening {opening}");
    });

    /// <summary>
    /// The log is shared. This shard's records say all that it had: a batch's change that ended here first (2), and then the page, a value that had replaced the older one (4) with that change on it. An opening reads the older value too,
    /// which another shard has logged, and the open leaf never had. It does not come back under the change. The same if the other shard's record has added the change to this shard's own older value.
    /// </summary>
    [Test]
    public async Task What_another_shard_logged_does_not_stay_under_a_page_that_has_replaced_it([Values] bool isValueOurs, [Values] bool opensAgain, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the records are only in the log here");
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var change = BuildCommittedSet(it.Key, GCounterState(("b", 2))) with { Timestamp = Later(at, 10), JoinedAs = LatticeMergeMode.GCounter, BuildsOnDelete = at, IsBackstop = true, TransactionId = Guid.NewGuid() };
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, GCounterState(("t", 4))) with { Timestamp = at, ShardIndex = isValueOurs ? 0 : 1 });
        Log(it.Leaf, 1, change with { ShardIndex = isValueOurs ? 1 : 0 });
        Log(it.Leaf, 1, change with
        {
            Value = GCounterState(("v", 4), ("b", 2)), Timestamp = Later(at, 11), ShardIndex = 0, BuildsOnDelete = Later(at, 5), IsBackstop = false, TransactionId = default,
            KnowsDeletes = true, IsMerge = true, IsMigrated = true,
        });
        await it.PadAsync();
        if (opensAgain)
            await OpenOnceMoreAsync(it);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(6));
    }

    /// <summary>
    /// The shard that had the slot carried out a batch's change late (4), while the next owner had replaced it already: a plain value (4), and an increase on that (32). Then the slot came back, and the page (36) says what it stands on. An
    /// opening reads the other shard's records too, so the late change lies on a row that is newer. It is older all the same, and does not come back beside the page.
    /// </summary>
    [Test]
    public async Task A_late_change_of_this_shard_does_not_stay_beside_a_page_that_has_replaced_it([Values] bool opensAgain, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the records are only in the log here");
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, GCounterState(("t", 4))) with { Timestamp = Later(at, 5), ShardIndex = 1 });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, []) with
        {
            Value = null, Delta = GCounterDeltaBytes("i", 32), Mode = LatticeMergeMode.GCounter, KnowsDeletes = true, BuildsOnDelete = Later(at, 5), Timestamp = Later(at, 10), ShardIndex = 1,
        });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, GCounterState(("v", 4))) with { Timestamp = at, ShardIndex = 0, JoinedAs = LatticeMergeMode.GCounter, IsBackstop = true, IsMigrated = true, TransactionId = Guid.NewGuid() });
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, GCounterState(("t", 4), ("i", 32))) with
        {
            Timestamp = Later(at, 10), ShardIndex = 0, BuildsOnDelete = Later(at, 5), KnowsDeletes = true, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter,
        });
        await it.PadAsync();
        if (opensAgain)
            await OpenOnceMoreAsync(it);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(36));
    }

    /// <summary>
    /// What this shard had by itself is kept apart only while the leaf opens. A leaf that has opened writes to the row, and can read its own old page once more after that. The write stays.
    /// </summary>
    [Test]
    public async Task An_old_page_that_is_read_once_more_takes_no_write_away_that_came_since([Values] bool isOthersRead)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var page = BuildCommittedSet(it.Key, GCounterState(("base", 8))) with
        {
            Timestamp = at, ShardIndex = 0, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.GCounter, KnowsDeletes = true,
        };
        var others = BuildCommittedSet(it.Key, []) with
        {
            Value = null, Delta = GCounterDeltaBytes("r32", 32), Mode = LatticeMergeMode.GCounter, KnowsDeletes = true, Timestamp = Later(at, 1), ShardIndex = 1,
        };
        Log(it.Leaf, 1, page);
        Log(it.Leaf, 1, others);
        await it.PadAsync();
        await OpenOnceMoreAsync(it);
        var projection = (ILeafProjection)it.Leaf.Grain;
        if (isOthersRead)
            projection.Apply(others);
        await it.WriteAsync(it.Key, 5);
        var held = await it.ReadAsync(it.Key);
        projection.Apply(page);

        Assert.That(held, Is.EqualTo(45));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(held));
    }

    /// <summary>
    /// A copied row names an older change as open, and says that a newer batch's value or delete is open as well, which a later write (4) lies over. The prepare of the newer batch is not here, and its end names no key. It takes the
    /// older change out, also when an opening reads that end, and the older batch adds nothing any more.
    /// </summary>
    [Test]
    public Task An_end_that_is_read_takes_out_the_changes_that_are_older_than_what_a_copied_row_told_of_it(
        [Values] bool isDelete, [Values] bool isResize, [Values] bool opensBetween, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (older, newer, at) = (Guid.NewGuid(), Guid.NewGuid(), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        await PrepareChangeAsync(it, older, LatticeMergeMode.GCounter, 2, at, isPassedOn: true);
        var row = new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("t", 4)), Later(at, 5)), null)
        {
            OpenChanges = [older], OpenChangesPreparedAt = [at], DeletedUpTo = default(HybridLogicalClock),
            OpenReplacements = [new(it.Key, newer, null, DeletedAt: isDelete ? Later(at, 3) : null, ReplacesAt: Later(at, 3))],
        };
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await CopyBatch.SendAsync(row, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: !isResize));
        await it.CommitAsync(newer);
        if (opensBetween)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(4), "the older batch is open");
        await it.CommitAsync(older);

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4), "at once");
        for (var opening = 1; opening <= 2; opening++)
            Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(4), $"{how}, opening {opening}");
    });

    /// <summary>
    /// A move has brought a plain value (4) here after a resize. The tree before the resize still passes on its row when an older batch ends there, and that has never heard of the value: it replaces nothing and adds nothing.
    /// </summary>
    [Test]
    public Task The_row_of_the_tree_before_a_resize_adds_nothing_to_a_newer_value_that_a_move_has_brought(
        [Values("a counter", "a counter on a delete", "a value", "a delete")] string old, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await CopyBatch.SendAsync(new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("v", 4)), Later(at, 5)), null) { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] },
            rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        var row = new LwwEntry(it.Key, old == "a delete" ? LwwValue<byte[]>.Tombstone(Later(at, 3)) : LwwValue<byte[]>.Create(GCounterState(("t", 8), ("b", 2)), Later(at, 3)), old.StartsWith("a counter") ? LatticeMergeMode.GCounter : null)
        {
            DeletedUpTo = old == "a counter on a delete" ? Later(at, 2) : default(HybridLogicalClock), OpenChanges = [],
        };
        using (LatticeCrdtJoinMergeContext.BeginScope())
            await CopyBatch.SendAsync(row, rows => it.Leaf.Grain.MergeManyAsync(rows));

        for (var opening = 0; opening <= 2; opening++)
            Assert.That(opening == 0 ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(4), $"opening {opening}");
    });

    /// <summary>
    /// A row is copied as a plain value, although it is a counter: 4, an older batch's 2, and 32 that was added beside an open batch's value (4). It says what stays when that batch ends, and of which kind that is.
    /// Without the kind the end was left to the stamps, and the row stayed 38.
    /// </summary>
    [Test]
    public Task What_an_open_batch_leaves_of_a_copied_row_says_its_kind([ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        var row = new LwwEntry(it.Key, LwwValue<byte[]>.Create(GCounterState(("t", 4), ("i", 32), ("b", 2)), Later(at, 5)), null)
        {
            OpenChanges = [],
            OpenReplacements = [new(it.Key, batch, null, ReplacesAt: at, OnRow: Later(at, 5), Added: LwwValue<byte[]>.Create(GCounterState(("i", 32)), Later(at, 5)), HoldsOlder: true) { AddedAs = LatticeMergeMode.GCounter }],
        };
        await CopyBatch.SendAsync(row, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        it.LogCommit(batch);
        using (LatticeOriginalPrepareStampContext.With(new() { [it.Key] = at }))
            await it.Leaf.Grain.ApplyTxTerminalAsync(batch, committed: true, new Dictionary<string, byte[]> { [it.Key] = GCounterState(("v", 4)) });

        for (var opening = 0; opening <= 2; opening++)
            Assert.That(opening == 0 ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(36), $"opening {opening}");
    });

    /// <summary>
    /// A leaf has a batch's confirmed change in its row, from the prepare, but the batch's end is not in its log yet. The slot comes back with the same row. Its record said that it had changed nothing, and that the
    /// batch was over: an opening then found neither, and the 2 was lost.
    /// </summary>
    [Test]
    public Task A_page_with_the_row_that_is_here_already_is_not_logged_as_one_that_changed_nothing([Values] bool isEndLogged, [ValueSource(nameof(WaysToReadTheLog))] string how) => OneTurnAtATimeAsync(async () =>
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (deletes, adds) = (Guid.NewGuid(), Guid.NewGuid());
        await PrepareDeleteAsync(it, deletes);
        var at = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await PrepareChangeAsync(it, adds, LatticeMergeMode.GCounter, 2, at, isPassedOn: false);
        await it.CommitAsync(deletes);
        await it.Leaf.Grain.ApplyTxTerminalAsync(adds, committed: true);
        var held = (await it.Leaf.Grain.GetRawEntryAsync(it.Key))!.Value;
        await CopyBatch.SendAsync(held with { OpenChanges = [], OpenChangesPreparedAt = [] }, rows => it.Leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));
        Assert.That((await LogOfAsync(it, 0)).Concat(await LogOfAsync(it, 1)).Count(static record => record is { IsMerge: true, DeleteScope.SparedKeys: not null }), Is.Zero, "what the log says of the page");
        if (isEndLogged)
            it.LogCommit(adds);

        for (var opening = 0; opening <= 2; opening++)
            Assert.That(opening == 0 ? await it.ReadAsync(it.Key) : await ReadAfterAsync(it, how, it.Key), Is.EqualTo(2), $"opening {opening}");
    });

    /// <summary>
    /// A former owner logs an old page late, a value (128) that says that nothing is open. It has never heard of the batch that this shard has prepared itself since, so an opening that reads the page does not take that for ended.
    /// </summary>
    [Test]
    public async Task A_former_owners_late_page_does_not_end_what_this_shard_has_prepared([Values] bool isPrepareFirst, [Values] bool opensBetween, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        if (how == "reads on")
            Assert.Ignore("the records are only in the log here");
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (batch, at) = (Guid.NewGuid(), HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync()));
        var prepare = BuildPreparedSet(batch, it.Key, GCounterState(("base", 8), ("r64", 64))) with { Timestamp = at, ShardIndex = 0, Delta = GCounterDeltaBytes("r64", 64), Mode = LatticeMergeMode.GCounter };
        var page = BuildCommittedSet(it.Key, GCounterState(("late", 128))) with
        {
            Timestamp = Later(at, 5), ShardIndex = 1, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.LwwRegister, KnowsDeletes = true, BuildsOnDelete = Later(at, 5), DeleteScope = DeleteScope.NoneOpen,
        };
        Log(it.Leaf, 1, BuildCommittedSet(it.Key, GCounterState(("base", 8))) with { Timestamp = Later(at, -5), ShardIndex = 0, IsMerge = true, IsMigrated = true, JoinedAs = LatticeMergeMode.LwwRegister, KnowsDeletes = true });
        Log(it.Leaf, 1, isPrepareFirst ? prepare : page);
        Log(it.Leaf, 1, isPrepareFirst ? page : prepare);
        if (opensBetween)
            await OpenOnceMoreAsync(it);
        Log(it.Leaf, 0, BuildTerminal(batch, committed: true) with { ShardIndex = 0, Timestamp = Later(at, 9) });
        it.Decide(batch);
        await it.PadAsync();

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(192));
        Assert.That(FoldOf(it.Leaf.Wal, it.Key, clusterId: null) is { } value ? it.Decode(value) : (int?)null, Is.EqualTo(192), "a backup");
    }

    /// <summary>
    /// A copied delete or value says that a batch's older delete was open where it comes from. An opening knows that from the record alone, and no read waits for the batch. If the leaf divides then, no read of the new leaf waits either: the batch
    /// can have ended long ago, and its end does not come once more. The key was refused for good.
    /// </summary>
    [Test]
    public Task A_new_leaf_does_not_wait_for_a_batch_that_only_a_copied_row_told_of([Values] bool isDelete, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 8, null);
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("a", [1]);
        var (batch, at) = (new StoryBatch(4), HybridLogicalClock.Tick(default));
        var row = new LwwEntry("m11k", isDelete ? LwwValue<byte[]>.Tombstone(Later(at, 5)) : LwwValue<byte[]>.Create(GCounterState(("t", 4)), Later(at, 5)), null)
        {
            DeletedUpTo = isDelete ? null : default(HybridLogicalClock), OpenChanges = [], OpenChangesPreparedAt = [],
            OpenReplacements = [new("m11k", batch.Id, null, DeletedAt: at, ReplacesAt: at)],
        };
        await CopyBatch.SendAsync(row, rows => shard.Root.MergeManyAsync(rows, isCrossShardMigration: true));
        await shard.DecideAsync(batch, committed: true);
        Crash(shard);
        var leaf = await shard.Root.GetLeafIdForKeyAsync("m11k");
        for (var i = 0; await shard.Root.GetLeafIdForKeyAsync("m11k") == leaf; i++)
            await shard.Root.SetAsync($"b{i:D3}", [1]);
        if (opensAgain)
            Crash(shard);

        Assert.That(await AmountAsync(shard, "m11k"), Is.EqualTo(isDelete ? null : 4));
    });

    /// <summary>
    /// The tree before a resize asks its leaf before it passes the end of an older batch on. The row is a delete. If a later batch's delete it is, that has removed the older batch's change. An ordinary delete leaves one that was open.
    /// </summary>
    [Test]
    public async Task A_leaf_says_to_an_end_whether_its_change_is_still_open_under_a_delete([Values] bool isBatchs)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        var (adds, deletes) = (Guid.NewGuid(), Guid.NewGuid());
        await it.WriteAsync(it.Key, 8);
        await PrepareChangeAsync(it, adds, LatticeMergeMode.GCounter, 2, await NextStampAsync(it), isPassedOn: false);
        if (isBatchs)
        {
            await StageDeleteAsync(it, deletes);
            await it.CommitAsync(deletes);
        }
        else
        {
            await it.DeleteAsync();
        }

        using var end = LatticeTerminalChangeContext.With(new() { [it.Key] = (GCounterDeltaBytes("r2", 2), LatticeMergeMode.GCounter) });
        var row = (await it.Leaf.Grain.GetRawEntriesAsync([it.Key]))[0]!.Value;

        Assert.That(row.IsTombstone, Is.True);
        Assert.That(row.OpenChanges, Is.EqualTo(isBatchs ? [] : new[] { adds }));
    }

    /// <summary>What a leaf keeps of the ends that stored a value above later changes goes with the row: when the key is compacted away, or goes to a new leaf.</summary>
    [Test]
    public Task What_is_kept_of_an_end_goes_with_the_row([Values("compacted", "divided")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 32, null);
        await shard.OpenRootAsync();
        string[] keys = [.. Enumerable.Range(10, 10).Select(static i => $"m{i}")];
        var batch = new StoryBatch(4);
        foreach (var key in keys)
            batch.Values[key] = GCounterState(("v", 4));
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        foreach (var key in keys)
            await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        var leaf = shard.LeafOf((await shard.Root.GetLeftmostLeafIdAsync())!.Value).Grain;
        Assert.That(leaf.RaisedByEndsForTest, Is.EqualTo(keys.Length), "precondition: the values went above the increases");

        if (how == "divided")
        {
            for (var i = 0; shard.Leaves.Count < 2 || await shard.Root.GetLeafIdForKeyAsync(keys[0]) == await shard.Root.GetLeftmostLeafIdAsync(); i++)
                await shard.Root.SetAsync($"a{i:D3}", [1]);
        }
        else
        {
            foreach (var key in keys)
                await shard.Root.DeleteAsync(key);
            await leaf.DriveStarvedCheckpointAsync();
            await leaf.CompactTombstonesAsync(TimeSpan.Zero);
        }

        Assert.That(leaf.RaisedByEndsForTest, Is.Zero);
    });

    private static Task ReadsAsTheSourceAsync(string order, bool isDelete, bool isResize, string[]? leftOut = null, bool isSourceOld = false, bool endsBringValues = true, long? expected = null, bool isGone = false, int maxLeafKeys = 64) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, leftOut: leftOut, tellsAll: false, isSourceOld: isSourceOld, endsBringValues: endsBringValues, maxLeafKeys: maxLeafKeys);
        var written = order.IndexOf('X');
        var added = (order.IndexOf('p') > written ? 2 : 0) + (order[written..].Contains('a') ? 1 : 0); // the same amount of the same writer, however often
        expected ??= isGone || (isDelete && added == 0) ? null : (isDelete ? 0 : 4) + added;
        for (var i = 0; i < 3; i++)
        {
            Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((expected, expected)), $"after {i} openings");
            Crash(from, to);
        }
    });
}
