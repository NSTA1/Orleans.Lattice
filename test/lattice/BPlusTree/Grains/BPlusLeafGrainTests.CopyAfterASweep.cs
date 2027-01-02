using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A shard gives a key away while batches are open on it. A batch that is decided by then is settled in the new shard first, and the row is copied
/// after it. The row must neither be added to the batch's value nor take its change for one that was deleted (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The counter holds 8. A batch adds 2: p prepared, q decided, e ended. Another writes the plain value 4: v, u, f. a adds 1, w writes 16, d deletes, all
    /// directly, and D deletes for the other cluster. c: the source passes on what it does from here on; | is the sweep of the open batches, g reads the row, and > sends it.
    /// A resize and a shard move do the same, and a move reads and sends once more at the end.
    /// </summary>
    [Test]
    public Task A_row_that_is_copied_after_a_decided_batch_was_settled_reads_as_in_the_old_shard(
        [Values("pdaq|>e", "pdq|>e", "pdq|e>", "pd|>qe", "pwq|>e", "pwaq|>e", "paq|>e", "pq|>e", "vu|>f", "pqevu|>f", "pqvu|>ef", "pvu|>fqe", "pvuq|>ef")] string order,
        [Values] bool isResize, [Values] bool opensAgain, [Values] bool isMiddleOld) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, leftOut: isMiddleOld ? NotesOfACopy : null);
        if (opensAgain)
            Crash(from, to);

        long? expected = order switch
        {
            "pdaq|>e" => 3, "pdq|>e" or "pdq|e>" or "pd|>qe" => 2, "pwq|>e" => 18, "pwaq|>e" => 19, "paq|>e" => 11, "pq|>e" => 10, _ => 4,
        };
        Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((expected, expected)), "the source and the copy");
    });

    /// <summary>
    /// The copy is made while two batches are open, both end in their order, and then the key is deleted. The first one's change was in the counter that the
    /// second one's plain value has replaced, and the delete removes that value. An opening reads the ends after the delete, for they are in another part of the log.
    /// </summary>
    [Test]
    public Task A_key_that_is_deleted_after_its_copy_stays_deleted(
        [Values("pv|>qeufd", "pv|>quefd", "pc|>vqeufd", "pc|v>qeufd", "p|>qed", "v|>ufd", "pv|>qeufD", "pc|>vqeufD")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key, [Values("stays open", "opens again", "opens before the delete")] string how, [Values] bool isMiddleOld) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, opensBeforeDelete: how == "opens before the delete", leftOut: isMiddleOld ? NotesOfACopy : null);
        await StaysAsync(from, to, key, null, opens: how != "stays open");
    });

    /// <summary>
    /// A batch deletes the key, a caller writes 16 or adds 1 after that, and a later batch adds 2. The sweep settles the later batch in the copy, and the older one ends
    /// before the row comes. The copy holds only the 2 then, under the very stamp that the row has, and the older delete must not go above it: what the caller did would count as replaced.
    /// An older delete still takes out what was changed before it. T: the copy has stored a snapshot, and all that it knows after an opening is what that says.
    /// </summary>
    [Test]
    public Task An_older_batch_s_delete_that_ends_before_the_row_comes_takes_out_only_what_is_older(
        [Values("rwcpq|gufe>", "rwcpq|guf>e", "rwcpq|ufge>", "wrcpq|gufe>", "pcrq|gufe>", "pcrwq|gufe>", "rcpq|gufe>", "ruacpq|fge>",
            "rwcpq|Tgufe>", "rwcpq|gTufe>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, tellsAll: false);
        await StaysAsync(from, to, key, order switch { "pcrq|gufe>" => null, "wrcpq|gufe>" or "rcpq|gufe>" => 2, "pcrwq|gufe>" => 16, "ruacpq|fge>" => 3, _ => 18 }, opens: true);
    });

    /// <summary>
    /// The same with two later batches, which add 2 (p) and 32 (j). They end in the order in which they were prepared or the other way round, settled by the sweep or by their own ends, and the older one ends after both.
    /// </summary>
    [Test]
    public Task An_older_batchs_delete_goes_under_the_changes_of_two_later_ones(
        [Values("ruacpqjK|gfLe>", "rwcpj|gqKLeuf>", "rwcjp|gqKeLuf>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, tellsAll: false);
        await StaysAsync(from, to, key, order[..2] switch { "ru" => 35, _ => 50 }, opens: true);
    });

    /// <summary>
    /// The leaf of the copy divides after the sweep, and the new one knows the batch only from what it was told at its birth. The batch is decided, a plain write replaces what it changed, and its end comes after that.
    /// </summary>
    [Test]
    public Task A_plain_write_replaces_a_decided_change_also_if_the_leaf_of_the_copy_has_divided(
        [Values("pc|hqgwe>", "cp|hqgwe>", "pc|hqwge>", "pc|hqgwe>!", "pjc|hqKgweL>", "pc|hT!qgwe>")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, maxLeafKeys: 6);
        await StaysAsync(from, to, "m11k", 16, opens: true);
    });

    /// <summary>
    /// A batch adds 2, a later one writes a plain value, and the key is deleted while both are open. At the source the value's end takes the change out, and the row stays as it is: no page tells that, also not
    /// one that is read after all.
    /// </summary>
    [Test]
    public Task What_a_later_value_has_taken_out_under_a_delete_does_not_come_back_in_the_copy(
        [Values("pvdc|gufqe>", "pvdc|gufqe>g>", "pvcd|gufqe>", "pvdc|guf>qe", "prdc|gufqe>", "pvdc|gufqe>!")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", null, opens: true);
    });

    /// <summary>
    /// The page brings the very row that the copy has. Stored once more with a stamp of its own, it would make the delete that the value's end leaves newer there than at the source, and the increase that follows
    /// would be refused.
    /// </summary>
    [Test]
    public Task An_increase_after_a_delete_is_not_lost_in_a_copy_that_has_the_row_already(
        [Values("pvcdq|gu>fae", "pvcdq|gu>!fae", "pvcdq|gu>T!fae", "pvcdq|gu>faeg>", "pvcdq|gu>g>fae", "prcdq|gu>fae")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 1, opens: true);
    });

    /// <summary>
    /// A batch writes 4, a caller writes 16 or adds 1 after that, and a later batch adds 2. The sweep settles the later batch in the copy, and the older one ends
    /// before the row comes. The copy holds only the 2 then, under the very stamp that the row has, and the older value must not go above it: what the caller did would count as replaced.
    /// T: the copy has stored a snapshot, and all that it knows after an opening is what that says.
    /// </summary>
    [Test]
    public Task An_older_batchs_value_that_ends_before_the_row_comes_does_not_hide_what_came_after_it(
        [Values("vwcpq|gufe>", "vuacpq|gfe>", "vuacpqef|g>", "wvuacpq|gfe>",
            "vuacpq|Tgfe>", "vuacpq|gTfe>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, tellsAll: false);
        await StaysAsync(from, to, key, order switch { "vuacpq|gfe>" or "vuacpqef|g>" or "wvuacpq|gfe>" or "vuacpq|Tgfe>" or "vuacpq|gTfe>" => 7, _ => 18 }, opens: true);
    });

    /// <summary>
    /// The same with two later batches, which add 2 (p) and 32 (j). They end in the order in which they were prepared or the other way round, settled by the sweep or by their own ends, and the older one ends after both.
    /// </summary>
    [Test]
    public Task An_older_batchs_value_goes_under_the_changes_of_two_later_ones(
        [Values("vuacpqjK|gfeL>", "vuacjKpq|gfLe>", "vuacpj|gqKLef>", "vuacpj|gqKeLf>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, tellsAll: false);
        await StaysAsync(from, to, key, 39, opens: true);
    });

    /// <summary>
    /// A batch ends beside a split while another one is decided and its end is still to come. To see whether the key is deleted now, the source's row is read as it is: if its leaf carried the decided batch out for that, the
    /// page would no longer name it as open, and the copy would add its own row to it.
    /// </summary>
    [Test]
    public Task The_end_of_a_batch_does_not_carry_out_another_one_at_the_source_of_a_split([Values("vcpqa|ueT!g>f", "vcpqa|ue!g>f", "vcpqa|ueg>f")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 7, opens: true);
    });

    /// <summary>The prepare of the value was passed on, so the copy's leaf has known it since then. After an opening the row that comes still says what of it is older than the value.</summary>
    [Test]
    public Task A_value_that_was_passed_on_replaces_what_an_older_page_brings([Values("c|v!pqguef>", "c|vpqguef>")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 6, opens: true);
    });

    /// <summary>
    /// A delete ends over a row that later changes alone have made, and nothing of the row goes. A batch that was prepared before the delete ends after it. The value it writes has nothing to do there any more, now and after an opening.
    /// </summary>
    [TestCase("cvip|galmuqfe>", true, 3)]
    [TestCase("cvip|galmuqfe>", false, 3)]
    [TestCase("cvip|galmuqfe>g>", true, 3)]
    [TestCase("cvip|galm!uqfe>", true, 3)]
    public Task A_batch_from_before_a_delete_that_removed_nothing_does_not_count_after_it(string order, bool startsEmpty, int expected) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, startsEmpty: startsEmpty);
        await StaysAsync(from, to, "m11k", expected, opens: true);
    });

    /// <summary>
    /// The last page of a key is read before a batch writes a plain value, and comes after that. It changes nothing and names no such batch, so the record of the row has to say what was added after the value. Without that an
    /// opening takes the value for older than the row. An older batch's delete can be open beside it.
    /// </summary>
    [TestCase("c|g>gvapqeu>!f", 7)]
    [TestCase("c|g>gvapqeu>f!", 7)]
    [TestCase("cp|g>gvaqeu>!f", 5)]
    [TestCase("ci|g>gvaplqeu>!fm", 7)]
    [TestCase("ci|g>gvaplqeu>!mf", 7)]
    [TestCase("ci|g>gvaplqeu>T!fm", 7)]
    [TestCase("pc|g>gva>!qe", 11)]
    [TestCase("pcg>gva>!|qe", 11)]
    [TestCase("pcg>gva>|!qe", 11)]
    [TestCase("cp|g>gva>!qe", 11)]
    [TestCase("pci|g>gva>!qe", 11)]
    [TestCase("cip|g>gva>!qe", 11)]
    public Task A_batchs_value_is_not_lost_after_an_opening_because_a_late_page_does_not_name_it(string order, int expected) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", expected, opens: true, isTrimmed: order.Contains('T'));
    });

    /// <summary>However many batches were prepared since the page was read, a store that takes 64 KiB for a record takes the row's.</summary>
    [Test]
    public Task The_record_of_a_row_that_a_late_page_leaves_is_no_larger_for_many_open_batches([Values(1, 1500)] int batches) => OneTurnAtATimeAsync(async () =>
    {
        var (_, to) = await CopyBesideBatchesAsync($"c|g>ga{new string('v', batches)}pqe>", "m11k", isResize: false, tellsAll: false);

        var row = to.Wal.SelectMany(static log => log.Entries).Select(static entry => entry.Mutation).Last(static record => record is { Key: "m11k", IsMerge: true, IsPrepared: false });
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        Assert.That(row.DeleteScope?.WhatStays, Is.Not.Null.And.Not.Empty, "precondition");
        Assert.That(services.GetRequiredService<Serializer>().SerializeToArray(row), Has.Length.LessThan(64 * 1024));
    });

    /// <summary>
    /// Two batches delete the key. The first to end removes a change that is still open, so the new shard logs its deleted row once more, and that record names no batch. After an opening the row has still come from the other shard,
    /// and what a caller adds there arrives.
    /// </summary>
    [TestCase("prcilu|!qemgaf>")]
    [TestCase("prcilu|!qemgaf>g>")]
    [TestCase("prcilu|!qemaf!g>")]
    public Task A_deleted_row_that_names_no_batch_is_still_a_copy_after_an_opening(string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 1, opens: true);
    });

    /// <summary>
    /// A caller deletes the key in the new shard, and the delete has the very stamp of a batch's delete that was passed on. It was made here all the same: an old row of the other shard does not bring the key back, before and after an opening.
    /// </summary>
    [Test]
    public Task A_callers_delete_is_no_copy_although_a_batchs_delete_that_was_passed_on_has_its_stamp([Values] bool opens) => OneTurnAtATimeAsync(async () =>
    {
        var (_, to) = await CopyBesideBatchesAsync("cr", "m11k", isResize: false, tellsAll: false);
        var prepared = to.Wal.SelectMany(static wal => wal.Entries).Select(static entry => entry.Mutation).Single(static record => record is { Key: "m11k", IsPrepared: true }).Timestamp;
        using (LatticeOriginContext.With(null))
        {
            using (LatticeHlcOverrideContext.With(prepared with { WallClockTicks = prepared.WallClockTicks - 1 }))
                await to.Root.SetAsync("m11k", GCounterState(("here", 64)));
            using (LatticeHlcOverrideContext.With(prepared))
                await to.Root.DeleteAsync("m11k");
        }

        Assert.That(to.Wal.SelectMany(static wal => wal.Entries).Select(static entry => entry.Mutation).Count(record => record is { Key: "m11k", IsPrepared: false, IsTombstone: true } && record.Timestamp == prepared), Is.EqualTo(1), "a delete of its own at that stamp");
        if (opens)
            Crash(to);
        await to.Root.MergeManyAsync(new() { ["m11k"] = new() { Value = GCounterState(("old", 32)), Timestamp = prepared with { Counter = prepared.Counter + 1 } } }, isCrossShardMigration: true);
        Assert.That(await AmountAsync(to, "m11k"), Is.Null);
    });

    /// <summary>
    /// A batch that deletes or replaces the key ends after the rows were read, and its end has removed the older copy here already. The rows that come then must not remove what stands on it: a caller's increase, and the batch's value.
    /// </summary>
    [TestCase("rcp|qgaufe>", 3)]
    [TestCase("rcp|qgaufe>g>", 3)]
    [TestCase("rcp|qgaufe>!", 3)]
    [TestCase("cvp|qgaufe>", 7)]
    [TestCase("cvp|aqgufe>", 7)]
    [TestCase("cvp|aqgufe>g>", 7)]
    public Task What_stands_on_a_delete_that_has_been_heard_of_outlives_rows_read_before_it(string order, int expected) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", expected, opens: true);
    });

    /// <summary>
    /// The row here stands on an older write (w) than the one that comes with the caller's increase, which stands on the batch's value. So what that value has replaced has to go. By split: a resize keeps the old write there, 55 (issue #7131).
    /// </summary>
    [Test]
    public Task A_row_that_stood_on_an_older_write_loses_what_was_replaced_in_a_split() => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync("cwvjpqK|uaLgfe>", "m11k", isResize: false, tellsAll: false);
        await StaysAsync(from, to, "m11k", 39, opens: true);
    });

    /// <summary>
    /// The key is deleted at the source, and a batch's change lies on that in the new shard. When another batch ends, the source sends the deleted row once more. It says nothing new, so the row there keeps its stamps. With stamps of its own it stood
    /// on what the source had called something else, and a later delete removed nothing.
    /// </summary>
    [TestCase("vpiducq|lfeamg>")]
    [TestCase("vpiducq|lfeam!g>")]
    [TestCase("vpiducq|lfeamg>g>")]
    [TestCase("vpiducq|fleamg>")]
    [TestCase("vpiducq|felamg>")]
    [TestCase("vpiducq|fleamg>T!")]
    public Task A_deleted_row_that_comes_once_more_changes_nothing(string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 1, opens: true, isTrimmed: order.Contains('T'));
    });

    /// <summary>
    /// The key is deleted while two batches are open: one has changed it, and a later one deletes it. Both are decided when a third one ends, and the source sends its deleted row once more. By then its leaf has carried out the delete, so the
    /// row does not name the change any more, and the new shard, which has it already, drops it.
    /// </summary>
    [TestCase("vpiducq|lfmeag>")]
    [TestCase("vpiducq|lfmeag>T!")]
    [TestCase("vpiducq|lfmea!g>")]
    [TestCase("vpiudcq|lfmeag>")]
    [TestCase("rpiducq|lfmeag>!")]
    [TestCase("rpiudcq|lfmeag>g>")]
    public Task A_deleted_row_that_is_sent_once_more_does_not_name_what_a_decided_batch_has_removed(string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 1, opens: true, isTrimmed: order.Contains('T'));
    });

    /// <summary>
    /// The new shard has carried out a later batch and an earlier one, and then the delete between them, and no row has come from the source yet. The delete had to go above the earlier change. The row that comes is older than that, but
    /// newer than the delete as it was prepared: it holds what a caller has added at the source, and is not refused.
    /// </summary>
    [TestCase("piqacljK!|emLg>")]
    [TestCase("piqacljK!|emLg>g>")]
    [TestCase("piqacljK!|emLg>!g>")]
    [TestCase("piqacljK|emLg>")]
    [TestCase("piqacljK!|gemL>")]
    public Task A_batchs_delete_above_an_earlier_change_does_not_refuse_the_row_that_is_still_to_come(string order) => EachWayAsync(async isResize =>
    {
        foreach (var startsEmpty in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, startsEmpty: startsEmpty);
            await StaysAsync(from, to, "m11k", 33, opens: true);
        }
    });

    /// <summary>
    /// The leaf opens between the batch's end and the page, or another change ends in between. What the end has raised above is in the log and in the snapshot with the stamp of its prepare, so the row that comes is not taken for older then either.
    /// </summary>
    [TestCase("piqacljK!|em!Lg>", 33)]
    [TestCase("piqacljK!|emL!g>", 33)]
    [TestCase("piqacljK!|emLT!g>", 33)]
    [TestCase("piqacljK!|emLT!g>T!", 33)]
    [TestCase("vpquacjK!|feLg>", 39)]
    [TestCase("vpquacjK!|feL!g>", 39)]
    [TestCase("vpquacjK!|feLT!g>", 39)]
    public Task What_a_batchs_end_has_raised_does_not_refuse_the_row_after_an_opening_or_another_change(string order, int expected) => EachWayAsync(async isResize =>
    {
        foreach (var startsEmpty in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, startsEmpty: startsEmpty);
            await StaysAsync(from, to, "m11k", expected, opens: true, isTrimmed: order.Contains('T'));
        }
    });

    /// <summary>
    /// The same delete, above an earlier change that it removes and a later one that stays. The row that comes says no more than the one that is here. After an opening from a snapshot the earlier change is still gone, although the log has it once more.
    /// </summary>
    [Test]
    public Task What_a_batchs_delete_has_removed_before_the_row_came_does_not_come_back_from_the_log(
        [Values("parjKcLqu|feg>T!", "parjKcLqu|feg>g>T!", "parjKcLqu|fegT>!", "parjKcLqu|feg>!")] string order, [Values] bool storesRowsLate) => EachWayAsync(async isResize =>
    {
        foreach (var startsEmpty in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, storesRowsLate: storesRowsLate, startsEmpty: startsEmpty);
            await StaysAsync(from, to, "m11k", 32, opens: true, isTrimmed: order.Contains('T'));
        }
    });

    /// <summary>
    /// The page with the row arrives at a new shard that cannot log it, and is sent once more (%). Or the log takes its time, and the key is increased or a batch ends meanwhile (between the brackets). What a batch's end has raised above still stands below
    /// the row then, as if the page had been logged at once.
    /// </summary>
    [TestCase("piqacljK!|emLg%>", 33)]
    [TestCase("piqacljK!|emLg%>!g>", 33)]
    [TestCase("piqacljK!|emLg%%g>", 33)]
    [TestCase("piqacljK!|emLg%!g>", 33)]
    [TestCase("vpquacjK!|feLg%>", 39)]
    [TestCase("vpquacjK!|feLg%>!g>", 39)]
    [TestCase("parjKcLqu|feg%>T!", 32)]
    [TestCase("parjKcLqu|feg%T!g>T!", 32)]
    [TestCase("piqacljK!|emLg(+)", 37)]
    [TestCase("piqacljK!|emLg(+)!g>", 37)]
    [TestCase("piqacljK!|eLg(m)", 33)]
    [TestCase("vpquacjK!|feLg(+)", 43)]
    [TestCase("vpquacjK!|fLg(e)", 39)]
    public Task What_a_batchs_end_has_raised_is_still_there_if_the_page_is_not_logged_or_not_yet(string order, int expected) => EachWayAsync(async isResize =>
    {
        foreach (var startsEmpty in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, startsEmpty: startsEmpty);
            await StaysAsync(from, to, "m11k", expected, opens: true, isTrimmed: order.Contains('T'));
        }
    });

    /// <summary>
    /// The row that comes is a deleted one, or is passed over, or what has come to stand below the row meanwhile is newer than what a batch's end had raised. Then that is what counts: what is done to the key afterwards arrives, and an opening from a snapshot reads the same.
    /// </summary>
    [TestCase("piqacljK!|emLdg>+", 4)]
    [TestCase("piqacljK!|emLdg>!+", 4)]
    [TestCase("piqacljK!|emLgd>+", 4)]
    [TestCase("piqacljK!|emLgd>+g>", 4)]
    [TestCase("vpquacjK!|feLdg>+", 4)]
    [TestCase("vpquacjK!|feLdg>T!+", 4)]
    [TestCase("pqcv|!iauflg>T!me!", 1)]
    [TestCase("cp|qgvaufe>T!", 5)]
    [TestCase("vcpqi|aluf!g>T!me!", 1)]
    [TestCase("vuicpa|gTqflm!>!e!", 3)]
    public Task What_stands_below_the_row_now_counts_and_not_what_a_batchs_end_had_raised(string order, int expected) => EachWayAsync(async isResize =>
    {
        foreach (var storesRowsLate in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, storesRowsLate: storesRowsLate);
            await StaysAsync(from, to, "m11k", expected, opens: true, isTrimmed: order.Contains('T'));
        }
    });

    /// <summary>
    /// The first page brings the very row that is here. Then the source carries out a batch's delete or value above that row, and passes on a caller's increase with it, before a page comes that was read earlier. What the source has raised is newer than that
    /// page, also after an opening: the change that it has removed stays away. What an end has raised here is not: the last two keep what the caller has added.
    /// </summary>
    [TestCase("prcdq|gua>!fe", 1)]
    [TestCase("prcdq|g>gua>!fe", 1)]
    [TestCase("prcdq|g>gua>T!fe", 1)]
    [TestCase("prcdq|gua!>fe", 1)]
    [TestCase("prcdq|gu!a>fe", 1)]
    [TestCase("prcdq|gua>fe", 1)]
    [TestCase("pvcdq|g>gua>!fe", 1)]
    [TestCase("pvcdq|g>gua!>fe", 1)]
    [TestCase("piqacljK!|emL!g>", 33)]
    [TestCase("vpquacjK!|feL!g>", 39)]
    public Task What_the_source_has_raised_is_newer_than_a_page_read_before(string order, int expected) => EachWayAsync(async isResize =>
    {
        foreach (var storesRowsLate in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, storesRowsLate: storesRowsLate);
            await StaysAsync(from, to, "m11k", expected, opens: true, isTrimmed: order.Contains('T'));
        }
    });

    /// <summary>
    /// The new shard knows a batch's delete only from what a copied row says of it. The batch is decided, and a caller's increase is passed on, so the delete is carried out first. The row it leaves has still come from the other shard:
    /// the increase arrives, and is not passed over as older than something that was written here.
    /// </summary>
    [TestCase("rpuifcdl|agqm>e")]
    [TestCase("rpuifcdl|gaqm>eg>")]
    [TestCase("rpuifcdl|!agqm>e")]
    [TestCase("rpuifcdl|a!gqm>e")]
    [TestCase("rdpuicfl|agqm>e")]
    [TestCase("rdpuiclf|agqm>e")]
    [TestCase("rpduicfl|agqm>e")]
    [TestCase("rpduiclf|agqm>e")]
    [TestCase("vdpuicfl|agqm>e")]
    [TestCase("vpduiclf|agqm>e")]
    [TestCase("rpuifcdCl|agqm>e")]
    [TestCase("rpuifcdCl|a!gqm>e")]
    public Task A_delete_known_from_a_copied_row_alone_leaves_a_copy(string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 1, opens: true);
    });

    /// <summary>
    /// A passed-on increase makes the new shard log its row, and the record names the batches that are open. The leaf opens, finds one of them decided and carries it out. The next opening starts behind that batch's prepare and reads the
    /// name: the batch is over for the key, and no read waits for it.
    /// </summary>
    [Test]
    public Task An_opening_that_carries_out_a_batch_ahead_of_its_end_leaves_no_read_waiting_for_it(
        [Values("cv|piualg>g!mq>ef", "cv|pig>galum!>qef", "cr|pig>galum!>qef", "cr|puig>galfm!>qe", "ci|plrau>g!>fqem")] string order, [Values] bool storesRowsLate) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false, storesRowsLate: storesRowsLate);
        await StaysAsync(from, to, "m11k", 1, opens: true);
    });

    /// <summary>The counter-case: of a decided batch whose change has not come, the new shard knows only that a copied row names it. A read waits for it until the end brings the change.</summary>
    [Test]
    public Task A_read_waits_for_the_change_of_a_decided_batch_that_only_a_copied_row_names() => OneTurnAtATimeAsync(async () =>
    {
        var (_, to) = await CopyBesideBatchesAsync("pcaq", "m11k", isResize: false, tellsAll: false);
        await Assert.ThatAsync(() => to.Root.GetAsync("m11k"), Throws.InstanceOf<StaleShardRoutingException>());
        (_, to) = await CopyBesideBatchesAsync("pcaqe", "m11k", isResize: false, tellsAll: false);
        Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(11));
    });

    /// <summary>Nor is a batch over that is not decided when the leaf opens: its change, value or delete still counts when it ends. The last is a change that was prepared after the page was read, beside a delete whose end has been carried out.</summary>
    [TestCase("cp|a!qe", 11)]
    [TestCase("cp|a!!qe", 11)]
    [TestCase("cv|a!ufg>", 5)]
    [TestCase("cr|a!ufg>", 1)]
    [TestCase("cr|gpauTq>!ef", 3)]
    public Task A_batch_that_is_not_over_still_counts_after_an_opening(string order, int expected) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", expected, opens: true, isTrimmed: order.Contains('T'));
    });

    /// <summary>
    /// A split reads its rows, both batches end, that of the value first, and then the rows come. They name the batches as open, and the new shard knows that they are over: the old row is not added to the value.
    /// </summary>
    [TestCase("c|v!pqgufe>")]
    [TestCase("c|v!pqgufe>g>")]
    public Task A_page_read_before_two_batches_ended_is_not_added_to_the_value(string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", 6, opens: true);
    });

    /// <summary>
    /// The copy's leaf has logged its row anew when a batch ended, and opens. The row has still come from the other shard: what a caller does there after that, a delete (d) or an increase (a), arrives here.
    /// </summary>
    [Test]
    public Task A_row_that_was_logged_anew_by_a_batchs_end_is_still_a_copy_after_an_opening(
        [Values("cvp|gquef!>", "cvp|gquef>!", "vcp|gquef!>", "cvp|gque!f>", "cvp|gquefT!>")] string order, [Values("d", "a", "w")] string then) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order + then, "m11k", isResize, tellsAll: false);
        await StaysAsync(from, to, "m11k", then switch { "d" => null, "a" => 7, _ => 16 }, opens: true);
    });

    /// <summary>
    /// The same in a tree that declares a counter. The source passes the change on without its stamp, and the copy gives it one of its own. It ends before the
    /// key is deleted, and its end is read after the delete.
    /// </summary>
    [Test]
    public Task A_change_that_the_copy_has_stamped_does_not_come_back_after_a_delete(
        [Values("vcpqu|fegd>", "cv|gufp>qed", "cpq|egd>", "cp|qedg>")] string order, [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, LatticeMergeMode.GCounter);
        await StaysAsync(from, to, key, null, opens: true);
    });

    /// <summary>
    /// The tree declares a counter, and the source passes the change on as it is prepared. The value of a newer batch ends first and the change after it, and
    /// only then the row is copied. An opening finds the change in the copied row, and must not store what is left of it, its whole value, above that row.
    /// </summary>
    [Test]
    public Task A_batchs_value_in_a_copied_row_is_still_there_when_the_copy_opens(
        [Values("cpqvu|feg>", "cpqv|ufeg>", "cpqvu|fge>", "cpqvu|fg>e", "cpvq|ufeg>", "cpq|vufeg>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, LatticeMergeMode.GCounter);
        await StaysAsync(from, to, key, 6, opens: true);
    });

    /// <summary>
    /// Two batches add 2 and 4, and one of the other cluster 32. The copy settles the first two before the row comes, and its own row gets the very stamp that the row has at
    /// the source. It is not the same row: the 8 that was there before is only in the one that is sent. In a tree of plain values the last one prepared counts, with its whole value.
    /// </summary>
    [Test]
    public Task The_amount_before_the_batches_is_in_the_copy_although_its_row_has_the_same_stamp(
        [Values("cpvAq|geuf>", "cpvAq|gufe>", "cpvAqu|gef>")] string order, [Values] bool isResize, [Values(null, LatticeMergeMode.GCounter, LatticeMergeMode.LwwRegister)] LatticeMergeMode? declared) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, declared, valueIsAChange: true);
        await StaysAsync(from, to, "m11k", declared is LatticeMergeMode.LwwRegister ? 40 : 46, opens: true);
    });

    /// <summary>
    /// The key is deleted while a change of 4 is open that was made on the 8 before: the change counts, the 8 does not. The delete is passed on and names the change.
    /// The change is decided before the sweep, so the copy has it as one that is over, and more is added after the rows were read. In a tree of plain values the change
    /// counts as the whole value it brings, which the later delete removes.
    /// </summary>
    [Test]
    public Task A_change_that_was_open_at_a_delete_and_is_decided_before_the_sweep_is_in_the_copy(
        [Values("vcdu|gpfqe>", "vcdu|gpqef>", "vcdu|gfpqe>", "vcdug|pfqe>", "vcdu|gaf>", "vcdu|gf>", "cvdu|gpfqe>")] string order,
        [Values] bool isResize, [Values("m", "m11k")] string key,
        [Values(null, LatticeMergeMode.GCounter, LatticeMergeMode.LwwRegister)] LatticeMergeMode? declared) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, key, isResize, declared, valueIsAChange: true);
        int? since = order.Contains('p') ? 2 : order.Contains('a') ? 1 : null;
        await StaysAsync(from, to, key, declared is LatticeMergeMode.LwwRegister ? since : 4 + (since ?? 0), opens: true);
    });

    /// <summary>
    /// The copied rows do not say which batches are open, as those of a silo of v10.6.0 during a rolling upgrade. If a coordinator of this build reads them there, the kind is with them. A batch's change ends, then the key is deleted.
    /// </summary>
    [Test]
    public Task A_key_that_is_deleted_after_its_copy_stays_deleted_also_if_the_copy_names_no_batches(
        [Values("cp|gqe>d", "cp|gqed>", "pc|gqe>d", "cp|qeg>d", "cpqe|dg>", "c|gpqed>", "pcqed|g>", "c|g>pqed", "cp|gqeD>")] string order,
        [Values] bool isResize, [Values("names none", "says nothing", "says nothing, read by us")] string old, [Values(null, LatticeMergeMode.GCounter)] LatticeMergeMode? declared) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, declared, leftOut: [LatticeEventConstants.CopyOpenChangesRequestContextKey, LatticeEventConstants.CopyOpenChangesPreparedAtRequestContextKey], isSourceOld: old != "names none", isSourceReadByUs: old.EndsWith("us", StringComparison.Ordinal));
        await StaysAsync(from, to, "m11k", null, opens: true);
    });

    /// <summary>
    /// The same sender, and the key is overwritten with a plain value of 16 instead. The value replaced what batches had changed, so nothing is added to it.
    /// </summary>
    [Test]
    public Task A_plain_value_that_replaced_a_change_is_not_added_to_it_in_the_copy_if_it_names_no_batches(
        [Values("cp|gqe>w", "pc|gqew>", "cpqe|wg>", "c|rpqeugfw>", "c|vpqegufw>", "cp|gqe>!w", "cp|qe!gw>", "cp|gqe>w!")] string order,
        [Values] bool isResize, [Values("names none", "says nothing", "says nothing, read by us")] string old) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, leftOut: [LatticeEventConstants.CopyOpenChangesRequestContextKey, LatticeEventConstants.CopyOpenChangesPreparedAtRequestContextKey], isSourceOld: old != "names none", isSourceReadByUs: old.EndsWith("us", StringComparison.Ordinal));
        await StaysAsync(from, to, "m11k", 16, opens: true);
    });

    /// <summary>The batch is decided before that, and its end comes after the copy. A silo of v10.6.0 has the change as an older plain value, so its newer row replaces it.</summary>
    [Test]
    public Task A_plain_value_from_an_older_build_replaces_a_change_that_ends_after_it([Values("cp|qwge>", "cp|qwg>e", "pc|qgw>e")] string order, [Values] bool isResize, [Values] bool isReadByUs) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, isSourceOld: true, isSourceReadByUs: isReadByUs);
        await StaysAsync(from, to, "m11k", 16, opens: true);
    });

    /// <summary>
    /// The source is a leaf of v10.6.0, and the coordinator of the batches is of this build, so the copy knows the changes. A batch's value of 4 is prepared after a change has
    /// ended. The copy has that change in its row already, and the row that comes adds nothing, so it stays older than the value.
    /// </summary>
    [Test]
    public Task A_value_prepared_after_a_change_has_ended_replaces_it_although_the_row_of_an_older_build_comes_between(
        [Values("cpqev|g>uf", "cpqe|gv>uf", "pqcev|g>uf", "cpq|gev>uf", "c|pqeg>vuf")] string order, [Values] bool isResize, [Values] bool isReadByUs) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, isSourceOld: true, isSourceReadByUs: isReadByUs);
        await StaysAsync(from, to, "m11k", 4, opens: true);
    });

    /// <summary>
    /// The same source, and the coordinator stops once that has heard of an end. It tells the new shard only after the key was written (16) or deleted there. The change is older
    /// than that, so it does not count any more, whether the new shard has its prepare (v after c) or hears of it for the first time.
    /// </summary>
    [TestCase("cv|guf>d", null)]
    [TestCase("cv|gu>fd", null)]
    [TestCase("vcuf|gw>", 16)]
    [TestCase("vcuf|gd>", null)]
    public async Task A_change_told_at_last_is_not_added_to_what_an_older_build_wrote_or_deleted_after_it(string order, int? expected)
    {
        foreach (var isReadByUs in new[] { false, true })
            await OneTurnAtATimeAsync(async () =>
            {
                var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize: false, valueIsAChange: true, stops: true, isSourceOld: true, isSourceReadByUs: isReadByUs);
                Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo((long?)expected));
                for (var i = 0; i < 2; i++)
                {
                    Crash(to);
                    Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo((long?)expected), $"opening {i + 1}");
                }
            });
    }

    /// <summary>
    /// A shard root or a coordinator of v10.6.0 reads the rows from a leaf of this build and sends them on without what the leaf says beside them. The batch is open when
    /// the key is written (w: 16), increased (a: 1) or deleted (d) directly, so its change of 2 counts. The row, which is newer than the change, says so itself.
    /// </summary>
    [Test]
    public Task A_change_that_is_open_under_a_newer_row_is_in_the_copy_although_an_older_build_sends_that_row(
        [Values("pcX|gqe>", "pcX|gq>e", "pcX|g>qe", "pcXqe|g>", "pc|Xgqe>", "pc|gXqe>", "pc|gqeX>", "cpX|gqe>", "cpXq|g>e", "pXc|gqe>", "pXc|gq>e", "pXcq|ge>", "pXc|g>!qe")] string order,
        [Values('w', 'a', 'd')] char write, [Values] bool isResize, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', write), "m11k", isResize, leftOut: NotesOfACopy);
        var isOver = order == "pc|gqeX>";
        await StaysAsync(from, to, "m11k", write switch { 'w' => isOver ? 16 : 18, 'a' => 11, _ => isOver ? null : 2 }, opensAgain);
        Assert.That(to.Wal.SelectMany(static wal => wal.Records).All(static record => record.VectorClock is null), Is.True, "nothing of it is stored");
    });

    /// <summary>
    /// The coordinator is of v10.6.0 and both shards are of this build. Its sweep tells the new shard of a decided change only what value it made, which then counts as a plain
    /// value, and of a batch's delete nothing. The rows that follow say what they stand on, and the new shard corrects its own by that. An earlier page can still show the 8.
    /// </summary>
    [TestCase("pvuqc|egf>", 14)]
    [TestCase("vcdu|gfpqe>", 6)]
    [TestCase("vcdu|>gfpqe>", 6)]
    [TestCase("rcu|gp>qef>", 2)]
    [TestCase("vpcq|ugafe>", 15)]
    public Task A_batch_that_an_older_sweep_has_told_of_wrongly_is_put_right_by_the_copied_row(string order, int expected) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, valueIsAChange: true, leftOut: NotesOfACopy, isSweepOld: true);
        await StaysAsync(from, to, "m11k", expected, opens: true);
    });

    /// <summary>
    /// A newer batch writes the value 4 (v) or deletes the key (r), and that is decided before the row is read, but the source has not heard of the end yet. The change of 2 (p) was prepared
    /// before it, is still open there, and does not count. In the last two it was prepared after the 4 and counts. G: the decision falls while the source waits for the registry.
    /// </summary>
    [Test]
    public Task What_a_decided_value_or_delete_removes_is_not_added_in_the_copy(
        [Values("cpXu|qg>ef", "cpXuq|ge>f", "pcXuq|ge>f", "pcXqu|gef>", "cpXuq|g!e>f", "cpXuq|ge>!f", "cpXqG>ef", "pcXqG>ef", "pcXG>qef", "cpXd|qugfe>", "pcwqXuf|g>e", "pcwqX!uf|g>!e", "pcwqXuf|g>!e",
            "cpXu|gqe>f", "pcXu|gqf>e", "cpXu|g>qfe", "pcXu|qegf>",
            "Xpqcuf|g>e", "Xpquc|gf>e")] string order,
        [Values] bool isDelete, [Values] bool isMiddleOld) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, leftOut: isMiddleOld ? NotesOfACopy : null);
        var after = order.StartsWith('X') ? 2 : 0;
        await StaysAsync(from, to, "m11k", isDelete || order.Contains('d') ? after > 0 ? after : null : 4 + after, opens: true);
    });

    /// <summary>
    /// A newer batch writes the value 4 or deletes the key (X), and is open when the row is read. Before that somebody wrote (w: 16), increased (a: 1) or deleted (d) the key directly, so the row
    /// is newer than the prepare. It also holds what the batch removes: the 8 from before, or the 2 of an older batch that ended after the write. The batch ends before the row arrives or after
    /// it, and nothing in the row says what of it goes then. The source sends what is left of the row. In the last five there was no direct write: the 2 lies below the prepare and goes, with nothing sent.
    /// </summary>
    [Test]
    public Task What_a_batchs_value_or_delete_removes_from_a_newer_row_is_not_in_the_copy(
        [Values("pXwqe|guf>", "pXwqe|gu>f", "pXwqe|g>uf", "pXwq|geuf>", "pXw|gqeuf>", "Xa|guf>", "Xa|g>uf", "pXaqe|guf>", "pXaqe|g>uf", "pXdqe|guf>", "pXdqe|g>uf", "pXwqe|guf!>", "pXwqe|g>!uf",
            "pXqe|guf>", "pXqe|gu>f", "pXqe|g>uf", "pXq|geuf>", "pXcqe|guf>")] string order,
        [Values] bool isDelete, [Values("ours", "names none", "silent", "read by us")] string source) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, leftOut: source == "names none" ? NotesOfACopy : null, isSourceOld: source is "silent" or "read by us", isSourceReadByUs: source == "read by us");
        if (order == "pXwq|geuf>" && source is "silent" or "read by us")
            Assert.Ignore("A real leaf of v10.6.0 sends 16 there. This one only keeps quiet, and has added the 2 by itself before it is read.");
        int? expected = order.Contains('w') ? 16 : order.Contains('d') ? null : order.Contains('a') ? isDelete ? 1 : 5 : isDelete ? null : 4;
        await StaysAsync(from, to, "m11k", expected, opens: true);
    });

    /// <summary>
    /// A batch increases by 4 (v) and is decided. Before its end comes the key is deleted, which removes that too, and only then the copy begins. A page of a resize has no deleted keys, and the end
    /// brings the increase along. It is not in the copy, but what is added after the delete (a: 1) is.
    /// </summary>
    [Test]
    public Task What_was_deleted_before_a_copy_began_does_not_come_back_with_a_batchs_end(
        [Values("vudc|gf>", "vudc|g>f", "vudcf|g>", "vuddc|gf>", "vudc|gf>a", "vudc|gfa>", "vudac|gf>", "vudac|g>f", "vudac|g>!f", "pvudc|gf>")] string order, [Values] bool isMiddleOld) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, valueIsAChange: true, leftOut: isMiddleOld ? NotesOfACopy : null);
        await StaysAsync(from, to, "m11k", order.Contains('a') ? 1 : null, opens: true);
    });

    /// <summary>
    /// The tree declares a counter. A batch's delete (r) is open while another batch writes 4 (V) and an older one adds 2 (p). Both end first, and the 4 is newer than the delete, so that removes
    /// nothing, as in v10.6.0. The row says that it stands on the 4, and an opening of the copy goes by that.
    /// </summary>
    [Test]
    public Task A_row_on_a_newer_value_outlives_an_older_batchs_delete_after_an_opening(
        [Values("cprVqe|gu>f", "cprVqe|guf>", "cprVqe|g>uf", "cprVq|geuf>", "prcVqe|guf>", "prVcqe|guf>", "prVqec|guf>", "cprVqe|guf!>")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, LatticeMergeMode.GCounter);
        for (var i = 0; i < 3; i++)
        {
            Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((6L, 6L)), $"after {i} openings");
            Crash(from, to);
        }
    });

    /// <summary>
    /// The tree declares a counter. A leaf of v10.6.0 sends its row beside a batch's open delete, and says nothing of it but the stamp: above the delete if the row is to outlive it, else below. The
    /// end of the batch goes by that, and so does an opening, although the row brings nothing that is not here already.
    /// </summary>
    [Test]
    public Task An_older_leafs_row_outlives_a_batchs_delete_by_its_stamp([Values] bool isAbove, [Values] bool isResize, [Values] bool addsSomething) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 64, LatticeMergeMode.GCounter) { GetsSilentRows = true, NotesLeftOut = NotesOfACopy };
        await shard.OpenRootAsync();
        await shard.Root.ApplyCrdtDeltaAsync("m11k", LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 2));
        var delete = new StoryBatch(1) { Values = { ["m11k"] = [] } };
        delete.Deletes.Add("m11k");
        Assert.That(await shard.PrepareAsync(delete), Is.True);
        var records = shard.Wal.SelectMany(static wal => wal.Records).Where(static record => record.Key == "m11k").ToArray();
        var at = TreeShardConsolidationGrain.JustAbove(records.Single(record => record.IsPrepared == isAbove).Timestamp);
        var row = LwwValue<byte[]>.Create(addsSomething ? GCounterState(("r2", 2), ("r1", 1)) : GCounterState(("r2", 2)), at);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await shard.FromOutside().MergeManyAsync(new() { ["m11k"] = row }, isCrossShardMigration: !isResize);
        await shard.DecideAsync(delete, committed: true);
        await shard.EndAsync(delete, logs: true);
        for (var i = 0; i < 3; i++)
        {
            Assert.That(await AmountAsync(shard, "m11k"), Is.EqualTo(isAbove ? addsSomething ? 3 : 2 : (long?)null), $"after {i} openings");
            Assert.That(FoldOf(shard.Wal, "m11k", clusterId: "here", declared: LatticeMergeMode.GCounter) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : (long?)null,
                Is.EqualTo(isAbove ? addsSomething ? 3 : 2 : (long?)null), "a backup");
            Crash(shard);
        }
    });

    /// <summary>
    /// The tree declares a counter. A leaf of v10.6.0 sends a row that has no more than what is here, but an expiry, and the row here has none. The key expires in the copy too.
    /// </summary>
    [Test]
    public Task An_older_leafs_row_that_brings_only_an_expiry_brings_that([Values] bool isResize, [Values] bool isNewer) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 64, LatticeMergeMode.GCounter) { GetsSilentRows = true, NotesLeftOut = NotesOfACopy };
        await shard.OpenRootAsync();
        await shard.Root.ApplyCrdtDeltaAsync("m11k", LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 2));
        var here = shard.Wal.SelectMany(static wal => wal.Records).Single(static record => record.Key == "m11k").Timestamp;
        var expiry = DateTimeOffset.UtcNow.AddHours(1).UtcTicks;
        var row = LwwValue<byte[]>.CreateWithExpiry(GCounterState(("r2", 2)), isNewer ? TreeShardConsolidationGrain.JustAbove(here) : here, expiry);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await shard.FromOutside().MergeManyAsync(new() { ["m11k"] = row }, isCrossShardMigration: !isResize);
        for (var i = 0; i < 3; i++)
        {
            Assert.That(await AmountAsync(shard, "m11k"), Is.EqualTo(2));
            var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync("m11k"))!.Value).Grain;
            Assert.That((await leaf.GetRawEntryAsync("m11k"))?.ExpiresAtTicks, Is.EqualTo(expiry), $"after {i} openings");
            Crash(shard);
        }
    });

    /// <summary>
    /// Another cluster increases by 32 (Z) after the key was deleted (d, r) or a batch had written 4 (v) here. Its clock is behind, so the stamp says the opposite, and only the name does not. The sweep
    /// passes the open change on after the delete or value has ended at the copy, also twice. In the last three the change was prepared first: a delete removes it, a value does not.
    /// </summary>
    [Test]
    public Task A_change_of_another_cluster_with_an_older_clock_counts_in_the_copy_as_at_the_source(
        [Values("dcZ|g12>", "dcZ|g>12", "dZc|g12>", "cdZ|g12>", "dcZ||g12>", "dcZ|g||12>", "rcuZ|f|g12>", "rcuZf||g12>", "crufZ||g12>", "crufZ||g>12", "crufZ||g>!12", "vcuZ|f|g12>", "cvufZ||g12>", "cvufZ||g>12", "cvufZ||g>!12",
            "cZru|f|g12>", "cZruf||g12>", "cZvuf||g12>")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, LatticeMergeMode.GCounter);
        long? expected = order.Contains('v') ? 36 : order.StartsWith("cZ", StringComparison.Ordinal) ? null : 32;
        for (var i = 0; i < 3; i++)
        {
            Assert.That((await AmountAsync(from, "m11k"), await AmountAsync(to, "m11k")), Is.EqualTo((expected, expected)), $"after {i} openings");
            Crash(from, to);
        }
    });

    /// <summary>
    /// A batch increases by 2 (p) and is decided, and its end is on its way. A coordinator of this build gets it as open and passes the change on. One of v10.6.0 does not say that it can do that, and
    /// would pass the whole counter on as a plain value. So the leaf applies the batch, and that one gets it with the row.
    /// </summary>
    [Test]
    public Task A_coordinator_of_an_older_build_gets_a_decided_batch_in_the_row([Values("vpquf", "pq", "pqa")] string order) => OneTurnAtATimeAsync(async () =>
    {
        var (from, _) = await CopyBesideBatchesAsync(order, "m11k", isResize: true);
        var leaf = from.LeafOf((await from.Root.GetLeafIdForKeyAsync("m11k"))!.Value).Grain;
        Assert.That((await PreparedBucketSweep.ReadPageAsync(leaf, [.. Enumerable.Range(0, 64)], 64)).Mutations, Has.Count.EqualTo(1), "this build");
        Assert.That(RequestContext.Get(LatticeEventConstants.SweepTakesChangesRequestContextKey), Is.Null);
        Assert.That((await leaf.GetPendingMutationsForSlotsAndNextSiblingAsync([.. Enumerable.Range(0, 64)], 64)).Mutations, Is.Empty, "v10.6.0");
        Assert.That(await AmountAsync(from, "m11k"), Is.EqualTo(order switch { "vpquf" => 6, "pq" => 10, _ => 11 }));
    });

    /// <summary>
    /// The same if the later row says nothing, as from a silo of v10.6.0 that the source has moved to during an upgrade (k), and if the earlier one named the batch without the stamp of its prepare (s).
    /// </summary>
    [Test]
    public Task A_batch_known_by_name_only_does_not_keep_a_key_from_being_read_forever(
        [Values("pcakqXe|g>", "pcakqX|eg>", "pcakqX|g>e", "pcaqkXe|g>", "pcaqkXea|g>", "pcsaqXe|g>", "pcsaqX|g>e", "pcsaqXea|g>", "pcsakqXe|g>")] string order, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'd' : 'w'), "m11k", isResize);
        var since = order.LastIndexOf('a') > order.IndexOf('X') ? 1 : 0;
        await StaysAsync(from, to, "m11k", isDelete ? since > 0 ? since : null : 16 + since, opens: true);
    });

    /// <summary>
    /// A copy says of an older row that nothing is open. What another row has named since, and what was prepared after that older row, stays open here, also after an opening, and counts at its end.
    /// </summary>
    [Test]
    public Task An_older_row_that_names_nothing_does_not_end_a_later_name([Values("cg|pa>qe", "cg|pa>!qe", "cdg|pa>qe", "cdg|pa>!qe", "cwg|pa>!qe", "cwg|pa>q!e")] string order) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize);
        await StaysAsync(from, to, "m11k", order.Contains('w') ? 19 : order.Contains('d') ? 3 : 11, opens: true);
    });

    /// <summary>
    /// The key is written directly (w: 16) once the copy has begun, a batch writes 4 in its place or deletes it (X) and is decided, and then the key is increased by 1. The source applies the batch before
    /// that. Its row stands on the batch's value or delete, whose end comes to the copy later, and the 16 is gone there too.
    /// </summary>
    [Test]
    public Task An_increase_after_a_decided_value_does_not_leave_what_that_replaced_in_the_copy(
        [Values("cwXuaf|g>", "cwXua|fg>", "cwXua|gf>", "cwXua|g>f", "cwXu|af|g>", "cwXu|ag>f", "cwXuaf|ag>", "wcXuaf|g>", "caXuaf|g>", "cwXua!f|g>", "cwXuaf|g!>")] string order, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize);
        var since = order[order.IndexOf('u')..].Contains('a') ? 1 : 0;
        await StaysAsync(from, to, "m11k", (isDelete ? 0 : 4) + since, opens: true);
    });

    /// <summary>
    /// A page names a batch as open (p). While it is on its way the batch ends, and what the source has written since (w, d, a) keeps its value back, so its end has nothing for the key at the new shard.
    /// That shard's leaf stores a snapshot, its log is trimmed (T), and then the page arrives. Nobody waits for the batch, also after an opening.
    /// </summary>
    [Test]
    public Task A_batch_that_has_ended_before_the_page_came_is_not_waited_for_after_the_log_was_trimmed(
        [Values("pcgqwTe>", "pcgqweT>", "pcgqdeT>", "pcwgqweT>", "pcagqweT>", "pcgqeT>", "pcgqaeT>", "pcgqaTe>", "pcgaqeT>", "pcagqaeT>", "pcgqaeTa>", "pcagqdaeT>", "pcagqwaeT>", "PcqSg>T!e")] string order) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize: false, tellsAll: false);
        var expected = await AmountAsync(from, "m11k");
        for (var i = 0; i < 3; i++)
        {
            Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(expected), $"after {i} openings");
            Crash(to);
        }
    });

    /// <summary>
    /// A batch also has a key that is at the new shard already, and that shard hears the end for it first (n). A row that comes from the old shard after that names the batch as open (g, a). The end that
    /// brings the change of this key comes last (e), and it counts, also when the leaf has stored a snapshot and opened between.
    /// </summary>
    [Test]
    public Task An_end_that_came_for_another_key_first_does_not_lose_the_change(
        [Values("pcgqn>e", "pcgqn>!e", "pcgqnT>e", "pcgqnT>!e", "pcqna!e", "pcqnae", "pcqnaT!e", "pcgqnae>", "pcgqna!e>", "pcgqnaeT>", "pcgqnTa!e>", "pcg|qn>e", "pc|gqna!e>")] string order, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize);
        await StaysAsync(from, to, "m11k", order.Contains('a') ? 11 : 10, opens: true);
    });

    /// <summary>The same for a batch that writes the key (v: 4) or deletes it (r).</summary>
    [Test]
    public Task An_end_that_came_for_another_key_first_leaves_no_key_refused_that_the_batch_writes_or_deletes(
        [Values("Xcgun>f", "Xcgun>!f", "XcgunT>f", "Xcguna!f", "Xcunaf", "XcunaT!f", "Xcgunaf>", "Xcguna!f>", "XcgunafT>", "XcgunTa!f>", "Xcg|un>f", "Xc|guna!f>", "Xacgunaf>", "XacgunafT>", "Xacgunf>", "XwcgunafT>")] string order,
        [Values] bool isDelete, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize);
        await StaysAsync(from, to, "m11k", (int?)await AmountAsync(from, "m11k"), opens: true, isTrimmed: order.Contains('T'));
    });

    /// <summary>
    /// The same with the real sweep (S). It finds the batch decided and tells its end key by key. The key is increased by 1 between the two, and the row that the source passes on names the batch as open.
    /// </summary>
    [Test]
    public Task An_increase_between_two_keys_of_a_sweep_does_not_lose_the_change([Values("PcaqSg>e", "PcaqSeg>", "PcaqS!g>e", "Pcag>qSe", "PcoqSg>e", "PcoqSeg>", "PcoqS!g>e", "Pcog>qSe", "cPqSg>e", "PcqSg>e")] string order, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize);
        await StaysAsync(from, to, "m11k", order.Contains('a') ? 12 : 11, opens: true);
    });

    /// <summary>
    /// A tree that replicates is resized. A batch here writes the key (v) and another cluster's batch deletes it after that (B). Both end, in either order, before the sweep: the copy has the value, a resize copies
    /// no deleted keys, and the end of the other cluster's batch does not say what it did (issue #7131). The key was deleted for good at the source, and came back after the resize.
    /// </summary>
    [Test]
    public Task A_resized_copy_hears_of_a_delete_by_another_clusters_batch(
        [Values("wvBcuf34|g>", "wvBc34uf|g>", "wvBcu3f4|g>", "wcvBuf34|g>", "wcvBuf3|g>4", "wcvBuf34!|g>")] string order) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize: true, declared: LatticeMergeMode.LwwRegister, startsEmpty: true);
        await StaysAsync(from, to, "m11k", null, opens: true);
    });

    /// <summary>The row after such an end does not arrive, so the end is told again, and once more after that. One that says that the batch was aborted leaves the value.</summary>
    [Test]
    public Task A_resized_copy_hears_of_it_when_the_end_is_told_again([Values] bool rowFailsFirst, [Values] bool isAborted) => OneTurnAtATimeAsync(async () =>
    {
        Dictionary<char, StoryBatch> batches = [];
        var (from, to) = await CopyBesideBatchesAsync("wvBcuf", "m11k", isResize: true, declared: LatticeMergeMode.LwwRegister, startsEmpty: true, whenDone: made => batches = made);
        var theirs = batches['4'];
        using var origin = LatticeOriginContext.With("west");
        await from.DecideAsync(theirs, committed: !isAborted);
        if (rowFailsFirst && !isAborted)
        {
            to.BeforeCall = call =>
            {
                if (call != nameof(IShardRootGrain.MergeManyAsync))
                    return;
                to.BeforeCall = null;
                throw new TimeoutException();
            };
            Assert.That(async () => await from.EndAsync(theirs, logs: false), Throws.InstanceOf<TimeoutException>());
            Assert.That(to.BeforeCall, Is.Null, "the row was on its way");
        }

        await from.EndAsync(theirs, logs: false);
        await from.EndAsync(theirs, logs: true);

        await StaysAsync(from, to, "m11k", isAborted ? 4 : null, opens: true);
    });

    /// <summary>
    /// The end brings no value, as that of another cluster's batch. A row that was passed on before has named the batch as open (a), and the prepare is not at the new shard. The next row from there does not
    /// name it any more: nobody waits for the batch, also not after a snapshot (T) and an opening.
    /// </summary>
    [Test]
    public Task An_end_without_values_leaves_no_key_refused(
        [Values("pqcae|g>", "pcqae|g>", "pcaqe|g>", "pqcaeT|g>", "pcqae|gT>", "pcaqTe|g>", "pcaTqe|g>", "pcaqe|g>T")] string order, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (_, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, endsBringValues: false);
        for (var i = 0; i < 3; i++)
        {
            Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(11), $"after {i} openings");
            Crash(to);
        }
    });

    /// <summary>
    /// A page names a batch as open (p). The batch is aborted while the page is on its way, and its end has nothing for the key at the new shard. The page arrives, and the leaf knows that the batch is
    /// over. It knows it too once it has opened again and the registry has long forgotten the batch, whether the end is in its log or not: nobody would tell it any more.
    /// </summary>
    [Test]
    public Task A_batch_that_was_aborted_before_the_page_came_is_not_waited_for_after_an_opening([Values("pcgx>", "pcwgx>", "pcagx>")] string order, [Values] bool isLogged) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(isLogged ? order.Replace('x', 'z') : order, "m11k", isResize: false, tellsAll: false);
        var expected = await AmountAsync(from, "m11k");
        Crash(to);
        foreach (var batch in from.Wal.SelectMany(static wal => wal.Records).Select(static record => record.TransactionId).Where(static id => id != Guid.Empty).ToHashSet())
            await from.Registry.ForgetAsync(batch);
        from.Clock.Advance(TimeSpan.FromDays(2));
        // The next batch that ends clears what the registry has forgotten.
        var next = Guid.NewGuid();
        await from.Registry.MarkCommittedAsync(next);
        await from.Registry.ForgetAsync(next);
        foreach (var batch in from.Wal.SelectMany(static wal => wal.Records).Select(static record => record.TransactionId).Where(static id => id != Guid.Empty).ToHashSet())
            Assert.That(await from.Registry.GetRecordedStatusAsync(batch), Is.Not.EqualTo(TxStatus.Aborted), "nobody knows of the abort any more");
        for (var i = 0; i < 3; i++)
        {
            Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(expected), $"after {i + 1} openings");
            Crash(to);
        }

        Assert.That(expected, Is.EqualTo(order.Contains('w') ? 16 : order.Contains('a') ? 9 : 8));
    });

    /// <summary>
    /// The same with a second batch that writes 4 or deletes the key (X) and ends first. The page is read before the sweep, as after a coordinator has stopped. In the first the older batch was prepared
    /// before the copy began and the newer one after, in the others the newer one first.
    /// </summary>
    [Test]
    public Task A_key_can_be_read_after_both_batches_have_ended_whenever_the_page_comes(
        [Values("aqug|>", "aqug>|", "auqg|>", "auqg>|", "augq|>", "augq>|", "aug|q>", "aug|>q", "aug>q|", "aug>|q", "aqug>f|", "aqug>|f", "auqg>f|", "augq>f|", "aug|>fq", "aug>qf|", "aug>fq|", "aug>f|q", "aug>|fq")] string order,
        [Values("pcX", "pXc")] string begin, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var story = begin + order + (order.Contains('f') ? "e" : "fe");
        var (from, to) = await CopyBesideBatchesAsync(story.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize);
        await StaysAsync(from, to, "m11k", isDelete ? 1 : 5, opens: true);
    });

    /// <summary>
    /// The key is deleted after one batch (p: 2) was decided and while another (v: 4) is open. The resize begins after that, and the ends of the two cross. When the source looks what is left of the
    /// first one's change, its row is no longer deleted: it has the 4, on top of the delete. The 2 is gone in the copy as well.
    /// </summary>
    [Test]
    public Task A_deleted_change_does_not_come_back_when_two_ends_cross([Values("pvqducE|g>", "pvqducE", "pvqducEa|g>", "pvqducEg|>", "pvqduc|Eg>", "pvqduc|gE>", "pvqduc|g>E", "pvqduc|g>E!")] string order) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize: true, valueIsAChange: true);
        await StaysAsync(from, to, "m11k", order.Contains('a') ? 5 : 4, opens: true);
    });

    /// <summary>
    /// The copy hears of a batch (p: 2) from the row of a direct increase (a: 1) that names it as open, before the sweep brings its prepare. The batch is decided, and then the key is written (w: 16) or
    /// deleted (d) directly, which removes both. That row names nothing any more, so the copy does not wait for the batch, does not add its change at its end, and can be read after an opening.
    /// </summary>
    [Test]
    public Task A_batch_that_the_newest_row_no_longer_names_is_over_in_the_copy(
        [Values("pcaqXe|g>", "pcaqX|eg>", "pcaqX|ge>", "pcaqX|g>e", "pcaqXeg|>", "pca|gqXe>", "pca|qgXe>", "pca|gqX>e", "pcaqXeag|>", "pcaqXa|g>e", "pcaq!Xe|g>", "pcaqX!e|g>")] string order, [Values] bool isDelete) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'd' : 'w'), "m11k", isResize);
        var since = order.LastIndexOf('a') > order.IndexOf('X') ? 1 : 0;
        await StaysAsync(from, to, "m11k", isDelete ? since > 0 ? since : null : 16 + since, opens: true);
    });

    /// <summary>
    /// A coordinator that stopped reads or sends a page once more, so the copy gets the same row twice. In between a batch ends whose change is in the row (p: 2), or it had ended before the first page
    /// arrived. A batch prepared before it, that writes the value 4 or deletes the key (X), ends last and removes the 8 from before.
    /// </summary>
    [Test]
    public Task A_row_that_is_copied_once_more_still_loses_what_a_batchs_value_or_delete_removes(
        [Values("Xpc|gqe>g>uf", "Xcp|gqe>g>uf", "cXp|gqe>g>uf", "Xpc|gqe>g>!uf", "Xpc|g>qeg>uf", "Xpc|g>qeg>!uf", "Xcp|g>qeg>!uf", "cXp|g>qeg>!uf", "Xpc|gqe>g>ug>f")] string order,
        [Values] bool isDelete, [Values] bool isMiddleOld) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace('X', isDelete ? 'r' : 'v'), "m11k", isResize, leftOut: isMiddleOld ? NotesOfACopy : null);
        await StaysAsync(from, to, "m11k", isDelete ? 2 : 6, opens: true);
    });

    /// <summary>
    /// The tree declares a counter, and a batch on a silo of v10.6.0 writes the plain value 4. The leaf there says nothing of its row but the kind. The copy shows the value, also after it has opened.
    /// </summary>
    [Test]
    public Task A_plain_value_of_a_batch_in_a_declared_tree_is_in_the_copy_of_an_older_leaf_after_an_opening(
        [Values("c|vugf>", "cv|ufg>", "c|vufg>", "cv|gu>f", "vc|ufg>", "cvu|fg>", "vufc|g>")] string order, [Values("silent", "read by us", "ours")] string source) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, LatticeMergeMode.GCounter, isSourceOld: source != "ours", isSourceReadByUs: source == "read by us");
        var expected = await AmountAsync(from, "m11k");
        Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(expected), "at once");
        for (var i = 0; i < 3; i++)
        {
            Crash(to);
            Assert.That(await AmountAsync(to, "m11k"), Is.EqualTo(expected), $"opening {i + 1}");
        }

        Assert.That(expected, Is.EqualTo(4));
        Assert.That(FoldOf(to.Wal, "m11k", clusterId: "here", declared: LatticeMergeMode.GCounter) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : (long?)null, Is.EqualTo(4), "a backup of the copy's whole log");
    });

    /// <summary>
    /// A batch deletes the key and ends, and only then another prepares its change, so that names the delete and counts. Both were passed on. Of two that were passed on from one place the
    /// stamps decide, and the later change has the later one. One of another cluster, whose clock is behind (issue #7174), has an older stamp, and there the name decides.
    /// </summary>
    [Test]
    public Task A_change_made_after_a_batchs_delete_counts_although_both_were_passed_on([Values("crufp|qge>", "crufp|gqe>", "crufp|g>qe", "cruf|pqg>e", "rcufp|qge>")] string order, [Values] bool isDeclared) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, isDeclared ? LatticeMergeMode.GCounter : null);
        await StaysAsync(from, to, "m11k", 2, opens: true);
        var delete = LwwValue<byte[]>.Tombstone(new() { WallClockTicks = 20 }) with { IsMigrated = true };
        LwwValue<byte[]> Change(string? cluster) => new() { Value = [1], Timestamp = new() { WallClockTicks = 10 }, IsMigrated = true, OriginClusterId = cluster };
        Assert.That(BPlusLeafGrain.IsBeforeBatchDelete(delete.Timestamp, Change("west"), delete), Is.False, "the other cluster's change names the delete");
        Assert.That(BPlusLeafGrain.IsBeforeBatchDelete(delete.Timestamp, Change(null), delete), Is.True, "passed on later, prepared before");
        Assert.That(BPlusLeafGrain.IsBeforeBatchDelete(delete.Timestamp, Change(null) with { IsMigrated = false }, delete), Is.False, "made here");
    });

    /// <summary>
    /// The new shard reads the same before and after it opens. In the first three a change of 2 ends before the row is read, and an older one of 4, which is open then, after it. In the next the
    /// new shard opens between a value that is decided and its end. In the last the coordinator stops, and tells the new shard of both ends last of all.
    /// </summary>
    [TestCase("c|vpqeg>uf", true, 14)]
    [TestCase("c|vpqe>uf", true, 14)]
    [TestCase("c|vpqeg>fu", true, 14)]
    [TestCase("vuc|g!f>", false, 4)]
    [TestCase("pqvc|ufeg>", true, 14)]
    public Task An_opening_of_the_copy_changes_nothing(string order, bool valueIsAChange, int expected) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order.Replace("fu", "uf"), "m11k", isResize, valueIsAChange: valueIsAChange, stops: !isResize);
        await StaysAsync(from, to, "m11k", expected, opens: true);
    });

    /// <summary>
    /// Hundreds of batches are open on the leaf that is read. It asks the registry for all of them at once, and for none if none is open. A registry that does not answer fails the page,
    /// and one that does not know a batch leaves it open.
    /// </summary>
    [Test]
    public Task A_leaf_that_is_copied_asks_once_for_all_open_batches([Values(0, 1, 200)] int count, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 1024);
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("m11k", GCounterState(("r8", 8)));
        for (var i = 0; i < count; i++)
            Assert.That(await shard.PrepareAsync(new(1) { Values = { [$"m{i}"] = GCounterState(("r1", 1)) }, Changes = { [$"m{i}"] = (GCounterDeltaBytes("r1", 1), LatticeMergeMode.GCounter) } }), Is.True);
        var leaf = shard.ForCoordinator().GetGrain<IBPlusLeafGrain>((await shard.Root.GetLeftmostLeafIdAsync())!.Value);
        List<string> asked = [];
        shard.OnRegistryAsked = asked.Add;
        await ReadAsync();
        Assert.That(asked.Count(static question => question == nameof(ITxRegistryGrain.GetStatusManyForSettlementAsync)), Is.EqualTo(count > 0 ? 1 : 0));
        Assert.That(asked, Has.Count.LessThanOrEqualTo(count > 0 ? 2 : 0), "the questions: {0}", string.Join(", ", asked));
        if (count == 0)
            return;

        shard.IsRegistrySilent = true;
        Assert.That(ReadAsync, Throws.InstanceOf<Exception>());
        shard.IsRegistrySilent = false;
        await ReadAsync();

        async Task ReadAsync() => await (isResize ? leaf.GetLiveRawEntriesAndNextSiblingAsync() : (Task)leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), [.. Enumerable.Range(0, 64)], 64));
    });

    /// <summary>Nine batches are open (N), more than a row names. It says then that it does not know which, and none of them is lost, whoever sends the row.</summary>
    [Test]
    public Task More_open_changes_than_a_row_can_name_are_all_in_the_copy([Values("Ncw|gMO>", "Ncw|gM>O", "NcwM|gO>", "Nwc|g>MO", "cNw|gMO>")] string order, [Values] bool isMiddleOld) => EachWayAsync(async isResize =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, leftOut: isMiddleOld ? NotesOfACopy : null);
        await StaysAsync(from, to, "m11k", 25, opens: true);
    });

    private static async Task EachWayAsync(Func<bool, Task> story)
    {
        foreach (var isResize in new[] { true, false })
            await OneTurnAtATimeAsync(() => story(isResize));
    }

    /// <summary>
    /// A row that comes without a word is of v10.6.0, and stands for all that is older. So this build must say something wherever it sends rows to be joined: the join scope does, and a merge into
    /// another shard goes through a batch or says that nothing is known.
    /// </summary>
    [Test]
    public void No_sender_of_this_build_has_its_rows_joined_without_a_word()
    {
        var said = new List<HybridLogicalClock?>();
        using (LatticeCrdtJoinMergeContext.BeginScope())
        {
            CopyBatch.RunAsync(() => { said.Add(CopyBatch.TakeNotes().DeletesUnknownUpTo); return Task.CompletedTask; }, new(null, HybridLogicalClock.Zero, null)).GetAwaiter().GetResult();
            said.Add(CopyBatch.TakeNotes().DeletesUnknownUpTo);
        }

        Assert.That(said, Is.EqualTo(new HybridLogicalClock?[] { HybridLogicalClock.Zero, new() { WallClockTicks = long.MaxValue, Counter = int.MaxValue } }));
        Assert.That(CopyBatch.TakeNotes().DeletesUnknownUpTo, Is.Null, "after the scope");

        var root = TestContext.CurrentContext.TestDirectory;
        while (!File.Exists(Path.Combine(root, "Orleans.Lattice.slnx")))
            root = Path.GetDirectoryName(root)!;
        var senders = Directory.EnumerateFiles(Path.Combine(root, "src", "lattice"), "*.cs", SearchOption.AllDirectories)
            .SelectMany(file => File.ReadLines(file).Zip(File.ReadLines(file).Prepend(""), (line, before) => (File: Path.GetFileName(file), Line: line.Trim(), Before: before.Trim())))
            .Where(static one => one.Line.Contains("isCrossShardMigration: true", StringComparison.Ordinal) && !one.Line.StartsWith("//", StringComparison.Ordinal)).ToArray();
        Assert.That(senders, Has.Length.GreaterThan(5), "the senders are found");
        Assert.That(senders.Where(static one => !one.Line.Contains("CopyBatch.SendAsync(", StringComparison.Ordinal) && !one.Line.StartsWith("Task MergeAsync(", StringComparison.Ordinal)
            && one.Before != "using (CopyBatch.SayNotKnown())"), Is.Empty);
    }

    /// <summary>
    /// A row lay on a silo of v10.6.0 for a while and still names a batch that is over since. This leaf takes the row, waits for no such batch, and names none
    /// in what is deleted or copied later.
    /// </summary>
    [Test]
    public Task An_old_name_in_a_copied_row_leaves_nothing_behind([Values] bool isResize, [Values] bool isTombstone, [Values] bool isKnown, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 64);
        await shard.OpenRootAsync();
        await shard.Root.SetAsync("m11k", GCounterState(("r1", 1)));
        var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync("m11k"))!.Value);
        var at = HybridLogicalClock.Tick(await leaf.Grain.GetClockAsync());
        var row = isTombstone ? LwwValue<byte[]>.Tombstone(at) : LwwValue<byte[]>.Create(GCounterState(("r16", 16)), at);
        using (isResize ? LatticeCrdtJoinMergeContext.BeginScope() : null)
            await shard.FromOutside().MergeManyAsync(new() { ["m12k"] = RowNotes.With(row, new(isKnown ? [Guid.NewGuid()] : null, HybridLogicalClock.Zero, null), _ => at with { WallClockTicks = at.WallClockTicks - TimeSpan.FromHours(2).Ticks }) }, isCrossShardMigration: !isResize);
        if (opensAgain)
            Crash(shard);

        Assert.That(await AmountAsync(shard, "m12k"), Is.EqualTo(isTombstone ? (long?)null : 16));
        Assert.That((await leaf.Grain.GetRawEntryAsync("m12k"))?.VectorClock, Is.Null, "it is not passed on");
        await shard.Root.ApplyCrdtDeltaAsync("m12k", LatticeMergeMode.GCounter, GCounterDeltaBytes("r5", 5));
        await shard.Root.DeleteAsync("m12k");
        var delete = shard.Wal.SelectMany(static wal => wal.Records).Last(static record => record is { Kind: MutationKind.Delete, IsPrepared: false });
        Assert.That(delete.DeleteScope?.OpenBatches, Is.Null.Or.Empty);
        Assert.That(shard.Wal.SelectMany(static wal => wal.Records).All(static record => record.VectorClock is null), Is.True, "it is not stored");
    });

    private static readonly string[] NotesOfASweep = [LatticeEventConstants.TerminalMadeOnRequestContextKey, LatticeEventConstants.TerminalChangesRequestContextKey, LatticeEventConstants.TerminalDeletesRequestContextKey, LatticeEventConstants.AtomicBatchKindMapRequestContextKey];

    private static readonly string[] NotesOfACopy = [LatticeEventConstants.CopyOpenReplacementsRequestContextKey, LatticeEventConstants.CopyOpenChangesRequestContextKey, LatticeEventConstants.CopyOpenChangesPreparedAtRequestContextKey, LatticeEventConstants.CopyDeletesRequestContextKey,
        LatticeEventConstants.CopyDeletesUnknownUpToRequestContextKey, LatticeEventConstants.CopyKindsRequestContextKey, LatticeEventConstants.CopyTreeKindRequestContextKey];

    /// <summary>
    /// A passed-on delete names a batch that is open, before the sweep has told this shard of it. The batch is aborted. Then this shard forgets the name, whether it is told
    /// (x) or not (X; ! is a crash): what is deleted here later names no batch that is over, nor one that has committed and that nobody remembers (Y).
    /// </summary>
    [Test]
    public Task A_batch_that_a_passed_on_delete_has_named_is_forgotten_once_it_is_aborted(
        [Values("pcd", "pcdx", "pcdX", "pcdX!", "pcdx|g>", "pcdX|g>", "pc>dX", "pcdY", "pcdY!")] string order, [Values] bool isResize, [Values] bool isReadFirst) => OneTurnAtATimeAsync(async () =>
    {
        var (_, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
        if (isReadFirst && !order.Contains('Y'))
            Assert.That(await AmountAsync(to, "m11k"), Is.Null);
        await to.Root.ApplyCrdtDeltaAsync("m11k", LatticeMergeMode.GCounter, GCounterDeltaBytes("r5", 5));
        await to.Root.DeleteAsync("m11k");
        var delete = to.Wal.SelectMany(static wal => wal.Records).Last(static record => record is { Kind: MutationKind.Delete, IsPrepared: false });
        Assert.That(delete.DeleteScope?.OpenBatches?.Length ?? 0, Is.EqualTo(order == "pcd" ? 1 : 0), "how many batches the delete names as open");
        Crash(to);
        Assert.That(await AmountAsync(to, "m11k"), Is.Null);
    });

    /// <summary>
    /// A row with 8. A batch that adds 2 and one that replaces the key (v) or deletes it (r) are prepared, then 1 is added. The copy gets that as the whole row, with the 8 in it, before the
    /// batches end there. It does not know what in it is older than the second batch, so what the source leaves has to win over what it makes of the row itself.
    /// </summary>
    [Test]
    public Task A_copy_takes_the_row_that_the_source_leaves_when_a_batch_ends_on_a_passed_on_row(
        [Values("c|pvaqeufg>", "c|pvaqeg>uf", "c|g>pvaqeuf", "pcvaqeufg|>", "cpvauq|egf>", "pvc|aqug>ef")] string order, [Values] bool deletes, [Values] bool isResize) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(deletes ? order.Replace('v', 'r') : order, "m11k", isResize);
        await StaysAsync(from, to, "m11k", deletes ? 1 : 5, opens: true);
    });

    /// <summary>
    /// The key is deleted (d) or written with 16 (w) directly, which replaces an open batch's value or delete. A later batch's change of 2 ends before that one does. The copy has nothing of the key but that change, or
    /// has it on an older value that the leaf carried it out on early (t). What was replaced on the source stays so in the copy.
    /// </summary>
    [TestCase("vdcpqeuf|g>", 2)]
    [TestCase("rwcpqeuf|g>", 18)]
    [TestCase("vdcupq|fg>e", 2)]
    [TestCase("rwcupq|fg>e", 18)]
    [TestCase("c|wvpqtug>ef", 6)]
    [TestCase("c|wrpqtug>ef", 2)]
    public async Task A_copy_does_not_get_back_what_was_replaced_on_the_source_before_a_later_batchs_change(string order, int expected)
    {
        foreach (var isResize in new[] { false, true })
        {
            await OneTurnAtATimeAsync(async () =>
            {
                var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize);
                await StaysAsync(from, to, "m11k", expected, opens: true);
            });
        }
    }

    /// <summary>
    /// A batch increases by 2 (p), a later one deletes (r), and then the key is deleted directly (d), which leaves the open change alone. A sweep passes on the older delete too: a resize copies
    /// nothing of the newer one, and without the older the 2 would stay for good. The same under a newer increase (a), which can be deleted at the new shard before the first batch ends. Without an open change the older
    /// delete has nothing left to do.
    /// </summary>
    [Test]
    public Task A_sweep_passes_on_a_batchs_delete_under_a_newer_row_while_a_change_is_open([Values("prd", "rpd", "pra", "rd")] string order) => OneTurnAtATimeAsync(async () =>
    {
        var (from, _) = await CopyBesideBatchesAsync(order, "m11k", isResize: true);
        var leaf = from.LeafOf((await from.Root.GetLeafIdForKeyAsync("m11k"))!.Value).Grain;
        int[] slots = [.. Enumerable.Range(0, 64)];

        var swept = (await PreparedBucketSweep.ReadPageAsync(leaf, slots, 64)).Mutations.Single(static prepare => prepare.IsTombstone);
        var read = (await leaf.GetPendingMutationsForSlotsAsync(slots, 64)).Single(static prepare => prepare.IsTombstone);

        Assert.That((swept.SupersededByRow, read.SupersededByRow), Is.EqualTo((order == "rd", true)));
    });

    /// <summary>
    /// The copy's leaf has carried out a batch's value, which took out an older open change. The sweep passes that change on once more, and the end of the first batch takes it out again. The leaf logs that, and
    /// says that the change had been passed on before, so an opening does not add it.
    /// </summary>
    [Test]
    public Task An_older_change_that_is_passed_on_once_more_stays_removed() => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync("cpvut|g>qfe", "m11k", isResize: true, startsEmpty: true);
        await StaysAsync(from, to, "m11k", 4, opens: true);
    });

    /// <summary>
    /// The batch's 4 goes above the 1 that was added since, and its end is told to the old shard alone before the coordinator stops. Told again, it finds its own value under the row there, newer than its prepare. It is not
    /// taken for another's, since the page was read before and the new shard needs the value.
    /// </summary>
    [TestCase("vac|guf>")]
    [TestCase("vac|g>uf")]
    [TestCase("vc|aguf>")]
    public Task A_batchs_value_reaches_the_new_shard_when_the_end_is_told_to_the_old_one_twice(string order) => OneTurnAtATimeAsync(async () =>
    {
        var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize: false, stops: true, tellsAll: false);
        await StaysAsync(from, to, "m11k", 5, opens: true);
    });

    /// <summary>A leaf says what a counter stands on if it was written directly (w), and not if a batch's end has put its value there (v, uf) above the stamp of its prepare.</summary>
    [TestCase("wa", true)]
    [TestCase("vauf", false)]
    public Task A_leaf_says_what_a_changed_row_stands_on_unless_a_batchs_end_has_raised_it(string order, bool isSaid) => OneTurnAtATimeAsync(async () =>
    {
        var (from, _) = await CopyBesideBatchesAsync(order, "m11k", isResize: true);
        var leaf = from.LeafOf((await from.Root.GetLeafIdForKeyAsync("m11k"))!.Value);

        var row = (await leaf.Grain.GetRawEntriesAsync(["m11k"]))[0]!.Value;

        Assert.That((row.MergeMode, row.DeletedUpTo is not null), Is.EqualTo((LatticeMergeMode.GCounter, isSaid)));
    });

    /// <summary>
    /// A batch adds 2 and a newer one writes 4, both open, and then a caller deletes the key (d) or writes it (w). Both are decided, and the copy's leaf opens (!) before it hears their ends: it takes the 2 out again itself.
    /// The row is still a copy then, and gets what the caller does at the source after that: the increase of 1 (a), or the delete. A move took it for written there and passed over both, for good (issue #7131).
    /// </summary>
    [Test]
    [TestCase("cpv|dqgu>!af", 1)]
    [TestCase("cpv|dqgu>!eaf", 1)]
    [TestCase("cpv|dqgu>!!af", 1)]
    [TestCase("cpv|wqgu>!d", null)]
    [TestCase("cpv|wqgu>!!fd", null)]
    public Task A_copied_row_stays_a_copy_when_an_opening_takes_an_older_change_out(string order, int? expected) => OneTurnAtATimeAsync(async () =>
    {
        foreach (var isResize in new[] { false, true })
        {
            var (from, to) = await CopyBesideBatchesAsync(order, "m11k", isResize, tellsAll: false);
            await StaysAsync(from, to, "m11k", expected, opens: true);
        }
    });

    private static async Task StaysAsync(StoryShard from, StoryShard to, string key, long? expected, bool opens, bool isTrimmed = false)
    {
        Assert.That((await AmountAsync(from, key), await AmountAsync(to, key)), Is.EqualTo((expected, expected)), "at once: the source and the copy");
        if (!isTrimmed)
            // As the tree is declared: what is said of open batches counts only where nothing is.
            Assert.That(FoldOf(to.Wal, key, clusterId: to.Declared is null ? null : "here", declared: to.Declared) is { } folded ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(folded)).Value : (long?)null, Is.EqualTo(expected), "a backup of the copy's whole log");
        for (var i = 0; i < 2 && opens; i++)
        {
            Crash(from, to);
            Assert.That((await AmountAsync(from, key), await AmountAsync(to, key)), Is.EqualTo((expected, expected)), $"opening {i + 1}: the source and the copy");
        }
    }

    private static void Crash(params StoryShard[] shards)
    {
        foreach (var leaf in shards.SelectMany(static shard => shard.Leaves.Values).ToArray())
            leaf.Crash();
    }

    private static async Task<long?> AmountAsync(StoryShard shard, string key) =>
        await shard.Root.GetAsync(key) is { } value ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value : null;

    /// <summary>Two shard roots. What happens on the source once it passes on is passed on by the real code, and so are the sweep and the page of rows.</summary>
    private static async Task<(StoryShard From, StoryShard To)> CopyBesideBatchesAsync(
        string order, string key, bool isResize, LatticeMergeMode? declared = null, bool valueIsAChange = false, bool opensBeforeDelete = false, bool stops = false, string[]? leftOut = null, bool tellsAll = true, bool isSweepOld = false, bool isSourceOld = false, bool isSourceReadByUs = false, bool endsBringValues = true, int maxLeafKeys = 64, bool storesRowsLate = false, bool startsEmpty = false, Action<Dictionary<char, StoryBatch>>? whenDone = null)
    {
        const int slotCount = 64;
        int[] slots = [.. Enumerable.Range(0, slotCount)];
        var (from, to) = (new StoryShard(maxLeafKeys, declared) { RowInterval = () => storesRowsLate ? TimeSpan.FromHours(1) : TimeSpan.Zero }, new StoryShard(maxLeafKeys, declared, index: isResize ? 0 : 1) { RowInterval = () => storesRowsLate ? TimeSpan.FromHours(1) : TimeSpan.Zero, NotesLeftOut = isSourceOld ? NotesOfACopy : leftOut ?? [], GetsSilentRows = isSourceOld });
        from.CopiesTo(to);
        from.EndsBringValues = to.EndsBringValues = endsBringValues;
        await to.OpenRootAsync();
        await from.OpenRootAsync();
        var (coordinator, target) = (from.ForCoordinator(), to.FromOutside());
        if (!startsEmpty)
            await AddAsync("r8", 8);
        var (passesOn, page) = (false, (Func<Task>?)null);
        var (held, arriving) = ((TaskCompletionSource?)null, (Task?)null);
        var batches = new Dictionary<char, StoryBatch>();
        List<StoryBatch> toldOnlyHere = [];
        foreach (var step in isResize || !tellsAll ? order : order + "g>")
        {
            if (step is 'c' or '|' && !passesOn)
            {
                passesOn = true;
                await (isResize ? from.Root.BeginShadowForwardAsync("copy", "resize", MaterialiserTreeId) : from.Root.BeginSplitAsync(1, slots, slotCount));
            }

            switch (step)
            {
                case 'p':
                    await PrepareAsync("qe", 2, isChange: true);
                    break;
                // Another key of the same leaf is written, so the copy has a leaf before the sweep comes.
                case 'o':
                    await from.Root.SetAsync("m11z", [1]);
                    break;
                // The same for a batch that changes another key too, which comes first.
                case 'P':
                    await PrepareAsync("qe", 2, isChange: true, other: "m11a");
                    break;
                // A sweep that tells the end of a decided batch key by key. The key is increased by 1 when the first has been told.
                case 'S':
                    var told = 0;
                    to.AfterEnd = () => ++told == 1 ? AddAsync("s1", 1) : Task.CompletedTask;
                    await PreparedBucketSweep.RunAsync(coordinator, MaterialiserTreeId, (await from.Root.GetLeftmostLeafIdAsync())!.Value, target, slots, slotCount, new(), carryOriginalStamps: true);
                    to.AfterEnd = null;
                    Assert.That(told, Is.EqualTo(2), "one end for each key");
                    break;
                case 'v':
                    await PrepareAsync("uf", 4, valueIsAChange);
                    break;
                case 'A':
                    using (LatticeOriginContext.With("west"))
                    {
                        var leaf = from.LeafOf((await from.Root.GetLeafIdForKeyAsync(key))!.Value);
                        using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await leaf.Grain.GetClockAsync())))
                            await PrepareAsync("xy", 32, isChange: true);
                        await from.DecideAsync(batches['x'], committed: true);
                        await EndAsync(batches['y']);
                    }

                    break;
                // Another cluster's batch, whose clock is five minutes behind.
                case 'Z':
                    using (LatticeOriginContext.With("west"))
                    {
                        var behind = await from.LeafOf((await from.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetClockAsync();
                        using (LatticeHlcOverrideContext.With(behind with { WallClockTicks = behind.WallClockTicks - TimeSpan.FromMinutes(5).Ticks }))
                            await PrepareAsync("12", 32, isChange: true);
                    }

                    break;
                // Another cluster's batch deletes the key. Its end, 4, does not say so.
                case 'B':
                    using (LatticeOriginContext.With("west"))
                    using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(await from.LeafOf((await from.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetClockAsync())))
                        await PrepareAsync("34", 4, isChange: false, isDelete: true);
                    batches['4'].IsEndSilent = true;
                    break;
                case '1' or '3':
                    await from.DecideAsync(batches[step], committed: true);
                    break;
                case '2' or '4':
                    using (LatticeOriginContext.With("west"))
                        await EndAsync(batches[step]);
                    break;
                case 'r':
                    await PrepareAsync("uf", 4, isChange: false, isDelete: true);
                    break;
                case 'N':
                    for (var i = 0; i <= RowNotes.MaxNamed; i++)
                        await PrepareAsync($"{i}", 1, isChange: true, replica: $"n{i}");
                    break;
                case 'M' or 'O':
                    for (var i = '0'; i <= '0' + RowNotes.MaxNamed; i++)
                        await (step == 'M' ? from.DecideAsync(batches[i], committed: true) : EndAsync(batches[i]));
                    break;
                case 'V':
                    await PrepareAsync("UF", 4, isChange: false);
                    await from.DecideAsync(batches['U'], committed: true);
                    await EndAsync(batches['F']);
                    break;
                // A third batch: K decides it, L ends it.
                case 'j':
                    await PrepareAsync("KL", 32, isChange: true);
                    break;
                // A batch that deletes the key, beside one that writes or deletes it: l decides it, m ends it.
                case 'i':
                    await PrepareAsync("lm", 4, isChange: false, isDelete: true);
                    break;
                case 'q' or 'u' or 'K' or 'l':
                    await from.DecideAsync(batches[step], committed: true);
                    break;
                case 'e' or 'f' or 'L' or 'm':
                    await EndAsync(batches[step]);
                    break;
                // The end of q is on its way to the copy when that of u reaches the source.
                case 'E':
                    var other = Task.CompletedTask;
                    to.BeforeCall = call =>
                    {
                        if (call != nameof(IShardRootGrain.AppendTxTerminalAsync))
                            return;
                        to.BeforeCall = null;
                        other = EndAsync(batches['f']);
                    };
                    await EndAsync(batches['e']);
                    Assert.That(to.BeforeCall, Is.Null, "the two ends have crossed");
                    await other;
                    break;
                case 'x' or 'X' or 'Y':
                    await from.DecideAsync(batches['q'], committed: step == 'Y');
                    await from.EndAsync(batches['q'], logs: false);
                    if (step == 'Y')
                        await from.Registry.ForgetAsync(batches['q'].Id);
                    if (step == 'x' && !isResize)
                        await to.EndAsync(batches['q'], logs: false);
                    break;
                case 'a':
                    await AddAsync("r1", 1);
                    break;
                case '+':
                    await AddAsync("s4", 4);
                    break;
                // A clean-up removes the deleted rows of the copy.
                case 'C':
                    foreach (var cleaned in to.Leaves.Values.Where(static cleaned => cleaned.Row.TreeId is { Length: > 0 }).ToArray())
                        await cleaned.Grain.CompactTombstonesAsync(TimeSpan.Zero);
                    Assert.That(await to.LeafOf((await to.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetRawEntryAsync(key), Is.Null, "no row");
                    break;
                // The copy's leaf stores a snapshot, and its log is trimmed.
                case 'T':
                    foreach (var stored in to.Leaves.Values.Where(static stored => stored.Row.TreeId is { Length: > 0 }).ToArray())
                    {
                        await stored.Grain.DriveStarvedCheckpointAsync();
                        await stored.Grain.CaptureSnapshotAsync();
                    }

                    to.Trim();
                    break;
                // The other way round: the snapshot is stored first, and then the leaf reads its log anew.
                case 't':
                    foreach (var stored in to.Leaves.Values.Where(static stored => stored.Row.TreeId is { Length: > 0 }).ToArray())
                    {
                        await stored.Grain.CaptureSnapshotAsync();
                        await stored.Grain.DriveStarvedCheckpointAsync();
                    }

                    break;
                // The batch has another key at the new shard, and that shard hears the end for it first.
                case 'n':
                    await to.Root.AppendTxTerminalAsync((batches.GetValueOrDefault('q') ?? batches['u']).Id, committed: true, new Dictionary<string, byte[]> { ["m11x"] = [1] }, CancellationToken.None, inlineWalAppend: false);
                    break;
                // The batch is aborted, and both shards hear of it.
                case 'z':
                    await from.DecideAsync(batches['q'], committed: false);
                    await from.EndAsync(batches['q'], logs: true);
                    await to.EndAsync(batches['q'], logs: true);
                    break;
                // The leaf divides, and the key goes to the new one (H) or stays (I).
                case 'H' or 'I':
                    var (home, leaves) = (await from.Root.GetLeafIdForKeyAsync(key), from.Leaves.Count);
                    for (var i = 0; i < 20 && (step == 'H' ? await from.Root.GetLeafIdForKeyAsync(key) == home : from.Leaves.Count == leaves); i++)
                        await from.Root.SetAsync(step == 'H' ? $"a{i:D2}" : $"z{i:D2}", [1]);
                    Assert.That((await from.Root.GetLeafIdForKeyAsync(key) == home, from.Leaves.Count > leaves), Is.EqualTo((step == 'I', true)), "the division");
                    break;
                // The new shard's leaf divides, and the key goes to the new one.
                case 'h':
                    var there = await to.Root.GetLeafIdForKeyAsync(key);
                    for (var i = 0; i < 20 && await to.Root.GetLeafIdForKeyAsync(key) == there; i++)
                        await to.Root.SetAsync($"b{i:D2}", [1]);
                    Assert.That(await to.Root.GetLeafIdForKeyAsync(key), Is.Not.EqualTo(there), "the division");
                    break;
                // Much later: the registry has forgotten the batch, once another one is over, and then the witness of its end goes too.
                case 'W':
                    from.Clock.Advance(TimeSpan.FromDays(2));
                    var later = Guid.NewGuid();
                    await from.Registry.MarkCommittedAsync(later);
                    await from.Registry.ForgetAsync(later);
                    foreach (var forgetful in from.Leaves.Values)
                        forgetful.Witnesses.Clear();
                    break;
                // The same for the batch that writes or deletes the key.
                case 'b':
                    await from.DecideAsync(batches['u'], committed: false);
                    await from.EndAsync(batches['u'], logs: true);
                    await to.EndAsync(batches['u'], logs: true);
                    break;
                // The source's leaf is on a silo of v10.6.0 from here on: its rows say nothing.
                case 'k':
                    (to.NotesLeftOut, to.GetsSilentRows) = (NotesOfACopy, true);
                    break;
                // Its rows name open batches, but not when they were prepared.
                case 's':
                    (to.NotesLeftOut, to.GetsSilentRows) = ([LatticeEventConstants.CopyOpenChangesPreparedAtRequestContextKey], true);
                    break;
                case 'w':
                    await from.Root.SetAsync(key, GCounterState(("r16", 16)));
                    break;
                case 'R':
                    await from.DeleteRangeAsync(key, key + "\0");
                    break;
                case 'd' or 'D':
                    if (opensBeforeDelete)
                        Crash(from, to);
                    using (LatticeOriginContext.With(step == 'D' ? "west" : null))
                        await from.Root.DeleteAsync(key);
                    break;
                case '|':
                    if (isSweepOld)
                        to.LeftOutOfSweep = NotesOfASweep;
                    await PreparedBucketSweep.RunAsync(coordinator, MaterialiserTreeId, (await from.Root.GetLeftmostLeafIdAsync())!.Value, target, slots, slotCount, new(), carryOriginalStamps: true);
                    to.LeftOutOfSweep = [];
                    break;
                case '!':
                    Crash(from, to);
                    break;
                case 'g':
                    page = await ReadAsync();
                    break;
                // The batch is decided while the leaf that is read waits for the registry: after its first question, and before its second or the page.
                case 'G':
                    var asked = 0;
                    from.OnRegistryAsked = _ =>
                    {
                        if (asked++ == 1)
                            Assert.That(from.DecideAsync(batches['u'], committed: true).IsCompletedSuccessfully, Is.True);
                    };
                    page = await ReadAsync();
                    from.OnRegistryAsked = null;
                    if (asked == 1)
                        await from.DecideAsync(batches['u'], committed: true);
                    break;
                // The page arrives, and its rows cannot be logged. The coordinator sends it again with the next step that lets it arrive.
                case '%':
                    page ??= await ReadAsync();
                    var failed = new TaskCompletionSource();
                    failed.SetException(new TimeoutException("not logged"));
                    foreach (var full in to.Leaves.Values)
                        full.Writer!.HoldAppends = failed;
                    await Assert.ThatAsync(page, Throws.InstanceOf<TimeoutException>());
                    foreach (var full in to.Leaves.Values)
                        full.Writer!.HoldAppends = null;
                    break;
                // The page arrives, and the log takes its time. What comes next is done meanwhile, until ')'.
                case '(':
                    (held, page) = (new(), page ?? await ReadAsync());
                    foreach (var slow in to.Leaves.Values)
                        slow.Writer!.HoldAppends = held;
                    arriving = page();
                    for (var i = 0; i < 50; i++)
                        await Task.Yield();
                    Assert.That(arriving.IsCompleted, Is.False, "the page waits for the log");
                    foreach (var slow in to.Leaves.Values)
                        slow.Writer!.HoldAppends = null;
                    break;
                case ')':
                    held!.SetResult();
                    await arriving!;
                    page = null;
                    break;
                case '>':
                    // What the coordinator of this build says of the rows arrives, also that the old source has said nothing.
                    var left = to.NotesLeftOut;
                    to.NotesLeftOut = isSourceReadByUs ? [] : left;
                    await (page ?? await ReadAsync())();
                    to.NotesLeftOut = left;
                    page = null;
                    break;
            }
        }

        foreach (var batch in toldOnlyHere)
            await from.EndAsync(batch, logs: true, to);
        whenDone?.Invoke(batches);
        return (from, to);

        Task AddAsync(string replica, int amount) => from.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes(replica, amount));

        async Task PrepareAsync(string steps, int amount, bool isChange, bool isDelete = false, string? replica = null, string? other = null)
        {
            var held = isChange && await from.Root.GetAsync(key) is { } value ? (GCounter)CrdtShape.ForGCounter().DeserializeState(value) : new GCounter();
            replica ??= $"r{amount}";
            held.Increment(replica, amount);
            var batch = new StoryBatch(amount);
            if (other is not null)
                batch.Values[other] = CrdtShape.ForGCounter().SerializeState(new GCounter());
            batch.Values[key] = CrdtShape.ForGCounter().SerializeState(held);
            if (isChange)
                batch.Changes[key] = (GCounterDeltaBytes(replica, amount), LatticeMergeMode.GCounter);
            if (isDelete)
            {
                batch.Values[key] = [];
                batch.Deletes.Add(key);
            }

            Assert.That(await from.PrepareAsync(batch), Is.True);
            foreach (var step in steps)
                batches[step] = batch;
        }

        // A resize passes the end on itself. After a move the coordinator tells the new shard as well.
        async Task EndAsync(StoryBatch batch)
        {
            var moves = passesOn && !isResize;
            if (moves && stops)
                toldOnlyHere.Add(batch);
            await from.EndAsync(batch, logs: !(moves && stops), moves && !stops ? to : null);
        }

        async Task<Func<Task>> ReadAsync()
        {
            var leaf = coordinator.GetGrain<IBPlusLeafGrain>((await from.Root.GetLeafIdForKeyAsync(key))!.Value);
            if (isResize)
            {
                var rows = (await leaf.GetLiveRawEntriesAndNextSiblingAsync()).Entries;
                if (isSourceReadByUs)
                    rows = rows.ConvertAll(static row => row with { OpenChanges = null, OpenChangesPreparedAt = null, OpenReplacements = null, DeletedUpTo = null, VectorClock = RowNotes.Without(row.VectorClock) });
                return async () =>
                {
                    using var join = LatticeCrdtJoinMergeContext.BeginScope();
                    await CopyBatch.SendAsync(rows, 100, sent => target.MergeManyAsync(sent));
                };
            }

            var delta = (await leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(new VersionVector(), slots, slotCount)).Delta;
            if (isSourceReadByUs)
                delta = new() { Entries = delta.Entries.ToDictionary(static row => row.Key, static row => RowNotes.Without(row.Value)), Version = delta.Version };
            var batch = new CopyBatch(100);
            foreach (var (moved, row) in delta.Entries)
                batch.Add(moved, row, delta);
            return () => batch.Rows.Count == 0 ? Task.CompletedTask : batch.SendAsync(sent => target.MergeManyAsync(sent, isCrossShardMigration: true));
        }
    }
}
