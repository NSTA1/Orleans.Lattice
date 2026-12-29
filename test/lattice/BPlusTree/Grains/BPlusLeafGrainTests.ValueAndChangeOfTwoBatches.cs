using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>One batch changes a counter or a set, another writes a plain value over it, and the leaf divides between them.</summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A batch has a change open at the division, and another batch's plain value was prepared after it and ends first. The change is added to the value
    /// on the new leaf. Each record has to name the other batch: that of the change the value it was made on, or an opening keeps what the value had
    /// replaced, or loses the value to the next change. And that of the value the change that is still open, or an opening takes it for replaced.
    /// </summary>
    [Test]
    public Task A_change_that_ends_on_a_later_plain_value_is_added_to_it(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isDeclared, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        foreach (var story in new[] { "bDaSoPpcoo", "bDaPpcoo", "baDPSopcoo", "bDPpcaoo", "bDP2pcaoo", "bDPpcoo", "abDPpcoo",
            "bPDpoco", "bPDpaoco", "bPDpoDco", "bPDpocDo", "DbPDpSoco", "bPDpco" })
        {
            if (await TellOfPlainValuesAsync(story, mode, isDeclared, partition, endsBringChanges: true) is { } fault)
                wrong.Add(fault);
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    });

    /// <summary>
    /// Three batches are open at the division: one with a change, and two that write plain values. The new leaf opens while the end of one value is being
    /// logged. So it reads its log again before the delete or write that comes next, and meets its own record of the other value there. That record has
    /// to say that the change is still open. Without that the change was cancelled, and was not there when its batch was committed.
    /// </summary>
    [Test]
    public Task A_change_that_is_open_stays_so_although_the_new_leaf_reads_the_row_of_a_later_value_again(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isDeclared, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        foreach (var story in new[] { "bPQD1olqdcoo", "bPQD1oqldcoo", "bPQD1olqocdoo", "bPQD1olqocoo", "bPQD1olqwcoo" })
        {
            // In a tree that declares its kind the values add up on the new leaf, as documented. The delete ends that.
            if (isDeclared && !story.Contains('d'))
                continue;
            if (await TellOfPlainValuesAsync(story, mode, isDeclared, partition, endsBringChanges: true) is { } fault)
                wrong.Add(fault);
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    });

    /// <summary>
    /// Both batches are open at the division, and the one with the change, which was prepared first, ends first. The value or delete of the other one
    /// replaces it. The new leaf has staged neither. It lost the value, and for good once the key moved on with no batch open. So it happened if a
    /// third batch was open on a key that stayed. If the new leaf stores a snapshot between the two ends (T) and opens from it, it has to know the change
    /// still when it divides itself. In a cluster that replicates the value is still lost, so this is about the others.
    /// </summary>
    [Test]
    public Task A_later_plain_value_replaces_a_change_that_ended_first_on_the_new_leaf(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool deletes, [Values(0, 1)] int partition) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        foreach (var story in new[] { "aPpkDbQDcSqoo", "aPpkbDQDcSqoo", "aPpkbSQDcqDoo", "aPpkbQDcDSqoo", "aPpkbQDcSqDoo", "aPpkbQDcqDoo", "aPpkbQDcqSDoo", "aPpkbQDDcSqoo",
            "aPpkbQDDScqoo", "aPpkbQDScqDoo", "aPpkbQSDcqDoo", "aPpkbQoDcqDoo", "aPpkboQDcqDoo", "aPpbQDcqoo",
            "bQDcToDqoo", "abQDcToDqoo", "bQDcTooDqoo", "bQDcToToDqoo", "bQDcToDoDqoo", "bQDcToDTqoo" })
        {
            if (await TellOfPlainValuesAsync(deletes ? story.Replace('Q', 'R').Replace('q', 'r') : story, mode, isDeclared: false, partition, endsBringChanges: true) is { } fault)
                wrong.Add(fault);
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    });

    /// <summary>
    /// In a cluster that replicates, a batch's plain value is lost if another batch's change ends first. The leaf must not take it for settled then:
    /// a second end, as after a lost answer or on the way to a new leaf, still adds it, as in v10.6.0. It is added to an older amount too, which it
    /// should have replaced. That is no result that has to stay, but the confirmed value is there.
    /// </summary>
    [Test]
    public Task A_batchs_value_that_a_change_kept_out_is_added_by_a_second_end(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool changeIsPreparedFirst, [Values] bool divides,
        [Values(0, 1)] int before) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6, mode) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var x = KeyIn('p', 1);
        if (before > 0)
            await shard.Root.ApplyCrdtDeltaAsync(x, mode, Change(before));
        var (change, value) = (new StoryBatch(2), new StoryBatch(4));
        change.Values[x] = await PlainAsync(mode, 2);
        change.Changes[x] = (Change(2), mode);
        value.Values[x] = await PlainAsync(mode, 4);
        foreach (var batch in changeIsPreparedFirst ? new[] { change, value } : [value, change])
            Assert.That(await shard.PrepareAsync(batch), Is.True);
        foreach (var batch in new[] { change, value })
        {
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        Assert.That(await ReadAsync(), Is.EqualTo(before + 2), "precondition: the value is lost");
        for (var filler = 0; divides && shard.Leaves.Count == 1; filler++)
            await shard.Root.ApplyCrdtDeltaAsync($"a{filler:D2}", mode, Change(1));

        for (var again = 0; again < 2; again++)
        {
            await shard.EndAsync(value, logs: false);
            Assert.That(await ReadAsync(), Is.EqualTo(before + 2 + 4));
        }

        foreach (var leaf in shard.Leaves.Values.ToArray())
        {
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }

        Assert.That(await ReadAsync(), Is.EqualTo(before + 2 + 4), "opened again");

        async Task<int?> ReadAsync() => await shard.Root.GetAsync(x) is { } held ? CounterLeaf(mode, undeclared: false).Decode(held) : null;

        byte[] Change(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");
    });

    /// <summary>
    /// Of two batches the one that was prepared first comes first, so a delete takes the change with it that was open then. Not if a plain value is
    /// written while both are open: the change stays on it, as in the order delete, value, change. The documentation says so. It is no fault that has to
    /// stay, but whoever changes it should know.
    /// </summary>
    [Test]
    public Task A_change_stays_on_a_plain_value_that_came_while_a_later_batch_was_deleting_the_key(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isWrittenBetween, [Values] bool opens) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        await shard.Root.ApplyCrdtDeltaAsync("p", mode, Change(1));
        var (changes, deletes) = (new StoryBatch(1), new StoryBatch(2));
        changes.Values["p"] = await PlainAsync(mode, 2);
        changes.Changes["p"] = (Change(2), mode);
        deletes.Values["p"] = [];
        deletes.Deletes.Add("p");
        Assert.That(await shard.PrepareAsync(changes) && await shard.PrepareAsync(deletes), Is.True);
        if (isWrittenBetween)
            await shard.Root.SetAsync("p", await PlainAsync(mode, 4));
        foreach (var batch in new[] { changes, deletes })
        {
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        if (opens)
        {
            var leaf = shard.Leaves.Values.Single();
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }

        var held = await shard.Root.GetAsync("p");
        Assert.That(held is null ? (int?)null : CounterLeaf(mode, undeclared: false).Decode(held), Is.EqualTo(isWrittenBetween ? 4 + 2 : null));

        byte[] Change(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");
    });

    /// <summary>
    /// The key is x. a adds to it. P, Q and R open batches, P and Q with a plain value and R with a delete, and p, q and r end them; 2 ends P for the
    /// first of two times. b opens a batch with a change, and c ends it. D divides the last leaf, o opens every leaf, S stores a snapshot of each,
    /// T does so too, and then each moves its position on, and X aborts P. k opens a batch on a key that stays on the first leaf. 1 ends P with its append still open, and l lands that. d deletes x, and w writes it.
    /// </summary>
    private static async Task<string?> TellOfPlainValuesAsync(string story, LatticeMergeMode mode, bool isDeclared, int partition, bool endsBringChanges)
    {
        var shard = new StoryShard(maxLeafKeys: 6, isDeclared ? mode : null)
        {
            RowInterval = static () => TimeSpan.FromHours(1),
            EndsBringChanges = endsBringChanges,
        };
        await shard.OpenRootAsync();
        var x = KeyIn('p', partition);
        var (amount, filler) = (1, 0);
        int? want = null;
        Dictionary<char, (StoryBatch Batch, int? Value)> open = [];
        (long Offset, LatticeMutation End) late = default;
        var isDeleted = false;
        await FillAsync("a10");
        await FillAsync("z20");
        foreach (var step in story)
        {
            switch (step)
            {
                case 'a':
                    await shard.Root.ApplyCrdtDeltaAsync(x, mode, Change(amount));
                    want = (want ?? 0) + amount;
                    break;
                case 'b':
                    var change = new StoryBatch(amount);
                    change.Values[x] = await PlainAsync(mode, amount);
                    change.Changes[x] = (Change(amount), mode);
                    Assert.That(await shard.PrepareAsync(change), Is.True);
                    open['C'] = (change, amount);
                    break;
                case 'k':
                    var stays = new StoryBatch(amount);
                    stays.Values[KeyIn('0', 1)] = [1];
                    Assert.That(await shard.PrepareAsync(stays), Is.True);
                    break;
                case 'P' or 'Q' or 'R':
                    var batch = new StoryBatch(amount);
                    batch.Values[x] = step == 'R' ? [] : await PlainAsync(mode, amount);
                    if (step == 'R')
                        batch.Deletes.Add(x);
                    Assert.That(await shard.PrepareAsync(batch), Is.True);
                    open[step] = (batch, step == 'R' ? null : amount);
                    break;
                case '2' or 'p' or 'q' or 'r' or 'c':
                    var (ending, value) = open[step == '2' ? 'P' : char.ToUpperInvariant(step)];
                    if (!ending.Committed)
                    {
                        await shard.DecideAsync(ending, committed: true);
                        want = step == 'c' ? (want ?? 0) + value : value;
                    }

                    await shard.EndAsync(ending, logs: step != '2');
                    break;
                case '1':
                    await shard.DecideAsync(open['P'].Batch, committed: true);
                    want = open['P'].Value;
                    var end = await shard.EndAsync(open['P'].Batch, logs: false);
                    late = (Math.Max(1, shard.Wal[0].NewestOffset + 1), WalRecordConverter.FromWalRecord(end!.Value));
                    shard.Wal[0].HoldOpen(late.Offset);
                    shard.Wal[0].GrowTo(late.Offset);
                    break;
                case 'l':
                    shard.Wal[0].Land(late.Offset, late.End);
                    await shard.Registry.ForgetAsync(open['P'].Batch.Id);
                    break;
                case 'd':
                    await shard.Root.DeleteAsync(x);
                    (want, isDeleted) = (null, true);
                    break;
                case 'w':
                    await shard.Root.SetAsync(x, await PlainAsync(mode, amount));
                    want = amount;
                    break;
                case 'X':
                    await shard.DecideAsync(open['P'].Batch, committed: false);
                    await shard.EndAsync(open['P'].Batch, logs: true);
                    break;
                case 'D':
                    for (var leaves = shard.Leaves.Count; shard.Leaves.Count == leaves; filler++)
                        await FillAsync($"{(leaves == 1 ? 'a' : 'o')}{filler:D2}");
                    break;
                case 'S' or 'T':
                    foreach (var leaf in shard.Leaves.Values)
                    {
                        if (step == 'S')
                            await leaf.Grain.DriveStarvedCheckpointAsync();
                        await leaf.Grain.CaptureSnapshotAsync();
                        if (step == 'T')
                            await leaf.Grain.DriveStarvedCheckpointAsync();
                    }

                    break;
                default:
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                    {
                        leaf.Crash();
                        await shard.ReopenAsync(leaf);
                    }

                    break;
            }

            amount *= 2;
            if (isDeclared && open.ContainsKey('Q') && !isDeleted)
                continue;
            var now = await shard.Root.GetAsync(x) is { } held ? CounterLeaf(mode, undeclared: false).Decode(held) : (int?)null;
            if (now != want)
                return $"{story}: expected {want}, was {now} after {step}";
        }

        return null;

        // A tree that declares its kind takes no plain writes from callers.
        Task FillAsync(string other) => isDeclared ? shard.Root.ApplyCrdtDeltaAsync(other, mode, Change(1)) : shard.Root.SetAsync(other, [1]);

        byte[] Change(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");
    }
}
