using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Atomic batches write plain values over a counter or a set, and a division hands the row to a new leaf. That leaf reads the batches in the log
/// once more. In a tree that declares its kind it joins the row with what it finds there, so the row has to say that it replaced all of it.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The key is x, and y another one that moves with it. a adds to x. P and Q write a plain value to x, R deletes it, A adds to it, all in a batch
    /// that ends at once. C is A over two shards, of which only the other one has logged the end. b, f and g open such a change of x, v, w and u such a value, x and y such a delete, and z one of another cluster whose clock is behind; B, F, G, V, W, U, X, Y and Z end them.
    /// O opens a batch on y that stays open. o opens every leaf, s after the first has stored a snapshot, T makes every leaf store one, and S has it read its log again too, D divides the last leaf, and E so that x moves again. An order with = is told in trees that declare their kind too, although it has two batches that replace x. With ! the order is told in trees without a declared kind only. d deletes x, h begins such a delete and H ends it, k deletes x with a clock that is ahead, i begins the end of b and I ends it, J ends b too but its record comes to the log with j only, r deletes a range around x, and c
    /// cleans up what is deleted. In the end the whole log is read as a backup reads it, also if the moved rows name nothing and if all is as v10.6.0 logs it.
    /// </summary>
    [Test]
    public Task A_plain_value_that_moves_replaces_what_the_new_leaf_reads(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool isDeclared, [Values(0, 1)] int partition, [Values(0, 1)] int openIn, [Values] bool isAhead) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        foreach (var story in new[] { "APOoQoDo", "APOoQoaDo", "APOoQoDao", "APOoQoDDo", "APOoRoDo", "APOoAoDo", "APOoQsDo", "APoQoDo", "APOQoDo", "aPOoQoDo", "AQD", "aQD", "aAQD", "AQDa", "AQaD",
            "bBvVD", "bvVBD", "AbvVBD", "bvVDB", "CQD", "ACQD", "CQbDB",
            "bvwBVW", "bvwDBVW", "bvxDBVX", "bDvwBVW", "bDvxBVX", "bvDwBVW", "bvDxBVX", "bvwBVDW", "bvxBVDX", "bvwDBVWo", "bvxDBVXo", "bvwDBVoWo", "bvxDBoVXo", "bvwDoBVWo",
            "bvwDBVEWo", "bvxDBVEXo", "bvwDEBVWoo", "bvwDBEVWo", "AbvwDBVWo", "bvwuDBVWUo", "bvwDVBWo",
            "AbdvBDVo", "AbdvBDV", "AbdavBDVo", "AbdvBaDo", "AbdvBDao", "AbdvBaDEo", "bdvBDVo", "AbdvBDEVo", "AbdvBDEV", "AbdvBDoEVo", "AbdvBDEoVo",
            "AbdvBDVSo", "AbdvBDSVo", "AbdvBDVSoS", "AbdvBDEVSo", "AbdvBVSo", "AbdvBDVTo", "AbdvBDEVTo", "AbdvBDTVo", "AbdvBDVToo", "AbdvBDVToS", "AbdvBDVE", "AbdvBDVEo", "bdvBDVE",
            "ADbdvBEVo", "ADbdvBEVSo", "ADbdvBEVTo",
            "bxwBXW", "bxwDBXW", "bxwBXDW", "bDxwBXW", "bxwBXWo", "bxwBXoW", "bxwBXoWo", "bxwDBXoWo", "bxwBXDWo", "bxwBXDoWo", "bxwDBXEWo", "bxwBXWS", "bxwBXTWo", "AbxwaBXWo", "bxwBXWaDo",
            "bvVwBDW", "bvwVBDW", "vbwVBDW", "vbwBVDW", "bvVwBDWo", "bvwVBDWo", "vbwVBDWo", "vbwBVDWo", "bvVxBDXo", "bvxVBDXo", "vbxVBDXo", "vbxBVDXo", "vbwBVoW", "vbwBVW", "vbwBVDoWo", "vbwBVDEWo", "vbwBVTWo", "vbwBVDToWo", "vbwBVoTWo", "AbdvBDVETo", "bwvWBV", "bwvWBoV", "bwvWBDV", "bxvXBV", "bxvXBoV", "bxvXBDV", "bwxWBoX", "bwxWBDX", "vbwWVB", "vbwWVoB", "vbwWVDB", "vbwWVDBo", "xbwWXB", "AvVboDB", "AQboDB", "AvVbToDB", "AQbDBo", "AQboDBo", "AQboDBa", "AQboDaB", "AQoDa", "AQbToDBTo", "vbwBVDSoWo", "vbwBVDEToWo", "vbwBVDTEoWo", "AbdvBDVTE", "AbdvBDVTEo", "AbdvBDVTEoS", "vbwBVDTE", "bvwBVWTDEo", "bvwDWoVBo", "bvwDoWVBo", "bvwDWVoBo", "bvwDWVBo", "vbwDWoVBo", "bvwDWEoVBo", "bvwDWEoBo", "vbwDWoEBo", "bvwDVoWEBo", "vwaVW", "vwbVoBW", "vwbVBoW", "vwbVoWB", "vaVwoW",
            "vwaVoW", "vwaVoWo", "!vwaVDoWo", "vwxaVoWo", "xvaXoVo", "AvwaVoWo", "vwbBVoWo", "=vxDXV", "=vxDXVo", "=vxDEXV", "=vxDEXVo", "=xvDEVXo", "=xvDVXo", "=xvDEVX", "=avxDXVo", "=avxDEXVo", "=avxDEXV", "=vzZV", "=vzDZV", "=vzDZVo", "=vzDVZo", "=vzDEZVo", "=vzDZEVo", "=vxDEEXVo", "=vxDXEVo", "=bxyDBSoXY", "=bxyDBSoYX", "=bxyDBSXY", "=bxyDBXY", "=bxDBSoX", "=bxvDBXV", "=bxvDBXVo", "=bxvDoBXV", "=bxvDBoXV", "=bxvDBXoV", "=AbxvDBXV", "=AbxvDBXVo", "=bxvDEBXVo", "=bxvDBXEVo", "=bxyDBSXYo", "=bxyDBSoXYo", "=bxyDBSoYXo", "=byxDBSoXYo", "=AbxyDBSoXYo", "=bxyDBXYo", "=bvxDBXV", "=bvxDBXVo", "=AbvxDBXVo", "bxvDBSoVX", "bxuDBSoXU", "AbxvdBXV", "AbxvdBXVo", "AbxvdBXVD", "AbxvdBXVDo", "AbxvBdXV", "AbxvBXdV", "AbxvBXdVo", "AbxvBXdVD", "AbxvdBXVS", "AbxvdDBXV", "AbxvdDBXVo", "bxvdBXV", "bxvdBXVo", "AbxwvdBXWV",
            "bvBV", "!bvDBV", "!bvBDV", "bvBoV", "bvDBoV", "abvBV", "bfvBFV", "bfvFBV", "bfxBFX", "!bfvBFDV", "!bfvDBFV", "bfxDBFX", "bfxDBFXo", "bfgvBFGV", "bfgxBFGX", "!bfgvDBFGV", "bfgxDBFGXo", "bfgxBFGDX", "bfgvBFGoV", "bfgxDBFGEXo", "bfwvBFWV", "bfxvBFXV", "bfxvDBFXVo", "bfgxvBFGXV", "bfgxvDBFGXVo", "bafvBFV", "bavBV", "baxBX", "baxDBX", "bfavBFV", "=bfxDBFX", "=bfgxDBFGXo", "=bfxvDBFXVo", "=baxDBX",
            "bwvWBV", "bwvWBoV", "bwvDWBV", "bwvWDBVo", "bvwDWoB", "bxvXBV", "bxvDXBoV", "!vDaV", "!vDaVo", "!avDaV", "!avDaVo", "!vDaoV", "xDaX", "axDaX", "axDaXo", "abxDBaX", "abvxdBVX", "abvxdBVSoX", "abvxdBSoV", "abvxdBSoVX", "abvxdBSoXV", "bvwWBV", "bvwWBVo", "bvwWBoV", "bvwWoBV", "bvwDWBV", "bvwDWBVo", "bvwWDBV", "bvwDWoBV", "!vwDbBVW", "!vwDbBVWo", "!vwDbBoVoWo", "!vwbDBVW", "!vwDbBWV", "vxDbBVX", "vxDbBVXo", "vxbDBVX", "vxDbBXV", "xwDbBXW", "xwDbBXWo", "xyDbBXY", "!vwDaVW", "!vwDaVWo", "vxDaVXo", "xwDaXWo", "!vwaDVWo", "vxaDVXo", "xwaDXWo", "vDxbBVX", "xDvbBXVo", "bvDxXVB", "bvDwWBVo", "bvDwWVBo", "bvDxBVX", "bxDwWBX",  "bvwWBDVo", "bvwWBDoV", "bvwWBDoVo", "bvwWBDEV", "bvwWBDoEoVo", "bvwWBDaV", "bvwWBDaVo", "bvwWBaDV", "bvwWBaDoVo", "bvwWBoDoV", "bvwWBDSoV", "bxwWBDX", "bxwWBDoXo", "abvxdBDV", "abvxdBDoVo", "axbDBX", "abxdBDX", "abxdBDoXo", "abxdBoDX", "abxdBDSoX", "abxdBDEXo", "abxdBDaX", "abxdBDaXo", "abrxBDX", "abxrBDXo", "xbDBXo", "vbxVBDX", "vxbVBDX", "vxbVBDoXo", "vbwVBDW", "vxfbVBFDX", "vxbBVDX", "vxbBVDoXo", "vxbVoBDX", "!vaDV", "!vaDVo", "!vaDoV", "!vaDoVo", "!avaDEVo", "!vaDaV", "!vaDaVo", "xaDX", "xaDoXo", "axaDEX", "xaDaXo", "bfvwWBFDoV", "bvwuWBDVU", "bvwuWBDUoV", "bvuwWBDUV", "bvuwWBDoVU", "bvwWBSoV", "bvwWBaV", "bvwWBaVo", "bvwWaBV", "bvwWaBoVo", "bvwWBVD", "bvyYBV", "bvyDYBV", "bxwWBX", "bxwWBXo", "bxwDWBXo", "bxwWBoX", "bxyYBX", "bxfBFX", "bxfBDFX", "bxfDBFX", "bxfDFBX", "vxbVBX", "vxbVDBX", "vxbDVBX", "!vbxDVBX", "vbxVBX", "vbxVXB", "bvwuWBVU", "bvwuWBUV", "bvuwWBVU", "bvuwWBUV", "bvuwWBUoV", "bvfwWBFV", "bvfwWFBV", "bvfwWBFVo",
            "abkB", "abkBQo", "abkBaQo", "abkcBQo", "abkBdo", "bDiaI", "bDiaIo", "!bvDiaIV", "!bvDiaIVo", "bvJV", "!bvJVo", "!bvJVoo", "!bvJVojo", "!bvJVjo", "!abvJVo", "bxJXo", "bxJXojo", "xyaXoY", "xyaXoYo", "xyaXDoYo", "!vbBVoDE", "!vbBVoDEo", "!DbhvVBHo", "!bhDvVBHo", "!bhvVBHoD", "!vhbDVoBH", "!vhbVDBoH", "!DvhbVoBH", "!vDhbVBoH", "brB", "brBo", "brDB", "brDBo", "bDrB", "brBSo", "brBDo", "brBTo", "brvBV", "!brvDBVo", "bfrBFo", "abrB", "abrBo", "abrDB", "abrBDo", "abrBSo", "abrvBVo", "=abdcB", "=abdcBo", "=abdcDB", "=abdcDBo", "=abdcBDo", "=abdcBSo", "=abdcBTo", "abdcvBV", "abdcvDBVo", "=abrcB", "=abrcBo", "=abrcDBo", "=abrcBDo", "=abrcBSo",
            "!bDvBVwWa", "!bDxBXwWa", "!AQODbfEBoaF", "!AQODfEobBFa", "!AQODbEfFoB",
            "baB", "baBo", "baDB", "baDBo", "baBDo", "abaBo", "=badB", "=badBo", "=badaBo", "=badDBo", "bavBVo" })
        {
            // Where a tree declares its kind, the open leaf adds a change whose end only the other shard has logged on top until it opens again.
            if (isDeclared && (story.StartsWith('!') || (story.IndexOfAny(['C', 'd', 'w', 'x', 'y']) >= 0 && !story.StartsWith('='))))
                continue;
            try
            {
                if (await TellOrderAsync(story, mode, isDeclared, partition, openIn, isAhead) is { } fault)
                    wrong.Add(fault);
            }
            catch (Exception refused) when (refused is not ResultStateException)
            {
                wrong.Add($"{story}: expected an answer, was {refused.GetType().Name}");
            }
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    });

    /// <summary>
    /// All orders of three batches of which one or two change x and the others delete it or write it as a plain value, over nothing and over an older amount, with a division, an
    /// opening, a snapshot and a direct delete at each place, alone and two of them. In the end all leaves open again. 1 in <paramref name="every"/> is told, beginning with <paramref name="first"/>.
    /// </summary>
    [TestCase(LatticeMergeMode.GCounter, 97, 0)]
    [TestCase(LatticeMergeMode.OrSet, 97, 50)]
    [TestCase(LatticeMergeMode.GCounter, 1, 0, Explicit = true, Reason = "tells all of them")]
    [TestCase(LatticeMergeMode.OrSet, 1, 0, Explicit = true, Reason = "tells all of them")]
    public Task Three_batches_on_a_key_count_in_the_order_of_their_prepares_whatever_the_leaf_does_in_between(LatticeMergeMode mode, int every, int first) => OneTurnAtATimeAsync(async () =>
    {
        List<string> wrong = [];
        var (at, told) = (0, 0);
        foreach (var story in OrdersOfThreeBatches())
        {
            if (at++ % every != first)
                continue;
            told++;
            // Not the same for all: where the ends are logged, which leaf opens first, and whether the clock is right.
            var kind = at / every;
            try
            {
                if (await TellOrderAsync(story, mode, isDeclared: false, kind & 1, (kind >> 1) & 1, (kind & 4) != 0) is { } fault)
                    wrong.Add($"{fault} [{kind % 8}]");
            }
            catch (Exception refused) when (refused is not ResultStateException)
            {
                wrong.Add($"{story}: expected an answer, was {refused.GetType().Name} [{kind % 8}]");
            }
        }

        TestContext.Out.WriteLine($"{told} orders told");
        Assert.That(wrong, Is.Empty, $"{wrong.Count} of {told}\n{string.Join('\n', wrong)}");
    });

    /// <summary>
    /// A direct delete spares the changes of the batches that are open. It lies above a delete or value that an older batch had prepared, and when that ends it stands again,
    /// under a new stamp. The change that was prepared after that batch still counts.
    /// </summary>
    [Test]
    public Task A_direct_delete_that_stands_again_spares_what_was_open_when_it_came(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("abxfdBXFo", "abvfdBVFo", "bxfdBXoFo", "abxfdBXSoFo", "abxfdBDXFo", "abxfdBXDFo", "vbfDoBdVFo", "abvDofBdVFo")] string story) => OneTurnAtATimeAsync(async () =>
        Assert.That(await TellOrderAsync(story, mode, isDeclared: false, 0, 0, isAhead: false), Is.Null));

    /// <summary>
    /// A reader spares the changes that a record in a batch's name lists as open. So one of the batch's own delete or value may not list a change that this removes: the change
    /// goes first, and then the others are named.
    /// </summary>
    [Test]
    public Task A_record_in_a_batchs_name_does_not_list_what_the_batch_removes(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool deletes, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('q', 0);
        await shard.Root.SetAsync("z20", [1]);
        var (older, replaces, later) = (new StoryBatch(1), new StoryBatch(2), new StoryBatch(4));
        foreach (var change in new[] { older, later })
        {
            change.Values[key] = await PlainAsync(mode, 2);
            change.Changes[key] = (ChangeBy(mode, 2), mode);
        }

        replaces.Values[key] = deletes ? [] : await PlainAsync(mode, 4);
        if (deletes)
            replaces.Deletes.Add(key);
        foreach (var batch in new[] { older, replaces, later })
            Assert.That(await shard.PrepareAsync(batch), Is.True);
        for (var i = 0; shard.Leaves.Count == 1; i++)
            await shard.Root.SetAsync($"a{i:D2}", [1]);
        foreach (var leaf in opensAgain ? shard.Leaves.Values.ToArray() : [])
        {
            leaf.Crash();
            await shard.ReopenAsync(leaf);
        }

        await shard.DecideAsync(replaces, committed: true);
        await shard.EndAsync(replaces, logs: true);

        var named = shard.Wal.SelectMany(static log => log.Entries).Select(static entry => entry.Mutation)
            .Where(record => record.TransactionId == replaces.Id && record.Key == key && record.IsBackstop).SelectMany(static record => record.DeleteScope?.OpenBatches ?? []).ToList();
        // A delete that comes with the batch's end lists none; the row that a leaf logs after an opening does.
        if (opensAgain || !deletes)
            Assert.That(named, Does.Contain(later.Id));
        Assert.That(named, Does.Not.Contain(older.Id));
    });

    /// <summary>
    /// A leaf that a division has made has opened, and knows of a batch that is open on the leaf before. Then others prepare on it, and it divides too. The next leaf
    /// is told of those as well.
    /// </summary>
    [Test]
    public Task The_leaf_of_a_second_division_is_told_what_was_prepared_after_the_first(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("abDoxEfFXo", "abDoxEfFBXo", "abDovfEBFVo", "avDwSobEBVWo", "vDobEwVWBo", "bDfxSoEXBFo")] string story) => OneTurnAtATimeAsync(async () =>
        Assert.That(await TellOrderAsync(story, mode, isDeclared: false, 0, 1, isAhead: false), Is.Null));

    /// <summary>A read does not wait for an open batch's delete whose key a later batch has deleted already, also after the leaf has opened from a snapshot.</summary>
    [Test]
    public Task A_deleted_key_can_be_read_after_an_older_batchs_delete_has_ended(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values("axbyYBDSoXo", "axbyYDSoXBo", "abxyBYDSoXo", "avbxXBDSoVo")] string story) => OneTurnAtATimeAsync(async () =>
        Assert.That(await TellOrderAsync(story, mode, isDeclared: false, 1, 0, isAhead: false), Is.Null));

    /// <summary>
    /// A batch deletes a counter, which is changed beside it and moves to a new leaf. The batch is confirmed, but only another shard has logged its end, and the leaf before has
    /// taken that for its own. The new leaf was told all that it needs: it refuses the read once, and then ends the batch itself.
    /// </summary>
    [Test]
    public Task A_read_beside_a_confirmed_delete_is_not_refused_for_good(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values(0, 1)] int partition, [Values] bool hadAmount, [Values] bool opensAgain, [Values] bool isLongAgo) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('q', partition);
        await shard.Root.SetAsync("z20", [1]);
        if (hadAmount)
            await shard.Root.ApplyCrdtDeltaAsync(key, mode, ChangeBy(mode, 8));
        var (delete, change) = (new StoryBatch(4), new StoryBatch(2));
        delete.Values[key] = [];
        delete.Deletes.Add(key);
        change.Values[key] = await PlainAsync(mode, 2);
        change.Changes[key] = (ChangeBy(mode, 2), mode);
        Assert.That(await shard.PrepareAsync(delete), Is.True);
        Assert.That(await shard.PrepareAsync(change), Is.True);
        await shard.DecideAsync(change, committed: true);
        await shard.EndAsync(change, logs: true);
        for (var i = 0; shard.Leaves.Count == 1; i++)
            await shard.Root.SetAsync($"a{i:D2}", [1]);
        foreach (var leaf in shard.Leaves.Values.ToArray())
            await leaf.Grain.CaptureSnapshotAsync();
        await OpenAllAsync();

        await shard.DecideAsync(delete, committed: true);
        await shard.Terminals.AppendAsync(new WalRecord
        {
            TreeId = MaterialiserTreeId, Op = MutationKind.TxCommit, Key = "1", ShardIndex = 1, TransactionId = delete.Id, AtomicShardCount = 2,
            Timestamp = HybridLogicalClock.Tick(await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value).Grain.GetClockAsync()),
        });
        if (isLongAgo)
        {
            // The registry has the decision on record still, and does not report it any more.
            await shard.Registry.ForgetAsync(delete.Id);
            shard.Clock.Advance(TimeSpan.FromHours(1));
        }

        if (opensAgain)
            await OpenAllAsync();

        byte[]? read = null;
        for (var asked = 1; read is null; asked++)
        {
            try
            {
                read = await shard.Root.GetAsync(key);
                Assert.That(read, Is.Not.Null, "the change counts");
            }
            catch (StaleShardRoutingException)
            {
                Assert.That(asked, Is.LessThan(10), "refused for good");
                shard.Clock.Advance(TimeSpan.FromSeconds(2));
                await Task.Yield();
            }
        }

        Assert.That(CounterLeaf(mode, undeclared: false).Decode(read), Is.EqualTo(2));

        async Task OpenAllAsync()
        {
            foreach (var leaf in shard.Leaves.Values.ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }
    });

    private static IEnumerable<string> OrdersOfThreeBatches()
    {
        string[] places = ["D", "o", "So", "d"];
        foreach (var older in new[] { "", "a" })
        foreach (var prepared in new[] { "vw", "vx", "xv", "xy" }.SelectMany(static two => new[] { $"b{two}", $"{two[0]}b{two[1]}", $"{two}b" })
            .Concat(new[] { 'v', 'x' }.SelectMany(static one => new[] { $"{one}bf", $"b{one}f", $"bf{one}" })))
        foreach (var ends in new[] { "012", "021", "102", "120", "201", "210" })
        {
            var order = older + prepared + string.Concat(ends.Select(end => char.ToUpperInvariant(prepared[end - '0'])));
            yield return order + "o";
            for (var i = older.Length + 1; i <= order.Length; i++)
            foreach (var one in places)
            {
                yield return order.Insert(i, one) + "o";
                for (var j = i; j <= order.Length; j++)
                foreach (var other in places)
                    yield return order.Insert(j, other == "D" && one == "D" ? "E" : other).Insert(i, one) + "o";
            }
        }
    }

    /// <summary>Tells the order step by step (see <see cref="A_plain_value_that_moves_replaces_what_the_new_leaf_reads"/>) and returns what is wrong first.</summary>
    private static async Task<string?> TellOrderAsync(string story, LatticeMergeMode mode, bool isDeclared, int partition, int openIn, bool isAhead)
    {
        var shard = new StoryShard(maxLeafKeys: 6, isDeclared ? mode : null) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var (x, y) = (KeyIn('q', partition), KeyIn('m', openIn));
        var (amount, filler) = (1, 0);
        int? want = null;
        var (order, replacedAt, removedUpTo, changes) = (0, 0, 0, new List<(int Order, int Amount)>());
        Dictionary<char, int> prepared = [];
        int? under = null;
        Dictionary<char, StoryBatch> open = [];
        // From the first write on the leaf's clock is ahead then, and all its stamps are one step of the counter apart.
        using (isAhead ? LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.AddMinutes(10).Ticks }) : null)
            await FillAsync("a10");
        await FillAsync("z20");
        TaskCompletionSource? onItsWay = null;
        Task? deletion = null;
        TaskCompletionSource? endOnItsWay = null;
        Task? ending = null;
        WalRecord? notLogged = null;
        foreach (var step in story.TrimStart('=', '!'))
        {
            switch (step)
            {
                case 'a':
                    await shard.Root.ApplyCrdtDeltaAsync(x, mode, Change(amount));
                    Add(++order, amount);
                    break;
                case 'P' or 'Q' or 'R' or 'A' or 'O':
                    var batch = new StoryBatch(amount);
                    var key = step == 'O' ? y : x;
                    batch.Values[key] = step == 'R' ? [] : await PlainAsync(mode, amount);
                    if (step == 'R')
                        batch.Deletes.Add(key);
                    if (step == 'A')
                        batch.Changes[key] = (Change(amount), mode);
                    Assert.That(await shard.PrepareAsync(batch), Is.True);
                    if (step == 'O')
                        break;
                    await shard.DecideAsync(batch, committed: true);
                    await shard.EndAsync(batch, logs: true);
                    if (step == 'A')
                        Add(++order, amount);
                    else
                        Replace(++order, step == 'R' ? null : amount);
                    break;
                case 'C' or 'b' or 'f' or 'g' or 'v' or 'w' or 'x' or 'y' or 'z' or 'u':
                    var later = open[step] = new StoryBatch(amount);
                    prepared[step] = step == 'z' ? 0 : ++order;
                    later.Values[x] = step is 'x' or 'y' or 'z' ? [] : await PlainAsync(mode, amount);
                    if (step is 'x' or 'y' or 'z')
                        later.Deletes.Add(x);
                    if (step is 'C' or 'b' or 'f' or 'g')
                        later.Changes[x] = (Change(amount), mode);
                    using (step == 'z' ? LatticeOriginContext.With("west") : null)
                    using (step == 'z' ? LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.AddMinutes(-1).Ticks }) : null)
                        Assert.That(await shard.PrepareAsync(later), Is.True);
                    if (step != 'C')
                        break;
                    await shard.DecideAsync(later, committed: true);
                    await shard.Terminals.AppendAsync(new WalRecord
                    {
                        TreeId = MaterialiserTreeId, Op = MutationKind.TxCommit, Key = "1", ShardIndex = 1, TransactionId = later.Id, AtomicShardCount = 2,
                        Timestamp = HybridLogicalClock.Tick(await shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(x))!.Value).Grain.GetClockAsync()),
                    });
                    Add(prepared[step], amount);
                    break;
                case 'B' or 'F' or 'G' or 'V' or 'W' or 'X' or 'Y' or 'Z' or 'U':
                    var ends = open[char.ToLowerInvariant(step)];
                    await shard.DecideAsync(ends, committed: true);
                    using (step == 'Z' ? LatticeOriginContext.With("west") : null)
                        await shard.EndAsync(ends, logs: true);
                    if (step is 'B' or 'F' or 'G')
                        Add(prepared[char.ToLowerInvariant(step)], Decode(ends.Values[x]));
                    else
                        Replace(prepared[char.ToLowerInvariant(step)], step is 'X' or 'Y' or 'Z' ? null : Decode(ends.Values[x]));
                    break;
                case 'd':
                    await shard.Root.DeleteAsync(x);
                    // One of a key that is not there leaves nothing.
                    order++;
                    if (want is not null)
                        Replace(order, null, isBatch: false);
                    break;
                case 'k':
                    // From a leaf or a cluster whose clock is a minute ahead of this one's.
                    using (LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.AddMinutes(11).Ticks }))
                        await shard.Root.DeleteAsync(x);
                    Replace(++order, null, isBatch: false);
                    break;
                case 'i':
                    var told = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(x))!.Value);
                    endOnItsWay = told.Writer!.HoldAppends = new();
                    await shard.DecideAsync(open['b'], committed: true);
                    ending = shard.EndAsync(open['b'], logs: true);
                    told.Writer.HoldAppends = null;
                    break;
                case 'I':
                    endOnItsWay!.SetResult();
                    await ending!;
                    Add(prepared['b'], Decode(open['b'].Values[x]));
                    break;
                case 'J':
                    await shard.DecideAsync(open['b'], committed: true);
                    notLogged = await shard.EndAsync(open['b'], logs: false);
                    Add(prepared['b'], Decode(open['b'].Values[x]));
                    break;
                case 'j':
                    await shard.Terminals.AppendAsync(notLogged!.Value);
                    await shard.Registry.ForgetAsync(open['b'].Id);
                    break;
                case 'r':
                    await shard.DeleteRangeAsync("q", "r");
                    order++;
                    if (want is not null)
                        Replace(order, null, isBatch: false);
                    break;
                case 'h':
                    var leafNow = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(x))!.Value);
                    onItsWay = leafNow.Writer!.HoldAppends = new();
                    deletion = shard.Root.DeleteAsync(x);
                    leafNow.Writer.HoldAppends = null;
                    order++;
                    break;
                case 'H':
                    // Whatever ended while the delete was on its way to the log counts after it.
                    onItsWay!.SetResult();
                    await deletion!;
                    break;
                case 'c':
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                        await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
                    break;
                case 'D' or 'E':
                    for (var leaves = shard.Leaves.Count; shard.Leaves.Count == leaves; filler++)
                        await FillAsync($"{(leaves == 1 ? 'a' : step == 'E' ? 'n' : 'r')}{filler:D2}");
                    break;
                case 'S' or 'T':
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                    {
                        await leaf.Grain.CaptureSnapshotAsync();
                        if (step == 'S')
                            await leaf.Grain.DriveStarvedCheckpointAsync();
                    }

                    break;
                default:
                    if (step == 's')
                    {
                        await shard.Leaves.Values.First().Grain.DriveStarvedCheckpointAsync();
                        await shard.Leaves.Values.First().Grain.CaptureSnapshotAsync();
                    }

                    foreach (var leaf in shard.Leaves.Values.ToArray())
                    {
                        leaf.Crash();
                        await shard.ReopenAsync(leaf);
                    }

                    break;
            }

            amount *= 2;
            // The leaf refuses a read meanwhile.
            if (ending is { IsCompleted: false })
                continue;
            var now = await shard.Root.GetAsync(x) is { } value ? Decode(value) : (int?)null;
            if (now != want)
                return $"{story}: expected {want}, was {now} after {step}";
        }

        if (Backup() is var stored && stored != want)
            return $"{story}: expected {want}, was {stored} in a backup";
        // v10.6.0 leaves the row of a counter that a new leaf logs above a later value, too.
        if (story.IndexOfAny(['i', 'w', 'x', 'z']) >= 0 || !story.Contains('D'))
            return null;
        foreach (var log in shard.Wal)
            log.Rewrite(static one => one is { IsMigrated: true, IsPrepared: false } ? one with { KnowsDeletes = false, BuildsOnDelete = null, DeleteScope = null, JoinedAs = null } : one);
        if (Backup() is var unnamed && unnamed != want)
            return $"{story}: expected {want}, was {unnamed} in a backup, of a row that names nothing";

        // v10.6.0 logs no row when a batch ends beside another. And a row has the stamp of the increase that made it, so the bytes decide which of the two stays.
        if (story.Contains('b') || story.LastIndexOf('a', story.LastIndexOf('D')) > story.LastIndexOf('Q'))
            return null;
        foreach (var log in shard.Wal)
            log.Rewrite(static one => one with { KnowsDeletes = false, BuildsOnDelete = null, DeleteScope = null, MatchedKeys = null, StagedAs = null });
        if (Backup() is var old && old != want)
            return $"{story}: expected {want}, was {old} in a backup, of a log as v10.6.0 writes it";
        return null;

        // A change counts on top of whatever has ended before it, unless a batch had prepared that after it: a delete, or also a value if the tree declares no kind.
        // What was prepared after it and ends later replaces it.
        void Add(int at, int by)
        {
            if (at < removedUpTo)
                return;
            changes.Add((at, by));
            want = (under ?? 0) + changes.Sum(static change => change.Amount);
        }

        void Replace(int at, int? value, bool isBatch = true)
        {
            removedUpTo = isBatch && (value is null || !isDeclared) ? Math.Max(at, removedUpTo) : removedUpTo;
            changes.RemoveAll(change => change.Order < at && isBatch);
            if (at < replacedAt)
            {
                want = under is null && changes.Count == 0 ? null : (under ?? 0) + changes.Sum(static change => change.Amount);
                return;
            }

            (replacedAt, under) = (at, value);
            changes.RemoveAll(change => change.Order < at);
            want = under is null && changes.Count == 0 ? null : (under ?? 0) + changes.Sum(static change => change.Amount);
        }

        int? Backup() => FoldOf(shard.Wal, x, isDeclared ? "here" : null) is { } value ? Decode(value) : null;

        // A tree that declares its kind takes no plain writes from callers.
        Task FillAsync(string other) => isDeclared ? shard.Root.ApplyCrdtDeltaAsync(other, mode, Change(1)) : shard.Root.SetAsync(other, [1]);

        byte[] Change(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");

        int Decode(byte[] value) => CounterLeaf(mode, undeclared: false).Decode(value);
    }

    /// <summary>
    /// A row that goes to another copy of the tree, as a resize, a bootstrap or a shard split fills one, does not say that it replaced all that is older:
    /// that copy can hold amounts which the sender never had. It joins them.
    /// </summary>
    [Test]
    public Task A_copy_of_a_plain_value_is_joined_with_what_only_the_other_copy_holds(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode) => OneTurnAtATimeAsync(async () =>
    {
        var (sender, other) = (await OpenAsync(), await OpenAsync());
        await other.Root.ApplyCrdtDeltaAsync("m1", mode, ChangeBy(4));
        var batch = new StoryBatch(2);
        batch.Values["m1"] = await PlainAsync(mode, 2);
        Assert.That(await sender.PrepareAsync(batch), Is.True);
        await sender.DecideAsync(batch, committed: true);
        await sender.EndAsync(batch, logs: true);

        var row = (await sender.Leaves.Values.Single().Grain.GetRawEntryAsync("m1"))!.Value;
        using (LatticeCrdtJoinMergeContext.BeginScope())
            await CopyBatch.SendAsync(row, rows => other.Leaves.Values.Single().Grain.MergeManyAsync(rows));

        Assert.That(CounterLeaf(mode, undeclared: false).Decode((await other.Root.GetAsync("m1"))!), Is.EqualTo(6));

        async Task<StoryShard> OpenAsync()
        {
            var shard = new StoryShard(maxLeafKeys: 6, mode) { RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            return shard;
        }

        byte[] ChangeBy(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");
    });

    /// <summary>What a backup shows of <paramref name="key"/> that reads the log from its start, as <see cref="SnapshotLeafGrain"/> does it.</summary>
    private static byte[]? FoldOf(IReadOnlyList<GrowingWal> logs, string key, string? clusterId, IEnumerable<int>? order = null, LatticeMergeMode? declared = null, int summedFrom = 128, CrdtShapeRegistry? shapes = null) =>
        FoldedRow(logs, key, clusterId, order, declared, summedFrom, shapes) is { IsTombstone: false, Value: { } value } ? value : null;

    /// <summary>The folded row. <paramref name="committed"/> is decided, and its end is not in the log.</summary>
    private static LwwValue<byte[]>? FoldedRow(IReadOnlyList<GrowingWal> logs, string key, string? clusterId = null, IEnumerable<int>? order = null, LatticeMergeMode? declared = null, int summedFrom = 128, CrdtShapeRegistry? shapes = null, Guid? committed = null)
    {
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, shapes ?? new(), localOriginClusterId: clusterId) { Shard = 0, MaxChangesKeptSingly = summedFrom, DeclaredKind = declared ?? (string.IsNullOrEmpty(clusterId) ? null : LatticeMergeMode.GCounter) };
        List<LatticeMutation> deferred = [];
        foreach (var partition in order ?? Enumerable.Range(0, logs.Count))
        {
            foreach (var entry in logs[partition].Entries)
            {
                if (SnapshotProjectionFolder.IsDeferredKind(entry.Mutation.Kind))
                    deferred.Add(entry.Mutation);
                else
                    folder.Apply(entry.Mutation, partition, entry.Offset);
            }
        }

        folder.CancelChangesBeforeDeletesOf(deferred);
        foreach (var record in folder.InApplyOrder(deferred))
            folder.Apply(record);
        if (committed is { } batch)
            folder.ResolvePendingAgainst(new Dictionary<Guid, TxStatus> { [batch] = TxStatus.Committed }, alreadyTerminal: null);
        return folder.Entries.TryGetValue(key, out var row) ? row : null;
    }
}
