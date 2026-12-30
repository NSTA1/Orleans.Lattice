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
    /// O opens a batch on y that stays open. o opens every leaf, s after the first has stored a snapshot, T makes every leaf store one, and S has it read its log again too, D divides the last leaf, and E so that x moves again. An order with = is told in trees that declare their kind too, although it has two batches that replace x. With - the last of the batches
    /// has no effect, as documented for a change that comes beside two of them and an opening between their ends. That is so on v10.6.0 too, except
    /// that a batch's delete counts there, which is not told here. With ! the order is told in trees without a declared kind only. d deletes x, h begins such a delete and H ends it, k deletes x with a clock that is ahead, i begins the end of b and I ends it, J ends b too but its record comes to the log with j only, r deletes a range around x, and c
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
            "vwaVoW-", "vwaVoWo-", "!vwaVDoWo", "vwxaVoWo-", "xvaXoVo-", "AvwaVoWo-", "vwbBVoWo-", "=vxDXV", "=vxDXVo", "=vxDEXV", "=vxDEXVo", "=xvDEVXo", "=xvDVXo", "=xvDEVX", "=avxDXVo", "=avxDEXVo", "=avxDEXV", "=vzZV", "=vzDZV", "=vzDZVo", "=vzDVZo", "=vzDEZVo", "=vzDZEVo", "=vxDEEXVo", "=vxDXEVo", "=bxyDBSoXY", "=bxyDBSoYX", "=bxyDBSXY", "=bxyDBXY", "=bxDBSoX", "=bxvDBXV", "=bxvDBXVo", "=bxvDoBXV", "=bxvDBoXV", "=bxvDBXoV", "=AbxvDBXV", "=AbxvDBXVo", "=bxvDEBXVo", "=bxvDBXEVo", "=bxyDBSXYo", "=bxyDBSoXYo", "=bxyDBSoYXo", "=byxDBSoXYo", "=AbxyDBSoXYo", "=bxyDBXYo", "=bvxDBXV", "=bvxDBXVo", "=AbvxDBXVo", "bxvDBSoVX", "bxuDBSoXU", "AbxvdBXV", "AbxvdBXVo", "AbxvdBXVD", "AbxvdBXVDo", "AbxvBdXV", "AbxvBXdV", "AbxvBXdVo", "AbxvBXdVD", "AbxvdBXVS", "AbxvdDBXV", "AbxvdDBXVo", "bxvdBXV", "bxvdBXVo", "AbxwvdBXWV",
            "bvBV", "!bvDBV", "!bvBDV", "bvBoV", "bvDBoV", "abvBV", "bfvBFV", "bfvFBV", "bfxBFX", "!bfvBFDV", "!bfvDBFV", "bfxDBFX", "bfxDBFXo", "bfgvBFGV", "bfgxBFGX", "!bfgvDBFGV", "bfgxDBFGXo", "bfgxBFGDX", "bfgvBFGoV", "bfgxDBFGEXo", "bfwvBFWV", "bfxvBFXV", "bfxvDBFXVo", "bfgxvBFGXV", "bfgxvDBFGXVo", "bafvBFV", "bavBV", "baxBX", "baxDBX", "bfavBFV", "=bfxDBFX", "=bfgxDBFGXo", "=bfxvDBFXVo", "=baxDBX",
            "bwvWBV", "bwvWBoV", "bwvDWBV", "bwvWDBVo", "bvwDWoB", "bxvXBV", "bxvDXBoV", "!vDaV", "!vDaVo", "!avDaV", "!avDaVo", "!vDaoV", "xDaX", "axDaX", "axDaXo", "abxDBaX", "abvxdBVX", "abvxdBVSoX", "abvxdBSoV", "abvxdBSoVX", "abvxdBSoXV", "bvwWBV", "bvwWBVo", "bvwWBoV", "bvwWoBV", "bvwDWBV", "bvwDWBVo", "bvwWDBV", "bvwDWoBV", "!vwDbBVW", "!vwDbBVWo", "!vwDbBoVoWo-", "!vwbDBVW", "!vwDbBWV", "vxDbBVX", "vxDbBVXo", "vxbDBVX", "vxDbBXV", "xwDbBXW", "xwDbBXWo", "xyDbBXY", "!vwDaVW", "!vwDaVWo", "vxDaVXo", "xwDaXWo", "!vwaDVWo", "vxaDVXo", "xwaDXWo", "vDxbBVX", "xDvbBXVo", "bvDxXVB", "bvDwWBVo", "bvDwWVBo", "bvDxBVX", "bxDwWBX",  "bvwWBDVo", "bvwWBDoV", "bvwWBDoVo", "bvwWBDEV", "bvwWBDoEoVo", "bvwWBDaV", "bvwWBDaVo", "bvwWBaDV", "bvwWBaDoVo", "bvwWBoDoV", "bvwWBDSoV", "bxwWBDX", "bxwWBDoXo", "abvxdBDV", "abvxdBDoVo", "axbDBX", "abxdBDX", "abxdBDoXo", "abxdBoDX", "abxdBDSoX", "abxdBDEXo", "abxdBDaX", "abxdBDaXo", "abrxBDX", "abxrBDXo", "xbDBXo", "vbxVBDX", "vxbVBDX", "vxbVBDoXo", "vbwVBDW", "vxfbVBFDX", "vxbBVDX", "vxbBVDoXo", "vxbVoBDX", "!vaDV", "!vaDVo", "!vaDoV", "!vaDoVo", "!avaDEVo", "!vaDaV", "!vaDaVo", "xaDX", "xaDoXo", "axaDEX", "xaDaXo", "bfvwWBFDoV", "bvwuWBDVU", "bvwuWBDUoV", "bvuwWBDUV", "bvuwWBDoVU", "bvwWBSoV", "bvwWBaV", "bvwWBaVo", "bvwWaBV", "bvwWaBoVo", "bvwWBVD", "bvyYBV", "bvyDYBV", "bxwWBX", "bxwWBXo", "bxwDWBXo", "bxwWBoX", "bxyYBX", "bxfBFX", "bxfBDFX", "bxfDBFX", "bxfDFBX", "vxbVBX", "vxbVDBX", "vxbDVBX", "!vbxDVBX", "vbxVBX", "vbxVXB", "bvwuWBVU", "bvwuWBUV", "bvuwWBVU", "bvuwWBUV", "bvuwWBUoV", "bvfwWBFV", "bvfwWFBV", "bvfwWBFVo",
            "abkB", "abkBQo", "abkBaQo", "abkcBQo", "abkBdo", "bDiaI", "bDiaIo", "!bvDiaIV", "!bvDiaIVo", "bvJV", "!bvJVo", "!bvJVoo", "!bvJVojo", "!bvJVjo", "!abvJVo", "bxJXo", "bxJXojo", "xyaXoY", "xyaXoYo", "xyaXDoYo", "!vbBVoDE", "!vbBVoDEo", "!DbhvVBHo", "!bhDvVBHo", "!bhvVBHoD", "!vhbDVoBH", "!vhbVDBoH", "!DvhbVoBH", "!vDhbVBoH", "brB", "brBo", "brDB", "brDBo", "bDrB", "brBSo", "brBDo", "brBTo", "brvBV", "!brvDBVo", "bfrBFo", "abrB", "abrBo", "abrDB", "abrBDo", "abrBSo", "abrvBVo", "=abdcB", "=abdcBo", "=abdcDB", "=abdcDBo", "=abdcBDo", "=abdcBSo", "=abdcBTo", "abdcvBV", "abdcvDBVo", "=abrcB", "=abrcBo", "=abrcDBo", "=abrcBDo", "=abrcBSo",
            "baB", "baBo", "baDB", "baDBo", "baBDo", "abaBo", "=badB", "=badBo", "=badaBo", "=badDBo", "bavBVo" })
        {
            // Where a tree declares its kind, the open leaf adds a change whose end only the other shard has logged on top until it opens again.
            if (isDeclared && (story.StartsWith('!') || (story.IndexOfAny(['C', 'd', 'w', 'x', 'y']) >= 0 && !story.StartsWith('='))))
                continue;
            try
            {
                if (await TellAsync(story) is { } fault)
                    wrong.Add(fault);
            }
            catch (Exception refused) when (refused is not ResultStateException)
            {
                wrong.Add($"{story}: expected an answer, was {refused.GetType().Name}");
            }
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));

        async Task<string?> TellAsync(string story)
        {
            var shard = new StoryShard(maxLeafKeys: 6, isDeclared ? mode : null) { RowInterval = static () => TimeSpan.FromHours(1) };
            await shard.OpenRootAsync();
            var (x, y) = (KeyIn('q', partition), KeyIn('m', openIn));
            var (amount, filler) = (1, 0);
            int? want = null;
            var (order, replacedAt, deletedAt, changes) = (0, 0, 0, new List<(int Order, int Amount)>());
            Dictionary<char, int> prepared = [];
            int? under = null;
            var isDeleted = false;
            Dictionary<char, StoryBatch> open = [];
            // From the first write on the leaf's clock is ahead then, and all its stamps are one step of the counter apart.
            using (isAhead ? LatticeHlcOverrideContext.With(new() { WallClockTicks = DateTimeOffset.UtcNow.AddMinutes(10).Ticks }) : null)
                await FillAsync("a10");
            await FillAsync("z20");
            var withoutEffect = story.EndsWith('-') ? story.TrimStart('=', '!').LastIndexOfAny(['V', 'W', 'X']) : -1;
            var at = -1;
            TaskCompletionSource? onItsWay = null;
            Task? deletion = null;
            TaskCompletionSource? endOnItsWay = null;
            Task? ending = null;
            WalRecord? notLogged = null;
            foreach (var step in story.Trim('-', '=', '!'))
            {
                at++;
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
                        else if (at != withoutEffect)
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

            // A change counts on top of whatever has ended before it, unless that is a batch's delete that was prepared after it. What was prepared after it and ends later replaces it.
            void Add(int at, int by)
            {
                if (at < deletedAt)
                    return;
                changes.Add((at, by));
                want = (under ?? 0) + changes.Sum(static change => change.Amount);
            }

            void Replace(int at, int? value, bool isBatch = true)
            {
                // A value that somebody has deleted before its batch ended replaces nothing any more.
                if (at < replacedAt && value is not null && isDeleted)
                    return;
                isDeleted = at >= replacedAt ? value is null && !isBatch : isDeleted;
                deletedAt = value is null && isBatch ? Math.Max(at, deletedAt) : deletedAt;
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
        }

        byte[] Change(int by) => mode == LatticeMergeMode.GCounter ? GCounterDeltaBytes($"r{by}", by) : SingleAddOrSetDelta($"{by}");

        int Decode(byte[] value) => CounterLeaf(mode, undeclared: false).Decode(value);
    });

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
    private static byte[]? FoldOf(IReadOnlyList<GrowingWal> logs, string key, string? clusterId, IEnumerable<int>? order = null)
    {
        var folder = new SnapshotProjectionFolder(MaterialiserTreeId, new(), localOriginClusterId: clusterId) { Shard = 0 };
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
        return folder.Entries.TryGetValue(key, out var row) && row is { IsTombstone: false, Value: { } value } ? value : null;
    }
}
