using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf cannot say of all it has settled that it was settled up to its position: an open batch holds that back. It then divides,
    /// and the new leaf reads the prepare of a change whose batch has ended and which a plain value has replaced. The change does not come back.
    /// </summary>
    [Test]
    public Task A_new_leaf_does_not_take_in_what_its_donor_had_settled_above_its_position(
        [Values("an opening", "a snapshot after an opening", "a snapshot", "a second division", "a second division after an opening", "a log read again",
            "a donor of an older silo", "a row of an older silo")] string between,
        [Values("stays open", "opens", "opens from a snapshot")] string donorThen,
        [Values("a value", "a value on a deleted counter", "a delete", "a batch's delete", "a delete before its end", "nothing")] string replacedBy) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        if (replacedBy.EndsWith("deleted counter"))
        {
            await RunAsync(shard, 4, key, isChange: true);
            await shard.Root.DeleteAsync(key);
        }

        var batch = await PrepareChangeAsync(shard, 1, key);
        if (replacedBy == "a delete before its end")
            await shard.Root.DeleteAsync(key);
        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        if (replacedBy.StartsWith("a value"))
        {
            await RunAsync(shard, 2, key, isChange: false);
        }
        else if (replacedBy == "a delete")
        {
            await shard.Root.DeleteAsync(key);
        }
        else if (replacedBy == "a batch's delete")
        {
            var deletes = new StoryBatch(0);
            deletes.Deletes.Add(key);
            deletes.Values[key] = [];
            Assert.That(await shard.PrepareAsync(deletes), Is.True);
            await shard.DecideAsync(deletes, committed: true);
            await shard.EndAsync(deletes, logs: true);
        }

        var right = await CountAsync(shard, key);
        Assert.That(right, Is.EqualTo(replacedBy.StartsWith("a value") ? 2 : replacedBy is "nothing" or "a delete before its end" ? 1 : 0));
        if (donorThen.EndsWith("snapshot"))
            await donor.Grain.CaptureSnapshotAsync();
        if (donorThen != "stays open")
            await OpenAsync(shard, donor);
        await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(born, Is.Not.SameAs(donor));
        Assert.That(born.Row.SettledChangesAtBirth?.Select(static named => (named.Batch, named.Key)) ?? [], Is.Unique);
        shard.Trim(EndsPartition);

        switch (between)
        {
            case "a snapshot" or "a snapshot after an opening":
                if (between.EndsWith("opening"))
                    await OpenAsync(shard, born);
                await born.Grain.CaptureSnapshotAsync();
                Assert.That(born.Stored, Is.Not.Null);
                break;
            case "a second division" or "a second division after an opening":
                if (between.EndsWith("opening"))
                    await OpenAsync(shard, born);
                for (var i = 0; i < 8 && born.Row.HighKeyExclusive is null; i++)
                    await shard.Root.SetAsync($"l{i}", [1]);
                born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
                Assert.That(shard.Leaves, Has.Count.EqualTo(3), "it divided");
                break;
            case "a log read again":
                await born.Grain.DriveStarvedCheckpointAsync();
                break;
            case "a donor of an older silo" or "a row of an older silo":
                ForgetNames(born);
                if (between.StartsWith("a donor"))
                    born.Row.SettledAtBirth = null;
                break;
        }

        var isKnown = !between.EndsWith("of an older silo");
        for (var openings = 0; openings < 3; openings++)
        {
            await OpenAsync(shard, born);
            Assert.That(await CountAsync(shard, key), isKnown ? Is.EqualTo(right) : Is.EqualTo(right).Or.EqualTo(3), $"after opening {openings}");
        }
    });

    /// <summary>The same, but the new leaf is open and reads its log again, and the value lands between two of its reads.</summary>
    [Test]
    public Task An_open_new_leaf_does_not_add_what_its_donor_had_settled_to_a_value_that_lands_beside_its_reads([Values] bool isDeleted) => OneTurnAtATimeAsync(async () =>
    {
        for (var (landsAt, reads) = (1, 1); landsAt <= reads; landsAt++)
        {
            var (shard, donor, key) = await OpenWithHeldPositionAsync();
            await RunAsync(shard, 1, key, isChange: true);
            await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
            var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
            Assert.That(born, Is.Not.SameAs(donor));
            shard.Trim(EndsPartition);

            reads = 0;
            foreach (var wal in shard.Wal)
            {
                wal.MaxRecordsPerSlice = 1;
                wal.OnRead = async () =>
                {
                    if (++reads != landsAt)
                        return;
                    if (isDeleted)
                        await shard.Root.DeleteAsync(key);
                    else
                        await RunAsync(shard, 2, key, isChange: false);
                };
            }

            await born.Grain.DriveStarvedCheckpointAsync();
            foreach (var wal in shard.Wal)
                (wal.OnRead, wal.MaxRecordsPerSlice) = (null, int.MaxValue);
            Assert.That(reads, Is.GreaterThan(5), "precondition: the leaf reads its log again");
            Assert.That(await CountAsync(shard, key), Is.EqualTo(isDeleted ? 0 : 2), $"the open leaf, at read {landsAt}");
            await OpenAsync(shard, born);
            Assert.That(await CountAsync(shard, key), Is.EqualTo(isDeleted ? 0 : 2), $"opened again, at read {landsAt}");
        }
    });

    /// <summary>
    /// The change is in the row still when a leaf opens, and it divides before anything replaces that. The newest leaf gets the name of what the leaf
    /// knows from its birth or its snapshot alone, and does not add the change to the value that lands there.
    /// </summary>
    [Test]
    public Task A_name_goes_on_from_a_leaf_that_has_only_opened([Values("the first leaf", "a new leaf")] string which, [Values] bool fromSnapshot, [Values] bool newestStores) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        await RunAsync(shard, 1, key, isChange: true);
        var opened = donor;
        if (which == "a new leaf")
        {
            await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
            opened = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        }

        if (fromSnapshot)
            await opened.Grain.CaptureSnapshotAsync();
        await OpenAsync(shard, opened);
        for (var i = 0; i < 9 && opened.Row.HighKeyExclusive is null; i++)
            await shard.Root.SetAsync($"l{i}", [1]);
        var newest = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(newest, Is.Not.SameAs(opened));
        await RunAsync(shard, 2, key, isChange: false);
        shard.Trim(EndsPartition);
        if (newestStores)
            await newest.Grain.CaptureSnapshotAsync();
        for (var openings = 0; openings < 2; openings++)
        {
            await OpenAsync(shard, newest);
            Assert.That(await CountAsync(shard, key), Is.EqualTo(2), $"after opening {openings}");
        }
    });

    /// <summary>
    /// The division breaks off after any of its calls, and the leaf that made it or got it stops there, or both do. Also between the birth, which
    /// has the names, and the rows. The old leaf answers until the new one has them, and goes on only once it is opened again. The change is in the row
    /// that comes later, and is neither missing nor there twice, also if the end of the batch comes to the new leaf again before the row.
    /// </summary>
    [Test]
    public Task A_named_change_is_there_once_when_the_division_breaks_off(
        [Values("the donor", "the new leaf", "both")] string stops,
        [Values] bool isReplaced,
        [Values] bool snapshotFirst,
        [Values] bool endComesAgain) => OneTurnAtATimeAsync(async () =>
    {
        var hadNamesAlone = false;
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var (shard, donor, key) = await OpenWithHeldPositionAsync();
            var batch = await RunAsync(shard, 1, key, isChange: true);
            if (isReplaced)
                await RunAsync(shard, 2, key, isChange: false);
            shard.Cut(calls, Stop);
            await WriteUntilAsync(shard, () => shard.WasCut || donor.Row.HighKeyExclusive is not null);
            struck = shard.WasCut;
            shard.Heal();
            foreach (var leaf in shard.Down.Where(leaf => leaf != donor).ToArray())
            {
                shard.Down.Remove(leaf);
                await shard.ReopenAsync(leaf);
                if (!snapshotFirst)
                    continue;
                await leaf.Grain.CaptureSnapshotAsync();
                await OpenAsync(shard, leaf);
            }

            var isWithoutRow = false;
            foreach (var leaf in shard.Leaves.Values.Where(leaf => leaf != donor && !leaf.Grain.EntriesForTest.ContainsKey(key)))
            {
                isWithoutRow = leaf.Row.SettledChangesAtBirth is not null || leaf.Stored?.SettledChangesInRows is not null || leaf.Stored?.SettledChangesOfDeletedKeys is not null;
                Assert.That(shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value), Is.SameAs(donor), "the new leaf has no row yet, so nobody asks it");
                if (!endComesAgain || !isWithoutRow)
                    continue;

                // Confirmed on the word of the name alone. The row comes from the old leaf all the same.
                using var changes = LatticeTerminalChangeContext.With(new(batch.Changes));
                await leaf.Grain.ApplyTxTerminalAsync(batch.Id, committed: true, batch.Values);
            }

            hadNamesAlone |= isWithoutRow;
            if (isWithoutRow && shard.Down.Contains(donor))
            {
                Assert.That(async () => await shard.Root.GetAsync(key), Throws.InstanceOf<IOException>(), "no answer while the old leaf is down");
                Assert.That(async () => await shard.Root.GetSortedKeysBatchAsync(null, null, 5), Throws.InstanceOf<IOException>(), "no scan");
                Assert.That(async () => await shard.Root.CountAsync(), Throws.InstanceOf<IOException>(), "no count");
            }

            shard.Down.Clear();
            await JudgeAsync($"after {calls} calls");
            await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
            await JudgeAsync($"after {calls} calls, divided");
            foreach (var leaf in shard.Leaves.Values.ToArray())
                await OpenAsync(shard, leaf);
            await JudgeAsync($"after {calls} calls, opened again");

            async Task JudgeAsync(string when)
            {
                Assert.That(await CountAsync(shard, key), Is.EqualTo(isReplaced ? 2 : 1), when);
                List<string> scanned = [];
                for (var page = await shard.Root.GetSortedKeysBatchAsync(null, null, 5); ; page = await shard.Root.GetSortedKeysBatchAsync(null, null, 5, scanned.LastOrDefault(), resumeFromKey: page.ResumeFromKey))
                {
                    scanned.AddRange(page.Keys);
                    if (!page.HasMore && page.ResumeFromKey is null)
                        break;
                }

                Assert.That(scanned.Count(found => found == key), Is.EqualTo(1), $"a scan {when}");
                Assert.That(await shard.Root.CountAsync(), Is.EqualTo(scanned.Count), $"a count {when}");
            }

            void Stop()
            {
                foreach (var leaf in shard.Leaves.Values.Where(leaf => leaf == donor ? stops != "the new leaf" : stops != "the donor").ToArray())
                {
                    hadNamesAlone |= leaf.Row.SettledChangesAtBirth is not null && !leaf.Grain.EntriesForTest.ContainsKey(key);
                    leaf.Crash();
                    shard.Down.Add(leaf);
                }
            }
        }

        Assert.That(hadNamesAlone, Is.True, "a new leaf had the names and not the row");
    });

    /// <summary>
    /// Which prepares a leaf without a snapshot passes over because of a name from its birth: only one of the same batch and key that is no newer than
    /// what the donor's row held.
    /// </summary>
    [TestCase("the named batch", true)]
    [TestCase("another batch", false)]
    [TestCase("the named batch on another key", false)]
    [TestCase("a second prepare of the named batch", false)]
    public async Task A_leaf_passes_over_only_the_change_that_its_birth_names(string which, bool isPassedOver)
    {
        var (key, other) = (KeyIn('m', 1 - EndsPartition), KeyIn('n', 1 - EndsPartition));
        var batch = Guid.NewGuid();
        var prepare = BuildPreparedSet(batch, key, GCounterState(("r1", 1)), which.StartsWith("a second") ? 200 : 100) with
        {
            PrepareStampOriginal = true,
            Delta = GCounterDeltaBytes("r1", 1),
            Mode = LatticeMergeMode.GCounter,
        };
        GrowingWal[] wal = [new(), new()];
        wal[1 - EndsPartition].GrowTo(2, offset => offset == 1 ? prepare : BuildCommittedSet($"z{offset}", [1], 50 + offset));
        var leaf = new DeferredWorkLeaf { Wal = wal };
        (leaf.Row.TreeId, leaf.Row.ShardIndex, leaf.Row.LowKeyInclusive) = (MaterialiserTreeId, 0, "m");
        leaf.Row.SettledChangesAtBirth = [new(which.EndsWith("another key") ? other : key, which == "another batch" ? Guid.NewGuid() : batch, new() { WallClockTicks = 150 })];
        await leaf.ActivateAsync();
        Assert.That(leaf.Grain.PendingTransactionCount, Is.EqualTo(isPassedOver ? 0 : 1));
    }

    /// <summary>A row has a size limit in the store. A division with more names than fit leaves the older ones out, and goes through.</summary>
    [Test]
    public Task A_new_leaf_stores_names_up_to_a_limit_and_until_it_has_a_snapshot() => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        var most = BPlusLeafGrain.MaxSettledChangeBytesAtBirth / (36 + sizeof(char) * key.Length);
        StoryBatch? newest = null;
        for (var i = 0; i < most + 20; i++)
            newest = await RunAsync(shard, 1 + i, key, isChange: true);
        await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(born.Row.SettledChangesAtBirth, Has.Length.InRange(most - 1, most));
        Assert.That(born.Row.SettledChangesAtBirth!.All(named => named.Key == key), Is.True);
        Assert.That(born.Row.SettledChangesAtBirth, Has.Some.Matches<SettledChangeInRow>(named => named.Batch == newest!.Id), "the newest");

        await born.Grain.CaptureSnapshotAsync();
        await born.Grain.SetPrevSiblingAsync(null);
        Assert.That(born.Row.SettledChangesAtBirth, Is.Null, "the snapshot has them");
    });

    /// <summary>A birth that names a batch as open and as settled, because its change was replaced or without that: the leaf takes its prepare in.</summary>
    [Test]
    public async Task A_batch_that_a_birth_names_as_open_counts_as_open_although_it_is_named_as_settled([Values] bool opensAgain, [Values] bool wasReplaced)
    {
        var key = KeyIn('m', 1 - EndsPartition);
        var batch = Guid.NewGuid();
        GrowingWal[] wal = [new(), new()];
        wal[1 - EndsPartition].GrowTo(2, offset => offset == 2 ? BuildCommittedSet("z2", [1], 52) : BuildPreparedSet(batch, key, GCounterState(("r1", 1)), 100) with
        {
            PrepareStampOriginal = true,
            Delta = GCounterDeltaBytes("r1", 1),
            Mode = LatticeMergeMode.GCounter,
        });
        var leaf = new DeferredWorkLeaf { Wal = wal, Unborn = true };
        await leaf.ActivateAsync();
        await leaf.Grain.InitializeSiblingAsync(new SiblingInitialization
        {
            SplitBirth = true,
            TreeId = MaterialiserTreeId,
            ShardIndex = 0,
            LowKeyInclusive = "m",
            BatchesOpenAtBirth = [new(key, batch, null)],
            SettledChangesInRows = wasReplaced ? null : [new(key, batch, new() { WallClockTicks = 150 })],
            SettledChangesOfDeletedKeys = wasReplaced && opensAgain ? new() { [key] = [batch] } : null,
        });
        Assert.That(leaf.Row.SettledChangesAtBirth, Is.Null);
        if (opensAgain)
        {
            leaf.Crash();
            await leaf.ActivateAsync();
        }
        else
        {
            await leaf.Grain.DriveStarvedCheckpointAsync();
        }

        Assert.That(leaf.Grain.PendingTransactionCount, Is.EqualTo(1));
    }

    /// <summary>A donor divides beside an open batch whose prepare was passed on to it. A write of the new leaf comes after that prepare, and its record says so: an opening and a backup read the prepare too.</summary>
    [Test]
    public async Task A_write_of_a_new_leaf_says_that_it_came_after_what_was_passed_on_to_the_donor()
    {
        var (key, batch, prepared) = (KeyIn('m', 1 - EndsPartition), Guid.NewGuid(), new HybridLogicalClock { WallClockTicks = 100 });
        GrowingWal[] wal = [new(), new()];
        wal[1 - EndsPartition].GrowTo(2, _ => BuildPreparedSet(batch, key, GCounterState(("r1", 1)), 100) with { PrepareStampOriginal = true, IsMigrated = true, Delta = GCounterDeltaBytes("r1", 1), Mode = LatticeMergeMode.GCounter });
        var leaf = new DeferredWorkLeaf { Wal = wal, WritesLog = true, Unborn = true };
        await leaf.ActivateAsync();
        var upTo = new long[2];
        (upTo[EndsPartition], upTo[1 - EndsPartition]) = (-1, 2);
        await leaf.Grain.InitializeSiblingAsync(new SiblingInitialization
        {
            SplitBirth = true, TreeId = MaterialiserTreeId, ShardIndex = 0, LowKeyInclusive = "m", DonorClock = prepared,
            BatchesOpenElsewhere = new() { [key] = [batch] }, BatchesOpenAtBirth = [new(key, batch, null, ChangedAt: prepared)], SettledAtBirth = [-1, -1], CarriedPreparesUpTo = upTo,
        });

        await leaf.Grain.SetAsync(key, GCounterState(("r4", 4)));

        var write = wal.SelectMany(static log => log.Entries).Last(record => record.Mutation is { Kind: MutationKind.Set, IsPrepared: false } && record.Mutation.Key == key).Mutation;
        Assert.That(write.DeleteScope!.CarriedPreparesUpTo![1 - EndsPartition], Is.EqualTo(2));
    }

    /// <summary>
    /// A leaf that knows an open batch by its name only, and has passed over its prepare, gets the key back as a counter that has the batch's change (1) and an increase of another shard (32). Such a row has replaced nothing.
    /// If its record said that it came after the prepare, a fold of the log would take the change for deleted, and the batch's end would put the 1 in the place of the row.
    /// </summary>
    [Test]
    public async Task A_counter_that_comes_back_to_a_new_leaf_does_not_say_that_it_came_after_the_prepare([Values] bool isDeleted)
    {
        var (key, batch, prepared) = (KeyIn('m', 1 - EndsPartition), Guid.NewGuid(), new HybridLogicalClock { WallClockTicks = 100 });
        GrowingWal[] wal = [new(), new()];
        wal[1 - EndsPartition].GrowTo(2, _ => BuildPreparedSet(batch, key, GCounterState(("r1", 1)), 100) with { ShardIndex = 1, PrepareStampOriginal = true, Delta = GCounterDeltaBytes("r1", 1), Mode = LatticeMergeMode.GCounter });
        var leaf = new DeferredWorkLeaf { Wal = wal, WritesLog = true, Unborn = true };
        await leaf.ActivateAsync();
        await leaf.Grain.InitializeSiblingAsync(new SiblingInitialization
        {
            SplitBirth = true, TreeId = MaterialiserTreeId, ShardIndex = 0, LowKeyInclusive = "m", DonorClock = prepared,
            BatchesOpenElsewhere = new() { [key] = [batch] }, BatchesOpenAtBirth = [new(key, batch, null, ChangedAt: prepared)], SettledAtBirth = [-1, -1],
        });
        await leaf.Grain.DriveStarvedCheckpointAsync();
        Assert.That(leaf.Grain.PendingTransactionCount, Is.Zero, "precondition: the prepare is passed over");

        var at = prepared with { Counter = 1 };
        var row = isDeleted ? LwwValue<byte[]>.Tombstone(at) : LwwValue<byte[]>.Create(GCounterState(("r1", 1), ("r32", 32)), at);
        await CopyBatch.SendAsync([new LwwEntry(key, row, isDeleted ? null : LatticeMergeMode.GCounter) { DeletedUpTo = isDeleted ? at : default(HybridLogicalClock), OpenChanges = [] }], int.MaxValue,
            rows => leaf.Grain.MergeManyAsync(rows, isCrossShardMigration: true));

        var copy = wal[1 - EndsPartition].Entries.Last(entry => !entry.Mutation.IsPrepared && entry.Mutation.Key == key).Mutation;
        Assert.That(copy.DeleteScope, Is.Not.Null, "precondition: it says which batches are over");
        Assert.That(copy.DeleteScope!.CarriedPreparesUpTo?[1 - EndsPartition] >= 2, Is.EqualTo(isDeleted), "only a delete came after the prepare");
    }

    /// <summary>
    /// A leaf that opens from a snapshot can hold a batch as open again whose change its row has: it reads the prepare and not the end, and the
    /// registry has forgotten how it ended. If it divides then, the new leaf has the change with the row, and the end that comes again adds nothing.
    /// </summary>
    [Test]
    public Task A_new_leaf_does_not_wait_for_a_batch_that_its_donor_only_holds_as_open_again(
        [Values("nothing", "a delete", "a value")] string then, [Values] bool opensAgain, [Values] bool endBringsChange) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        var batch = await RunAsync(shard, 1, key, isChange: true);
        await donor.Grain.DriveStarvedCheckpointAsync();
        await donor.Grain.CaptureSnapshotAsync();

        // The registry drops what it has kept for long enough when the next batch is over.
        shard.Clock.Advance(new LatticeOptions().TxDecisionRetention + TimeSpan.FromMinutes(1));
        await RunAsync(shard, 100, "a10", isChange: false);

        // The note that the batch has ended here does not stay for ever either.
        donor.Witnesses.Clear();
        donor.Stored!.UnstoredWitnesses = null;
        await OpenAsync(shard, donor);
        Assert.That(donor.Grain.PendingTransactionCount, Is.EqualTo(2), "precondition: it holds the batch as open again");
        await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(born, Is.Not.SameAs(donor));
        if (opensAgain)
            await OpenAsync(shard, born);

        var right = 1;
        if (then == "a value")
            await RunAsync(shard, right = 2, key, isChange: false);
        else if (then == "a delete")
            (right, _) = (0, await shard.Root.DeleteAsync(key));
        Assert.That(await CountAsync(shard, key), Is.EqualTo(right), "before the end comes again");
        shard.EndsBringChanges = endBringsChange;
        await shard.EndAsync(batch, logs: true);
        Assert.That(await CountAsync(shard, key), Is.EqualTo(right), "after it");
        await OpenAsync(shard, born);
        Assert.That(await CountAsync(shard, key), Is.EqualTo(right), "opened again");
    });

    /// <summary>
    /// The opposite: the batch was open when the key moved to the leaf, and is open still. The leaf has the row as a copy, without the change, reads the
    /// prepare again when it opens, and divides. The batch is open for the next leaf too, and its change arrives.
    /// </summary>
    [Test]
    public Task A_batch_that_was_open_when_the_key_came_as_a_copy_stays_open_for_the_next_leaf([Values] bool snapshotFirst, [Values] bool opensAgain) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        shard.EndsBringChanges = false;
        await RunAsync(shard, 4, key, isChange: false);
        var batch = await PrepareChangeAsync(shard, 1, key);
        await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var second = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        if (snapshotFirst)
            await second.Grain.CaptureSnapshotAsync();
        await OpenAsync(shard, second);
        for (var i = 0; i < 8 && second.Row.HighKeyExclusive is null; i++)
            await shard.Root.SetAsync($"l{i}", [1]);
        var third = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(third, Is.Not.SameAs(second).And.Not.SameAs(donor));
        Assert.That(third.Row.BatchesOpenAtBirth?.Select(static open => open.Batch), Does.Contain(batch.Id));
        if (opensAgain)
            await OpenAsync(shard, third);

        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        Assert.That(await CountAsync(shard, key), Is.EqualTo(5));
        await OpenAsync(shard, third);
        Assert.That(await CountAsync(shard, key), Is.EqualTo(5), "opened again");
    });

    /// <summary>A leaf that knows a batch's change as settled, and then holds one of the same batch that is newer: that one is open for the next leaf.</summary>
    [Test]
    public Task A_newer_change_of_a_settled_batch_is_open_for_the_next_leaf() => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        var batch = await PrepareChangeAsync(shard, 1, key);
        await donor.Grain.InitializeSiblingAsync(new SiblingInitialization { SettledChangesInRows = [new(key, batch.Id, new() { WallClockTicks = 1 })] });
        await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(born.Row.BatchesOpenAtBirth?.Select(static open => open.Batch), Does.Contain(batch.Id));
    });

    /// <summary>
    /// A counter was deleted, a batch prepares a change of it, and gives that up. After another delete it prepares the change once more. The first
    /// is settled, and the second counts, whoever reads them both.
    /// </summary>
    [Test]
    public Task A_change_that_a_batch_prepares_again_after_a_delete_counts([Values("no division", "divides", "divides, and opens")] string then, [Values] bool snapshotFirst) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        shard.EndsBringChanges = false;
        await RunAsync(shard, 4, key, isChange: true);
        await shard.Root.DeleteAsync(key);
        var batch = await PrepareChangeAsync(shard, 1, key);
        await shard.Root.DeleteAsync(key);
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        if (snapshotFirst)
            await donor.Grain.CaptureSnapshotAsync();
        await OpenAsync(shard, donor);
        if (then != "no division")
            await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var leaf = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        if (then.EndsWith("opens"))
            await OpenAsync(shard, leaf);

        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        Assert.That(await CountAsync(shard, key), Is.EqualTo(1));
        await OpenAsync(shard, leaf);
        Assert.That(await CountAsync(shard, key), Is.EqualTo(1), "opened again");
    });

    /// <summary>The same rule for a leaf that has not divided: a change that a value has replaced is told from one that was prepared anew after a delete.</summary>
    [Test]
    public Task A_replaced_change_on_a_deleted_counter_does_not_come_back_from_a_snapshot([Values] bool registryForgets) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        await RunAsync(shard, 4, key, isChange: true);
        await shard.Root.DeleteAsync(key);
        await RunAsync(shard, 1, key, isChange: true);
        await RunAsync(shard, 2, key, isChange: false);
        await donor.Grain.CaptureSnapshotAsync();
        shard.Trim(EndsPartition);
        if (registryForgets)
            shard.Clock.Advance(new LatticeOptions().TxDecisionRetention + TimeSpan.FromMinutes(1));
        for (var openings = 0; openings < 2; openings++)
        {
            await OpenAsync(shard, donor);
            Assert.That(await CountAsync(shard, key), Is.EqualTo(2), $"after opening {openings}");
        }
    });

    /// <summary>The position says it already.</summary>
    [Test]
    public Task A_new_leaf_is_given_no_names_of_what_its_donors_position_has_passed() => OneTurnAtATimeAsync(async () =>
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync(isHeld: false);
        await RunAsync(shard, 1, key, isChange: true);
        await OpenAsync(shard, donor);
        await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
        Assert.That(born.Row.SettledAtBirth, Is.Not.Null);
        Assert.That(born.Row.SettledChangesAtBirth, Is.Null);
    });

    /// <summary>An open batch holds the leaf's position in the partition of the key it returns at the prepare of that batch.</summary>
    private static async Task<(StoryShard Shard, DeferredWorkLeaf Donor, string Key)> OpenWithHeldPositionAsync(bool isHeld = true)
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), Cap = 0 };
        await shard.OpenRootAsync();
        foreach (var other in new[] { "a10", "a20", "z10", "z20" })
            await shard.Root.SetAsync(other, Encoding.UTF8.GetBytes(other));
        var donor = shard.Leaves.Values.Single();
        var open = new StoryBatch(9);
        open.Values[KeyIn('b', 1 - EndsPartition)] = [1];
        if (isHeld)
            Assert.That(await shard.PrepareAsync(open), Is.True);
        await OpenAsync(shard, donor);
        return (shard, donor, KeyIn('m', 1 - EndsPartition));
    }

    private static void ForgetNames(DeferredWorkLeaf leaf) => leaf.Row.SettledChangesAtBirth = null;

    private static async Task OpenAsync(StoryShard shard, DeferredWorkLeaf leaf)
    {
        leaf.Crash();
        await shard.ReopenAsync(leaf);
    }

    private static async Task<int> CountAsync(StoryShard shard, string key) =>
        await shard.Root.GetAsync(key) is { } held ? int.Parse(Held(held, "new counter")!) : 0;

    private static async Task<StoryBatch> RunAsync(StoryShard shard, int amount, string key, bool isChange)
    {
        var batch = new StoryBatch(amount);
        var delta = GCounterDeltaBytes($"r{amount}", amount);
        if (isChange)
            batch.Changes[key] = (delta, LatticeMergeMode.GCounter);
        batch.Values[key] = Joined(isChange ? await shard.Root.GetAsync(key) : null, delta);
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        await shard.DecideAsync(batch, committed: true);
        await shard.EndAsync(batch, logs: true);
        return batch;
    }

    private static async Task<StoryBatch> PrepareChangeAsync(StoryShard shard, int amount, string key)
    {
        var batch = new StoryBatch(amount);
        batch.Changes[key] = (GCounterDeltaBytes($"r{amount}", amount), LatticeMergeMode.GCounter);
        batch.Values[key] = Joined(await shard.Root.GetAsync(key), batch.Changes[key].Delta);
        Assert.That(await shard.PrepareAsync(batch), Is.True);
        return batch;
    }

    private static async Task WriteUntilAsync(StoryShard shard, Func<bool> isDone)
    {
        for (var i = 0; i < 12 && !isDone(); i++)
        {
            try
            {
                await shard.Root.SetAsync($"a0{i}", [5]);
            }
            catch (IOException)
            {
            }
        }

        Assert.That(isDone(), Is.True, "divided");
    }
}
