using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Storage;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The list of records a snapshot claims past but does not hold (issue #6964) must always
/// describe the rows the store actually keeps.
/// </summary>
public sealed partial class LeafSnapshotStorageGrainTests
{
    private static LeafSnapshotBlob UnappliedBlob(long partition0, long partition1, params UnappliedReplayRecord[]? unapplied)
    {
        var blob = CompactionBlob(partition0, partition1, CompactionLiveRow("k", [1], 100L));
        blob.UnappliedReplayRecords = unapplied;
        return blob;
    }

    private static async Task<UnappliedReplayRecord[]?> SaveBothAsync(LeafSnapshotBlob first, LeafSnapshotBlob second)
    {
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(first, CancellationToken.None);
        Assert.That(await grain.SaveAsync(second, CancellationToken.None), Is.EqualTo(LeafSnapshotSaveOutcome.Kept));
        return (await grain.LoadAsync(CancellationToken.None))!.UnappliedReplayRecords;
    }

    [Test]
    public async Task Advancing_capture_replaces_the_unapplied_records() =>
        Assert.That(await SaveBothAsync(UnappliedBlob(10, 5, new UnappliedReplayRecord(0, 7)), UnappliedBlob(10, 5)), Is.Not.Null.And.Empty);

    [Test]
    public async Task Merged_capture_names_only_the_records_neither_side_holds()
    {
        // The offer regresses partition 1, so the store merges. (0, 7) is applied in the offer,
        // which covers it. (1, 45) is above the offer's coverage, so only the stored side speaks
        // for it. (0, 150) is above the stored coverage, so only the offer does.
        var merged = await SaveBothAsync(
            UnappliedBlob(100, 50, new UnappliedReplayRecord(0, 7), new UnappliedReplayRecord(1, 45)),
            UnappliedBlob(200, 40, new UnappliedReplayRecord(0, 150), new UnappliedReplayRecord(1, 20)));

        // The stored side covers (1, 20) and does not name it, so its rows hold it.
        Assert.That(merged, Is.EquivalentTo(new[] { new UnappliedReplayRecord(1, 45), new UnappliedReplayRecord(0, 150) }));
    }

    [Test]
    public async Task Merge_with_a_snapshot_of_an_older_silo_leaves_the_records_unknown()
    {
        var older = UnappliedBlob(100, 50);
        older.UnappliedReplayRecords = null;

        Assert.That(await SaveBothAsync(older, UnappliedBlob(200, 40)), Is.Null);
    }

    /// <summary>The leaf took in what either side names, so the higher offset of each partition is kept (issue #7006).</summary>
    [Test]
    public async Task Merged_capture_keeps_the_higher_offset_of_the_prepares_taken_in([Values] bool olderSideNamesNone)
    {
        var (stored, offered) = (UnappliedBlob(100, 50), UnappliedBlob(200, 40));
        stored.CarriedPreparesUpTo = olderSideNamesNone ? null : [90, 12];
        offered.CarriedPreparesUpTo = [30, 35];
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(stored, CancellationToken.None);
        await grain.SaveAsync(offered, CancellationToken.None);

        Assert.That((await grain.LoadAsync(CancellationToken.None))!.CarriedPreparesUpTo, Is.EqualTo(olderSideNamesNone ? new long[] { 30, 35 } : [90, 35]));
    }

    /// <summary>The merged rows have the ends of batches of either side, and each batch is named once (issue #7141).</summary>
    [Test]
    public async Task Merged_capture_keeps_the_ends_of_batches_of_both_sides([Values] bool storedNamesNone)
    {
        var (both, one) = (Guid.NewGuid(), Guid.NewGuid());
        var (stored, offered) = (UnappliedBlob(100, 50), UnappliedBlob(200, 40));
        stored.UnstoredWitnesses = storedNamesNone ? null : [new(both, ["k", "a"], 7)];
        offered.UnstoredWitnesses = [new(both, ["k", "b"], 9), new(one, ["k"], 9)];
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(stored, CancellationToken.None);
        await grain.SaveAsync(offered, CancellationToken.None);

        Assert.That(
            (await grain.LoadAsync(CancellationToken.None))!.UnstoredWitnesses!.Select(witness => (witness.TransactionId, string.Concat(witness.Keys.Order()))),
            Is.EquivalentTo(new[] { (both, storedNamesNone ? "bk" : "abk"), (one, "k") }));
    }

    /// <summary>A witness that either side has in doubt is in doubt (issue #7131).</summary>
    [Test]
    public async Task Merged_capture_keeps_that_a_witness_is_in_doubt([Values] bool storedSaysSo)
    {
        var batch = Guid.NewGuid();
        var (stored, offered) = (UnappliedBlob(100, 50), UnappliedBlob(200, 40));
        stored.UnstoredWitnesses = [new(batch, ["a"], 7) { IsInDoubt = storedSaysSo }];
        offered.UnstoredWitnesses = [new(batch, ["b"], 9) { IsInDoubt = !storedSaysSo }];
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(stored, CancellationToken.None);
        await grain.SaveAsync(offered, CancellationToken.None);

        Assert.That(
            (await grain.LoadAsync(CancellationToken.None))!.UnstoredWitnesses!.Select(static witness => (string.Concat(witness.Keys.Order()), witness.IsInDoubt)), Is.EqualTo(new[] { ("ab", true) }));
    }

    [Test]
    public async Task Merged_capture_keeps_that_a_batch_was_aborted([Values] bool storedSaysSo)
    {
        var batch = Guid.NewGuid();
        var (stored, offered) = (UnappliedBlob(100, 50), UnappliedBlob(200, 40));
        stored.UnstoredWitnesses = [new(batch, ["a"], 7) { IsAborted = storedSaysSo }];
        offered.UnstoredWitnesses = [new(batch, ["b"], 9) { IsAborted = !storedSaysSo }];
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(stored, CancellationToken.None);
        await grain.SaveAsync(offered, CancellationToken.None);

        Assert.That((await grain.LoadAsync(CancellationToken.None))!.UnstoredWitnesses!.Single().IsAborted, Is.True);
    }

    /// <summary>A key whose batch was open elsewhere is kept if either side names it (issue #7043).</summary>
    [Test]
    public async Task Merged_capture_keeps_the_batches_open_elsewhere_of_both_sides([Values] bool offeredNamesNone)
    {
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());
        var (stored, offered) = (UnappliedBlob(100, 50), UnappliedBlob(200, 40));
        stored.BatchesOpenElsewhere = new() { ["k"] = [first] };
        offered.BatchesOpenElsewhere = offeredNamesNone ? null : new() { ["k"] = [first, second], ["m"] = [second] };
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(stored, CancellationToken.None);
        await grain.SaveAsync(offered, CancellationToken.None);

        var merged = (await grain.LoadAsync(CancellationToken.None))!.BatchesOpenElsewhere!;
        Assert.That(merged["k"], Is.EquivalentTo(offeredNamesNone ? new[] { first } : [first, second]));
        Assert.That(merged.ContainsKey("m"), Is.EqualTo(!offeredNamesNone));
    }

    [Test]
    public async Task Loaded_snapshot_says_that_the_store_keeps_the_records()
    {
        var (grain, _) = CreateGrain();
        await grain.SaveAsync(UnappliedBlob(10, 5), CancellationToken.None);

        Assert.That((await grain.LoadAsync(CancellationToken.None))!.StoreKeepsUnappliedReplayRecords, Is.True);
    }

    [Test]
    public void Empty_list_of_unapplied_records_survives_every_serializer_as_empty()
    {
        // Null means "unknown", so an empty list read back as null would apply records again.
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        using var json = new SiloJsonGrainStorage();
        var plainJson = json.Lattice.Fallback;
        var blob = UnappliedBlob(10, 5);

        Assert.Multiple(() =>
        {
            Assert.That(services.GetRequiredService<DeepCopier<LeafSnapshotBlob>>().Copy(blob)!.UnappliedReplayRecords, Is.Not.Null.And.Empty);
            Assert.That(json.RoundTrip(blob).UnappliedReplayRecords, Is.Not.Null.And.Empty);
            Assert.That(plainJson.Deserialize<LeafSnapshotBlob>(plainJson.Serialize(blob))!.UnappliedReplayRecords, Is.Not.Null.And.Empty);
        });
    }
}