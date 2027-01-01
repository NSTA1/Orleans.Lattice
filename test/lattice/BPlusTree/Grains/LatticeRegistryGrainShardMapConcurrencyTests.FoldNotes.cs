using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Storage;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The note a fold leaves on the shard map while it makes its last copy (issue #6978). A leaf
/// that replays its log reads it with the map, so it must go in the write that moves the slots.
/// </summary>
public partial class LatticeRegistryGrainShardMapConcurrencyTests
{
    private const string CopyId = "shard-map-concurrency-copy";

    [Test]
    public async Task Reassigning_a_donors_slots_removes_its_note_and_keeps_the_others()
    {
        var grain = CreateGrainOverBackingStore();
        await grain.SetShardMapAsync(TreeId, ShardMap.CreateDefault(8, 4));
        var version = (await grain.GetShardMapAsync(TreeId))!.Version;
        await grain.NoteFoldAsync(TreeId, donorShardIndex: 3, survivorShardIndex: 1);
        await grain.NoteFoldAsync(TreeId, donorShardIndex: 2, survivorShardIndex: 0);
        var noted = (await grain.GetShardMapAsync(TreeId))!;

        // A split of a survivor takes no slot from either donor.
        await grain.ReassignSlotsAsync(TreeId, [1], 9, noted);
        var split = (await grain.GetShardMapAsync(TreeId))!;
        await grain.ReassignSlotsAsync(TreeId, [3, 7], 1, noted);
        var folded = (await grain.GetShardMapAsync(TreeId))!;

        Assert.Multiple(() =>
        {
            Assert.That(noted.FoldNotes, Is.EqualTo(new ShardFoldNote[] { new(3, 1), new(2, 0) }));
            Assert.That(noted.Version, Is.EqualTo(version), "routing does not change");
            Assert.That(split.FoldNotes, Is.EqualTo(noted.FoldNotes));
            Assert.That(folded.FoldNotes, Is.EqualTo(new ShardFoldNote[] { new(2, 0) }));
        });
    }

    /// <summary>The note of a fold that has only started says which slots are on their way, and to whom. It does not say yet that they count as folded in.</summary>
    [Test]
    public async Task A_note_from_before_the_last_copy_names_the_coming_slots_until_the_last_copy_replaces_it()
    {
        var grain = CreateGrainOverBackingStore();
        await grain.SetShardMapAsync(TreeId, ShardMap.CreateDefault(8, 4));

        await grain.NoteFoldAsync(TreeId, 3, 1, beforeLastCopy: true);
        var started = (await grain.GetShardMapAsync(TreeId))!;
        await grain.NoteFoldAsync(TreeId, 3, 1);
        var lastCopy = (await grain.GetShardMapAsync(TreeId))!;
        await grain.NoteFoldAsync("no-such-tree", 3, 1, beforeLastCopy: true);

        Assert.That(await grain.GetEntryAsync("no-such-tree"), Is.Null, "a note makes no row for a tree that is gone");
        Assert.Multiple(() =>
        {
            Assert.That(started.SlotsOfStartedFoldsInto(1), Is.EqualTo(new[] { 3, 7 }));
            Assert.That(started.SlotsOfStartedFoldsInto(3), Is.Null);
            Assert.That(started.IsFoldingInto(3, 1), Is.False);
            Assert.That(lastCopy.SlotsOfStartedFoldsInto(1), Is.Null);
            Assert.That(lastCopy.IsFoldingInto(3, 1), Is.True);
        });
    }

    [Test]
    public async Task A_donor_has_one_note_which_its_next_fold_replaces()
    {
        var grain = CreateGrainOverBackingStore();
        await grain.SetShardMapAsync(TreeId, ShardMap.CreateDefault(8, 4));

        await grain.NoteFoldAsync(TreeId, 3, 1);
        await grain.NoteFoldAsync(TreeId, 3, 2);
        var replaced = (await grain.GetShardMapAsync(TreeId))!.FoldNotes;
        await grain.NoteFoldAsync(TreeId, 3, null);
        var removed = (await grain.GetShardMapAsync(TreeId))!.FoldNotes;

        Assert.Multiple(() =>
        {
            Assert.That(replaced, Is.EqualTo(new ShardFoldNote[] { new(3, 2) }));
            Assert.That(removed, Is.Null);
        });
    }

    [Test]
    public async Task The_note_on_a_resized_trees_copy_goes_when_the_fold_is_mirrored_onto_it()
    {
        var grain = CreateGrainOverBackingStore();
        await grain.UpdateAsync(TreeId, new TreeRegistryEntry { ShardCount = 2, PhysicalTreeId = CopyId, ShardMap = ShardMap.CreateDefault(8, 2) });
        await grain.UpdateAsync(CopyId, new TreeRegistryEntry { ShardCount = 2, DerivedFrom = TreeId, ShardMap = ShardMap.CreateDefault(8, 2) });
        await grain.NoteFoldAsync(CopyId, 1, 0);
        var noted = (await grain.GetShardMapAsync(CopyId))!;

        await grain.ReassignSlotsAsync(TreeId, [1, 3, 5, 7], 0, ShardMap.CreateDefault(8, 2), CopyId);

        var copy = (await grain.GetShardMapAsync(CopyId))!;
        Assert.Multiple(() =>
        {
            Assert.That(noted.IsFoldingInto(1, 0), Is.True);
            Assert.That(copy.Slots, Is.All.EqualTo(0));
            Assert.That(copy.FoldNotes, Is.Null);
        });
    }

    /// <summary>The map as an earlier build declares it.</summary>
    [GenerateSerializer]
    public sealed class EarlierShardMap
    {
        /// <summary>The slots.</summary>
        [Id(0)] public int[] Slots { get; set; } = [];

        /// <summary>The version.</summary>
        [Id(1)] public long Version { get; set; }
    }

    /// <summary>
    /// Routers on every silo receive the map from the registry, so one on an earlier build must
    /// be able to read it while it carries a note.
    /// </summary>
    [Test]
    public void An_earlier_build_reads_a_map_that_carries_notes()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var noted = new ShardMap { Slots = [0, 1, 0, 1], Version = 7, FoldNotes = [new(1, 0), new(3, 2, BeforeLastCopy: true)] };
        var bytes = services.GetRequiredService<Serializer<ShardMap>>().SerializeToArray(noted);

        var earlier = services.GetRequiredService<Serializer<EarlierShardMap>>().Deserialize(bytes)!;
        var same = services.GetRequiredService<Serializer<ShardMap>>().Deserialize(bytes)!;

        Assert.Multiple(() =>
        {
            Assert.That(earlier.Slots, Is.EqualTo(noted.Slots));
            Assert.That(earlier.Version, Is.EqualTo(7));
            Assert.That(same.FoldNotes, Is.EqualTo(noted.FoldNotes));
        });
    }

    [Test]
    public void Json_grain_storage_keeps_the_notes_and_stores_a_map_without_any_as_before()
    {
        using var storage = new SiloJsonGrainStorage();
        var noted = new ShardMap { Slots = [0, 1, 0, 1], Version = 7, FoldNotes = [new(1, 0), new(3, 2, BeforeLastCopy: true)] };

        var kept = storage.RoundTrip(new TreeShardConsolidationState { OriginalShardMap = noted }).OriginalShardMap!;
        var without = storage.Json.Serialize(ShardMap.CreateDefault(4, 2)).ToString();

        Assert.Multiple(() =>
        {
            Assert.That(kept.FoldNotes, Is.EqualTo(noted.FoldNotes));
            Assert.That(without, Does.Contain(nameof(ShardMap.Slots)));
            Assert.That(without, Does.Not.Contain(nameof(ShardMap.FoldNotes)));
        });
    }

    /// <summary>
    /// After a rollback an earlier build reads grain state that this build stored. It knows
    /// neither the member nor the type named inside it.
    /// </summary>
    [Test]
    public void An_earlier_build_reads_stored_grain_state_whose_map_carries_notes()
    {
        using var storage = new SiloJsonGrainStorage();
        var noted = new ShardMap { Slots = [0, 1, 0, 1], Version = 7, FoldNotes = [new(1, 0)] };
        var stored = storage.Json.Serialize(new TreeShardConsolidationState { OriginalShardMap = noted }).ToString();
        var unknown = stored.Replace(nameof(ShardMap.FoldNotes), "MemberNoBuildKnows").Replace(nameof(ShardFoldNote), "TypeNoBuildKnows");
        Assert.That(unknown, Does.Contain("MemberNoBuildKnows").And.Contain("TypeNoBuildKnows"), "precondition: both are in the stored form");

        var read = storage.Json.Deserialize<TreeShardConsolidationState>(BinaryData.FromString(unknown))!.OriginalShardMap!;

        Assert.Multiple(() =>
        {
            Assert.That(read.Slots, Is.EqualTo(noted.Slots));
            Assert.That(read.Version, Is.EqualTo(7));
            Assert.That(read.FoldNotes, Is.Null);
        });
    }
}
