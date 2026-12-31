using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Unit tests for the <see cref="LwwEntry"/> raw DTO - focused on the
/// <see cref="LwwValue{T}"/> round-trip that underpins every bulk-load,
/// snapshot, and saga-pre-value path.
/// </summary>
[TestFixture]
public class LwwEntryTests
{
    private static readonly HybridLogicalClock Ts =
        new() { WallClockTicks = 12345L, Counter = 7 };

    [Test]
    public void Ctor_from_LwwValue_copies_every_field()
    {
        var vc = new VersionVector();
        vc.Tick("peer-a");
        var lww = LwwValue<byte[]>.CreateWithExpiry([0xAA, 0xBB], Ts, expiresAtTicks: 999L)
            with { OriginClusterId = "peer-a", VectorClock = vc };

        var entry = new LwwEntry("k", lww);

        Assert.That(entry.Key, Is.EqualTo("k"));
        Assert.That(entry.Value, Is.EqualTo(new byte[] { 0xAA, 0xBB }));
        Assert.That(entry.Timestamp, Is.EqualTo(Ts));
        Assert.That(entry.IsTombstone, Is.False);
        Assert.That(entry.ExpiresAtTicks, Is.EqualTo(999L));
        Assert.That(entry.OriginClusterId, Is.EqualTo("peer-a"));
        VectorClockAssert.SameFrontier(entry.VectorClock, vc);
    }

    [Test]
    public void ToLwwValue_round_trips_every_field()
    {
        var vc = new VersionVector();
        vc.Tick("east");
        var lww = LwwValue<byte[]>.CreateWithExpiry([1, 2, 3], Ts, expiresAtTicks: 42L)
            with { OriginClusterId = "east", VectorClock = vc };

        var roundTripped = new LwwEntry("k", lww).ToLwwValue();

        Assert.That(roundTripped.Value, Is.EqualTo(new byte[] { 1, 2, 3 }));
        Assert.That(roundTripped.Timestamp, Is.EqualTo(Ts));
        Assert.That(roundTripped.IsTombstone, Is.False);
        Assert.That(roundTripped.ExpiresAtTicks, Is.EqualTo(42L));
        Assert.That(roundTripped.OriginClusterId, Is.EqualTo("east"));
        VectorClockAssert.SameFrontier(roundTripped.VectorClock, vc);
    }

    [Test]
    public void OriginClusterId_defaults_to_null()
    {
        var lww = LwwValue<byte[]>.Create([1], Ts);
        var entry = new LwwEntry("k", lww);
        Assert.That(entry.OriginClusterId, Is.Null);
        Assert.That(entry.ToLwwValue().OriginClusterId, Is.Null);
    }

    [Test]
    public void Tombstone_round_trips_OriginClusterId()
    {
        var tomb = LwwValue<byte[]>.Tombstone(Ts) with { OriginClusterId = "west" };
        var entry = new LwwEntry("k", tomb);

        Assert.That(entry.IsTombstone, Is.True);
        Assert.That(entry.OriginClusterId, Is.EqualTo("west"));
        Assert.That(entry.ToLwwValue().IsTombstone, Is.True);
        Assert.That(entry.ToLwwValue().OriginClusterId, Is.EqualTo("west"));
    }

    [Test]
    public void VectorClock_defaults_to_null()
    {
        var lww = LwwValue<byte[]>.Create([1], Ts);
        var entry = new LwwEntry("k", lww);
        Assert.That(entry.VectorClock, Is.Null);
        Assert.That(entry.ToLwwValue().VectorClock, Is.Null);
    }

    [Test]
    public void Tombstone_round_trips_VectorClock()
    {
        var vc = new VersionVector();
        vc.Tick("west");
        var tomb = LwwValue<byte[]>.Tombstone(Ts) with { VectorClock = vc };
        var entry = new LwwEntry("k", tomb);

        Assert.That(entry.IsTombstone, Is.True);
        VectorClockAssert.SameFrontier(entry.VectorClock, vc);
        Assert.That(entry.ToLwwValue().IsTombstone, Is.True);
        VectorClockAssert.SameFrontier(entry.ToLwwValue().VectorClock, vc);
    }

    /// <summary>
    /// What a leaf says of a row is one field, and rows that say the same share it: each field costs bytes and
    /// time in every row of a page, an empty one too (epic #7131).
    /// </summary>
    [Test]
    public void What_a_leaf_says_of_every_row_costs_a_page_next_to_nothing()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer>();
        List<LwwEntry> said = [.. Enumerable.Range(0, 1000).Select(i => Entry(i) with { DeletedUpTo = default(HybridLogicalClock), OpenChanges = [] })];
        List<LwwEntry> silent = [.. Enumerable.Range(0, 1000).Select(i => Entry(i) with { Notes = null })];

        var page = serializer.SerializeToArray(said);
        var read = serializer.Deserialize<List<LwwEntry>>(page)!;

        Assert.Multiple(() =>
        {
            Assert.That(page.Length - serializer.SerializeToArray(silent).Length, Is.LessThan(1100));
            Assert.That(read, Has.All.Property(nameof(LwwEntry.Notes)).SameAs(read[0].Notes));
        });

        static LwwEntry Entry(int i) => new($"key-{i:D4}", LwwValue<byte[]>.Create([1], Ts));
    }

    /// <summary>Not said and said to be none are different things, in each part and whatever is set first.</summary>
    [Test]
    public void What_a_leaf_says_keeps_its_parts_apart(
        [Values(null, 0L, 5L)] long? delete, [Values(null, 0, 1)] int? open, [Values(null, 0, 1)] int? preparedAt, [Values] bool replacement)
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer>();
        HybridLogicalClock? deletedUpTo = delete is { } ticks ? new HybridLogicalClock { WallClockTicks = ticks } : null;
        var changes = open is { } n ? new Guid[n] : null;
        var stamps = preparedAt is { } m ? new HybridLogicalClock[m] : null;
        BatchOpenElsewhere[]? replacements = replacement ? [new("k", Guid.Empty, Ts)] : null;
        var entry = new LwwEntry("k", LwwValue<byte[]>.Create([1], Ts));

        LwwEntry[] either =
        [
            entry with { DeletedUpTo = deletedUpTo, OpenChanges = changes, OpenChangesPreparedAt = stamps, OpenReplacements = replacements },
            entry with { OpenReplacements = replacements, OpenChangesPreparedAt = stamps, OpenChanges = changes, DeletedUpTo = deletedUpTo },
        ];

        foreach (var said in either.Concat(serializer.Deserialize<LwwEntry[]>(serializer.SerializeToArray(either))!))
        {
            Assert.Multiple(() =>
            {
                Assert.That(said.DeletedUpTo, Is.EqualTo(deletedUpTo));
                Assert.That(said.OpenChanges, Is.EqualTo(changes));
                Assert.That(said.OpenChangesPreparedAt, Is.EqualTo(stamps));
                Assert.That(said.OpenReplacements, Is.EqualTo(replacements));
                Assert.That(said.Notes is null, Is.EqualTo((deletedUpTo, changes, stamps, replacements) == (null, null, null, null)));
            });
        }
    }
}
