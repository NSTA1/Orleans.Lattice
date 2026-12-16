using Microsoft.Extensions.DependencyInjection;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Value-equality regression tests for <see cref="VersionedValue"/>. Its
/// <see cref="VersionedValue.Value"/> byte array was compared by reference under
/// the compiler-generated record equality, so two structurally identical results
/// - including a result and its post-serialization self - never compared equal.
/// </summary>
[TestFixture]
public sealed class VersionedValueEqualityTests
{
    private static VersionedValue Sample() => new()
    {
        Value = [1, 2, 3],
        Version = new HybridLogicalClock { WallClockTicks = 77, Counter = 4 },
        ExpiresAtTicks = 42,
        MergeMode = LatticeMergeMode.OrSet,
    };

    [Test]
    public void Equal_when_all_fields_and_value_bytes_match_across_distinct_arrays()
    {
        var a = Sample();
        var b = Sample();

        Assert.Multiple(() =>
        {
            Assert.That(ReferenceEquals(a.Value, b.Value), Is.False);
            Assert.That(a.Equals(b), Is.True);
            Assert.That(a == b, Is.True);
            Assert.That(a.GetHashCode(), Is.EqualTo(b.GetHashCode()));
        });
    }

    [Test]
    public void Not_equal_when_value_bytes_differ()
    {
        var a = Sample();
        var b = a with { Value = [9, 9] };

        Assert.That(a.Equals(b), Is.False);
    }

    [Test]
    public void Not_equal_when_a_scalar_field_differs()
    {
        var a = Sample();

        Assert.Multiple(() =>
        {
            Assert.That(a.Equals(a with { ExpiresAtTicks = 43 }), Is.False);
            Assert.That(a.Equals(a with { MergeMode = null }), Is.False);
            Assert.That(
                a.Equals(a with { Version = new HybridLogicalClock { WallClockTicks = 1, Counter = 0 } }),
                Is.False);
        });
    }

    [Test]
    public void Equal_when_value_is_null_on_both_sides()
    {
        var a = Sample() with { Value = null };
        var b = Sample() with { Value = null };

        Assert.Multiple(() =>
        {
            Assert.That(a.Equals(b), Is.True);
            Assert.That(a.GetHashCode(), Is.EqualTo(b.GetHashCode()));
        });
    }

    [Test]
    public void Not_equal_when_only_one_value_is_null()
    {
        var a = Sample();
        var b = a with { Value = null };

        Assert.That(a.Equals(b), Is.False);
    }

    [Test]
    public void Not_equal_to_null()
    {
        Assert.That(Sample().Equals(null), Is.False);
    }

    [Test]
    public void Serialization_round_trip_preserves_value_equality()
    {
        var value = Sample();

        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<VersionedValue>>();
        var decoded = serializer.Deserialize(serializer.SerializeToArray(value)) ?? throw new InvalidOperationException("Round-trip produced null.");

        Assert.Multiple(() =>
        {
            Assert.That(decoded.Equals(value), Is.True);
            Assert.That(decoded.GetHashCode(), Is.EqualTo(value.GetHashCode()));
        });
    }

    [Test]
    public void Ownership_metadata_is_not_part_of_public_value_equality()
    {
        var value = Sample();
        var stamped = value with { LeafRoutingEpoch = Guid.NewGuid(), LeafRoutingGeneration = 42 };
        Assert.That(stamped, Is.EqualTo(value));
        Assert.That(stamped.GetHashCode(), Is.EqualTo(value.GetHashCode()));
    }

    [TestCase(false)]
    [TestCase(true)]
    public void Serialization_and_same_silo_copy_preserve_ownership_metadata(bool absent)
    {
        var value = Sample() with
        {
            Value = absent ? null : [1, 2, 3],
            LeafRoutingEpoch = Guid.NewGuid(),
            LeafRoutingGeneration = 42,
        };
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<VersionedValue>>();
        var decoded = serializer.Deserialize(serializer.SerializeToArray(value)) ?? throw new InvalidOperationException("Round-trip produced null.");
        var copied = services.GetRequiredService<DeepCopier<VersionedValue>>().Copy(value);
        foreach (var result in new[] { decoded, copied })
        {
            Assert.That(result.LeafRoutingEpoch, Is.EqualTo(value.LeafRoutingEpoch));
            Assert.That(result.LeafRoutingGeneration, Is.EqualTo(42));
            Assert.That(result.Value, Is.EqualTo(value.Value));
        }
    }

    [Test]
    public void Missing_wire_fields_have_no_ownership_proof()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<VersionedValue>>();
        // Empty object with no fields: tag-delimited header then end-object.
        // Unlike serializing default properties, this exercises absent field IDs.
        var decoded = serializer.Deserialize(new byte[]
        {
            (byte)Orleans.Serialization.WireProtocol.WireType.TagDelimited, 0xe0,
        }) ?? throw new InvalidOperationException("Round-trip produced null.");
        Assert.That(decoded.LeafRoutingEpoch, Is.EqualTo(Guid.Empty));
        Assert.That(decoded.LeafRoutingGeneration, Is.Zero);
    }
}
