using Orleans.Lattice.Testing.Hygiene;

namespace Orleans.Lattice.Tests.Hygiene;

/// <summary>
/// What goes into the request context of a call travels with it to silos of the release before, during a rolling upgrade. Orleans refuses the whole call there if one of the values is of a type that the silo does not know,
/// whether anybody reads that value or not. A new member of a type that it knows is passed over. So every value is of a type that v10.6.0 has. The gate finds the places in the source and the real type of each value, also where it
/// goes through a helper that takes an <see cref="object"/>.
/// </summary>
[TestFixture]
public class RequestContextTypeTests
{
    /// <summary>
    /// The types, each of them read by the real v10.6.0 in a context that this build has written. Do not add a type that v10.6.0 does not have: put the value into a new member of one that it has, as
    /// <c>CopyBatch</c> does with a <c>StateDelta</c>.
    /// </summary>
    private static readonly string[] KnownToTheLastRelease =
    [
        "(int Size, int Index)", "bool", "Carry", "CrossTreeTerminalInfo", "Dictionary<Guid, TxStatus>", "Dictionary<string, bool>", "Dictionary<string, byte[]>", "Dictionary<string, byte>", "Dictionary<string, Guid[]>",
        "Dictionary<string, HybridLogicalClock[]>", "Dictionary<string, HybridLogicalClock>", "Dictionary<string, LatticeMergeMode>", "Guid", "Guid[]", "HybridLogicalClock", "int", "IReadOnlyDictionary<string, byte[]>",
        "IReadOnlyDictionary<string, int>", "IReadOnlySet<string>", "LatticeCredential", "LatticeIdempotencyKey", "LatticeMergeMode", "LatticePredicateNode", "long", "StateDelta", "string", "string[]", "TenantId", "VersionVector",
    ];

    /// <summary>Places that put back what they took out of the same context before, under a key that they hold in a variable.</summary>
    private static readonly string[] PutBackUnderAnyKey = ["LatticeCommittedWriteBoundary.cs", "LatticeOriginalPrepareStampContext.cs"];

    [Test]
    public void Every_value_in_a_request_context_is_of_a_type_that_the_last_release_has()
    {
        var (values, unresolved, places) = RequestContextScan.OfTheSource(HygieneRepository.FindRepoRoot());

        Assert.Multiple(() =>
        {
            Assert.That(places, Is.GreaterThan(100), "the scan finds the places");
            Assert.That(values.Where(static value => !KnownToTheLastRelease.Contains(value.Type)).Select(static value => $"{value.Where}: {value.Type} under {value.Key}").Distinct(), Is.Empty,
                "a silo of v10.6.0 refuses every call that carries one of these");
            Assert.That(unresolved.Where(static place => !PutBackUnderAnyKey.Any(place.StartsWith)), Is.Empty, "the scan cannot tell what is put there");
            Assert.That(KnownToTheLastRelease.Except(values.Select(static value => value.Type)), Is.Empty, "no longer used: take it out of the list");
        });
    }

    [Test]
    public void The_scan_sees_a_new_type_through_a_helper_that_takes_an_object()
    {
        var (values, unresolved, places) = RequestContextScan.Of("""
            using System.Collections.Generic;
            using Orleans.Runtime;
            class Fresh { }
            static class Sender
            {
                private static readonly object Boxed = 5L;
                static void Send(Dictionary<string, Fresh[]>? notes, bool isOld) { Set("notes", notes); Set("old", isOld ? "a" : null); RequestContext.Set("boxed", Boxed); }
                static void Set(string key, object? value) { if (value is null) RequestContext.Remove(key); else RequestContext.Set(key, value); }
            }
            """);

        Assert.Multiple(() =>
        {
            Assert.That(values.Select(static value => (value.Key, value.Type)), Is.EquivalentTo(new[] { ("notes", "Dictionary<string, Fresh[]>"), ("old", "string"), ("boxed", "long") }));
            Assert.That((unresolved.Count, places), Is.EqualTo((0, 2)));
        });
    }
}
