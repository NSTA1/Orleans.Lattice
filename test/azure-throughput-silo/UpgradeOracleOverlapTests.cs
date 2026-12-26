using Orleans.Lattice;
using Orleans.Lattice.Benchmark.UpgradeOracle;
using Orleans.Runtime;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins what the oracle takes as proof that a split met a replacement (#6949): doubt is never a pass.</summary>
[TestFixture]
public class UpgradeOracleOverlapTests
{
    private static readonly DateTime Start = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    [Test]
    public void Only_an_answer_given_while_the_silo_was_stopping_is_an_overlap()
    {
        var overlap = new OracleOverlap();
        overlap.InProgress(Start.AddSeconds(5));
        overlap.InProgress(Start.AddSeconds(40));
        overlap.Stopped("before-and-after", Start.AddSeconds(10), Start.AddSeconds(30));
        Assert.That(overlap.Overlapped(), Is.Empty);

        overlap.Stopped("during", Start.AddSeconds(39), Start.AddSeconds(60));
        Assert.That(overlap.Overlapped(), Is.EqualTo(new[] { "during" }));
    }

    [TestCase("new-s1-g4", "old-s2-g2", "new-s1-g4", true)]
    [TestCase("new-s1-g4", "new-s1-g4", "old-s2-g2", true)]
    [TestCase("new-s1-g4", "new-s1-g4", "new-s1-g4", false)]
    [TestCase("old-s2-g2", "old-s2-g2", "new-s1-g4", false)]
    [TestCase(null, "old-s2-g2", "old-s2-g2", false)]
    [TestCase("new-s1-g4", null, null, false)]
    public void A_division_crosses_versions_only_when_every_silo_that_proves_it_is_known(string? born, string? donor, string? root, bool expected) =>
        Assert.That(OracleDivisionProbe.IsAcrossVersions(born, donor, root, "old"), Is.EqualTo(expected));

    [TestCase("new-s1-g4", "old-s2-g2", "newer")]
    [TestCase("old-s2-g2", "new-s1-g4", "oldest")]
    [TestCase("new-s1-g4", "new-s3-g5", null)]
    [TestCase("old-s2-g2", "old-s3-g3", null)]
    [TestCase(null, "old-s2-g2", null)]
    [TestCase("new-s1-g4", null, null)]
    public void A_division_has_a_direction_only_when_both_leaves_are_known_and_differ(string? born, string? donor, string? expected) =>
        Assert.That(OracleDivisionProbe.Direction(born, donor, "old"), Is.EqualTo(expected));
    [Test]
    public void A_leaf_without_keys_and_two_leaves_with_one_start_are_faults()
    {
        static LeafKeyRange Range(string? low, string? high) => new() { LowKeyInclusive = low, HighKeyExclusive = high };

        Assert.That(OracleChecks.RangeFaults([("t/0", "a", Range(null, "k")), ("t/0", "b", Range("k", null)), ("t/1", "c", Range(null, null))]), Is.Empty);
        Assert.That(OracleChecks.RangeFaults([("t/0", "a", Range(null, "k")), ("t/0", "b", Range("k", "k")), ("t/0", "c", Range("k", null))]),
            Is.EqualTo(new[] { "t/0 b: empty range at k", "t/0: b and c both begin at k" }));
    }
    [Test]
    public void A_new_leaf_is_paired_with_the_leaf_to_its_left()
    {
        var (a, b, c, d) = (GrainId.Create("leaf", "a"), GrainId.Create("leaf", "b"), GrainId.Create("leaf", "c"), GrainId.Create("leaf", "d"));

        Assert.That(OracleDivisionProbe.Born(new HashSet<GrainId> { a, c }, [a, b, c, d]), Is.EqualTo(new[] { (b, a), (d, c) }));
    }
}
