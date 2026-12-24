using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7080: a division sends what the old leaf knows along in the call's context. A silo that cannot read a
/// value there fails the whole call, so every type must be one that v10.6.0 reads. The bytes are written by one
/// version and read by the other: the file is run in both.
/// </summary>
[TestFixture]
public sealed class DivisionContextWireCompatibilityTests
{
    [Test]
    public void Both_versions_read_what_a_division_sends_along()
    {
        using var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        var serializer = services.GetRequiredService<Serializer<Dictionary<string, object>>>();
        var clock = new HybridLogicalClock { WallClockTicks = 639_337_308_152_427_675, Counter = 3 };
        var sent = new Dictionary<string, object>
        {
            ["deletes"] = new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal) { ["k"] = clock },
            ["limit"] = clock,
            ["kinds"] = new Dictionary<string, LatticeMergeMode>(StringComparer.Ordinal) { ["k"] = LatticeMergeMode.GCounter },
            ["tree-kind"] = LatticeMergeMode.GCounter,
        };
        var bytes = Convert.ToHexString(serializer.SerializeToArray(sent));
        TestContext.Out.WriteLine($"CONTEXT {bytes}");

        foreach (var hex in new[] { bytes, Environment.GetEnvironmentVariable("W3_CONTEXT") })
        {
            if (string.IsNullOrEmpty(hex))
                continue;
            var read = serializer.Deserialize(Convert.FromHexString(hex))!;
            Assert.Multiple(() =>
            {
                Assert.That(((Dictionary<string, HybridLogicalClock>)read["deletes"])["k"], Is.EqualTo(clock));
                Assert.That(read["limit"], Is.EqualTo(clock));
                Assert.That(((Dictionary<string, LatticeMergeMode>)read["kinds"])["k"], Is.EqualTo(LatticeMergeMode.GCounter));
                Assert.That(read["tree-kind"], Is.EqualTo(LatticeMergeMode.GCounter));
            });
        }
    }
}
