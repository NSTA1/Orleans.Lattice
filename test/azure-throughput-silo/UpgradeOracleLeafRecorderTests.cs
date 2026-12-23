using Orleans.Lattice.Benchmark.UpgradeOracle;
using Orleans.Runtime;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins which leaves count as opened on a silo (#6985): a lost row is put down to the version that opened its leaf.</summary>
[TestFixture]
public class UpgradeOracleLeafRecorderTests
{
    [Test]
    public void A_leaf_counts_when_it_moves_and_when_it_opens_again_but_not_while_it_stays()
    {
        var (a, b) = (GrainId.Create("leaf", "a"), GrainId.Create("leaf", "b"));
        var recorder = new OracleLeafRecorder(null!, "unused");

        Assert.Multiple(() =>
        {
            Assert.That(recorder.OpenedOn("old", [a, b]), Is.EquivalentTo(new[] { a, b }));
            Assert.That(recorder.OpenedOn("old", [a]), Is.Empty);
            Assert.That(recorder.OpenedOn("new", [b]), Is.EqualTo(new[] { b }));
            Assert.That(recorder.OpenedOn("old", [a, b]), Is.EqualTo(new[] { b }));
        });
    }
}
