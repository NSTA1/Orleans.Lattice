using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins what the upgrade oracle takes for a wrong tree after bulk appends (#7090).</summary>
[TestFixture]
public class UpgradeOracleBulkProbeTests
{
    private static readonly string[] Keys = ["a", "b", "c"];

    [Test]
    public void A_tree_that_holds_every_key_once_is_right() =>
        Assert.That(OracleBulkProbe.Fault(Keys, 0, ["a", "b", "c"], 3), Is.Null);

    [TestCase(1, "a,b,c", 3, "wrong alone 1, missing in the scan 0, too many in the scan 0, count 3 of 3")]
    [TestCase(0, "a,c", 3, "wrong alone 0, missing in the scan 1, too many in the scan 0, count 3 of 3")]
    [TestCase(0, "a,b,b,c", 3, "wrong alone 0, missing in the scan 0, too many in the scan 1, count 3 of 3")]
    [TestCase(0, "a,b,c", 2, "wrong alone 0, missing in the scan 0, too many in the scan 0, count 2 of 3")]
    public void Each_way_of_reading_can_show_a_fault(int wrongAlone, string scanned, int count, string expected) =>
        Assert.That(OracleBulkProbe.Fault(Keys, wrongAlone, scanned.Split(','), count), Is.EqualTo(expected));
}
