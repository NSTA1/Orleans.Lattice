using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins which value of a counter in a dividing leaf the upgrade oracle takes for wrong (#7080).</summary>
[TestFixture]
public class UpgradeOracleDividedCounterTests
{
    [Test]
    public void The_value_says_which_acknowledged_amounts_are_missing_and_which_deleted_ones_are_back()
    {
        var counter = new OracleDividedCounter(TimeProvider.System);
        var deleted = Add(counter);
        counter.Deleted(acknowledged: true);
        var (first, second) = (Add(counter), Add(counter));

        Assert.Multiple(() =>
        {
            Assert.That(counter.Fault(first + second), Is.Null);
            Assert.That(counter.Fault(second), Does.Contain($"missing [{first}], back []"));
            Assert.That(counter.Fault(deleted + first + second), Does.Contain($"missing [], back [{deleted}]"));
            Assert.That(counter.Fault(0), Does.Contain($"missing [{first} {second}]"));
            Assert.That(counter.WasDeleted, Is.True);
        });
    }

    [Test]
    public void An_unanswered_increase_may_be_there_or_not_even_after_a_later_delete()
    {
        var counter = new OracleDividedCounter(TimeProvider.System);
        var open = Add(counter, acknowledged: false);
        counter.Deleted(acknowledged: true);
        var kept = Add(counter);

        Assert.That(counter.Fault(kept), Is.Null);
        Assert.That(counter.Fault(kept + open), Is.Null);
        Assert.That(counter.Fault(open), Does.Contain($"missing [{kept}]"));
    }

    [Test]
    public void An_unanswered_delete_may_also_remove_what_is_added_later()
    {
        var counter = new OracleDividedCounter(TimeProvider.System);
        var before = Add(counter);
        counter.Deleted(acknowledged: false);
        var after = Add(counter);

        foreach (var value in new[] { 0, before, after, before + after })
        {
            Assert.That(counter.Fault(value), Is.Null, $"value {value}");
        }
    }

    private static long Add(OracleDividedCounter counter, bool acknowledged = true)
    {
        var amount = counter.Take();
        counter.Added(amount, acknowledged);
        return amount;
    }
}
