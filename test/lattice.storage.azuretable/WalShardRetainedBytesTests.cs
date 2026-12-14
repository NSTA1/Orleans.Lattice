using System.Diagnostics;
using NUnit.Framework;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

[TestFixture]
public sealed class WalShardRetainedBytesTests
{
    [Test]
    public void TryStore_adds_commits_that_landed_during_the_measurement()
    {
        var retained = new WalShardRetainedBytes();

        var measurement = retained.BeginMeasure();
        retained.EndCommit(40L);
        retained.TryStore(measurement, 100L, Stopwatch.GetTimestamp());

        Assert.That(retained.TryGet(WalShardRetainedBytes.MaxAge, out var value), Is.True);
        Assert.That(value, Is.EqualTo(140L));
    }

    [Test]
    public void TryStore_does_not_count_commits_that_landed_before_the_measurement()
    {
        var retained = new WalShardRetainedBytes();
        retained.EndCommit(40L);

        var measurement = retained.BeginMeasure();
        retained.TryStore(measurement, 100L, Stopwatch.GetTimestamp());
        retained.EndCommit(5L);

        Assert.That(retained.TryGet(WalShardRetainedBytes.MaxAge, out var value), Is.True);
        Assert.That(value, Is.EqualTo(105L));
    }

    [Test]
    public void Invalidate_during_a_measurement_discards_its_result()
    {
        var retained = new WalShardRetainedBytes();

        var measurement = retained.BeginMeasure();
        retained.Invalidate();
        retained.TryStore(measurement, 100L, Stopwatch.GetTimestamp());

        Assert.That(retained.TryGet(WalShardRetainedBytes.MaxAge, out _), Is.False);
    }

    [Test]
    public void TryGet_rejects_a_figure_older_than_the_requested_age()
    {
        var retained = new WalShardRetainedBytes();
        var measuredAt = Stopwatch.GetTimestamp() - (Stopwatch.Frequency * 60);

        retained.TryStore(retained.BeginMeasure(), 100L, measuredAt);

        Assert.That(retained.TryGet(WalShardRetainedBytes.MaxAge, out _), Is.False);
    }
}
