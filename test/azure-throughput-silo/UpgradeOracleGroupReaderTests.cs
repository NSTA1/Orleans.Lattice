using System.Collections.Concurrent;
using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Tests for <see cref="OracleGroupReader"/>.</summary>
[TestFixture]
public sealed class UpgradeOracleGroupReaderTests
{
    private static readonly TimeSpan Pause = TimeSpan.FromMilliseconds(1);

    [Test]
    public async Task A_key_that_is_never_answered_hides_no_other_key_of_its_group()
    {
        var read = new ConcurrentBag<int>();
        var left = await OracleGroupReader.ReadAsync(
            Enumerable.Range(0, 64),
            keys =>
            {
                if (keys.Any(static key => key % 16 == 3))
                {
                    throw new TimeoutException();
                }

                foreach (var key in keys)
                {
                    read.Add(key);
                }

                return Task.CompletedTask;
            },
            parallel: 4,
            patience: TimeSpan.FromMilliseconds(500),
            Pause);

        Assert.Multiple(() =>
        {
            Assert.That(left, Is.EquivalentTo(new[] { 3, 19, 35, 51 }));
            Assert.That(read, Is.EquivalentTo(Enumerable.Range(0, 64).Where(static key => key % 16 != 3)));
        });
    }

    [Test]
    public async Task No_call_starts_once_the_patience_is_spent()
    {
        var calls = 0;
        var left = await OracleGroupReader.ReadAsync(
            Enumerable.Range(0, 1600),
            async _ =>
            {
                Interlocked.Increment(ref calls);
                await Task.Delay(100);
                throw new TimeoutException();
            },
            parallel: 2,
            patience: TimeSpan.FromMilliseconds(250),
            Pause);

        Assert.Multiple(() =>
        {
            Assert.That(left, Has.Count.EqualTo(1600));
            Assert.That(calls, Is.InRange(2, 8));
        });
    }
}
