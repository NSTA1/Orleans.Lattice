using System.Diagnostics;
using System.Text;
using Orleans.Lattice;

namespace Orleans.Lattice.Replication.Tests.Chaos;

/// <summary>
/// <see cref="ProductionShipperFixture"/>'s loopback transport answers a batch the
/// receiver deferred as the gRPC service does: not accepted, so the shipper ships it
/// again. Answered as accepted, every write of the batch would be lost in the test and
/// never in production (issue #7131).
/// </summary>
[TestFixture]
[NonParallelizable]
[Category("Integration")]
public class ProductionShipperFixtureDeferredBatchTests
{
    private const string TreeName = "fixture-deferred-batch";

    [Test]
    public async Task SendAsync_batch_the_receiver_deferred_is_shipped_again()
    {
        await using var fixture = new ProductionShipperFixture(TreeName, siteCount: 2);
        await fixture.InitializeAsync();
        var (source, target) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        var applier = fixture.ApplierOf(1);
        applier.DeferBatches(2);

        var keys = Enumerable.Range(0, 10).Select(static i => $"k{i}").ToArray();
        foreach (var key in keys)
        {
            await source.SetAsync(key, Encoding.UTF8.GetBytes(key));
        }

        var missing = keys.ToList();
        for (var watch = Stopwatch.StartNew(); missing.Count > 0 && watch.Elapsed < TimeSpan.FromSeconds(30); await Task.Delay(100))
        {
            foreach (var key in missing.ToArray())
            {
                if (await target.GetAsync(key) is not null)
                {
                    missing.Remove(key);
                }
            }
        }

        Assert.Multiple(() =>
        {
            Assert.That(applier.RemainingDeferBudget, Is.Zero, "the receiver never deferred a batch, so nothing was tested");
            Assert.That(missing, Is.Empty, "a deferred batch was not shipped again");
        });
    }
}
