using NSubstitute;
using Orleans.Runtime;
using Orleans.Storage;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>
/// Pins the local rig's spread of grain state across several accounts: each grain
/// is always routed to the same account, and grains are spread across all of them.
/// </summary>
[TestFixture]
public class ShardedGrainStorageTests
{
    [Test]
    public async Task Every_operation_on_a_grain_reaches_the_same_account()
    {
        var shards = Enumerable.Range(0, 4).Select(_ => Substitute.For<IGrainStorage>()).ToArray();
        var storage = new ShardedGrainStorage(shards);
        var grainId = GrainId.Create("leaf", "tree/3/leaf-17");
        var state = Substitute.For<IGrainState<string>>();

        await storage.ReadStateAsync("leaf", grainId, state);
        await storage.WriteStateAsync("leaf", grainId, state);
        await storage.ClearStateAsync("leaf", grainId, state);

        var target = storage.ShardFor(grainId);
        await target.Received(1).ReadStateAsync("leaf", grainId, state);
        await target.Received(1).WriteStateAsync("leaf", grainId, state);
        await target.Received(1).ClearStateAsync("leaf", grainId, state);
        foreach (var other in shards.Where(s => !ReferenceEquals(s, target)))
        {
            Assert.That(other.ReceivedCalls(), Is.Empty);
        }
    }

    [Test]
    public void Grains_are_spread_across_every_account()
    {
        var shards = Enumerable.Range(0, 4).Select(_ => Substitute.For<IGrainStorage>()).ToArray();
        var storage = new ShardedGrainStorage(shards);

        var used = Enumerable.Range(0, 200)
            .Select(i => storage.ShardFor(GrainId.Create("saga", $"tree/{Guid.NewGuid():N}-{i}")))
            .Distinct()
            .Count();

        Assert.That(used, Is.EqualTo(shards.Length));
    }
}
