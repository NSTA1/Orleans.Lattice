using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Views;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.Views;

/// <summary>
/// Regression coverage for #6687: a decommission that times out behind a
/// back-pressured drain or heal turn is re-issued rather than failing the drop.
/// </summary>
[TestFixture]
public sealed class LatticeViewFactoryDeleteRetryTests
{
    private const string ViewName = "orders-by-status";

    [Test]
    public async Task DeleteAsync_reissues_decommission_after_a_timeout_and_completes()
    {
        using var harness = new Harness();
        harness.Maintainer.DecommissionAsync(Arg.Any<CancellationToken>()).Returns(
            _ => Task.FromException(new TimeoutException("queued behind a heal")),
            _ => Task.CompletedTask);

        await harness.Factory.DeleteAsync(ViewName);

        await harness.Maintainer.Received(2).CancelMaintenanceForDecommissionAsync();
        await harness.Maintainer.Received(2).DecommissionAsync(Arg.Any<CancellationToken>());
        await harness.Registry.Received(1).UnregisterAsync(ViewName);
        Assert.That(harness.Catalog.TryGet(ViewName), Is.Null);
    }

    [Test]
    public async Task DeleteAsync_rethrows_timeout_after_the_bounded_attempts_and_keeps_the_view()
    {
        using var harness = new Harness();
        harness.Maintainer.DecommissionAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("still stuck"));

        Assert.ThrowsAsync<TimeoutException>(() => harness.Factory.DeleteAsync(ViewName));

        await harness.Maintainer.Received(LatticeViewFactory.DecommissionAttempts)
            .DecommissionAsync(Arg.Any<CancellationToken>());
        await harness.Registry.DidNotReceive().UnregisterAsync(Arg.Any<string>());
        Assert.That(harness.Catalog.TryGet(ViewName), Is.Not.Null);
    }

    [Test]
    public async Task DeleteAsync_does_not_retry_a_timeout_once_the_caller_cancelled()
    {
        using var harness = new Harness();
        using var cts = new CancellationTokenSource();
        harness.Maintainer.DecommissionAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            cts.Cancel();
            return Task.FromException(new TimeoutException("timed out as the caller left"));
        });

        Assert.ThrowsAsync<TimeoutException>(() => harness.Factory.DeleteAsync(ViewName, cts.Token));

        await harness.Maintainer.Received(1).DecommissionAsync(Arg.Any<CancellationToken>());
        await harness.Registry.DidNotReceive().UnregisterAsync(Arg.Any<string>());
    }

    [Test]
    public async Task DeleteAsync_propagates_caller_cancellation_without_retry()
    {
        using var harness = new Harness();
        using var cts = new CancellationTokenSource();
        harness.Maintainer.DecommissionAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            cts.Cancel();
            return Task.FromException(new OperationCanceledException(cts.Token));
        });

        Assert.CatchAsync<OperationCanceledException>(() => harness.Factory.DeleteAsync(ViewName, cts.Token));

        await harness.Maintainer.Received(1).DecommissionAsync(Arg.Any<CancellationToken>());
        await harness.Registry.DidNotReceive().UnregisterAsync(Arg.Any<string>());
    }

    private sealed class Harness : IDisposable
    {
        private readonly ServiceProvider _services;

        public Harness()
        {
            Registry = Substitute.For<IViewRegistryGrain>();
            Maintainer = Substitute.For<IViewMaintainerGrain>();
            var grains = Substitute.For<IGrainFactory>();
            grains.GetGrain<IViewRegistryGrain>(IViewRegistryGrain.SingletonKey).Returns(Registry);
            grains.GetGrain<IViewMaintainerGrain>(ViewName).Returns(Maintainer);
            _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
            var options = Substitute.For<IOptionsMonitor<LatticeViewOptions>>();
            options.Get(Arg.Any<string>()).Returns(new LatticeViewOptions());
            Catalog = new ViewCatalog();
            var projection = Substitute.For<ILatticeViewProjection>();
            projection.ProjectionVersion.Returns("v1");
            Catalog.Register(new ViewRegistration(ViewName, "factory-orders", projection));
            Factory = new LatticeViewFactory(grains, Catalog, [],
                Substitute.For<ILatticeReplicationContext>(), options, _services,
                new RuntimeViewProjectionProviderCatalog([]),
                new PredicateRuntimeViewProjectionCodec(_services.GetRequiredService<Serializer<LatticePredicateNode>>()),
                NullLogger<LatticeViewFactory>.Instance);
        }

        public IViewRegistryGrain Registry { get; }

        public IViewMaintainerGrain Maintainer { get; }

        public ViewCatalog Catalog { get; }

        public LatticeViewFactory Factory { get; }

        public void Dispose() => _services.Dispose();
    }
}
