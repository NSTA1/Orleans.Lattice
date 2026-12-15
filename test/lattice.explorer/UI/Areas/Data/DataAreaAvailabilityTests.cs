using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using NSubstitute;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.UI.Areas.Data;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Navigation.Address;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>Availability before connection, after a cached load, and without an optional connection.</summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class DataAreaAvailabilityTests : DataTestContext
{
    [TestCase(LatticeConnectionState.Disconnected, false, "Connect to a cluster to browse its data.")]
    [TestCase(LatticeConnectionState.Faulted, true, "Sign in to browse this cluster's data.")]
    public async Task GetAvailability_disconnected_before_load_explains_the_required_action(
        LatticeConnectionState state, bool requiresAuthentication, string reason)
    {
        RegisterConnection(state, requiresAuthentication);
        Client.WithTree("orders");

        var result = await Area.GetAvailabilityAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(result.Kind, Is.EqualTo(AreaAvailabilityKind.Unavailable));
            Assert.That(result.Reason, Is.EqualTo(reason));
            Assert.That(Client.Calls, Is.Empty, "an unconfigured or refused connection must not trigger a probe");
            Assert.That(Services.GetRequiredService<DataDirectory>().Loaded, Is.Null);
        });
    }

    [Test]
    public async Task GetAvailability_degraded_connection_before_load_probes_the_catalogue()
    {
        RegisterConnection(LatticeConnectionState.Faulted);
        Client.WithTree("orders");

        var result = await Area.GetAvailabilityAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(result, Is.EqualTo(AreaAvailability.Visible), "a slow cluster is not an unconnected one");
            Assert.That(Client.Calls, Does.Contain(nameof(ILatticeStateClient.ListTreesAsync)));
        });
    }

    [Test]
    public async Task GetAvailability_degraded_connection_whose_probe_times_out_is_unchecked()
    {
        RegisterConnection(LatticeConnectionState.Faulted);
        Client.Fault = call => call == nameof(ILatticeStateClient.ListTreesAsync)
            ? new TimeoutException("The state API did not respond in time.")
            : null;

        var result = await Area.GetAvailabilityAsync(CancellationToken.None);

        Assert.That(result, Is.EqualTo(AreaAvailability.Unchecked));
    }

    [Test]
    public void OpensWhileUncheckedAt_opens_the_directory_and_a_tree_workspace()
    {
        Assert.Multiple(() =>
        {
            Assert.That(Area.OpensWhileUncheckedAt(ExplorerAddress.ForArea(DataArea.AreaKey)), Is.True);
            Assert.That(Area.OpensWhileUncheckedAt(ExplorerAddress.ForTree(DataArea.AreaKey, "orders")), Is.True);
            Assert.That(() => Area.OpensWhileUncheckedAt(null!), Throws.ArgumentNullException);
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task GetAvailability_disconnected_after_load_keeps_the_cached_directory_visible(bool requiresAuthentication)
    {
        RegisterConnection(LatticeConnectionState.Faulted, requiresAuthentication);
        Client.WithTree("orders");
        var directory = Services.GetRequiredService<DataDirectory>();
        var loaded = await directory.LoadAsync();
        var calls = Client.Calls.Count;

        var result = await Area.GetAvailabilityAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(loaded.Select(entry => entry.LogicalId), Is.EqualTo(new[] { "orders" }));
            Assert.That(result, Is.EqualTo(AreaAvailability.Visible));
            Assert.That(directory.Loaded, Is.SameAs(loaded));
            Assert.That(Client.Calls, Has.Count.EqualTo(calls));
        });
    }

    [TestCase(LatticeConnectionState.Connected)]
    [TestCase(LatticeConnectionState.Reconnecting)]
    public async Task GetAvailability_usable_connection_probes_the_catalogue(LatticeConnectionState state)
    {
        RegisterConnection(state);
        Client.WithTree("orders");

        Assert.That(await Area.GetAvailabilityAsync(CancellationToken.None), Is.EqualTo(AreaAvailability.Visible));
        Assert.That(Client.Calls, Does.Contain(nameof(ILatticeStateClient.ListTreesAsync)));
    }

    [Test]
    public async Task GetAvailability_unresolvable_optional_connection_still_uses_the_registered_reader()
    {
        Services.RemoveAll<ILatticeStateConnection>();
        Services.AddScoped<ILatticeStateConnection>(provider =>
            provider.GetRequiredKeyedService<ILatticeStateConnection>("not-registered"));
        Client.WithTree("orders");

        var result = await Area.GetAvailabilityAsync(CancellationToken.None);

        Assert.That(result, Is.EqualTo(AreaAvailability.Visible));
        Assert.That(Client.Calls, Does.Contain(nameof(ILatticeStateClient.ListTreesAsync)));
    }

    private void RegisterConnection(LatticeConnectionState state, bool requiresAuthentication = false)
    {
        var connection = Substitute.For<ILatticeStateConnection>();
        connection.Status.Returns(new LatticeConnectionStatus(state, null, "Not shown to the caller.", requiresAuthentication));
        Services.AddSingleton(connection);
    }
}
