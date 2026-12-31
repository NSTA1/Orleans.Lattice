using System.Collections.Immutable;
using System.Net;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Metadata;
using Orleans.Runtime;
using Orleans.Serialization;
using Orleans.Serialization.TypeSystem;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Packed batches are written only while every silo of the cluster reads them (epic #7131).
/// </summary>
[TestFixture]
public sealed class PackedWalBatchGateTests
{
    private static readonly SiloAddress SiloA = Silo(1);
    private static readonly SiloAddress SiloB = Silo(2);

    private ServiceProvider _services = null!;
    private IClusterManifestProvider _manifests = null!;
    private IClusterMembershipService _membership = null!;
    private GrainInterfaceType _marker;

    [SetUp]
    public void SetUp()
    {
        _manifests = Substitute.For<IClusterManifestProvider>();
        _membership = Substitute.For<IClusterMembershipService>();
        _services = new ServiceCollection()
            .AddSerializer()
            .AddSingleton(_manifests)
            .AddSingleton(_membership)
            .AddSingleton(sp => new GrainInterfaceTypeResolver([], sp.GetRequiredService<TypeConverter>()))
            .BuildServiceProvider();
        _marker = _services.GetRequiredService<GrainInterfaceTypeResolver>().GetGrainInterfaceType(typeof(IPackedWalBatchSupportGrain));
    }

    [TearDown]
    public void TearDown() => _services.Dispose();

    [Test]
    public void It_is_closed_until_it_knows_the_cluster()
    {
        See((SiloA, true));
        var gate = new PackedWalBatchGate();
        Assert.That(gate.IsOpen, Is.False);
        using var bare = new ServiceCollection().BuildServiceProvider();
        gate.Bind(bare);
        Assert.That(gate.IsOpen, Is.False, "services without a cluster");
        gate.Bind(_services);
        Assert.That(gate.IsOpen, Is.True);
    }

    [Test]
    public void It_closes_while_a_silo_of_an_older_build_is_there()
    {
        var gate = Bound();
        See((SiloA, true));
        Assert.That(gate.IsOpen, Is.True);
        See((SiloA, true), (SiloB, false));
        Assert.That(gate.IsOpen, Is.False, "the older silo is in the manifest");
        See((SiloA, true));
        Assert.That(gate.IsOpen, Is.True, "it has left");
    }

    [Test]
    public void It_closes_while_an_active_silo_is_missing_from_the_manifest()
    {
        var gate = Bound();
        See((SiloA, true));
        Assert.That(gate.IsOpen, Is.True);
        _membership.CurrentSnapshot.Returns(Members((SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active)));
        Assert.That(gate.IsOpen, Is.False);
        _membership.CurrentSnapshot.Returns(Members((SiloA, SiloStatus.Active), (SiloB, SiloStatus.Dead)));
        Assert.That(gate.IsOpen, Is.True, "a dead silo reads nothing");
    }

    /// <summary>It is out of the manifest at once then, but reads and writes the log until it has stopped.</summary>
    [TestCase(SiloStatus.ShuttingDown)]
    [TestCase(SiloStatus.Stopping)]
    public void It_stays_closed_until_a_silo_of_an_older_build_has_stopped(SiloStatus leaving)
    {
        var gate = Bound();
        See((SiloA, true), (SiloB, false));
        Assert.That(gate.IsOpen, Is.False);
        See((SiloA, true));
        _membership.CurrentSnapshot.Returns(Members((SiloA, SiloStatus.Active), (SiloB, leaving)));
        Assert.That(gate.IsOpen, Is.False, "it is still running");
        _membership.CurrentSnapshot.Returns(Members((SiloA, SiloStatus.Active), (SiloB, SiloStatus.Dead)));
        Assert.That(gate.IsOpen, Is.True, "it has stopped");
    }

    [Test]
    public void It_stays_open_while_a_silo_that_reads_packed_batches_leaves()
    {
        var gate = Bound();
        See((SiloA, true), (SiloB, true));
        Assert.That(gate.IsOpen, Is.True);
        foreach (var leaving in new[] { SiloStatus.ShuttingDown, SiloStatus.Stopping, SiloStatus.Dead })
        {
            See((SiloA, true));
            _membership.CurrentSnapshot.Returns(Members((SiloA, SiloStatus.Active), (SiloB, leaving)));
            Assert.That(gate.IsOpen, Is.True, $"{leaving}");
        }
    }

    [Test]
    public void It_is_closed_while_no_silo_is_known()
    {
        var gate = Bound();
        See();
        Assert.That(gate.IsOpen, Is.False);
    }

    private PackedWalBatchGate Bound()
    {
        var gate = new PackedWalBatchGate();
        gate.Bind(_services);
        return gate;
    }

    private void See(params (SiloAddress Silo, bool Reads)[] silos)
    {
        var none = ImmutableDictionary<GrainInterfaceType, GrainInterfaceProperties>.Empty;
        var reads = none.Add(_marker, new GrainInterfaceProperties(ImmutableDictionary.Create<string, string>(StringComparer.Ordinal)));
        var manifest = new ClusterManifest(
            new MajorMinorVersion(1, 1),
            silos.ToImmutableDictionary(
                s => s.Silo,
                s => new GrainManifest(ImmutableDictionary<GrainType, GrainProperties>.Empty, s.Reads ? reads : none)));
        _manifests.Current.Returns(manifest);
        _membership.CurrentSnapshot.Returns(Members([.. silos.Select(s => (s.Silo, SiloStatus.Active))]));
    }

    private static ClusterMembershipSnapshot Members(params (SiloAddress Silo, SiloStatus Status)[] members) => new(
        members.ToImmutableDictionary(m => m.Silo, m => new ClusterMember(m.Silo, m.Status, m.Silo.ToString())),
        new MembershipVersion(1));

    private static SiloAddress Silo(int n) => SiloAddress.New(new IPEndPoint(IPAddress.Loopback, 11110 + n), 1);
}
