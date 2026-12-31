using System.Collections.Immutable;
using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Metadata;
using Orleans.Runtime;
using Orleans.Serialization;
using Orleans.Serialization.TypeSystem;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The routed incarnation capability gate (issue #6903): open only while every active
/// silo advertises <see cref="IRoutedIncarnationCapable"/>, so a shard root of a tree
/// re-created after a purge refuses an unstamped routed call only once every router
/// stamps; and not ratcheted - it closes again when a silo running an older build
/// joins, and reopens once it leaves.
/// </summary>
[TestFixture]
public sealed class ClusterManifestRoutedIncarnationGateTests
{
    private static readonly SiloAddress SiloA = SiloAddress.New(new IPEndPoint(IPAddress.Loopback, 11111), 1);
    private static readonly SiloAddress SiloB = SiloAddress.New(new IPEndPoint(IPAddress.Loopback, 11112), 1);
    private static readonly SiloAddress OldSilo = SiloAddress.New(new IPEndPoint(IPAddress.Loopback, 11113), 1);

    private static GrainInterfaceTypeResolver Resolver()
    {
        var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        return new GrainInterfaceTypeResolver(
            Array.Empty<IGrainInterfaceTypeProvider>(),
            services.GetRequiredService<TypeConverter>());
    }

    private static ClusterManifest Cluster(int version, params (SiloAddress Silo, GrainInterfaceType[] Markers)[] silos) => new(
        new MajorMinorVersion(1, version),
        silos.ToImmutableDictionary(
            s => s.Silo,
            s => new GrainManifest(
                ImmutableDictionary<GrainType, GrainProperties>.Empty,
                s.Markers.ToImmutableDictionary(
                    m => m,
                    _ => new GrainInterfaceProperties(ImmutableDictionary.Create<string, string>(StringComparer.Ordinal))))));

    private static ClusterMembershipSnapshot Members(int version, params (SiloAddress Silo, SiloStatus Status)[] members) => new(
        members.ToImmutableDictionary(m => m.Silo, m => new ClusterMember(m.Silo, m.Status, m.Silo.ToString())),
        new MembershipVersion(version));

    [Test]
    public void Opens_only_while_every_active_silo_advertises_the_marker_and_closes_again_when_an_older_silo_joins()
    {
        var resolver = Resolver();
        var marker = resolver.GetGrainInterfaceType(typeof(IRoutedIncarnationCapable));
        var manifests = Substitute.For<IClusterManifestProvider>();
        var membership = Substitute.For<IClusterMembershipService>();
        var gate = new ClusterManifestRoutedIncarnationGate(
            manifests, membership, resolver, NullLogger<ClusterManifestRoutedIncarnationGate>.Instance);

        manifests.Current.Returns(Cluster(1, (SiloA, [marker]), (SiloB, [marker])));
        membership.CurrentSnapshot.Returns(Members(1, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active)));
        var allCapable = gate.IsOpen;

        // An older build joins: it advertises no marker, and its routers send no stamp.
        manifests.Current.Returns(Cluster(2, (SiloA, [marker]), (SiloB, [marker]), (OldSilo, [])));
        membership.CurrentSnapshot.Returns(Members(2, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active), (OldSilo, SiloStatus.Active)));
        var withOldSilo = gate.IsOpen;

        membership.CurrentSnapshot.Returns(Members(3, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active), (OldSilo, SiloStatus.Dead)));
        var afterItLeft = gate.IsOpen;

        Assert.Multiple(() =>
        {
            Assert.That(allCapable, Is.True);
            Assert.That(withOldSilo, Is.False, "an older silo's routers cannot stamp, so unstamped calls stay admitted");
            Assert.That(afterItLeft, Is.True, "the gate reopens by itself once the older silo has left");
        });
    }

    /// <summary>
    /// A silo that shuts down leaves the manifest at once and works on until it has stopped. One of this build is known by what it advertised before, an older one counts to its end (issue #7131).
    /// </summary>
    [Test]
    public void An_older_silo_may_run_until_it_has_stopped([Values(SiloStatus.ShuttingDown, SiloStatus.Stopping)] SiloStatus stops, [Values] bool isOlder, [Values] bool wasSeen)
    {
        var resolver = Resolver();
        var marker = resolver.GetGrainInterfaceType(typeof(IRoutedIncarnationCapable));
        var manifests = Substitute.For<IClusterManifestProvider>();
        var membership = Substitute.For<IClusterMembershipService>();
        var gate = new ClusterManifestRoutedIncarnationGate(
            manifests, membership, resolver, NullLogger<ClusterManifestRoutedIncarnationGate>.Instance);
        manifests.Current.Returns(Cluster(1, (SiloA, [marker]), (SiloB, isOlder ? [] : [marker])));
        membership.CurrentSnapshot.Returns(Members(1, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active)));
        var active = wasSeen ? gate.MayRunOlderSilo : isOlder;

        manifests.Current.Returns(Cluster(2, (SiloA, [marker])));
        membership.CurrentSnapshot.Returns(Members(2, (SiloA, SiloStatus.Active), (SiloB, stops)));
        var stopping = (gate.IsOpen, gate.MayRunOlderSilo);
        membership.CurrentSnapshot.Returns(Members(3, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Dead)));
        var dead = gate.MayRunOlderSilo;

        Assert.That((active, stopping, dead), Is.EqualTo((isOlder, (true, isOlder || !wasSeen), false)));
    }

    [Test]
    public void Stays_closed_while_an_active_silo_manifest_has_not_arrived()
    {
        var resolver = Resolver();
        var marker = resolver.GetGrainInterfaceType(typeof(IRoutedIncarnationCapable));
        var manifests = Substitute.For<IClusterManifestProvider>();
        var membership = Substitute.For<IClusterMembershipService>();
        var gate = new ClusterManifestRoutedIncarnationGate(
            manifests, membership, resolver, NullLogger<ClusterManifestRoutedIncarnationGate>.Instance);
        manifests.Current.Returns(Cluster(1, (SiloA, [marker])));
        membership.CurrentSnapshot.Returns(Members(1, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active)));

        Assert.That(gate.IsOpen, Is.False, "a member whose manifest has not arrived counts as not capable");
    }

    [Test]
    public void Does_not_open_on_silos_that_advertise_only_the_append_fence_capability()
    {
        // The two capabilities ship in different builds; a silo that fences WAL appends
        // may still route without stamping the incarnation.
        var resolver = Resolver();
        var fence = resolver.GetGrainInterfaceType(typeof(IWalAppendFenceCapable));
        var manifests = Substitute.For<IClusterManifestProvider>();
        var membership = Substitute.For<IClusterMembershipService>();
        var gate = new ClusterManifestRoutedIncarnationGate(
            manifests, membership, resolver, NullLogger<ClusterManifestRoutedIncarnationGate>.Instance);
        manifests.Current.Returns(Cluster(1, (SiloA, [fence]), (SiloB, [fence])));
        membership.CurrentSnapshot.Returns(Members(1, (SiloA, SiloStatus.Active), (SiloB, SiloStatus.Active)));

        Assert.That(gate.IsOpen, Is.False);
    }
}
