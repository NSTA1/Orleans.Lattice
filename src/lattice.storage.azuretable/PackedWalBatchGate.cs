using System.Collections.Immutable;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Metadata;
using Orleans.Runtime;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Whether a packed batch may be written (epic #7131): every silo in the cluster manifest hosts
/// <see cref="IPackedWalBatchSupportGrain"/>, and no active silo is missing from the manifest.
/// Closed until a log shard has told the provider about its cluster.
/// <para>
/// Every silo that can write a packed batch reads both forms, so two such silos may disagree
/// about the gate at any time. Only a silo of an older build is at risk, and it fails on a
/// packed row instead of reading past it: its row key does not parse there
/// (<see cref="AzureTableWalStorageProvider.BuildPackedManifestRowKey"/>).
/// </para>
/// </summary>
internal sealed class PackedWalBatchGate
{
    private sealed record Cluster(IClusterManifestProvider Manifests, GrainInterfaceTypeResolver Interfaces, IClusterMembershipService? Membership);

    private sealed record Verdict(ClusterManifest Manifest, ClusterMembershipSnapshot? Members, bool Open);

    private Cluster? _cluster;
    private Verdict? _verdict;

    /// <summary>Takes what the gate reads from <paramref name="services"/>, without keeping them.</summary>
    public void Bind(IServiceProvider services)
    {
        if (Volatile.Read(ref _cluster) is null
            && services.GetService<IClusterManifestProvider>() is { } manifests
            && services.GetService<GrainInterfaceTypeResolver>() is { } interfaces)
        {
            Volatile.Write(ref _cluster, new Cluster(manifests, interfaces, services.GetService<IClusterMembershipService>()));
        }
    }

    /// <summary>
    /// The answer for the cluster as this silo knows it now. Costs two reference comparisons
    /// while neither the manifest nor the membership has changed.
    /// </summary>
    public bool IsOpen
    {
        get
        {
            if (Volatile.Read(ref _cluster) is not { } cluster)
            {
                return false;
            }

            var manifest = cluster.Manifests.Current;
            var members = cluster.Membership?.CurrentSnapshot;
            var verdict = Volatile.Read(ref _verdict);
            if (verdict is null || !ReferenceEquals(verdict.Manifest, manifest) || !ReferenceEquals(verdict.Members, members))
            {
                verdict = new Verdict(manifest, members, Decide(manifest, members, cluster.Interfaces.GetGrainInterfaceType(typeof(IPackedWalBatchSupportGrain))));
                Volatile.Write(ref _verdict, verdict);
            }

            return verdict.Open;
        }
    }

    private static bool Decide(ClusterManifest manifest, ClusterMembershipSnapshot? members, GrainInterfaceType marker)
    {
        if (manifest.Silos.Count == 0)
        {
            return false;
        }

        foreach (var silo in manifest.Silos.Values)
        {
            if (!silo.Interfaces.ContainsKey(marker))
            {
                return false;
            }
        }

        foreach (var member in members?.Members ?? ImmutableDictionary<SiloAddress, ClusterMember>.Empty)
        {
            if (member.Value.Status == SiloStatus.Active && !manifest.Silos.ContainsKey(member.Key))
            {
                return false;
            }
        }

        return true;
    }
}
