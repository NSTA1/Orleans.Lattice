using Microsoft.Extensions.DependencyInjection;
using Orleans.Metadata;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Whether a WAL reader may trust the trim watermark (issue #4621): every silo in
/// the current cluster manifest hosts <see cref="IWalTrimWatermarkSupportGrain"/>,
/// so every silo that can run a WAL garbage-collection pass trims through a
/// provider that persists the watermark first. Until then a reader treats every
/// jump in offsets as a trim, which can over-trigger recovery during a rolling
/// upgrade but never skips a trim silently.
/// </summary>
internal static class WalTrimWatermarkSupport
{
    /// <summary>Whether startup has not yet published a manifest for every active silo.</summary>
    public static bool IsManifestStartingUp(IServiceProvider? services)
    {
        var manifests = services?.GetService<IClusterManifestProvider>();
        if (manifests is null)
        {
            return false;
        }

        var manifest = manifests.Current;
        if (manifest.Silos.Count == 0)
        {
            return true;
        }

        var membership = services?.GetService<IClusterMembershipService>();
        if (membership is null)
        {
            return false;
        }

        foreach (var member in membership.CurrentSnapshot.Members.Values)
        {
            if (member.Status == SiloStatus.Active && !manifest.Silos.ContainsKey(member.SiloAddress))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// <see langword="true"/> when every silo in the current cluster manifest hosts
    /// <see cref="IWalTrimWatermarkSupportGrain"/>. A host without the Orleans
    /// runtime services (a bare unit-test activation) has no other silo and
    /// answers <see langword="true"/>.
    /// </summary>
    public static bool AllSilosMaintain(IServiceProvider? services) =>
        AllSilosHost(services, typeof(IWalTrimWatermarkSupportGrain));

    /// <summary>
    /// <see langword="true"/> when every silo in the current cluster manifest announces a trim to
    /// the partition before it trims (<see cref="IWalShardGrain.NoteTrimPendingAsync"/>), so that
    /// a watermark stays valid until one is announced. v10.6.0 does and v10.5.0 does not, but no
    /// interface tells the two apart. So this waits for <see cref="ILatticePreparedDispatchGrain"/>,
    /// which came with the release after them.
    /// </summary>
    public static bool AllSilosAnnounceTrims(IServiceProvider? services) =>
        AllSilosHost(services, typeof(ILatticePreparedDispatchGrain));

    private static bool AllSilosHost(IServiceProvider? services, Type grainInterface)
    {
        var manifests = services?.GetService<IClusterManifestProvider>();
        var interfaces = services?.GetService<GrainInterfaceTypeResolver>();
        if (manifests is null || interfaces is null)
        {
            return true;
        }

        var marker = interfaces.GetGrainInterfaceType(grainInterface);
        var silos = manifests.Current.Silos;
        if (silos.Count == 0)
        {
            return false;
        }

        foreach (var silo in silos.Values)
        {
            if (!silo.Interfaces.ContainsKey(marker))
            {
                return false;
            }
        }

        return true;
    }
}
