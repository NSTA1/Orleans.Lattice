using Microsoft.Extensions.Logging;
using Orleans.Metadata;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Default <see cref="IRoutedIncarnationGate"/> (issue #6903): open while every
/// <see cref="SiloStatus.Active"/> member of the current membership snapshot has a grain
/// manifest that advertises <see cref="IRoutedIncarnationCapable"/>. A member whose
/// manifest has not reached this silo yet counts as not capable, so the gate fails
/// closed - unstamped routed calls are admitted - during a rolling upgrade. The verdict
/// is cached against the manifest and membership versions and published as one
/// immutable snapshot, as <see cref="ClusterManifestWalAppendFenceGate"/> does, whose
/// verdict function it shares.
/// </summary>
internal sealed class ClusterManifestRoutedIncarnationGate : IRoutedIncarnationGate
{
    private readonly IClusterManifestProvider _manifests;
    private readonly IClusterMembershipService _membership;
    private readonly ILogger<ClusterManifestRoutedIncarnationGate> _logger;
    private readonly GrainInterfaceType _marker;
    private readonly object _gate = new();
    private volatile Verdict? _verdict;

    /// <summary>Initialises the gate over the silo's manifest and membership views.</summary>
    public ClusterManifestRoutedIncarnationGate(
        IClusterManifestProvider manifests,
        IClusterMembershipService membership,
        GrainInterfaceTypeResolver interfaceTypes,
        ILogger<ClusterManifestRoutedIncarnationGate> logger)
    {
        ArgumentNullException.ThrowIfNull(manifests);
        ArgumentNullException.ThrowIfNull(membership);
        ArgumentNullException.ThrowIfNull(interfaceTypes);
        ArgumentNullException.ThrowIfNull(logger);
        _manifests = manifests;
        _membership = membership;
        _logger = logger;
        _marker = interfaceTypes.GetGrainInterfaceType(typeof(IRoutedIncarnationCapable));
    }

    /// <inheritdoc />
    public bool IsOpen => Current().Open;

    /// <inheritdoc />
    public bool MayRunOlderSilo => Current().MayRunOlderSilo;

    private Verdict Current()
    {
        var manifest = _manifests.Current;
        var snapshot = _membership.CurrentSnapshot;
        var cached = _verdict;
        if (cached is not null && cached.Matches(manifest.Version, snapshot.Version))
        {
            return cached;
        }

        lock (_gate)
        {
            var previous = _verdict;
            if (previous is not null && previous.Matches(manifest.Version, snapshot.Version))
            {
                return previous;
            }

            var open = ClusterManifestWalClockFloorGate.Evaluate(manifest, snapshot, _marker);
            if (previous is null || open != previous.Open)
            {
                if (open)
                {
                    _logger.LogInformation("Routed incarnation gate is open: every active silo stamps the incarnation of a re-created tree");
                }
                else
                {
                    _logger.LogInformation(
                        "Routed incarnation gate is closed: not every active silo advertises {Marker}; shard roots admit unstamped routed calls until it does",
                        nameof(IRoutedIncarnationCapable));
                }
            }

            // A silo that stops leaves the manifest first, so what it advertised has to be kept until it is gone.
            var capable = snapshot.Members.Keys
                .Where(silo => manifest.Silos.TryGetValue(silo, out var hosted) ? hosted.Interfaces.ContainsKey(_marker) : previous?.Capable.Contains(silo) == true).ToHashSet();
            var mayRunOlder = !open || snapshot.Members.Values.Any(member => member.Status is SiloStatus.ShuttingDown or SiloStatus.Stopping && !capable.Contains(member.SiloAddress));
            return _verdict = new Verdict(manifest.Version, snapshot.Version, open, mayRunOlder, capable);
        }
    }

    /// <summary>The verdict for one pair of manifest and membership versions; immutable.</summary>
    private sealed class Verdict(MajorMinorVersion manifestVersion, MembershipVersion membershipVersion, bool open, bool mayRunOlderSilo, HashSet<SiloAddress> capable)
    {
        public bool Open { get; } = open;

        public bool MayRunOlderSilo { get; } = mayRunOlderSilo;

        public HashSet<SiloAddress> Capable { get; } = capable;

        public bool Matches(MajorMinorVersion manifest, MembershipVersion membership) =>
            manifest == manifestVersion && membership == membershipVersion;
    }
}
