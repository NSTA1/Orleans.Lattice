using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Watches the cluster while the silos are replaced: which versions are up, whether the WAL is being
/// trimmed, and whether the placements that make a mixed cluster risky came about. A silo's version
/// is its name up to <c>-s</c>.
/// </summary>
internal sealed class OracleObserver(IGrainFactory grains, OracleTrees trees, string oldestVersion)
{
    private static readonly TimeSpan Every = TimeSpan.FromSeconds(3);

    private readonly Dictionary<string, long> _floors = new(StringComparer.Ordinal);
    private readonly HashSet<GrainId> _leaves = [];
    private readonly HashSet<string> _walkedShards = new(StringComparer.Ordinal);
    private Period? _period;
    private bool _fenceWasNewWithOpenRange;

    /// <summary>One stretch of time with the same set of versions up.</summary>
    internal sealed record Period(string Versions, DateTime Started)
    {
        public int FloorMoves { get; set; }

        public HashSet<string> PartitionsMoved { get; } = new(StringComparer.Ordinal);

        public bool IsMixed => Versions.Contains('+', StringComparison.Ordinal);
    }

    /// <summary>Every period so far, oldest first.</summary>
    public List<Period> Periods { get; } = [];

    /// <summary>Times the oldest version took over the range-delete fence from a newer one that had a range open.</summary>
    public int FenceTakeoversByOldest { get; private set; }

    /// <summary>Splits seen whose new leaf is on a newer silo and whose donor, or shard root, is on the oldest version.</summary>
    public int SplitsAcrossVersions { get; private set; }

    /// <summary>Samples that failed. A split seen only in one of them is not counted.</summary>
    public int SkippedSamples { get; private set; }

    /// <summary>Samples until <paramref name="stop"/>. A sample that fails is skipped: silos are going down on purpose.</summary>
    public async Task RunAsync(CancellationToken stop)
    {
        for (var sample = 0; !stop.IsCancellationRequested; sample++)
        {
            try
            {
                await SampleAsync(walkLeaves: sample % 5 == 0).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                SkippedSamples++;
                Console.WriteLine($"[oracle] observer sample skipped: {ex.GetType().Name}");
            }

            await Task.Delay(Every, CancellationToken.None).ConfigureAwait(false);
        }
    }

    private async Task SampleAsync(bool walkLeaves)
    {
        var management = grains.GetGrain<IManagementGrain>(0);
        var names = (await management.GetDetailedHosts(onlyActive: true).ConfigureAwait(false)).ToDictionary(static h => h.SiloAddress, static h => h.SiloName);
        var versions = string.Join('+', names.Values.Select(VersionOf).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal));
        if (_period?.Versions != versions)
        {
            _period = new Period(versions, DateTime.UtcNow);
            Periods.Add(_period);
            Console.WriteLine($"[oracle] versions={versions} silos={string.Join(',', names.Values.Order(StringComparer.Ordinal))}");
        }

        var routing = await grains.GetGrain<ILattice>(trees.First).GetRoutingAsync(forceRefresh: true).ConfigureAwait(false);
        for (var partition = 0; partition < LatticeOptions.DefaultWalPartitions; partition++)
        {
            var key = $"{routing.PhysicalTreeId}/{partition}";
            var floor = await grains.GetGrain<IWalShardGrain>(key).GetResumeFloorAsync(CancellationToken.None).ConfigureAwait(false);
            if (_floors.TryGetValue(key, out var last) && floor > last)
            {
                _period.FloorMoves++;
                if (_period.IsMixed && _period.FloorMoves == 1)
                {
                    // The runner waits for this line.
                    Console.WriteLine($"[oracle] trimmed while mixed: {key} from {last} to {floor}");
                }

                _period.PartitionsMoved.Add(key);
            }

            _floors[key] = floor;
        }

        async Task<string?> SiloOfAsync(IAddressable grain) =>
            await management.GetActivationAddress(grain).ConfigureAwait(false) is { } address ? names.GetValueOrDefault(address) : null;

        var shards = routing.Map.GetPhysicalShardIndices().ToDictionary(static i => i, i => grains.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{i}"));
        var open = 0;
        foreach (var shard in shards.Values)
        {
            open += (await shard.GetHandOffMarkerAsync().ConfigureAwait(false)).Open.Count;
        }

        if (await SiloOfAsync(grains.GetGrain<ITreeRangeDeleteFenceGrain>(routing.PhysicalTreeId)).ConfigureAwait(false) is { } fence)
        {
            Console.WriteLine($"[oracle] fence silo={fence} openHandOffs={open}");
            if (VersionOf(fence) == oldestVersion)
            {
                FenceTakeoversByOldest += _fenceWasNewWithOpenRange ? 1 : 0;
                _fenceWasNewWithOpenRange = false;
            }
            else
            {
                _fenceWasNewWithOpenRange = open > 0;
            }
        }

        if (!walkLeaves)
        {
            return;
        }

        foreach (var (index, shard) in shards)
        {
            // The leaves of a shard's first walk were not all born of a split: a resize or an
            // adaptive split copies them in.
            var isFirstWalk = _walkedShards.Add($"{routing.PhysicalTreeId}/{index}");
            GrainId? donor = null;
            for (var next = await shard.GetLeftmostLeafIdAsync().ConfigureAwait(false); next is { } leaf;)
            {
                if (_leaves.Add(leaf) && !isFirstWalk && donor is { } previous && _period.IsMixed
                    && await SiloOfAsync(grains.GetGrain<IBPlusLeafGrain>(leaf)).ConfigureAwait(false) is { } born && VersionOf(born) != oldestVersion)
                {
                    var donorSilo = await SiloOfAsync(grains.GetGrain<IBPlusLeafGrain>(previous)).ConfigureAwait(false);
                    var rootSilo = await SiloOfAsync(shard).ConfigureAwait(false);
                    if ((donorSilo is not null && VersionOf(donorSilo) == oldestVersion) || (rootSilo is not null && VersionOf(rootSilo) == oldestVersion))
                    {
                        SplitsAcrossVersions++;
                    }
                }

                donor = leaf;
                next = await grains.GetGrain<IBPlusLeafGrain>(leaf).GetNextSiblingAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>The version a silo of this name runs.</summary>
    internal static string VersionOf(string siloName) =>
        siloName.LastIndexOf("-s", StringComparison.Ordinal) is > 0 and var at ? siloName[..at] : siloName;
}
