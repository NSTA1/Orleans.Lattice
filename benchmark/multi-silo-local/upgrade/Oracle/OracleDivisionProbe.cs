using System.Globalization;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Divides the leaves of a small tree of its own for as long as two versions are up. The workload's
/// divisions cannot be relied on to cross versions, or to be seen while the cluster is loaded. This
/// counts one only when the same silos were up before and after it, so where it ran is certain.
/// </summary>
internal sealed class OracleDivisionProbe(IGrainFactory grains, string tree, string oldestVersion)
{
    /// <summary>Enough divisions across versions; more would only add load.</summary>
    private const int Wanted = 5;
    private const int BatchSize = 100;

    private readonly HashSet<string> _acknowledged = new(StringComparer.Ordinal);
    private int _next;

    /// <summary>Divisions whose new leaf was on a newer version and whose donor, or shard root, was on the oldest.</summary>
    public int AcrossVersions { get; private set; }

    /// <summary>Divisions seen while two versions were up, wherever they ran.</summary>
    public int Divisions { get; private set; }

    /// <summary>Rounds that proved nothing: a call failed, or the silos changed.</summary>
    public int Unproven { get; private set; }

    /// <summary>Runs until <paramref name="stop"/>, or until enough divisions were seen.</summary>
    public async Task RunAsync(CancellationToken stop)
    {
        while (!stop.IsCancellationRequested && AcrossVersions < Wanted)
        {
            try
            {
                await RoundAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                Unproven++;
            }

            await Task.Delay(TimeSpan.FromSeconds(1), CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>The acknowledged keys that the tree does not return.</summary>
    public async Task<IReadOnlyList<string>> MissingAsync()
    {
        var missing = new List<string>();
        foreach (var chunk in _acknowledged.Order(StringComparer.Ordinal).Chunk(64))
        {
            var found = await grains.GetGrain<ILattice>(tree).GetManyAsync([.. chunk]).ConfigureAwait(false);
            missing.AddRange(chunk.Where(key => !found.TryGetValue(key, out var value) || Encoding.UTF8.GetString(value) != key));
        }

        return missing;
    }

    /// <summary>How many keys were acknowledged.</summary>
    public int Acknowledged => _acknowledged.Count;

    private async Task RoundAsync()
    {
        var management = grains.GetGrain<IManagementGrain>(0);
        var before = await SilosAsync(management).ConfigureAwait(false);
        if (before.Values.Select(OracleObserver.VersionOf).Distinct(StringComparer.Ordinal).Count() < 2)
        {
            return;
        }

        var root = grains.GetGrain<IShardRootGrain>($"{tree}/0");
        var known = (await WalkAsync(root).ConfigureAwait(false)).ToHashSet();
        var keys = Enumerable.Range(_next, BatchSize).Select(static i => i.ToString("d8", CultureInfo.InvariantCulture)).ToList();
        _next += BatchSize;
        await grains.GetGrain<ILattice>(tree).SetManyAsync([.. keys.Select(static key => new KeyValuePair<string, byte[]>(key, Encoding.UTF8.GetBytes(key)))]).ConfigureAwait(false);
        _acknowledged.UnionWith(keys);

        var leaves = await WalkAsync(root).ConfigureAwait(false);
        var places = new Dictionary<GrainId, string?>();
        foreach (var leaf in leaves)
        {
            places[leaf] = await PlaceAsync(grains.GetGrain<IBPlusLeafGrain>(leaf)).ConfigureAwait(false);
        }

        var rootPlace = await PlaceAsync(root).ConfigureAwait(false);
        var after = await SilosAsync(management).ConfigureAwait(false);
        if (known.Count == 0 || !before.OrderBy(static s => s.Value, StringComparer.Ordinal).SequenceEqual(after.OrderBy(static s => s.Value, StringComparer.Ordinal)))
        {
            Unproven++;
            return;
        }

        foreach (var (born, donor) in Born(known, leaves))
        {
            Divisions++;
            if (IsAcrossVersions(places[born], places[donor], rootPlace, oldestVersion))
            {
                AcrossVersions++;
                Console.WriteLine($"[oracle] division across versions at={DateTime.UtcNow:HH:mm:ss} new={born} on={places[born]} donor={donor} on={places[donor]} root on={rootPlace}");
            }
        }

        async Task<string?> PlaceAsync(IAddressable grain) =>
            await management.GetActivationAddress(grain).ConfigureAwait(false) is { } address ? before.GetValueOrDefault(address) : null;
    }

    /// <summary>The leaves that were not there before, each with the leaf to its left, which divided.</summary>
    internal static IEnumerable<(GrainId Born, GrainId Donor)> Born(IReadOnlySet<GrainId> known, IReadOnlyList<GrainId> leaves) =>
        leaves.Zip(leaves.Skip(1)).Where(pair => !known.Contains(pair.Second)).Select(static pair => (pair.Second, pair.First));

    /// <summary>Whether a division ran across versions. A grain whose silo is not known proves nothing.</summary>
    internal static bool IsAcrossVersions(string? born, string? donor, string? root, string oldest) =>
        born is not null && OracleObserver.VersionOf(born) != oldest
        && ((donor is not null && OracleObserver.VersionOf(donor) == oldest) || (root is not null && OracleObserver.VersionOf(root) == oldest));

    private static async Task<Dictionary<SiloAddress, string>> SilosAsync(IManagementGrain management) =>
        (await management.GetDetailedHosts(onlyActive: true).ConfigureAwait(false)).ToDictionary(static h => h.SiloAddress, static h => h.SiloName);

    private async Task<List<GrainId>> WalkAsync(IShardRootGrain root)
    {
        var leaves = new List<GrainId>();
        for (var next = await root.GetLeftmostLeafIdAsync().ConfigureAwait(false); next is { } leaf;)
        {
            leaves.Add(leaf);
            next = await grains.GetGrain<IBPlusLeafGrain>(leaf).GetNextSiblingAsync().ConfigureAwait(false);
        }

        return leaves;
    }
}
