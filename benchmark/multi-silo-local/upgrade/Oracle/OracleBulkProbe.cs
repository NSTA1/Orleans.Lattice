using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Runtime.Placement;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Bulk appends while two versions are up (#7090). Every pairing of the versions that hold the shard root
/// and the last leaf gets a small tree of its own with values that take the last leaf over its byte limit,
/// and one with small values. A placement hint puts the grains there, and the probe says where they were.
/// </summary>
internal sealed class OracleBulkProbe(IGrainFactory grains, string oldestVersion, Func<string, TreeRegistryEntry, Task> register)
{
    private const int Appends = 4;
    private const int AppendSize = 100;
    private const int Attempts = 20;

    private static readonly Pairing[] Pairings =
    [
        .. from root in new[] { "newer", "oldest" } from leaf in new[] { "newer", "oldest" } from values in new[] { "large", "small" } select new Pairing(root, leaf, values),
    ];

    private readonly Dictionary<Pairing, List<string>> _acknowledged = [];
    private readonly List<string> _notShown = [];

    /// <summary>Appends to every tree. Needs at least one silo of each version.</summary>
    public async Task AppendAsync()
    {
        foreach (var pairing in Pairings)
        {
            try
            {
                await AppendAsync(pairing).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // An append without an answer may be there or not, so the tree proves nothing any more.
                _acknowledged.Remove(pairing);
                _notShown.Add($"{pairing.Tree}: {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
            }
            finally
            {
                RequestContext.Remove(IPlacementDirector.PlacementHintKey);
            }
        }

        Console.WriteLine($"[oracle] bulk appends done trees={_acknowledged.Count} notShown={_notShown.Count}");
    }

    /// <summary>
    /// Reads every acknowledged key alone and in a scan, and counts them. A tree whose shard root was on v10.6.0 and got
    /// large values is only printed: that is the fault #7090 itself, which only a newer shard root avoids.
    /// </summary>
    public async Task<bool> CheckAsync(string stage)
    {
        if (_acknowledged.Count == 0 && _notShown.Count == 0)
        {
            return true;
        }

        var faults = new List<string>();
        foreach (var (pairing, keys) in _acknowledged)
        {
            var tree = grains.GetGrain<ILattice>(pairing.Tree);
            var wrong = new ConcurrentBag<string>();
            await Parallel.ForEachAsync(keys, new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (key, _) =>
            {
                var value = await OracleChecks.RetryAsync(() => tree.GetAsync(key)).ConfigureAwait(false);
                if (value is null || !value.AsSpan().SequenceEqual(Value(key, pairing.IsLarge)))
                {
                    wrong.Add(key);
                }
            }).ConfigureAwait(false);
            var scanned = await OracleChecks.RetryAsync(async () =>
            {
                var found = new List<string>();
                await foreach (var (key, _) in tree.ScanEntriesAsync().ConfigureAwait(false))
                {
                    found.Add(key);
                }

                return found;
            }).ConfigureAwait(false);
            var count = await OracleChecks.RetryAsync(() => tree.CountAsync()).ConfigureAwait(false);
            var fault = Fault(keys, wrong.Count, scanned, count);
            Console.WriteLine($"[oracle] bulk tree={pairing.Tree} stage={(stage.Length == 0 ? "end" : stage.TrimStart('-'))} keys={keys.Count} {fault ?? "right"}{(pairing.MayLose ? " expected=#7090" : "")}");
            if (fault is not null && !pairing.MayLose)
            {
                faults.Add($"{pairing.Tree}: {fault}");
            }
        }

        return OracleChecks.Report("bulk-appends" + stage, faults, $"trees={_acknowledged.Count}")
            & OracleChecks.Report("bulk-pairings" + stage, _notShown, $"wanted={Pairings.Length}");
    }

    /// <summary>What is wrong with a tree that must hold exactly <paramref name="keys"/>, or null.</summary>
    internal static string? Fault(IReadOnlyCollection<string> keys, int wrongAlone, IReadOnlyCollection<string> scanned, int count)
    {
        var missing = keys.Except(scanned, StringComparer.Ordinal).Count();
        var extra = scanned.Count - (keys.Count - missing);
        return wrongAlone == 0 && missing == 0 && extra == 0 && count == keys.Count
            ? null
            : $"wrong alone {wrongAlone}, missing in the scan {missing}, too many in the scan {extra}, count {count} of {keys.Count}";
    }

    private async Task AppendAsync(Pairing pairing)
    {
        var management = grains.GetGrain<IManagementGrain>(0);
        var silos = (await management.GetDetailedHosts(onlyActive: true).ConfigureAwait(false)).ToDictionary(static h => h.SiloAddress, static h => h.SiloName);
        SiloAddress On(string side) => silos.First(silo => SideOf(silo.Value) == side).Key;
        async Task<string> PlaceAsync(IAddressable grain) =>
            await management.GetActivationAddress(grain).ConfigureAwait(false) is { } address && silos.TryGetValue(address, out var name) ? SideOf(name) : "unknown";

        await register(pairing.Tree, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 64 }).ConfigureAwait(false);
        var tree = grains.GetGrain<ILattice>(pairing.Tree);
        var root = grains.GetGrain<IShardRootGrain>($"{pairing.Tree}/0");
        RequestContext.Set(IPlacementDirector.PlacementHintKey, On(pairing.Root));
        await root.GetLeftmostLeafIdAsync().ConfigureAwait(false);

        // Every leaf that is opened from here on goes to the other wanted silo.
        RequestContext.Set(IPlacementDirector.PlacementHintKey, On(pairing.Leaf));
        var keys = _acknowledged[pairing] = [];
        var first = Key(0);
        await RepeatAsync(() => tree.SetAsync(first, Value(first, pairing.IsLarge))).ConfigureAwait(false);
        keys.Add(first);
        var places = new List<string>();
        for (var append = 0; append < Appends; append++)
        {
            var last = await LastLeafAsync(root).ConfigureAwait(false);
            places.Add($"{await PlaceAsync(root).ConfigureAwait(false)}/{await PlaceAsync(last).ConfigureAwait(false)}");
            var added = Enumerable.Range(1 + (append * AppendSize), AppendSize).Select(Key).ToList();
            var entries = added.Select(key => new KeyValuePair<string, byte[]>(key, Value(key, pairing.IsLarge))).ToList();

            // The same id every time: an append that got no answer may have been carried out.
            var id = $"{pairing.Tree}-{append}";
            await RepeatAsync(() => tree.BulkAppendChunkAsync(id, entries)).ConfigureAwait(false);
            keys.AddRange(added);
        }

        Console.WriteLine($"[oracle] bulk appended tree={pairing.Tree} root/lastLeaf={string.Join(' ', places)} at={DateTime.UtcNow:HH:mm:ss.fff}");
        if (places.Any(place => place != $"{pairing.Root}/{pairing.Leaf}"))
        {
            _notShown.Add($"{pairing.Tree}: the shard root and the last leaf were on {string.Join(' ', places)}");
        }
    }

    private async Task<IBPlusLeafGrain> LastLeafAsync(IShardRootGrain root)
    {
        var last = grains.GetGrain<IBPlusLeafGrain>(await root.GetLeftmostLeafIdAsync().ConfigureAwait(false) ?? throw new InvalidOperationException("The shard has no leaf."));
        while (await last.GetNextSiblingAsync().ConfigureAwait(false) is { } next)
        {
            last = grains.GetGrain<IBPlusLeafGrain>(next);
        }

        return last;
    }

    private static async Task RepeatAsync(Func<Task> call)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await call().ConfigureAwait(false);
                return;
            }
            catch (Exception) when (attempt < Attempts)
            {
                await Task.Delay(1000).ConfigureAwait(false);
            }
        }
    }

    private string SideOf(string silo) => OracleObserver.VersionOf(silo) == oldestVersion ? "oldest" : "newer";

    private static string Key(int index) => index.ToString("d8", CultureInfo.InvariantCulture);

    private static byte[] Value(string key, bool isLarge) => Encoding.UTF8.GetBytes(isLarge ? key.PadRight(1024, 'x') : key);

    private sealed record Pairing(string Root, string Leaf, string Values)
    {
        /// <summary>The test host gives the trees of these names a limit of 8 KB per leaf.</summary>
        public string Tree => $"upgrade-bulk-{Root}-{Leaf}-{Values}";

        public bool IsLarge => Values == "large";

        public bool MayLose => IsLarge && Root == "oldest";
    }
}
