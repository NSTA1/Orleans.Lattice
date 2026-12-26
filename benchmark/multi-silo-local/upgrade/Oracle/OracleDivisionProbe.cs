using System.Globalization;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Runtime.Placement;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Divides the leaves of a small tree of its own for as long as two versions are up. The workload's
/// divisions cannot be relied on to cross versions, or to be seen while the cluster is loaded. This
/// counts one only when the same silos were up before and after it, so where it ran is certain.
/// Counters that are increased before and during each division move with it (#7080).
/// </summary>
internal sealed class OracleDivisionProbe(IGrainFactory grains, string tree, string oldestVersion)
{
    /// <summary>Enough divisions of each kind across versions; more would only add load.</summary>
    private const int Wanted = 5;
    private const int BatchSize = 100;
    private const int CountersPerBatch = 16;
    private const string KillRequest = "/tmp/kill-after-division";
    private const string Killed = "/tmp/division-killed";

    private readonly HashSet<string> _acknowledged = new(StringComparer.Ordinal);
    private readonly SortedDictionary<string, OracleDividedCounter> _counters = new(StringComparer.Ordinal);
    private readonly HashSet<string> _said = new(StringComparer.Ordinal);
    private readonly HashSet<string> _moved = new(StringComparer.Ordinal);
    private int _next;

    /// <summary>Divisions whose new leaf was on a newer version and whose donor, or shard root, was on the oldest.</summary>
    public int AcrossVersions { get; private set; }

    /// <summary>Divisions of a leaf on the oldest version whose new leaf was on a newer one.</summary>
    public int ToNewer { get; private set; }

    /// <summary>Divisions of a leaf on a newer version whose new leaf was on the oldest one.</summary>
    public int ToOldest { get; private set; }

    /// <summary>Divisions seen while two versions were up, wherever they ran.</summary>
    public int Divisions { get; private set; }

    /// <summary>Rounds that proved nothing: a call failed, or the silos changed.</summary>
    public int Unproven { get; private set; }

    /// <summary>Runs until <paramref name="stop"/>. It rests once enough divisions were seen and no silo is to be killed after one.</summary>
    public async Task RunAsync(CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            if (AcrossVersions < Wanted || ToNewer < Wanted || ToOldest < Wanted || File.Exists(KillRequest))
            {
                try
                {
                    await RoundAsync(stop).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    Unproven++;
                    Console.WriteLine($"[oracle] division round failed at={DateTime.UtcNow:HH:mm:ss} {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
                }
            }

            await Task.Delay(TimeSpan.FromSeconds(1), CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Compares every acknowledged key and every counter with what it must hold. Counters that were ever deleted are
    /// reported apart and do not count: v10.6.0 has known faults there, so each has to be explained by hand.
    /// </summary>
    public async Task<bool> CheckAsync(string stage)
    {
        var missing = new List<string>();
        foreach (var chunk in _acknowledged.Order(StringComparer.Ordinal).Chunk(64))
        {
            var found = await OracleChecks.RetryAsync(() => grains.GetGrain<ILattice>(tree).GetManyAsync([.. chunk])).ConfigureAwait(false);
            missing.AddRange(chunk.Where(key => !found.TryGetValue(key, out var value) || Encoding.UTF8.GetString(value) != key));
        }

        var passed = OracleChecks.Report("contents-divided" + stage, missing, $"tree={tree} keys={_acknowledged.Count}");
        var ranges = new List<(string Shard, string Leaf, LeafKeyRange Range)>();
        foreach (var leaf in await OracleChecks.RetryAsync(() => WalkAsync(grains.GetGrain<IShardRootGrain>($"{tree}/0"))).ConfigureAwait(false))
        {
            ranges.Add(($"{tree}/0", leaf.ToString(), (await OracleChecks.RetryAsync(() => grains.GetGrain<IBPlusLeafGrain>(leaf).GetKeyRangeAndNextSiblingAsync()).ConfigureAwait(false)).KeyRange));
        }

        passed &= OracleChecks.Report("leaf-ranges-divided" + stage, OracleChecks.RangeFaults(ranges), $"tree={tree} leaves={ranges.Count}");
        var wrong = await WrongAsync(_counters.Keys).ConfigureAwait(false);
        var kept = _counters.Count(static entry => !entry.Value.WasDeleted);
        passed &= OracleChecks.Report("divided-counters" + stage, [.. wrong.Where(entry => !_counters[entry.Key].WasDeleted).Select(static entry => entry.Fault)], $"tree={tree} counters={kept} movedAcross={_moved.Count(key => !_counters[key].WasDeleted)}");
        OracleChecks.Report("divided-counters-deleted" + stage, [.. wrong.Where(entry => _counters[entry.Key].WasDeleted).Select(static entry => entry.Fault)], $"tree={tree} counters={_counters.Count - kept} movedAcross={_moved.Count(key => _counters[key].WasDeleted)} counts=no");
        return passed;
    }

    private async Task RoundAsync(CancellationToken stop)
    {
        var management = grains.GetGrain<IManagementGrain>(0);
        var before = await SilosAsync(management).ConfigureAwait(false);
        if (before.Values.Select(OracleObserver.VersionOf).Distinct(StringComparer.Ordinal).Count() < 2)
        {
            return;
        }

        var root = grains.GetGrain<IShardRootGrain>($"{tree}/0");
        var chain = await WalkAsync(root).ConfigureAwait(false);
        var known = chain.ToHashSet();
        var from = _next;
        _next += BatchSize;
        var keys = Enumerable.Range(from, BatchSize).Select(static i => i.ToString("d8", CultureInfo.InvariantCulture)).ToList();

        // Between the batch's keys, so that the division moves about half of them.
        var counters = Enumerable.Range(0, CountersPerBatch)
            .Select(i => (Index: i, Key: string.Create(CultureInfo.InvariantCulture, $"{from + (i * BatchSize / CountersPerBatch):d8}c"), Counter: new OracleDividedCounter(TimeProvider.System))).ToList();
        foreach (var (_, key, counter) in counters)
        {
            _counters.Add(key, counter);
        }

        // The last leaf divides. Orleans places its new leaf on the silo with the least to do, which is always one that was
        // just started. The hint asks for a silo of the other version instead, and travels with the calls.
        var last = chain.Count == 0 ? null : await PlaceAsync(grains.GetGrain<IBPlusLeafGrain>(chain[^1])).ConfigureAwait(false);
        var others = before.Where(silo => (OracleObserver.VersionOf(silo.Value) == oldestVersion) != (last is not null && OracleObserver.VersionOf(last) == oldestVersion)).Select(static silo => silo.Key).ToList();
        RequestContext.Set(IPlacementDirector.PlacementHintKey, others[Random.Shared.Next(others.Count)]);

        await Task.WhenAll(counters.Select(c => BeforeAsync(c.Index, c.Key, c.Counter))).ConfigureAwait(false);
        var during = Task.WhenAll(counters.Select(c => DuringAsync(c.Index, c.Key, c.Counter)));
        try
        {
            await grains.GetGrain<ILattice>(tree).SetManyAsync([.. keys.Select(static key => new KeyValuePair<string, byte[]>(key, Encoding.UTF8.GetBytes(key)))]).ConfigureAwait(false);
            _acknowledged.UnionWith(keys);
        }
        finally
        {
            await during.ConfigureAwait(false);
            RequestContext.Remove(IPlacementDirector.PlacementHintKey);
        }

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

            if (Direction(places[born], places[donor], oldestVersion) is not { } direction)
            {
                continue;
            }

            _ = direction == "newer" ? ToNewer++ : ToOldest++;
            var low = (await grains.GetGrain<IBPlusLeafGrain>(born).GetKeyRangeAndNextSiblingAsync().ConfigureAwait(false)).KeyRange.LowKeyInclusive;
            var moved = counters.Where(c => string.CompareOrdinal(c.Key, low) >= 0).Select(static c => c.Key).ToList();
            _moved.UnionWith(moved);
            Console.WriteLine($"[oracle] divided to={direction} at={DateTime.UtcNow:HH:mm:ss.fff} new={born} on={places[born]} donor={donor} on={places[donor]} counters={moved.Count} from={low}");
            if (File.Exists(KillRequest) && (await File.ReadAllTextAsync(KillRequest, CancellationToken.None).ConfigureAwait(false)).Trim() == direction)
            {
                File.Delete(KillRequest);
                await KillAsync(born, places[born]!, moved, stop).ConfigureAwait(false);
                return;
            }
        }

        // An answer that is wrong only for a while is no loss, so it is printed and the last check decides.
        await SayWrongAsync(counters.Select(static c => c.Key), "beside a division").ConfigureAwait(false);

        async Task<string?> PlaceAsync(IAddressable grain) =>
            await management.GetActivationAddress(grain).ConfigureAwait(false) is { } address ? before.GetValueOrDefault(address) : null;
    }

    /// <summary>Two increases for every counter; for half of them then a delete, single or by range, and another increase.</summary>
    private async Task BeforeAsync(int index, string key, OracleDividedCounter counter)
    {
        await Task.WhenAll(AddAsync(key, counter), AddAsync(key, counter)).ConfigureAwait(false);
        if (index % 4 >= 2)
        {
            await DeleteAsync(key, counter, byRange: index % 8 >= 4).ConfigureAwait(false);
            await AddAsync(key, counter).ConfigureAwait(false);
        }
    }

    /// <summary>The same while the leaf divides, at a moment that varies. A quarter of the counters is deleted meanwhile.</summary>
    private async Task DuringAsync(int index, string key, OracleDividedCounter counter)
    {
        await Task.Delay(Random.Shared.Next(250), CancellationToken.None).ConfigureAwait(false);
        if (index % 4 == 3)
        {
            await DeleteAsync(key, counter, byRange: index % 8 >= 4).ConfigureAwait(false);
        }

        await AddAsync(key, counter).ConfigureAwait(false);
        await AddAsync(key, counter).ConfigureAwait(false);
    }

    private async Task AddAsync(string key, OracleDividedCounter counter)
    {
        var amount = counter.Take();
        counter.Added(amount, await TryAsync(() => grains.GetGrain<ILattice>(tree).GCounter(key).IncrementAsync(Guid.NewGuid().ToString("N"), amount)).ConfigureAwait(false));
    }

    private async Task DeleteAsync(string key, OracleDividedCounter counter, bool byRange) =>
        counter.Deleted(await TryAsync(() => byRange ? grains.GetGrain<ILattice>(tree).DeleteRangeAsync(key, key + "\0") : grains.GetGrain<ILattice>(tree).DeleteAsync(key)).ConfigureAwait(false), byRange ? " by range" : " alone");

    private static async Task<bool> TryAsync(Func<Task> call)
    {
        try
        {
            await call().ConfigureAwait(false);
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>
    /// Says which silo holds a leaf that was just born, waits until the runner has killed it, and reads the
    /// leaf's counters. The next round waits for that, so that nothing else opens the leaf or makes it store a snapshot.
    /// </summary>
    private async Task KillAsync(GrainId born, string silo, IReadOnlyList<string> moved, CancellationToken stop)
    {
        Console.WriteLine($"[oracle] kill-after-division on={silo} new={born} counters={moved.Count} at={DateTime.UtcNow:HH:mm:ss.fff}");
        for (var until = DateTime.UtcNow.AddMinutes(1); !File.Exists(Killed);)
        {
            if (stop.IsCancellationRequested || DateTime.UtcNow > until)
            {
                Console.WriteLine("[oracle] reopened: the silo was not killed");
                return;
            }

            await Task.Delay(50, CancellationToken.None).ConfigureAwait(false);
        }

        File.Delete(Killed);
        var from = DateTime.UtcNow;

        // On the version it was killed on if a silo of that is left, so that each version is seen to open such a leaf.
        var management = grains.GetGrain<IManagementGrain>(0);
        var version = OracleObserver.VersionOf(silo);
        var left = (await OracleChecks.RetryAsync(() => SilosAsync(management)).ConfigureAwait(false)).Where(other => other.Value != silo && OracleObserver.VersionOf(other.Value) == version).Select(static other => other.Key).ToList();
        if (left.Count > 0)
        {
            RequestContext.Set(IPlacementDirector.PlacementHintKey, left[0]);
        }

        var stored = await OracleChecks.RetryAsync(() => grains.GetGrain<ILeafSnapshotStorageGrain>(born.GetGuidKey()).LoadAsync(CancellationToken.None)).ConfigureAwait(false);
        var wrong = await SayWrongAsync(moved, "after the leaf opened again").ConfigureAwait(false);
        RequestContext.Remove(IPlacementDirector.PlacementHintKey);
        var place = await OracleChecks.RetryAsync(async () => await management.GetActivationAddress(grains.GetGrain<IBPlusLeafGrain>(born)).ConfigureAwait(false) is { } address
            ? (await SilosAsync(management).ConfigureAwait(false)).GetValueOrDefault(address) : null).ConfigureAwait(false);
        Console.WriteLine($"[oracle] reopened new={born} on={place ?? "unknown"} sec={(DateTime.UtcNow - from).TotalSeconds:0.0} firstSnapshot={(stored is null ? "none" : "stored")} counters={moved.Count} wrong={wrong.Count} missing={wrong.Count(static entry => !entry.Fault.Contains("missing []", StringComparison.Ordinal))} back={wrong.Count(static entry => !entry.Fault.Contains("back []", StringComparison.Ordinal))}");
    }

    private async Task<List<(string Key, string Fault)>> SayWrongAsync(IEnumerable<string> keys, string when)
    {
        var wrong = await WrongAsync(keys).ConfigureAwait(false);
        foreach (var (key, fault) in wrong)
        {
            if (_said.Add(key))
            {
                Console.WriteLine($"[oracle] divided counter wrong {when} at={DateTime.UtcNow:HH:mm:ss.fff} {fault}");
            }
        }

        return wrong;
    }

    private async Task<List<(string Key, string Fault)>> WrongAsync(IEnumerable<string> keys)
    {
        var wrong = new List<(string Key, string Fault)>();
        foreach (var chunk in keys.ToList().Chunk(8))
        {
            var values = await Task.WhenAll(chunk.Select(key => OracleChecks.RetryAsync(() => grains.GetGrain<ILattice>(tree).GCounter(key).ValueAsync()))).ConfigureAwait(false);
            foreach (var (key, value) in chunk.Zip(values))
            {
                if (_counters[key].Fault(value) is { } fault)
                {
                    wrong.Add((key, $"{key}: {fault}; {_counters[key].History}"));
                }
            }
        }

        return wrong;
    }

    /// <summary>The leaves that were not there before, each with the leaf to its left, which divided.</summary>
    internal static IEnumerable<(GrainId Born, GrainId Donor)> Born(IReadOnlySet<GrainId> known, IReadOnlyList<GrainId> leaves) =>
        leaves.Zip(leaves.Skip(1)).Where(pair => !known.Contains(pair.Second)).Select(static pair => (pair.Second, pair.First));

    /// <summary>Whether a division ran across versions. A grain whose silo is not known proves nothing.</summary>
    internal static bool IsAcrossVersions(string? born, string? donor, string? root, string oldest) =>
        born is not null && OracleObserver.VersionOf(born) != oldest
        && ((donor is not null && OracleObserver.VersionOf(donor) == oldest) || (root is not null && OracleObserver.VersionOf(root) == oldest));

    /// <summary><c>newer</c> or <c>oldest</c>: the version a division moved keys to from the other one. Null when it did not, or when a silo is not known.</summary>
    internal static string? Direction(string? born, string? donor, string oldest) =>
        born is null || donor is null || OracleObserver.VersionOf(born) == oldest == (OracleObserver.VersionOf(donor) == oldest)
            ? null
            : OracleObserver.VersionOf(born) == oldest ? "oldest" : "newer";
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
