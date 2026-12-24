using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Hashing;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>The checks made once the workload has stopped. Each prints one line and returns whether it passed.</summary>
internal sealed class OracleChecks(IGrainFactory grains, OracleTrees trees, string clusterId, bool settle = true)
{
    private const int Shown = 40;
    private const int ProbedKeys = 40;
    private static readonly TimeSpan TransientBudget = TimeSpan.FromSeconds(Math.Max(300, int.TryParse(Environment.GetEnvironmentVariable("UPGRADE_READ_PATIENCE_SEC"), out var patience) ? patience : 0));
    private static readonly TimeSpan FirstLookBudget = TimeSpan.FromMinutes(4);
    private static readonly TimeSpan SettleBudget = TimeSpan.FromSeconds(int.TryParse(Environment.GetEnvironmentVariable("UPGRADE_SETTLE_SEC"), out var settling) ? settling : 720);
    private static readonly TimeSpan Quiet = TimeSpan.FromMinutes(1);
    private bool _settle = settle;
    private readonly Dictionary<string, Dictionary<string, int>> _lastContents = new(StringComparer.Ordinal);

    /// <summary>Compares the contents with the model and asks whether storage alone could restore them. Changes nothing.</summary>
    public async Task<bool> VerifyAsync(string stage, IEnumerable<(string[] InFirst, string[] InSecond)> groups)
    {
        var passed = await ContentsAsync("contents" + stage, groups).ConfigureAwait(false);
        if (!passed && _settle)
        {
            await SettleAsync("contents-settled" + stage).ConfigureAwait(false);
            _settle = false;
        }

        return passed & await DurableAsync("durable" + stage).ConfigureAwait(false);
    }

    /// <summary>
    /// After a failed comparison, probes the wrong keys at once and every 30 s until all are right or
    /// <see cref="SettleBudget"/> is spent. It tells a key that is lost from one that was answered
    /// wrongly for a while, and shows which part of the cluster was wrong. Both are faults.
    /// </summary>
    private async Task SettleAsync(string name)
    {
        var lattice = grains.GetGrain<ILattice>(trees.First);
        var wrong = trees.FirstModel.WrongKeys(_lastContents[trees.First]).Take(ProbedKeys).ToList();
        if (wrong.Count == 0)
        {
            return;
        }

        await using var probe = await OracleProbe.ConnectAsync(grains, trees.First, clusterId).ConfigureAwait(false);
        await probe.PrintAsync(wrong, withLog: true).ConfigureAwait(false);
        for (var deadline = DateTime.UtcNow + SettleBudget; wrong.Count > 0 && DateTime.UtcNow < deadline;)
        {
            await Task.Delay(TimeSpan.FromSeconds(30)).ConfigureAwait(false);
            var read = await RetryAsync(() => lattice.GetManyAsync(wrong)).ConfigureAwait(false);
            var healed = wrong.Where(key => trees.FirstModel.Allowed(key).Contains(OracleModel.VersionOf(key, read.GetValueOrDefault(key)))).ToList();
            wrong = wrong.Except(healed, StringComparer.Ordinal).ToList();
            if (healed.Count > 0)
            {
                Console.WriteLine($"[oracle] probe healed at={DateTime.UtcNow:HH:mm:ss} keys={string.Join(',', healed)}");
                await probe.PrintAsync(healed, withLog: true).ConfigureAwait(false);
            }

            await probe.PrintAsync(wrong, withLog: false).ConfigureAwait(false);
        }

        Report(name, wrong, $"probed={ProbedKeys}");
    }

    /// <summary>Rebuilds every leaf from its snapshot and the WAL, and compares the contents again.</summary>
    public async Task<bool> RebuildAsync(IEnumerable<(string[] InFirst, string[] InSecond)> groups)
    {
        foreach (var tree in new[] { trees.First, trees.Second })
        {
            foreach (var shard in (await RoutingAsync(tree).ConfigureAwait(false)).Map.GetPhysicalShardIndices())
            {
                await RetryAsync(async () =>
                {
                    await grains.GetGrain<ILattice>(tree).RebuildLeafProjectionAsync(shard).ConfigureAwait(false);
                    return true;
                }).ConfigureAwait(false);
            }
        }

        return await ContentsAsync("contents-after-rebuild", groups).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs every check, in an order that lets the WAL be trimmed only after the contents were compared.
    /// Before anything forces a rebuild, every silo is restarted <paramref name="restarts"/> times
    /// through <paramref name="restart"/>. A single restart can look clean: what it leaves behind
    /// may only be lost by the next one.
    /// </summary>
    public async Task<bool> RunAsync(IEnumerable<(string[] InFirst, string[] InSecond)> groups, TimeSpan floorBudget, int restarts, Func<int, Task> restart)
    {
        var passed = await FirstLookAsync(groups).ConfigureAwait(false);
        passed &= await VerifyAsync("", groups).ConfigureAwait(false);
        passed &= await UndecidedAsync(groups).ConfigureAwait(false);
        passed &= await LeavesAsync().ConfigureAwait(false);
        passed &= await DigestsAsync().ConfigureAwait(false);
        passed &= await OrphansAsync().ConfigureAwait(false);
        for (var number = 1; number <= restarts; number++)
        {
            await Task.Delay(Quiet).ConfigureAwait(false);
            passed &= await ContentsAsync($"contents-before-restart-{number}", groups).ConfigureAwait(false);
            await restart(number).ConfigureAwait(false);
            passed &= await VerifyAsync($"-after-restart-{number}", groups).ConfigureAwait(false);
            passed &= await DigestsAsync($"-after-restart-{number}").ConfigureAwait(false);
        }

        passed &= await RebuildAsync(groups).ConfigureAwait(false);
        passed &= await HandOffsAsync().ConfigureAwait(false);
        passed &= await FloorsAsync(floorBudget).ConfigureAwait(false);
        return passed;
    }

    /// <summary>
    /// Reads every key once, as soon as each can be read. A scan waits for the coldest leaf, and what
    /// was answered wrongly may be right again by then, so small groups are asked for on their own
    /// and name their wrong keys at once. An atomic batch is judged as soon as all its keys were read.
    /// </summary>
    private async Task<bool> FirstLookAsync(IEnumerable<(string[] InFirst, string[] InSecond)> groups)
    {
        var looks = await Task.WhenAll(LookAsync(trees.First, trees.FirstModel), LookAsync(trees.Second, trees.SecondModel)).ConfigureAwait(false);
        var (first, second) = (looks[0].Content, looks[1].Content);
        var complete = groups.Where(g => g.InFirst.All(first.ContainsKey) && g.InSecond.All(second.ContainsKey)).ToList();
        var torn = complete
            .Select(g => (Group: g, Versions: g.InFirst.Select(k => first[k]).Concat(g.InSecond.Select(k => second[k])).Distinct().Order().ToArray()))
            .Where(static g => g.Versions.Length > 1)
            .Select(static g => $"{g.Group.InFirst[0]}: versions {string.Join(',', g.Versions)}")
            .ToList();
        return looks.All(static look => look.Passed) & Report("first-look-atomic", torn, $"batches={groups.Count()} readInFull={complete.Count}");
    }

    private async Task<(bool Passed, IReadOnlyDictionary<string, int> Content)> LookAsync(string tree, OracleModel model)
    {
        var lattice = grains.GetGrain<ILattice>(tree);
        var content = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var wrong = new ConcurrentQueue<string>();
        var unread = await OracleGroupReader.ReadAsync(
            model.Keys.Order(StringComparer.Ordinal),
            async keys =>
            {
                var read = await lattice.GetManyAsync([.. keys]).ConfigureAwait(false);
                foreach (var key in keys)
                {
                    var version = content[key] = OracleModel.VersionOf(key, read.GetValueOrDefault(key));
                    if (!model.Allowed(key).Contains(version))
                    {
                        wrong.Enqueue($"{key} at={DateTime.UtcNow:HH:mm:ss.fff}: found version {version}, may be {string.Join(',', model.Allowed(key))}; {model.History(key)}");
                    }
                }
            },
            parallel: 16,
            FirstLookBudget,
            TimeSpan.FromSeconds(1)).ConfigureAwait(false);
        return (Report("first-look", [.. wrong], $"tree={tree} keys={model.Keys.Count} read={content.Count} unread={unread.Count}"), content);
    }
    private async Task<bool> DurableAsync(string name)
    {
        var passed = true;
        foreach (var tree in new[] { trees.First, trees.Second })
        {
            var (faults, leaves) = await RetryAsync(() => OracleDurability.AuditAsync(grains, tree)).ConfigureAwait(false);
            passed &= Report(name, faults, $"tree={tree} leaves={leaves}");
        }

        return passed;
    }

    /// <summary>Compares a full scan and a read of every key with the model, and every atomic batch with itself.</summary>
    private async Task<bool> ContentsAsync(string name, IEnumerable<(string[] InFirst, string[] InSecond)> groups)
    {
        var first = await CompareAsync(name, trees.First, trees.FirstModel).ConfigureAwait(false);
        var second = await CompareAsync(name, trees.Second, trees.SecondModel).ConfigureAwait(false);
        var torn = groups.Where(g => !IsUndecided(g))
            .Select(g => (Group: g, Versions: g.InFirst.Select(k => first.Content.GetValueOrDefault(k)).Concat(g.InSecond.Select(k => second.Content.GetValueOrDefault(k))).Distinct().Order().ToArray()))
            .Where(static g => g.Versions.Length > 1)
            .Select(static g => $"{g.Group.InFirst[0]}: versions {string.Join(',', g.Versions)}")
            .ToList();
        return first.Passed & second.Passed & Report(name + "-atomic", torn, $"batches={groups.Count()}");
    }

    private async Task<(bool Passed, Dictionary<string, int> Content)> CompareAsync(string name, string tree, OracleModel model)
    {
        var lattice = grains.GetGrain<ILattice>(tree);
        var scanned = await RetryAsync(async () =>
        {
            var content = new Dictionary<string, int>(StringComparer.Ordinal);
            await foreach (var (key, value) in lattice.ScanEntriesAsync().ConfigureAwait(false))
            {
                content[key] = OracleModel.VersionOf(key, value);
            }

            return content;
        }).ConfigureAwait(false);
        var read = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var chunk in model.Keys.Chunk(256))
        {
            foreach (var (key, value) in await RetryAsync(() => lattice.GetManyAsync([.. chunk])).ConfigureAwait(false))
            {
                read[key] = OracleModel.VersionOf(key, value);
            }
        }

        // A batch read answers from the leaf caches, a single read from the leaves themselves.
        var alone = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(model.Keys.ToList(), new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (key, _) =>
        {
            alone[key] = OracleModel.VersionOf(key, await RetryAsync(() => lattice.GetAsync(key)).ConfigureAwait(false));
        }).ConfigureAwait(false);
        var apart = alone.Where(entry => !IsUndecided(model, entry.Key) && entry.Value != read.GetValueOrDefault(entry.Key)).OrderBy(static entry => entry.Key, StringComparer.Ordinal)
            .Select(entry => $"{entry.Key}: version {entry.Value} alone and {read.GetValueOrDefault(entry.Key)} in a batch; {model.History(entry.Key)}").ToList();

        // Nothing writes any more, so nothing may change from one comparison to the next.
        if (_lastContents.TryGetValue(tree, out var before))
        {
            var changed = before.Keys.Union(scanned.Keys, StringComparer.Ordinal)
                .Where(key => before.GetValueOrDefault(key) != scanned.GetValueOrDefault(key))
                .Select(key => $"{key}: version {before.GetValueOrDefault(key)} became {scanned.GetValueOrDefault(key)}; {model.History(key)}")
                .ToList();
            Report(name + "-unchanged", changed, $"tree={tree}");
        }

        _lastContents[tree] = scanned;
        var size = $"tree={tree} keys={scanned.Count} touched={model.Keys.Count} retired={model.Keys.Count(model.IsRetired)}";
        var passed = Report(name + "-scan", model.Violations(scanned).ToList(), size) & Report(name + "-get", model.Violations(read).ToList(), size)
            & Report(name + "-get-alone", apart, size);
        return (passed, scanned);
    }

    /// <summary>
    /// A write that never got an answer may still arrive after the load has stopped. Until
    /// <see cref="UndecidedAsync"/> has seen it settle, its keys are not compared with each other.
    /// </summary>
    private bool _settled;

    private bool IsUndecided(OracleModel model, string key) => !_settled && model.History(key).EndsWith("Exception", StringComparison.Ordinal);

    private bool IsUndecided((string[] InFirst, string[] InSecond) group) =>
        group.InFirst.Any(key => IsUndecided(trees.FirstModel, key)) || group.InSecond.Any(key => IsUndecided(trees.SecondModel, key));

    /// <summary>
    /// Waits up to five minutes, without a rebuild, until every batch that never got an answer is there
    /// as a whole or not at all, read one by one and in a batch.
    /// </summary>
    private async Task<bool> UndecidedAsync(IEnumerable<(string[] InFirst, string[] InSecond)> groups)
    {
        var all = groups.Where(IsUndecided).ToList();
        var open = all.ToDictionary(static g => g, static _ => "not read");
        for (var until = DateTime.UtcNow.AddMinutes(5); open.Count > 0;)
        {
            foreach (var group in open.Keys.ToList())
            {
                var first = await ReadBothWaysAsync(trees.First, group.InFirst).ConfigureAwait(false);
                var second = await ReadBothWaysAsync(trees.Second, group.InSecond).ConfigureAwait(false);
                var versions = first.Concat(second).Select(static read => read.Version).Distinct().Order().ToList();
                if (versions.Count > 1)
                {
                    open[group] = $"versions {string.Join(',', versions)}; {trees.FirstModel.History(group.InFirst[0])}";
                    continue;
                }

                open.Remove(group);
                foreach (var (tree, key, version) in first.Concat(second))
                {
                    if (_lastContents.TryGetValue(tree, out var last))
                    {
                        last[key] = version;
                    }
                }
            }

            if (open.Count == 0 || DateTime.UtcNow > until)
            {
                break;
            }

            await Task.Delay(5000).ConfigureAwait(false);
        }

        _settled = true;
        return Report("undecided-batches", [.. open.Select(static entry => $"{entry.Key.InFirst[0]}: {entry.Value}")], $"batches={all.Count}");
    }

    private async Task<List<(string Tree, string Key, int Version)>> ReadBothWaysAsync(string tree, string[] keys)
    {
        var lattice = grains.GetGrain<ILattice>(tree);
        var read = new List<(string, string, int)>();
        if (keys.Length == 0)
        {
            return read;
        }

        var batch = await RetryAsync(() => lattice.GetManyAsync([.. keys])).ConfigureAwait(false);
        foreach (var key in keys)
        {
            read.Add((tree, key, OracleModel.VersionOf(key, batch.GetValueOrDefault(key))));
            read.Add((tree, key, OracleModel.VersionOf(key, await RetryAsync(() => lattice.GetAsync(key)).ConfigureAwait(false))));
        }

        return read;
    }

    internal static bool IsInRange(LeafKeyRange range, string key) =>
        (range.LowKeyInclusive is null || string.CompareOrdinal(key, range.LowKeyInclusive) >= 0)
        && (range.HighKeyExclusive is null || string.CompareOrdinal(key, range.HighKeyExclusive) < 0);

    /// <summary>
    /// Names the leaves that hold live rows outside their own range. Reads never show such a row, but a
    /// resize copies it, and with it a value that was deleted since. Printed only, because whether it did harm is
    /// what the comparison of the contents shows.
    /// Fails for a leaf with an empty range and for two leaves with one low key: reads are then sent to a leaf without the rows (#7085).
    /// </summary>
    private async Task<bool> LeavesAsync()
    {
        var passed = true;
        foreach (var tree in new[] { trees.First, trees.Second })
        {
            var routing = await RoutingAsync(tree).ConfigureAwait(false);
            int leaves = 0, rows = 0;
            var ranges = new List<(string Shard, string Leaf, LeafKeyRange Range)>();
            foreach (var shard in routing.Map.GetPhysicalShardIndices())
            {
                for (var next = await RetryAsync(() => grains.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shard}").GetLeftmostLeafIdAsync()).ConfigureAwait(false); next is { } id;)
                {
                    var leaf = grains.GetGrain<IBPlusLeafGrain>(id);
                    var link = await RetryAsync(() => leaf.GetKeyRangeAndNextSiblingAsync()).ConfigureAwait(false);
                    var outside = (await RetryAsync(() => leaf.GetLiveRawEntriesAndNextSiblingAsync()).ConfigureAwait(false)).Entries
                        .Select(static entry => entry.Key).Where(key => !IsInRange(link.KeyRange, key)).Order(StringComparer.Ordinal).ToList();
                    leaves++;
                    rows += outside.Count;
                    ranges.Add(($"{routing.PhysicalTreeId}/{shard}", id.ToString(), link.KeyRange));
                    if (outside.Count > 0)
                    {
                        Console.WriteLine($"[oracle]   {routing.PhysicalTreeId}/{shard} {id} range=[{link.KeyRange.LowKeyInclusive},{link.KeyRange.HighKeyExclusive}) holds {outside.Count} rows outside, {outside[0]} to {outside[^1]}");
                    }

                    next = link.NextSibling;
                }
            }

            Console.WriteLine($"[oracle] rows-outside-their-leaf tree={tree} leaves={leaves} rows={rows}");
            passed &= Report("leaf-ranges", RangeFaults(ranges), $"tree={tree} leaves={leaves}");
        }

        return passed;
    }

    /// <summary>The leaves that cover no key, and those that begin at the same key as another leaf of their shard.</summary>
    internal static List<string> RangeFaults(IReadOnlyCollection<(string Shard, string Leaf, LeafKeyRange Range)> leaves) =>
    [
        .. leaves.Where(static l => l.Range.LowKeyInclusive is { } low && low == l.Range.HighKeyExclusive).Select(static l => $"{l.Shard} {l.Leaf}: empty range at {l.Range.LowKeyInclusive}"),
        .. leaves.GroupBy(static l => (l.Shard, Low: l.Range.LowKeyInclusive ?? "")).Where(static same => same.Count() > 1).Select(static same => $"{same.Key.Shard}: {string.Join(" and ", same.Select(static l => l.Leaf))} both begin at {(same.Key.Low.Length == 0 ? "the start" : same.Key.Low)}"),
    ];

    /// <summary>
    /// Each shard's served digest against a fold over its leaves. A shard that differs is named with its
    /// counters that were increased after a delete: v10.6.0 leaves its hash wrong for those (#7036).
    /// </summary>
    private async Task<bool> DigestsAsync(string stage = "")
    {
        var wrong = new List<string>();
        foreach (var (tree, model) in new[] { (trees.First, trees.FirstModel), (trees.Second, trees.SecondModel) })
        {
            var routing = await RoutingAsync(tree).ConfigureAwait(false);
            foreach (var shard in routing.Map.GetPhysicalShardIndices())
            {
                var counts = "";

                // The two reads are not one, and a background checkpoint between them changes a leaf's hash.
                var matches = false;
                for (var attempt = 0; attempt < 20 && !matches; attempt++)
                {
                    matches = await RetryAsync(async () =>
                    {
                        var served = await grains.GetGrain<ILattice>(tree).GetLeafProjectionDigestAsync(shard).ConfigureAwait(false);
                        var folded = await FoldAsync($"{routing.PhysicalTreeId}/{shard}").ConfigureAwait(false);
                        counts = $"rows {served.EntryCount} served and {folded.Entries} in the leaves, position {served.CheckpointOffset} and {folded.Checkpoint}";
                        return served.Hash.AsSpan().SequenceEqual(folded.Hash);
                    }).ConfigureAwait(false);
                    if (!matches)
                    {
                        await Task.Delay(1000).ConfigureAwait(false);
                    }
                }

                if (!matches)
                {
                    var again = model.Keys.Where(key => OracleModel.IsCounter(key) && routing.Map.Resolve(key) == shard && IsIncreasedAfterADelete(model.History(key)))
                        .Order(StringComparer.Ordinal).ToList();
                    wrong.Add($"{routing.PhysicalTreeId}/{shard}: {counts}; counters increased after a delete: {(again.Count > 0 ? string.Join(' ', again) : "none")}");
                }
            }
        }

        return Report("digests" + stage, wrong, "");
    }

    private static bool IsIncreasedAfterADelete(string history)
    {
        var delete = history.IndexOf("delete", StringComparison.Ordinal);
        return delete >= 0 && (history.IndexOf("by count-add", delete, StringComparison.Ordinal) >= 0 || history.Contains("at the same time", StringComparison.Ordinal));
    }

    private async Task<(byte[] Hash, long Entries, long Checkpoint)> FoldAsync(string shardKey)
    {
        var hash = new byte[16];
        long entries = 0, checkpoint = 0;
        for (var next = await grains.GetGrain<IShardRootGrain>(shardKey).GetLeftmostLeafIdAsync().ConfigureAwait(false); next is { } id;)
        {
            var leaf = grains.GetGrain<IBPlusLeafGrain>(id);
            var snapshot = await leaf.GetChildDigestSnapshotAsync().ConfigureAwait(false);
            if (snapshot.Hash is { Length: 16 } leafHash)
            {
                for (var i = 0; i < hash.Length; i++) hash[i] ^= leafHash[i];
            }

            entries += snapshot.EntryCount;
            checkpoint = Math.Max(checkpoint, snapshot.CheckpointOffset);
            next = await leaf.GetNextSiblingAsync().ConfigureAwait(false);
        }

        var hasher = new XxHash128();
        var number = new byte[8];
        hasher.Append(hash);
        BinaryPrimitives.WriteInt64LittleEndian(number, entries);
        hasher.Append(number);
        BinaryPrimitives.WriteInt64LittleEndian(number, checkpoint);
        hasher.Append(number);
        return (hasher.GetHashAndReset(), entries, checkpoint);
    }

    private async Task<bool> OrphansAsync()
    {
        var findings = new List<string>();
        var walked = 0;
        foreach (var tree in new[] { trees.First, trees.Second })
        {
            string? resumeFrom = null;
            do
            {
                var page = await RetryAsync(() => grains.GetGrain<ILattice>(tree).InspectOrphanedLeavesAsync(resumeFrom)).ConfigureAwait(false);
                walked += page.LeavesWalked;
                findings.AddRange((page.Findings ?? []).Select(f => $"{tree}: {f}"));
                findings.AddRange((page.Gaps ?? []).Select(g => $"{tree} gap: {g}"));
                resumeFrom = page.ResumeFrom;
            }
            while (resumeFrom is not null);
        }

        return Report("orphaned-leaves", findings, $"leaves={walked}");
    }

    /// <summary>
    /// Every shard's hand-offs must close within nine minutes. A range-delete window stays open for five
    /// minutes after its last delete, and up to seven and a half after a delete nobody answered.
    /// </summary>
    private async Task<bool> HandOffsAsync()
    {
        var open = new List<string>();
        var deadline = DateTime.UtcNow.AddMinutes(9);
        do
        {
            await Task.Delay(2000).ConfigureAwait(false);
            open.Clear();
            foreach (var tree in new[] { trees.First, trees.Second })
            {
                var routing = await RoutingAsync(tree).ConfigureAwait(false);
                foreach (var shard in routing.Map.GetPhysicalShardIndices())
                {
                    var marker = await RetryAsync(() => grains.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shard}").GetHandOffMarkerAsync()).ConfigureAwait(false);
                    open.AddRange(marker.Open.Keys.Select(token => $"{routing.PhysicalTreeId}/{shard}: {token}"));
                }
            }
        }
        while (open.Count > 0 && DateTime.UtcNow < deadline);

        return Report("open-hand-offs", open, "");
    }

    /// <summary>Every partition of the first tree must trim past where its log ended when the check began.</summary>
    private async Task<bool> FloorsAsync(TimeSpan budget)
    {
        var routing = await RoutingAsync(trees.First).ConfigureAwait(false);
        var partitions = Enumerable.Range(0, LatticeOptions.DefaultWalPartitions).Select(p => grains.GetGrain<IWalShardGrain>($"{routing.PhysicalTreeId}/{p}")).ToArray();
        var heads = await Task.WhenAll(partitions.Select(p => RetryAsync(() => p.GetNextSequenceAsync(CancellationToken.None).AsTask()))).ConfigureAwait(false);
        var started = DateTime.UtcNow;
        var behind = new List<string>();
        do
        {
            // A trim keeps the newest entries, so there must be newer ones than the old head.
            await RetryAsync(async () =>
            {
                await grains.GetGrain<ILattice>(trees.First)
                    .SetManyAsync(Enumerable.Range(0, 256).Select(static i => new KeyValuePair<string, byte[]>($"z/{i:x4}", new byte[64])).ToList()).ConfigureAwait(false);
                return true;
            }).ConfigureAwait(false);
            await Task.Delay(5000).ConfigureAwait(false);
            var floors = await Task.WhenAll(partitions.Select(p => RetryAsync(() => p.GetResumeFloorAsync(CancellationToken.None)))).ConfigureAwait(false);
            behind = Enumerable.Range(0, floors.Length).Where(p => floors[p] < heads[p]).Select(p => $"partition {p}: floor {floors[p]}, head was {heads[p]}").ToList();
        }
        while (behind.Count > 0 && DateTime.UtcNow - started < budget);

        return Report("wal-floors", behind, $"seconds={(DateTime.UtcNow - started).TotalSeconds:0}");
    }

    private Task<RoutingInfo> RoutingAsync(string tree) => RetryAsync(() => grains.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true).AsTask());

    /// <summary>Prints one check's verdict and the first of its faults.</summary>
    internal static bool Report(string name, IReadOnlyCollection<string> faults, string detail)
    {
        Console.WriteLine($"[oracle] check={name} result={(faults.Count == 0 ? "pass" : "FAIL")} faults={faults.Count} at={DateTime.UtcNow:HH:mm:ss} {detail}".TrimEnd());
        foreach (var fault in faults.Take(Shown))
        {
            Console.WriteLine($"[oracle]   {fault}");
        }

        return faults.Count == 0;
    }

    /// <summary>Repeats a call that throws until <see cref="TransientBudget"/> is spent, then lets it throw.</summary>
    internal static async Task<T> RetryAsync<T>(Func<Task<T>> call)
    {
        for (var deadline = DateTime.UtcNow + TransientBudget; ;)
        {
            try
            {
                return await call().ConfigureAwait(false);
            }
            catch (Exception ex) when (DateTime.UtcNow < deadline)
            {
                Console.WriteLine($"[oracle] retrying after {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
                await Task.Delay(2000).ConfigureAwait(false);
            }
        }
    }
}
