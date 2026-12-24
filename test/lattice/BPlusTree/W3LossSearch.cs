using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;
namespace Orleans.Lattice.Tests.BPlusTree;

[TestFixture, Explicit, NonParallelizable]
public sealed class W3LossSearch
{
    private sealed record Plan(int Seed)
    {
        private readonly Random _r = new(Seed);
        public int Partitions { get; private set; }
        public bool Eager, Faults;
        public int Slice, ReClassify, SaveMs, RowMs, ReadMs, TerminalMs, Shards, Leaves;
        public TimeSpan Retention, Barrier, Persist;
        public Plan Draw()
        {
            T Of<T>(params T[] o) => o[_r.Next(o.Length)];
            Partitions = Of(2, 4, 8);
            Eager = _r.Next(3) == 0;
            Faults = _r.Next(4) == 0;
            Slice = Of(4, 16, 256);
            ReClassify = Of(0, 2, 64);
            SaveMs = Of(0, 30, 400);
            RowMs = Of(0, 10, 60);
            ReadMs = Of(0, 5, 40);
            TerminalMs = Of(0, 10, 60);
            Shards = Of(1, 2, 4);
            Leaves = Of(12, 64, 4096);
            Retention = Of(TimeSpan.Zero, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(60));
            Barrier = TimeSpan.FromMilliseconds(Of(60, 250, 1500));
            Persist = Of(TimeSpan.Zero, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5));
            if (!Aimed) return this;
            Partitions = Of(2, 4, 8);
            Shards = Of(2, 4);
            Leaves = Of(24, 4096, 4096);
            Slice = Of(4, 8);
            ReClassify = Of(0, 4);
            LagSeconds = Of(1, 300, 300);
            SaveFails = Of(30, 60, 90);
            ReadFails = Of(0, 5, 15);
            SaveMs = Of(0, 30, 120);
            RowMs = Of(0, 10);
            ReadMs = Of(0, 3, 10);
            TerminalMs = Of(0, 10);
            LookupMs = Of(5, 20, 50);
            Eager = _r.Next(8) == 0;
            Retention = Of(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromSeconds(1));
            Barrier = TimeSpan.FromMilliseconds(Of(120, 250, 600));
            Persist = Of(TimeSpan.Zero, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(5));
            if (Wide)
            {
                Retention = Of(TimeSpan.Zero, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(60), TimeSpan.FromSeconds(60));
                Partitions = Of(1, 2, 4, 8);
                Leaves = Of(12, 24, 64, 4096);
                Shards = 2;
                Reshard = Splits ? Of(1, 2) : Of(0, 1, 2);
            }
            var off = (Environment.GetEnvironmentVariable("W3_OFF") ?? "").Split(',');
            if (off.Contains("retention")) Retention = TimeSpan.FromSeconds(60);
            if (off.Contains("saves")) { SaveFails = 0; Faults = false; }
            if (off.Contains("reads")) ReadFails = 0;
            if (off.Contains("eager")) Eager = false;
            if (off.Contains("lookup")) LookupMs = 0;
            return this;
        }
        public static readonly bool Aimed = Environment.GetEnvironmentVariable("W3_AIMED") == "1";
        public static readonly bool Deletes = Environment.GetEnvironmentVariable("W3_DELETES") == "1";
        public static readonly bool Kill = Environment.GetEnvironmentVariable("W3_KILL") == "1";
        public static readonly bool TrimsDuringReshard = Environment.GetEnvironmentVariable("W3_TRIM") == "1";
        /// <summary>#7032: range deletes and rewrites inside a split, while leaves of the new shard open again.</summary>
        public static readonly bool Splits = Environment.GetEnvironmentVariable("W3_SPLITS") == "1";
        public static readonly bool Mark7006 = Environment.GetEnvironmentVariable("W3_MARK7006") == "1";
        public static readonly bool Wide = Environment.GetEnvironmentVariable("W3_WIDE") == "1";
        public int Reshard;
        /// <summary>A tree declared as a counter tree refuses every delete, so its counters are only increased.</summary>
        public bool CountersDeclared => Seed % 3 == 0;
        public int LagSeconds = 1, SaveFails, LookupMs, ReadFails;
        public string Text => $"aimed={Aimed} wide={Wide} deletes={Deletes} declared={CountersDeclared} kill={Kill} splits={Splits} trims={TrimsDuringReshard} reshard={Reshard} lag={LagSeconds} saveFails={SaveFails} lookupMs={LookupMs} readFails={ReadFails} seed={Seed} partitions={Partitions} shards={Shards} leafKeys={Leaves} eager={Eager} faults={Faults} slice={Slice} reclassify={ReClassify} saveMs={SaveMs} rowMs={RowMs} readMs={ReadMs} terminalMs={TerminalMs} retention={Retention.TotalSeconds} barrier={Barrier.TotalMilliseconds} persist={Persist.TotalSeconds}";
    }

    private static Plan s_plan = null!;
    private static SlowStorage s_storage = null!;
    private static volatile bool s_disturb;
    /// <summary>Per tree, how many splits have made their copy.</summary>
    private static readonly ConcurrentDictionary<string, int> s_switches = new();
    private static Stopwatch s_clock = new();
    private static readonly ConcurrentQueue<(long At, string Leaf, Func<string[], string> Text)> s_notes = new();
    private static readonly ConcurrentDictionary<(string Tree, int Partition, long Offset), WalEntry> s_log = new();
    private static string Hex(GrainId id) => id.Key.ToString()!.Split('/')[^1];

    private sealed class Notes : ILoggerProvider, ILogger
    {
        public ILogger CreateLogger(string name) => name.Contains("BPlusLeafGrain") || name.Contains("LeafOpeningReport") ? this : Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;
        public IDisposable? BeginScope<T>(T state) where T : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        public void Log<T>(LogLevel level, EventId id, T state, Exception? ex, Func<T, Exception?, string> format)
        {
            var text = format(state, ex);
            var m = System.Text.RegularExpressions.Regex.Match(text, "[0-9a-f]{32}");
            if (m.Success) s_notes.Enqueue((s_clock.ElapsedMilliseconds, m.Value, _ => "LOG " + text[..Math.Min(700, text.Length)] + (ex is null ? "" : " EX " + ex.GetType().Name + " " + ex.Message[..Math.Min(120, ex.Message.Length)])));
        }
        public void Dispose() { }
    }

    private static void NoteWrite(GrainId id, object? state, string how)
    {
        if (state is LeafNodeState row)
        {
            var text = $"ROW{how} cp=[{row.ProjectionCheckpointOffset}|{string.Join(',', row.ProjectionCheckpointOffsetsByPartition ?? [])}] ledger=[{string.Join(' ', (row.UnresolvedReplayWork ?? []).Select(w => $"p{w.Partition}#{w.Offset}:{w.Mutation.Kind}:{w.Mutation.Key}:{w.Mutation.TransactionId.ToString()[..4]}"))}] range=[{row.LowKeyInclusive},{row.HighKeyExclusive})";
            s_notes.Enqueue((s_clock.ElapsedMilliseconds, Hex(id), _ => text));
        }
        else if (state is WalMaterialiserPinState pins) NotePins(id, pins);
        else if (state is LeafSnapshotBlob blob)
        {
            var rows = new Dictionary<string, string>();
            foreach (var r in blob.EnumerateRows()) rows[r.Key] = (r.Value.IsTombstone ? "deleted" : r.Value.Value is { } v ? Encoding.UTF8.GetString(v) : "?") + "@" + r.Value.Timestamp;
            var text = $"SNAPSHOT{how} coverage=[{string.Join(',', blob.SnapshotOffsetsByPartition ?? [])}] unapplied=[{string.Join(' ', (blob.UnappliedReplayRecords ?? []).Select(u => $"p{u.Partition}#{u.Offset}"))}] rows={rows.Count}";
            s_notes.Enqueue((s_clock.ElapsedMilliseconds, Hex(id), keys => text + " " + string.Join(' ', keys.Select(k => $"{k}={rows.GetValueOrDefault(k, "-")}"))));
        }
    }

    private static readonly ConcurrentQueue<string> s_opens = new();
    private static readonly ConcurrentDictionary<string, long> s_pins = new();

    private static void NotePins(GrainId id, WalMaterialiserPinState pins)
    {
        foreach (var (name, offset) in pins.Offsets)
        {
            var leaf = System.Text.RegularExpressions.Regex.Match(name, "[0-9a-f]{32}|[0-9a-f]{8}-[0-9a-f-]{27}").Value.Replace("-", "");
            var key = $"{id.Key}|{name}";
            if (leaf.Length == 0 || (s_pins.TryGetValue(key, out var before) && before == offset)) continue;
            s_pins[key] = offset;
            s_notes.Enqueue((s_clock.ElapsedMilliseconds, leaf, _ => $"PIN {name} = {offset} frontier {(pins.Pins.TryGetValue(name, out var frontier) && frontier.WallClockTicks > 0 ? "real" : "zero")}"));
        }
    }

    [Test]
    public async Task Search()
    {
        var until = DateTime.UtcNow.AddSeconds(int.Parse(Environment.GetEnvironmentVariable("W3_SECONDS") ?? "60"));
        var seed = int.Parse(Environment.GetEnvironmentVariable("W3_SEED") ?? "1");
        var count = int.Parse(Environment.GetEnvironmentVariable("W3_TREES") ?? "10");
        var log = Environment.GetEnvironmentVariable("W3_OUT")!;
        var (clusters, trees, batches, losses, errors) = (0, 0, 0, 0, 0);
        var fixedPlans = (Environment.GetEnvironmentVariable("W3_PLANS") ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries).Select(int.Parse).ToArray();
        for (; DateTime.UtcNow < until; seed++)
        {
            s_plan = new Plan(fixedPlans.Length > 0 ? fixedPlans[seed % fixedPlans.Length] : seed).Draw();
            s_storage = new SlowStorage();
            W3Probe.Counts.TryAdd("trimmed", 0);
            try
            {
                var results = await RunClusterAsync(seed, count).WaitAsync(TimeSpan.FromMinutes(4));
                clusters++;
                trees += results.Count;
                batches += results.Sum(r => r.Acknowledged);
                foreach (var r in results.Where(r => r.Loss is not null))
                {
                    if (Class(r.Loss!) == "LOSS") losses++; else W3Probe.Count("TREES " + Class(r.Loss!));
                    await File.AppendAllTextAsync(log, $"{Class(r.Loss!)} {s_plan.Text}\n{r.Loss}\n");
                }
            }
            catch (Exception ex)
            {
                errors++;
                await File.AppendAllTextAsync(log, $"ERROR {s_plan.Text}\n{ex.ToString()[..Math.Min(1500, ex.ToString().Length)]}\n");
            }

            await File.AppendAllTextAsync(log, $"{DateTime.UtcNow:HH:mm:ss} seed {seed}: clusters={clusters} trees={trees} batches={batches} LOSSES={losses} errors={errors} | {string.Join("; ", W3Probe.Counts.OrderBy(c => c.Key).Select(c => $"{c.Key}={c.Value}"))}\n");
        }
    }

    private static string Class(string loss)
    {
        var wrong = loss.Split('\n').Where(l => l.Contains(" want ") && !l.Contains("read unread") && !l.Contains("NOT IN THE LOG")).ToList();
        return wrong.Count == 0 ? loss.Contains("LeafProjectionStaleException") ? "REFUSED" : "UNREADABLE" : wrong.All(l => l.Contains("#7006")) ? "KNOWN7006" : "LOSS";
    }

    private sealed record Result(int Acknowledged, string? Loss);
    private sealed class Entry { public string Key = ""; public string? Value; public long At; public bool Lost, Known, Counter; public string[]? Allowed; public string? Open7033; public ILattice? Tree; public string Story = ""; public bool Unsure; }

    private static async Task<List<Result>> RunClusterAsync(int seed, int count)
    {
        var builder = new TestClusterBuilder(2);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        if (s_plan.Eager) builder.AddSiloBuilderConfigurator<EagerAppendFenceSiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        try
        {
            var clock = Stopwatch.StartNew();
            s_clock = clock;
            s_notes.Clear();
            s_log.Clear();
            s_pins.Clear();
            var states = Enumerable.Range(0, count).Select(i => new TreeRun(cluster, $"w3-{seed}-{i}", new Random(seed * 1000 + i), clock)).ToList();
            s_disturb = false;
            var registering = Stopwatch.StartNew();
            foreach (var s in states) await s.RegisterAsync();
            W3Probe.Count("ms to register", registering.ElapsedMilliseconds);
            s_disturb = true;
            var running = Task.WhenAll(states.Select(s => s.WriteAsync()));
            if (seed % 2 == 0)
            {
                await Task.WhenAny(running, Task.Delay(3000 + seed * 37 % 2500));
                var kill = Plan.Kill && seed % 4 == 0;
                if (kill) await cluster.KillSiloAsync(cluster.SecondarySilos[0]); else await cluster.StopSiloAsync(cluster.SecondarySilos[0]);
                await cluster.StartAdditionalSiloAsync();
                W3Probe.Count(kill ? "silo killed" : "silo replaced");
            }

            await running;
            s_disturb = false;
            return [.. await Task.WhenAll(states.Select(s => s.CheckAsync()))];
        }
        finally
        {
            try { await cluster.StopAllSilosAsync().WaitAsync(TimeSpan.FromSeconds(60)); } catch { }
            await cluster.DisposeAsync();
        }
    }

    private sealed class TreeRun(TestCluster cluster, string id, Random random, Stopwatch clock)
    {
        private readonly ConcurrentQueue<string> _story = new();
        private readonly List<Entry> _all = [];
        private ILattice _tree = null!, _other = null!, _counterTree = null!;
        private readonly ConcurrentQueue<string> _counterKeys = new();
        private int _acknowledged;
        private bool _writing = true;
        private int Next(int n) { lock (random) return random.Next(n); }
        private void Tell(string what) => _story.Enqueue($"{clock.ElapsedMilliseconds,6} {what}");
        private IServiceProvider Services => ((InProcessSiloHandle)cluster.Primary!).SiloHost.Services;

        public async Task RegisterAsync()
        {
            var registry = cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
            foreach (var t in Plan.Deletes ? new[] { id, id + "-b", id + CounterSuffix } : [id, id + "-b"])
                await registry.RegisterAsync(t, new TreeRegistryEntry { ShardCount = s_plan.Shards, MaxLeafKeys = s_plan.Leaves, WalPartitions = s_plan.Partitions });
            _tree = cluster.Client.GetGrain<ILattice>(id);
            _other = cluster.Client.GetGrain<ILattice>(id + "-b");
            _counterTree = cluster.Client.GetGrain<ILattice>(id + CounterSuffix);
        }

        private static async Task<bool> TryAsync(Func<Task> action)
        {
            try { await action().WaitAsync(TimeSpan.FromSeconds(40)); return true; } catch (Exception ex) { W3Probe.Count("failed " + ex.GetType().Name); return false; }
        }

        public async Task WriteAsync()
        {
            var disturb = Plan.Aimed ? Task.CompletedTask : DisturbAsync();
            if (Plan.Aimed)
            {
                try { await AimAsync(); }
                finally { _writing = false; await disturb; }
                return;
            }

            await Task.WhenAll(Enumerable.Range(0, 4).Select(WriterAsync));
            _writing = false;
            await disturb;
        }

        private async Task WriterAsync(int writer)
        {
            var end = clock.ElapsedMilliseconds + 6000 + Next(3000);
            for (var i = 0; clock.ElapsedMilliseconds < end; i++)
            {
                var kind = Next(10);
                var entries = Enumerable.Range(0, kind == 9 ? 1 : 1 + Next(4)).Select(k => new Entry { Key = $"{(char)('a' + Next(26))}{writer}-{i:D4}-{k}" }).ToList();
                for (var version = 1; version <= 2; version++)
                {
                    var value = $"{writer}.{i}.{version}";
                    List<KeyValuePair<string, byte[]>> pairs = [.. entries.Select(e => KeyValuePair.Create(e.Key, Bytes(value)))];
                    var from = clock.ElapsedMilliseconds;
                    var ok = await TryAsync(() =>
                    {
                        if (kind < 4) return _tree.SetManyAtomicAsync(pairs);
                        if (kind < 8)
                        {
                            var batch = cluster.Client.BeginAtomicWrite(Guid.NewGuid().ToString("N")).ForTree(id);
                            foreach (var p in pairs) batch.Set(p.Key, p.Value);
                            batch.ForTree(id + "-b").Set(pairs[0].Key, pairs[0].Value);
                            return batch.CommitAsync();
                        }

                        return kind == 8 ? _tree.SetManyAsync(pairs) : version == 1 ? _tree.SetAsync(pairs[0].Key, pairs[0].Value) : _tree.DeleteRangeAsync(pairs[0].Key, pairs[0].Key + "\0");
                    });
                    foreach (var e in entries)
                    {
                        e.Story += $" v{version}/k{kind}@{from}-{clock.ElapsedMilliseconds}{(ok ? "" : "?")}";
                        e.At = clock.ElapsedMilliseconds;
                        if (ok) e.Value = kind == 9 && version == 2 ? null : value; else e.Unsure = true;
                    }

                    if (!ok) break;
                    Interlocked.Increment(ref _acknowledged);
                    if (Next(3) == 0) await Task.Delay(Next(60));
                }

                lock (_all) _all.AddRange(entries);
                if (Next(6) == 0)
                    await TryAsync(() => _tree.SetManyAsync([.. Enumerable.Range(0, 60).Select(f => KeyValuePair.Create($"{(char)('a' + f % 26)}f{f}", Bytes("filler")))]));
                if (Next(4) == 0) await Task.Delay(Next(250));
            }
        }

        private async Task AimAsync()
        {
            var map = (await _tree.GetRoutingAsync(forceRefresh: true)).Map;
            var mine = new Queue<string>();
            var others = new List<string>();
            for (var i = 0; mine.Count < 1500 || others.Count < 600; i++)
            {
                var key = $"k{(i * 7919 % 100_003):D6}";
                if (map.Resolve(key) == 0) mine.Enqueue(key); else others.Add(key);
            }

            var trims = new List<Task>();
            W3Probe.TrimPauseMs = Plan.TrimsDuringReshard ? 300 : 0;
            var counterFill = new List<string>();
            if (Plan.Deletes)
            {
                var counterMap = (await _counterTree.GetRoutingAsync(forceRefresh: true)).Map;
                for (var i = 0; _counterKeys.Count < 400 || counterFill.Count < 200; i++)
                {
                    var key = $"n{(i * 7919 % 100_003):D6}";
                    if (counterMap.Resolve(key) == 0) _counterKeys.Enqueue(key); else counterFill.Add(key);
                }
            }

            for (var round = 0; round < 6; round++)
            {
                var burst = new List<Task>();
                if (Plan.Deletes)
                {
                    for (var b = 0; b < 4 + Next(5); b++) burst.Add(DeleteShapeAsync(mine.Dequeue(), Next(7)));
                    for (var f = Next(3) * 20; f > 0; f--) { var filler = counterFill[Next(counterFill.Count)]; burst.Add(TryAsync(() => _counterTree.GCounter(filler).IncrementAsync("f", 1))); }
                }
                for (var b = 0; b < 3 + Next(10); b++)
                    burst.Add(ChangeAsync(round, b, [.. Enumerable.Range(0, 1 + Next(3)).Select(_ => mine.Dequeue())], Plan.Wide ? Next(8) : Next(b == 0 ? 2 : 4)));
                await Task.WhenAll(burst);
                var size = Next(3) switch { 0 => 0, 1 => 60, _ => 240 };
                for (var f = 0; f < size; f += 60)
                    await TryAsync(() => _tree.SetManyAsync([.. Enumerable.Range(0, 60).Select(_ => KeyValuePair.Create(others[Next(others.Count)], Bytes("filler")))]));
                if (Next(2) == 0) await TryAsync(() => _tree.SetManyAtomicAsync([KeyValuePair.Create(others[0], Bytes("later"))]));
                if (s_plan.Retention > TimeSpan.Zero) await Task.Delay(1100);
                if (Next(2) == 0) { await TryAsync(() => _tree.SetManyAtomicAsync([KeyValuePair.Create(others[1], Bytes("later"))])); }

                if (s_plan.Reshard > 0 && round is 1 or 3)
                {
                    var to = (s_plan.Reshard == 1) == (round == 1) ? 4 : 2;
                    Tell($"reshard to {to}");
                    if (Plan.Splits)
                    {
                        var groups = Enumerable.Range(0, 30).Select(g => Enumerable.Range(0, 8).Select(k => $"x{round}{g:D2}-{k}").ToArray()).ToList();
                        var first = await TryAsync(() => _tree.SetManyAsync([.. groups.SelectMany(g => g).Select(k => KeyValuePair.Create(k, Bytes("first")))]));
                        if (first) trims.Add(Task.WhenAll(groups.Select(g => RewriteInsideSplitAsync(g))));
                        trims.Add(ReopenNewShardsAsync());
                    }

                    if (Plan.TrimsDuringReshard) trims.Add(Task.Run(async () => { for (var n = 0; n < 12; n++) { await TrimAsync(id); await Task.Delay(50); } }));
                    if (await TryAsync(() => _tree.ReshardAsync(to))) W3Probe.Count("reshard started");
                }

                IBPlusLeafGrain? leaf = null;
                await TryAsync(async () => { var leaves = await LeavesAsync(id, onlyFirst: true); leaf = leaves[Next(leaves.Count)]; });
                if (leaf is null) continue;
                Tell($"close {leaf.GetPrimaryKey().ToString()[..8]}");
                W3Probe.Count("closed");
                await TryAsync(() => leaf.ForceDeactivateAsync());
                var during = new List<Task> { TryAsync(async () => await leaf.CountAsync()) };
                if (Plan.Deletes)
                {
                    during.Add(TryAsync(async () =>
                    {
                        var counters = await LeavesAsync(id + CounterSuffix, onlyFirst: true);
                        var closed = counters[Next(counters.Count)];
                        await closed.ForceDeactivateAsync();
                        W3Probe.Count("closed counters");
                        if (Next(2) == 0) await closed.CaptureSnapshotAsync();
                        await closed.CountAsync();
                    }));
                    if (Next(2) == 0) during.Add(DeleteShapeAsync(mine.Dequeue(), Next(7)));
                    if (Next(3) == 0) during.Add(TrimAsync(id + CounterSuffix));
                }
                if (Next(2) == 0) during.Add(ChangeAsync(round, 50, [mine.Dequeue(), mine.Dequeue()], Next(Plan.Wide ? 8 : 4)));
                for (var c = Next(4); c > 0; c--)
                    during.Add(Task.Run(async () => { await Task.Delay(Next(400)); await TryAsync(() => leaf.CaptureSnapshotAsync()); }));
                during.Add(Task.Run(async () => { for (var c = 0; c < 6; c++) { await TryAsync(async () => await leaf.CountAsync()); await Task.Delay(Next(80)); } }));
                if (Next(3) == 0) during.Add(TrimAsync(id));
                await Task.WhenAll(during);
            }

            await Task.WhenAll(trims);
        }

        private async Task RewriteInsideSplitAsync(string[] keys)
        {
            // Most of them begin when a split has made its copy and is about to switch; the others at any time.
            var seen = s_switches.GetValueOrDefault(id);
            if (Next(4) == 0) await Task.Delay(Next(6000));
            else
            {
                for (var end = clock.ElapsedMilliseconds + 12_000; clock.ElapsedMilliseconds < end && s_switches.GetValueOrDefault(id) < seen + 1 + Next(3); ) await Task.Delay(20);
                await Task.Delay(Next(500));
                W3Probe.Count("rewrite begun at a switch");
            }

            var from = clock.ElapsedMilliseconds;
            var ok = await TryAsync(async () =>
            {
                await _tree.DeleteRangeAsync(keys[0], keys[^1] + "\0");
                if (Next(2) == 0) await Task.Delay(Next(400));
                KeyValuePair<string, byte[]>[] second = [.. keys.Select(k => KeyValuePair.Create(k, Bytes("second")))];
                switch (Next(3))
                {
                    case 0: await _tree.SetManyAsync([.. second]); break;
                    case 1: await _tree.SetManyAtomicAsync([.. second]); break;
                    default: foreach (var (key, value) in second) await _tree.SetAsync(key, value); break;
                }
            });
            if (ok) { Interlocked.Increment(ref _acknowledged); W3Probe.Count("rewrites beside a split"); }
            lock (_all) _all.AddRange(keys.Select(k => new Entry { Key = k, Value = "second", Unsure = !ok, At = clock.ElapsedMilliseconds, Story = $" split-rewrite@{from}-{clock.ElapsedMilliseconds}{(ok ? "" : "?")}" }));
        }

        /// <summary>A split's new shard is not in the map yet, so every shard number is asked for its first leaf.</summary>
        private async Task ReopenNewShardsAsync()
        {
            var end = clock.ElapsedMilliseconds + 14_000;
            await Task.WhenAll(Enumerable.Range(1, 5).Select(ReopenAsync));

            async Task ReopenAsync(int shard)
            {
                while (clock.ElapsedMilliseconds < end)
                {
                    await TryAsync(async () =>
                    {
                        if (await cluster.Client.GetGrain<IShardRootGrain>($"{id}/{shard}").GetLeftmostLeafIdAsync() is not { } leafId) return;
                        var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
                        await leaf.ForceDeactivateAsync();
                        await leaf.CountAsync();
                        W3Probe.Count("leaf of a receiving shard reopened");
                    });
                    await Task.Delay(Next(80));
                }
            }
        }

        /// <summary>The shapes of #7006, #7021 and #7022, and a new key written while a range delete runs.</summary>
        private async Task DeleteShapeAsync(string key, int shape)
        {
            if (s_plan.CountersDeclared && shape >= 2) shape = 6;
            var from = clock.ElapsedMilliseconds;
            var counter = shape >= 2;
            if (counter && !_counterKeys.TryDequeue(out key!)) return;
            var entry = new Entry { Key = key, Counter = counter, Tree = counter ? _counterTree : _tree };
            Task Range() => entry.Tree.DeleteRangeAsync(key, key + "\0");
            Task Batch(string value) => _tree.SetManyAtomicAsync([KeyValuePair.Create(key, Bytes(value))]);
            Task Add(string replica, long amount) => _counterTree.GCounter(key).IncrementAsync(replica, amount);
            async Task AddInBatch(string replica, long amount)
            {
                var staged = await _counterTree.GCounter(key).StageIncrementAsync(replica, amount);
                if (await cluster.Client.BeginAtomicWrite(Guid.NewGuid().ToString("N")).ForTree(id + CounterSuffix).Set(staged).CommitAsync() != CrossTreeAtomicWriteOutcome.Committed)
                    throw new InvalidOperationException("not committed");
            }

            var ok = await TryAsync(async () =>
            {
                switch (shape)
                {
                    case 0: await Batch("old"); await Range(); await Batch("new"); entry.Allowed = ["new"]; break;
                    case 1: await Task.WhenAll(Range(), Next(2) == 0 ? Batch("new") : _tree.SetAsync(key, Bytes("new"))); entry.Allowed = ["new", "absent"]; break;
                    case 2: await AddInBatch("a", 2); await _counterTree.DeleteAsync(key); entry.Allowed = ["0"]; break;
                    case 3: await Add("a", 2); await Range(); await Add("b", 5); entry.Allowed = ["5"]; break;
                    case 4: await AddInBatch("a", 2); await Range(); await AddInBatch("b", 5); entry.Allowed = ["5"]; break;
                    case 5:
                        // A batch on an undeclared tree stores the whole counter as it was when it was staged (documented).
                        var inBatch = Next(2) == 0;
                        await Add("a", 2);
                        var single = Next(2) == 0;
                        await Task.WhenAll(single ? _counterTree.DeleteAsync(key) : Range(), inBatch ? AddInBatch("b", 5) : Add("b", 5));
                        entry.Allowed = inBatch ? ["5", "0", "7"] : ["5", "0"];
                        if (!inBatch && !single) entry.Open7033 = "7"; // a known fault that stays open: counted by name, not a loss
                        break;
                    default: await AddInBatch("a", 2); await Add("b", 5); entry.Allowed = ["7"]; break;
                }
            });
            entry.Story = $" shape{shape}@{from}-{clock.ElapsedMilliseconds}{(ok ? "" : "?")}";
            (entry.Unsure, entry.At, entry.Value) = (!ok, clock.ElapsedMilliseconds, entry.Allowed?[0]);
            if (ok) { Interlocked.Increment(ref _acknowledged); W3Probe.Count("shape " + shape); }
            lock (_all) _all.Add(entry);
        }

        private async Task ChangeAsync(int round, int b, string[] keys, int kind)
        {
            var entries = keys.Select(k => new Entry { Key = k }).ToList();
            for (var version = 1; version <= 2; version++)
            {
                var value = $"{round}.{b}.{version}";
                var delete = kind is 3 or 4 or 5 && version == 2;
                var from = clock.ElapsedMilliseconds;
                List<KeyValuePair<string, byte[]>> pairs = [.. keys.Select(k => KeyValuePair.Create(k, Bytes(value)))];
                var ok = await TryAsync(async () =>
                {
                    if (kind == 7) await _tree.PnCounter($"c{id}-{round}-{b}").IncrementAsync("w", 1);
                    else if (kind == 6)
                    {
                        var batch = cluster.Client.BeginAtomicWrite(Guid.NewGuid().ToString("N")).ForTree(id);
                        foreach (var p in pairs) batch.Set(p.Key, p.Value);
                        batch.ForTree(id + "-b").Set(pairs[0].Key, pairs[0].Value);
                        await batch.CommitAsync();
                    }
                    else if (delete && kind == 4) foreach (var k in keys) await _tree.DeleteAsync(k);
                    else if (delete) foreach (var k in keys) await _tree.DeleteRangeAsync(k, k + "\0");
                    else if (kind == 3) await _tree.SetManyAsync(pairs);
                    else await _tree.SetManyAtomicAsync(pairs);
                });
                foreach (var e in entries)
                {
                    e.Story += $" v{version}/a{kind}@{from}-{clock.ElapsedMilliseconds}{(ok ? "" : "?")}";
                    e.At = clock.ElapsedMilliseconds;
                    if (ok) e.Value = delete ? null : value; else e.Unsure = true;
                }

                if (kind == 7)
                {
                    _counters[$"c{id}-{round}-{b}"] = ok ? version : -1;
                    if (!ok) return;
                }

                if (!ok) break;
                Interlocked.Increment(ref _acknowledged);
            }

            if (kind == 7) return;
            foreach (var e in entries) e.Known = Plan.Mark7006 && kind == 5;
            lock (_all)
            {
                _all.AddRange(entries);
                if (kind == 6) _all.Add(new Entry { Key = entries[0].Key, Value = entries[0].Value, Unsure = entries[0].Unsure, Story = entries[0].Story + " other tree", At = entries[0].At, Tree = _other });
            }
        }

        private readonly ConcurrentDictionary<string, int> _counters = new();

        private async Task<string> CountersAsync(string when)
        {
            var text = "";
            foreach (var (key, want) in _counters.Where(c => c.Value > 0))
            {
                long? read = null;
                for (var tries = 0; tries < 40 && read != want; tries++)
                {
                    try { read = await _tree.PnCounter(key).ValueAsync(); if (tries > 6) break; } catch (Exception) { }
                    if (read != want) await Task.Delay(300);
                }

                if (read != want) text += $"  {key} want {want} read {(read is { } r ? r.ToString() : "unread")} counter\n";
            }

            return text.Length == 0 ? "" : $" {when} counters:\n{text}";
        }

        private async Task<List<IBPlusLeafGrain>> LeavesAsync(string tree, bool onlyFirst = false)
        {
            var leaves = new List<IBPlusLeafGrain>();
            var shards = onlyFirst ? [0] : tree == id && Plan.Wide ? (await _tree.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices() : Enumerable.Range(0, s_plan.Shards);
            foreach (var s in shards)
            {
                var next = await cluster.Client.GetGrain<IShardRootGrain>($"{tree}/{s}").GetLeftmostLeafIdAsync();
                while (next is { } leafId && leaves.Count < 500)
                {
                    var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(leafId);
                    leaves.Add(leaf);
                    next = (await leaf.GetKeyRangeAndNextSiblingAsync()).NextSibling;
                }
            }

            return leaves;
        }

        private async Task TrimAsync(string tree) =>
            await TryAsync(async () =>
            {
                await KeepLogAsync(tree);
                Tell($"trim {tree} begins");
                W3Probe.Count("trimmed", (await Services.GetRequiredService<ILatticeWalGc>().RunOnceAsync(tree)).EntriesTrimmed);
                var tails = await Task.WhenAll(Enumerable.Range(0, s_plan.Partitions).Select(p => TailAsync(tree, p)));
                Tell($"trim {tree} ended, oldest readable [{string.Join(',', tails)}]");
            });

        private async Task<long> TailAsync(string tree, int partition)
        {
            await foreach (var e in Services.GetRequiredService<IWalStorageProvider>().ReadAsync(tree, partition, -1, 1, CancellationToken.None)) return e.Offset;
            return -1;
        }

        private async Task KeepLogAsync(string tree)
        {
            for (var p = 0; p < s_plan.Partitions; p++)
                await foreach (var e in Services.GetRequiredService<IWalStorageProvider>().ReadAsync(tree, p, -1, 1_000_000, CancellationToken.None))
                    s_log[(tree, p, e.Offset)] = e;
        }

        private async Task DisturbAsync()
        {
            while (_writing)
            {
                await Task.Delay(50 + Next(700));
                await TryAsync(async () =>
                {
                    var leaves = await LeavesAsync(id);
                    if (leaves.Count == 0) return;
                    var leaf = leaves[Next(leaves.Count)];
                    var name = leaf.GetPrimaryKey().ToString()[..8];
                    switch (Next(8))
                    {
                        case < 4: Tell($"close {name}"); W3Probe.Count("closed"); await leaf.ForceDeactivateAsync(); if (Next(2) == 0) await leaf.CountAsync(); break;
                        case 4: Tell($"drive {name}"); await leaf.DriveStarvedCheckpointAsync(); break;
                        case 5: Tell($"capture {name}"); await leaf.CaptureSnapshotAsync(); break;
                        default: Tell("trim"); await TrimAsync(id); break;
                    }
                });
            }
        }

        private async Task<string> ReadAllAsync(string when)
        {
            var bad = new List<string>();
            foreach (var chunk in _all.Where(e => !e.Unsure).Chunk(50))
            {
                foreach (var (entry, read) in await Task.WhenAll(chunk.Select(async e => (e, await ReadAsync(e)))))
                {
                    // What an overlap may leave is open once; every later read must agree with the first.
                    if (entry.Open7033 == read) { W3Probe.Count("#7033, open on purpose"); (entry.Open7033, entry.Allowed) = (null, [read]); }
                    if (entry.Allowed?.Contains(read) == true) { entry.Allowed = [read]; entry.Value = read; }
                    if (read != (entry.Value ?? "absent") && (entry.Lost = true)) bad.Add($"  {entry.Key} p{WalPartitionHash.Compute(entry.Key, s_plan.Partitions)} want {entry.Value ?? "absent"} read {read}{(entry.Known && read != "absent" ? " #7006" : "")} |{entry.Story}");
                }
            }

            if (bad.Count == 0) return "";
            return $" {when}: {bad.Count} wrong\n{string.Join('\n', bad.Take(40))}\n";
        }

        private async Task<string> ReadAsync(Entry e)
        {
            var read = "unread";
            for (var tries = 0; tries < 60; tries++)
            {
                try
                {
                    read = e.Counter ? (await _counterTree.GCounter(e.Key).ValueAsync()).ToString()
                        : await (e.Tree ?? _tree).GetAsync(e.Key) is { } v ? Encoding.UTF8.GetString(v) : "absent";
                    if (e.Allowed?.Contains(read) == true || read == (e.Value ?? "absent") || tries > 6) return read;
                }
                catch (Exception ex) { read = $"unread {ex.GetType().Name} {ex.Message[..Math.Min(160, ex.Message.Length)]}"; }
                await Task.Delay(300);
            }

            return read;
        }

        public async Task<Result> CheckAsync()
        {
            var wrong = await ReadAllAsync("live") + await CountersAsync("live");
            for (var round = 1; round <= 2; round++)
            {
                await TryAsync(async () => { foreach (var leaf in await LeavesAsync(id)) await leaf.ForceDeactivateAsync(); });
                if (Plan.Deletes) await TryAsync(async () => { foreach (var leaf in await LeavesAsync(id + CounterSuffix)) await leaf.ForceDeactivateAsync(); });
                await Task.Delay(200);
                wrong += await ReadAllAsync($"after opening {round}") + await CountersAsync($"after opening {round}");
                await TrimAsync(id);
            }

            try { W3Probe.Count("leaves at the end", (await LeavesAsync(id)).Count); if (wrong.Length > 0) wrong += await NeighboursAsync(); } catch (Exception ex) { wrong += ex.Message; }
            if (wrong.Contains("read unread")) W3Probe.Count("keys that could not be read");
            return new Result(_acknowledged, wrong.Length == 0 ? null : $"tree {id}\n{wrong}{string.Join('\n', _story)}\n");
        }

        private async Task<string> NeighboursAsync()
        {
            var text = new StringBuilder();
            var map = (await _tree.GetRoutingAsync(forceRefresh: true)).Map;
            var spans = new List<(int Shard, string Leaf, string Low)>();
            foreach (var s in map.GetPhysicalShardIndices())
            {
                var next = await cluster.Client.GetGrain<IShardRootGrain>($"{id}/{s}").GetLeftmostLeafIdAsync();
                while (next is { } leafId)
                {
                    var link = await cluster.Client.GetGrain<IBPlusLeafGrain>(leafId).GetKeyRangeAndNextSiblingAsync();
                    spans.Add((s, leafId.GetGuidKey().ToString()[..8], link.KeyRange.LowKeyInclusive ?? ""));
                    next = link.NextSibling;
                }
            }

            string LeafOf(string key)
            {
                var s = map.Resolve(key);
                var hit = spans.Where(x => x.Shard == s && string.CompareOrdinal(x.Low, key) <= 0).OrderBy(x => x.Low, StringComparer.Ordinal).Last();
                return $"s{hit.Shard}/{hit.Leaf}";
            }

            foreach (var leaf in _all.Where(e => e.Tree is null || e.Tree == _tree).GroupBy(e => LeafOf(e.Key)).Where(g => g.Any(e => e.Lost)))
            {
                text.AppendLine($" leaf {leaf.Key}, all keys in order of time:");
                await KeepLogAsync(id);
                for (var p = 0; p < s_plan.Partitions; p++)
                {
                    var tail = await TailAsync(id, p);
                    var own = s_log.Where(l => l.Key.Tree == id && l.Key.Partition == p && l.Value.Mutation.ShardIndex == int.Parse(leaf.Key.Split('/')[0][1..])).Select(l => l.Key.Offset).DefaultIfEmpty(-1).Min();
                    text.AppendLine($"  LOG p{p}: oldest readable {tail}, first record of the leaf's shard {own}{(own >= 0 && tail > own ? " TRIMMED PAST IT" : "")}");
                    foreach (var e in leaf.Where(e => e.Lost && WalPartitionHash.Compute(e.Key, s_plan.Partitions) == p))
                    {
                        var left = s_log.Where(l => l.Key.Tree == id && l.Key.Partition == p && l.Key.Offset >= tail && l.Value.Mutation.Key == e.Key).OrderBy(l => l.Key.Offset).Select(l => l.Value.Mutation).ToList();
                        var held = e.Value is { } v ? left.Any(m => m.Value is { } b && Encoding.UTF8.GetString(b) == v) : left.Count == 0 || left[^1].Kind is MutationKind.Delete or MutationKind.DeleteRange;
                        if (!held) text.AppendLine($"  NOT IN THE LOG {e.Key} want {e.Value ?? "absent"}, {left.Count} records left");
                    }
                }
                var keys = leaf.Where(e => e.Lost).Select(e => e.Key).ToArray();
                var hex = leaf.Key.Split('/')[1];
                var records = s_log.Where(l => l.Key.Tree == id).OrderBy(l => l.Key.Partition).ThenBy(l => l.Key.Offset).ToList();
                var sagas = records.Where(l => keys.Contains(l.Value.Mutation.Key)).Select(l => l.Value.Mutation.TransactionId).Where(x => x != Guid.Empty).ToHashSet();
                foreach (var l in records.Where(l => keys.Contains(l.Value.Mutation.Key) || sagas.Contains(l.Value.Mutation.TransactionId)))
                    text.AppendLine($"  WAL p{l.Key.Partition}#{l.Key.Offset} {l.Value.Mutation.Kind} {l.Value.Mutation.Key} s{l.Value.Mutation.ShardIndex} tx={l.Value.Mutation.TransactionId.ToString()[..4]} prepared={l.Value.Mutation.IsPrepared} {(l.Value.Mutation.Value is { } v ? Encoding.UTF8.GetString(v) : "")}");
                foreach (var n in s_notes.Where(n => n.Leaf.StartsWith(hex, StringComparison.Ordinal))) text.AppendLine($"  @{n.At,6} {n.Text(keys)}");
                foreach (var l in records.Where(l => l.Key.Offset < 24)) text.AppendLine($"  FIRST p{l.Key.Partition}#{l.Key.Offset} {l.Value.Mutation.Kind} {l.Value.Mutation.Key} s{l.Value.Mutation.ShardIndex} end={l.Value.Mutation.EndExclusiveKey}");
                foreach (var n in s_notes.Where(n => !n.Leaf.StartsWith(hex, StringComparison.Ordinal))) { var note = n.Text([]); if (note.StartsWith("PIN", StringComparison.Ordinal) && note.Contains(id + "_", StringComparison.Ordinal)) text.AppendLine($"  TREE @{n.At,6} {note}"); }
                foreach (var e in leaf.OrderBy(e => e.At)) text.AppendLine($"  {(e.Lost ? "LOST" : e.Unsure ? "?   " : "ok  ")} {e.Key} p{WalPartitionHash.Compute(e.Key, s_plan.Partitions)} {e.Story}");
            }

            return text.ToString();
        }

        private static byte[] Bytes(string v) => Encoding.UTF8.GetBytes(v);
    }

    private const string CounterSuffix = "-counters";

    private sealed class CounterTrees : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => s_plan.CountersDeclared && treeId.EndsWith(CounterSuffix, StringComparison.Ordinal) ? LatticeMergeMode.GCounter : null;
    }

    private static Task Pause(int ms) => ms == 0 || !s_disturb ? Task.CompletedTask : Task.Delay(Random.Shared.Next(ms + 1));

    private sealed class SlowStorage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();
        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ReadStateAsync(stateName, grainId, grainState);
        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            var snapshot = stateName == "leaf-snapshot";
            if (snapshot) await Pause(s_plan.SaveMs); else if (grainState.State is LeafNodeState) await Pause(s_plan.RowMs);
            if (s_disturb && snapshot && Random.Shared.Next(100) < s_plan.SaveFails && Refused(grainId, grainState.State)) throw new TimeoutException("not saved");
            var fault = s_disturb && s_plan.Faults && snapshot ? Random.Shared.Next(12) : -1;
            if (fault == 0) throw new TimeoutException("not saved");
            await _inner.WriteStateAsync(stateName, grainId, grainState);
            NoteWrite(grainId, grainState.State, fault == 1 ? " (unanswered)" : "");
            if (fault == 1) throw new TimeoutException("saved, unanswered");
        }
        private static bool Refused(GrainId id, object? state) { NoteWrite(id, state, " REFUSED"); return true; }
        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private sealed class Delays : IIncomingGrainCallFilter
    {
        public async Task Invoke(IIncomingGrainCallContext context)
        {
            var name = context.ImplementationMethod.Name;
            if (context.Grain is ILeafReplayCoordinatorGrain or IWalShardGrain && name.StartsWith("Read", StringComparison.Ordinal)) {
                await Pause(s_plan.ReadMs);
                if (s_disturb && Random.Shared.Next(100) < s_plan.ReadFails && name.StartsWith("Read", StringComparison.Ordinal)) { W3Probe.Count("log read failed"); throw new TimeoutException("the log did not answer"); }
            }
            else if (name == "GetStatusForSettlementAsync") await Pause(s_plan.LookupMs);
            else if (name is "ApplyTxTerminalAsync" or "AppendTxTerminalAsync") await Pause(s_plan.TerminalMs);
            await context.Invoke();
        }
    }

    /// <summary>A slow network between two shards: what one forwards to the other waits, and so does the switch of a split.</summary>
    private sealed class SlowSplit : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var wait = !s_disturb ? 0
                : context.SourceContext?.GrainInstance is ShardRootGrain && context.InterfaceMethod.DeclaringType == typeof(IShardRootGrain) ? Random.Shared.Next(2) * Random.Shared.Next(1200)
                : context.MethodName == nameof(IShardRootGrain.SealMovedSlotsAndEnterRejectAsync) ? 1000 + Random.Shared.Next(3000)
                : 0;
            if (wait > 0 && context.MethodName == nameof(IShardRootGrain.SealMovedSlotsAndEnterRejectAsync))
            {
                s_switches.AddOrUpdate(context.TargetId.Key.ToString()!.Split((char)47)[0], 1, (_, n) => n + 1);
                W3Probe.Count("switch slowed");
            }

            if (wait > 0)
            {
                W3Probe.Count("call between shards slowed");
                await Task.Delay(wait);
            }

            await context.Invoke();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            var plan = s_plan;
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.AddLatticeWalGc();
            siloBuilder.ConfigureLattice(o =>
            {
                o.WalPartitions = plan.Partitions;
                o.DigestCoalescingWindowMs = 0;
                o.MaterialiserCheckpointInterval = plan.Persist;
                o.WalGcInterval = TimeSpan.Zero;
                o.LeafSnapshotMaxCoverageLagSeconds = plan.LagSeconds;
                o.LeafCheckpointStallCheckIntervalSeconds = 1;
                o.LeafSnapshotReClassifyEveryNCheckpoints = plan.ReClassify;
                o.WalReplaySliceBudget = plan.Slice;
                o.TxDecisionRetention = plan.Retention;
                o.LeafReplayBarrierWaitBudget = plan.Barrier;
            });
            siloBuilder.Services.AddLogging(b => { b.AddProvider(new Notes()); b.SetMinimumLevel(LogLevel.Debug); });
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver>(new CounterTrees());
            siloBuilder.AddIncomingGrainCallFilter<Delays>();
            if (Plan.Splits) siloBuilder.AddOutgoingGrainCallFilter<SlowSplit>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
