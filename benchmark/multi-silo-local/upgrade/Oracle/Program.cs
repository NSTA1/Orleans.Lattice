// The client of the rolling-upgrade test (#6949). See ../README.md.
//
// run-rolling-upgrade.ps1 steers it by creating files in the container:
//   /tmp/structural  start an adaptive split, and then an online resize, of the first tree
//   /tmp/split-once  split one shard of the first tree, and nothing else
//   /tmp/before-stop-<name>   a silo is about to be stopped: read every key of an atomic batch
//   /tmp/silo-stopped-<name>  a silo has just stopped, which took the seconds in the file: follow
//                    the keys written just before it began (#6979)
//   /tmp/silo-started-<name>  its replacement is up: read every key whose contents are known (#6985)
//   /tmp/full-load   end the write rate that UPGRADE_FIRST_PACE sets
//   /tmp/resize      resize the first tree once more, to the leaf keys the file names
//   /tmp/kill-after-division  "newer" or "oldest": after the next division onto that version from the other
//                    one, say which silo holds the new leaf, and wait for /tmp/division-killed (#7080)
//   /tmp/bulk-appends  append in bulk to trees of their own, whose grains are on silos of either version (#7090)
//   /tmp/races       start the writes that meet a range delete, where they were held back
//   /tmp/stop        stop the workload and run the checks
//   /tmp/continue-<n>  every silo has been restarted for the n-th time, of UPGRADE_RESTARTS
// It saves what the trees must hold to /tmp/oracle-model.json. With UPGRADE_MODEL naming such a file
// it runs no workload and changes nothing: it checks the cluster against the file, and with
// UPGRADE_REBUILD=1 then rebuilds every leaf and checks again. UPGRADE_READ_PATIENCE_SEC first gives
// the cluster that long to open every leaf, and prints how far it is; UPGRADE_OPEN_PARALLEL is how many
// groups of keys it asks for at once. A shard answers its calls one after another. With
// UPGRADE_COPY_FROM and UPGRADE_COPY_TO it only copies one storage account to another.
// It exits 0 when every check passed and 1 when one failed.

using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice;
using Orleans.Lattice.Benchmark.UpgradeOracle;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

static string Require(string name) =>
    Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? value : throw new InvalidOperationException($"{name} is not set.");
static int ReadInt(string name, int fallback) => int.TryParse(Environment.GetEnvironmentVariable(name), out var value) ? value : fallback;

if (Environment.GetEnvironmentVariable("UPGRADE_COPY_TO") is { Length: > 0 } target)
{
    await OracleStorageCopy.RunAsync(Require("UPGRADE_COPY_FROM"), target);
    return 0;
}

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(static o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss "; });
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.UseOrleansClient(static client =>
{
    client.Configure<ClusterOptions>(static o => { o.ClusterId = Require("UPGRADE_CLUSTER_ID"); o.ServiceId = "upgrade"; });
    client.Configure<GatewayOptions>(static o => o.GatewayListRefreshPeriod = TimeSpan.FromSeconds(5));
    client.UseAzureStorageClustering(static o => o.TableServiceClient = new TableServiceClient(Require("UPGRADE_STATE_CONN")));
});
using var host = builder.Build();
await host.StartAsync();
var grains = host.Services.GetRequiredService<IClusterClient>();
var trees = new OracleTrees("upgrade-a", "upgrade-b", "upgrade-deleted");
if (Environment.GetEnvironmentVariable("UPGRADE_MODEL") is { Length: > 0 } saved)
{
    var groups = OracleRecord.Load(saved, trees);
    if (ReadInt("UPGRADE_READ_PATIENCE_SEC", 0) is var seconds and > 0)
    {
        await OpenAsync(trees.First, trees.FirstModel, TimeSpan.FromSeconds(seconds));
        await OpenAsync(trees.Second, trees.SecondModel, TimeSpan.FromSeconds(seconds));
    }

    var checks = new OracleChecks(grains, trees, Require("UPGRADE_CLUSTER_ID"), settle: false);
    var verified = await checks.VerifyAsync(Environment.GetEnvironmentVariable("UPGRADE_STAGE") ?? "", groups);
    if (ReadInt("UPGRADE_REBUILD", 0) == 1)
    {
        verified &= await checks.RebuildAsync(groups);
    }

    Console.WriteLine($"[oracle] verdict={(verified ? "pass" : "FAIL")}");
    await host.StopAsync();
    return verified ? 0 : 1;
}

var first = grains.GetGrain<ILattice>(trees.First);

// Created with few shards rather than resharded to them: a reshard folds the default 64 one at a
// time, and one of an empty tree leaves a WAL that is never trimmed (#6971).
await RegisterAsync(trees.First, ReadInt("UPGRADE_SHARDS", 8));
await RegisterAsync(trees.Second, 4);
await RegisterAsync("upgrade-divide", 1);
await grains.GetGrain<ILattice>(trees.Deleted).SetAsync("x", [1]);
await grains.GetGrain<ILattice>(trees.Deleted).DeleteTreeAsync();

var counters = new OracleCounters();
var watch = new OracleRestartWatch(counters, static line => Console.WriteLine("[oracle] " + line));
var pace = ReadInt("UPGRADE_FIRST_PACE", 0) is var perSecond and > 0 ? new OraclePace(perSecond, TimeProvider.System) : null;
var workload = new OracleWorkload(grains, trees, counters, watch, ReadInt("UPGRADE_VALUE_BYTES", 2048), pace);
var observer = new OracleObserver(grains, trees, Require("UPGRADE_OLDEST_TAG"));
using var stop = new CancellationTokenSource();
var running = workload.RunAsync(ReadInt("UPGRADE_WRITERS", 4), ReadInt("UPGRADE_BATCH_WRITERS", 2), ReadInt("UPGRADE_REFILL_WRITERS", 2), ReadInt("UPGRADE_SAGA_WRITERS", 2), ReadInt("UPGRADE_RACING_WRITERS", 1), ReadInt("UPGRADE_RACES_LATER", 0) == 1 ? RacesMayStartAsync() : Task.CompletedTask, stop.Token);
var observing = observer.RunAsync(stop.Token);
var overlap = new OracleOverlap();
var divisions = new OracleDivisionProbe(grains, "upgrade-divide", Require("UPGRADE_OLDEST_TAG"));
var dividing = divisions.RunAsync(stop.Token);
var bulk = new OracleBulkProbe(grains, Require("UPGRADE_OLDEST_TAG"), (tree, entry) => grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(tree, entry));
var appending = Task.CompletedTask;
var writes = new OracleWriteRate();
var measuring = MeasureWritesAsync(stop.Token);
using var stopRecording = new CancellationTokenSource();
var headsOnly = ReadInt("UPGRADE_LOG_HEADS_ONLY", 0) == 1;
var firstLog = new OracleLogRecorder(grains, trees.First, "/tmp/wal.tsv", headsOnly);
var secondLog = new OracleLogRecorder(grains, trees.Second, "/tmp/wal-second.tsv", headsOnly);
var recording = Task.WhenAll(
    firstLog.RunAsync(stopRecording.Token),
    secondLog.RunAsync(stopRecording.Token),
    new OracleLogRecorder(grains, "upgrade-divide", "/tmp/wal-divide.tsv", headsOnly).RunAsync(stopRecording.Token));
var recordingLeaves = new OracleLeafRecorder(grains, "/tmp/leaves.tsv").RunAsync(stopRecording.Token);
var resizeChildren = ReadInt("UPGRADE_RESIZE_CHILDREN", 64);
var structural = Task.CompletedTask;
var resharding = Task.CompletedTask;
var resizing = Task.CompletedTask;
var watching = WatchStopsAsync();
Console.WriteLine("[oracle] running");
for (var tick = 1; !File.Exists("/tmp/stop"); tick++)
{
    await Task.Delay(1000);
    if (structural.IsCompleted && File.Exists("/tmp/structural"))
    {
        File.Delete("/tmp/structural");
        structural = StructuralAsync();
        resizing = WatchResizeAsync(structural);
        resharding = ReshardBackAndForthAsync();
    }

    if (structural.IsCompleted && File.Exists("/tmp/split-once"))
    {
        File.Delete("/tmp/split-once");
        structural = SplitOnceAsync();
    }

    if (File.Exists("/tmp/bulk-appends"))
    {
        File.Delete("/tmp/bulk-appends");
        appending = bulk.AppendAsync();
    }

    if (structural.IsCompleted && File.Exists("/tmp/resize"))
    {
        var leafKeys = int.Parse(File.ReadAllText("/tmp/resize"));
        File.Delete("/tmp/resize");
        structural = ResizeAgainAsync(leafKeys);
        resizing = WatchResizeAsync(structural);
    }

    if (pace is not null && File.Exists("/tmp/full-load"))
    {
        pace.Lift();
        pace = null;
        Console.WriteLine("[oracle] full load");
    }

    if (tick % 15 == 0)
    {
        Console.WriteLine($"[oracle] t={tick}s ok: {counters.Format("ok:")}");
        Console.WriteLine($"[oracle] t={tick}s failed: {counters.Format("failed:")}");
        Console.WriteLine($"[oracle] log records per partition first={firstLog.PerPartition} second={secondLog.PerPartition}");
    }

    if (running.IsFaulted)
    {
        await running;
    }
}

stop.Cancel();
await Task.WhenAll(running, observing, dividing, measuring, watching, appending);
OracleRecord.Save("/tmp/oracle-model.json", trees, workload.Groups);

// A leaf that does not open holds up a reshard for good, and the checks are what shows it (#7011).
var structuralWait = TimeSpan.FromSeconds(ReadInt("UPGRADE_STRUCTURAL_WAIT_SEC", 600));
var settled = Task.WhenAll(structural, resharding);
if (await Task.WhenAny(settled, Task.Delay(structuralWait)) == settled)
{
    await settled;
}
else
{
    Console.WriteLine($"[oracle] a split, resize or reshard is still going on after {structuralWait.TotalSeconds:0} s; checking all the same");
}

Console.WriteLine($"[oracle] stopped ok: {counters.Format("ok:")}");
Console.WriteLine($"[oracle] stopped failed: {counters.Format("failed:")}");
Console.WriteLine($"[oracle] stopped classes: {counters.Format("class:")}");
Console.WriteLine($"[oracle] stopped live: {counters.Format("live:")}");
Console.WriteLine($"[oracle] stopped swept: {counters["swept"]} answers");
foreach (var period in observer.Periods)
{
    Console.WriteLine($"[oracle] period versions={period.Versions} started={period.Started:O} floorMoves={period.FloorMoves} partitionsMoved={period.PartitionsMoved.Count}");
}

foreach (var slow in writes.Slowdowns())
{
    Console.WriteLine($"[oracle] writes stop={slow.Name} beforePerSec={slow.Before:0.0} halfAgainAfterSec={(slow.HalfAgainAfter is { } after ? $"{after:0}" : "never")} belowHalfSec={slow.BelowHalf:0}");
}

Console.WriteLine($"[oracle] placement fenceTakeoversByOldest={observer.FenceTakeoversByOldest} splitsAcrossVersions={observer.SplitsAcrossVersions}");
Console.WriteLine($"[oracle] divisions seen={divisions.Divisions} toNewer={divisions.ToNewer} toOldest={divisions.ToOldest} unproven={divisions.Unproven}");
if (ReadInt("UPGRADE_DIVIDE_ONLY", 0) == 1)
{
    var right = OracleChecks.Report("divided-both-ways", divisions.ToNewer == 0 || divisions.ToOldest == 0 ? ["not shown: no division was seen in one of the two directions"] : [], $"toNewer={divisions.ToNewer} toOldest={divisions.ToOldest}");
    right &= await divisions.CheckAsync("") & await bulk.CheckAsync("");
    for (var number = 1; number <= ReadInt("UPGRADE_RESTARTS", 0); number++)
    {
        await ContinueAsync(number);
        right &= await divisions.CheckAsync($"-after-restart-{number}") & await bulk.CheckAsync($"-after-restart-{number}");
    }

    return await EndAsync(right);
}

// A run that never reached the states it exists to test proves nothing, so that fails too.
var splitsLater = ReadInt("UPGRADE_STRUCTURAL_LATER", 0) == 1;
var passed = OracleChecks.Report("trimmed-while-mixed", [.. observer.Periods.Where(static p => p.IsMixed && p.FloorMoves == 0).Select(static p => $"no WAL floor moved while {p.Versions} were up, from {p.Started:O}")], $"mixedPeriods={observer.Periods.Count(static p => p.IsMixed)}");
passed &= OracleChecks.Report(
    "splits-across-versions",
    ReadInt("UPGRADE_REPLACEMENTS", 0) > 0 && observer.SplitsAcrossVersions + divisions.AcrossVersions == 0 ? ["not shown: no split was seen with its new leaf on a newer silo and its donor or shard root on the oldest"] : [],
    $"seen={observer.SplitsAcrossVersions} skippedSamples={observer.SkippedSamples} probeSeen={divisions.AcrossVersions} probeDivisions={divisions.Divisions} probeUnproven={divisions.Unproven}");
passed &= OracleChecks.Report(
    "split-during-replacement",
    ReadInt("UPGRADE_REPLACEMENTS", 0) > 1 && !splitsLater && overlap.Overlapped().Count == 0 ? ["not shown: the adaptive split never said it was in progress while a silo was being stopped"] : [],
    splitsLater ? "not asked for: no silo was replaced while a shard was being split" : $"during={string.Join(',', overlap.Overlapped())}");
passed &= OracleChecks.Report("fence-takeover", ReadInt("UPGRADE_ROLLS_BACK", 0) == 1 && observer.FenceTakeoversByOldest == 0 ? ["the oldest version never took over the range-delete fence with a range open"] : [], $"seen={observer.FenceTakeoversByOldest}");

// Everything the workload saw go wrong, except what v10.6.0 is known to answer wrongly for a while:
// an acknowledged key that reads as absent (#6951, #6975), a count or scan beside a leaf division
// (#6966), what a leaf answers after its silo stopped (#6979) or while it opens (#6982), and what a
// write that met a range delete left behind (#7006, #7021, #7022). Those are counted, and a lost key
// still fails the contents check. Where no v10.6.0 silo was up any more for the last of these, none is excused.
string[] tolerated = ReadInt("UPGRADE_STRICT_READS", 0) == 1 ? [] : ["get-absent", "get-or-set-absent", "sweep-absent", "count-wrong", "scan-wrong", "scan-absent", "after-stop-wrong", "after-start-wrong", "batches-before-stop-wrong", "batches-after-stop-wrong"];
if (ReadInt("UPGRADE_STRICT_READS", 0) == 0 && ReadInt("UPGRADE_RACES_LATER", 0) == 0)
{
    tolerated = [.. tolerated, "count-absent", "count-wrong-value", "count-overlap-absent", "count-overlap-wrong-value", "race-absent", "race-wrong-value"];
}

passed &= OracleChecks.Report("wrong-answers", [.. counters.Format("live:").Split(' ', StringSplitOptions.RemoveEmptyEntries).Where(t => !tolerated.Contains(t.Split('=')[0]))], $"tolerated={tolerated.Sum(t => counters["live:" + t])}");
var dividedStays = true;
passed &= await new OracleChecks(grains, trees, Require("UPGRADE_CLUSTER_ID")).RunAsync(
    workload.Groups,
    TimeSpan.FromSeconds(ReadInt("UPGRADE_FLOOR_BUDGET_SEC", 600)),
    ReadInt("UPGRADE_RESTARTS", 0),
    async number =>
    {
        await ContinueAsync(number);
        var patience = TimeSpan.FromSeconds(ReadInt("UPGRADE_READ_PATIENCE_SEC", 240));
        await OpenAsync(trees.First, trees.FirstModel, patience);
        await OpenAsync(trees.Second, trees.SecondModel, patience);
        dividedStays &= await divisions.CheckAsync($"-after-restart-{number}") & await bulk.CheckAsync($"-after-restart-{number}");
    });
passed &= dividedStays & await divisions.CheckAsync("") & await bulk.CheckAsync("");
return await EndAsync(passed);

async Task<int> EndAsync(bool allPassed)
{
    stopRecording.Cancel();
    await Task.WhenAll(recording, recordingLeaves);
    Console.WriteLine($"[oracle] verdict={(allPassed ? "pass" : "FAIL")}");
    await host.StopAsync();
    return allPassed ? 0 : 1;
}

// Reads every key once in small groups, and says every 15 s how many were answered: how long a cluster
// that has just started needs until everything can be read.
async Task OpenAsync(string tree, OracleModel model, TimeSpan patience)
{
    var lattice = grains.GetGrain<ILattice>(tree);
    var from = DateTime.UtcNow;
    var answered = 0;
    var failed = 0;
    var reading = OracleGroupReader.ReadAsync(
        model.Keys.Order(StringComparer.Ordinal),
        async keys =>
        {
            try
            {
                await lattice.GetManyAsync([.. keys]);
                Interlocked.Add(ref answered, keys.Length);
            }
            catch (Exception)
            {
                Interlocked.Increment(ref failed);
                throw;
            }
        },
        parallel: ReadInt("UPGRADE_OPEN_PARALLEL", 64),
        patience,
        pause: TimeSpan.FromSeconds(2));
    while (await Task.WhenAny(reading, Task.Delay(TimeSpan.FromSeconds(15))) != reading)
    {
        Console.WriteLine($"[oracle] opening tree={tree} sec={(DateTime.UtcNow - from).TotalSeconds:0} answered={answered} of {model.Keys.Count} failedCalls={failed}");
    }

    Console.WriteLine($"[oracle] opened tree={tree} sec={(DateTime.UtcNow - from).TotalSeconds:0} answered={answered} unanswered={(await reading).Count} failedCalls={failed}");
}

static async Task ContinueAsync(int number)
{
    Console.WriteLine($"[oracle] waiting for restart {number}");
    while (!File.Exists($"/tmp/continue-{number}"))
    {
        await Task.Delay(1000);
    }
}

async Task RacesMayStartAsync()
{
    while (!File.Exists("/tmp/races") && !stop.IsCancellationRequested)
    {
        await Task.Delay(500);
    }

    Console.WriteLine("[oracle] races from here on");
}

Task RegisterAsync(string tree, int shards) =>
    grains.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(tree, new TreeRegistryEntry { ShardCount = shards });

static async Task ReshardAsync(ILattice tree, int shards)
{
    await tree.ReshardAsync(shards);
    while (!await tree.IsReshardCompleteAsync())
    {
        await Task.Delay(500);
    }
}

// Both are retried: each is refused while another structural operation runs on the tree.
async Task StructuralAsync()
{
    using var splitEnded = new CancellationTokenSource();
    var (_, polling) = await StartSplitAsync(splitEnded.Token);

    // The resize is refused until the split has finished, so the poll ends with it.
    await UntilAcceptedAsync("resize", async () =>
    {
        await first.ResizeAsync(64, resizeChildren);
        splitEnded.Cancel();
        while (!await first.IsResizeCompleteAsync())
        {
            await Task.Delay(1000);
        }
    });
    splitEnded.Cancel();
    await polling;
}

// Done only once the shard map has one more shard: an idle coordinator may as well have split nothing.
async Task SplitOnceAsync()
{
    var before = (await first.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices().Count;
    var management = grains.GetGrain<IManagementGrain>(0);
    var ranOn = new SortedSet<string>(StringComparer.Ordinal);
    using var splitEnded = new CancellationTokenSource();
    var (split, polling) = await StartSplitAsync(splitEnded.Token);
    await UntilAcceptedAsync("split-while-mixed", async () =>
    {
        while (split is not null && !await split.IsIdleAsync())
        {
            if (await management.GetActivationAddress(split) is { } address
                && (await management.GetDetailedHosts(onlyActive: false)).FirstOrDefault(h => h.SiloAddress.Equals(address)) is { } host)
            {
                ranOn.Add(host.SiloName);
            }

            await Task.Delay(500);
        }

        var after = (await first.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices().Count;
        if (after <= before)
        {
            throw new InvalidOperationException($"the tree still has {after} shards");
        }

        Console.WriteLine($"[oracle] split at={DateTime.UtcNow:HH:mm:ss.fff} shards={before}->{after} coordinator={string.Join(',', ranOn)}");
    });
    splitEnded.Cancel();
    await polling;
}

async Task<(ITreeShardSplitGrain? Split, Task Polling)> StartSplitAsync(CancellationToken ended)
{
    ITreeShardSplitGrain? split = null;
    var splitStartFailed = false;
    var polling = Task.CompletedTask;
    await UntilAcceptedAsync("adaptive-split", async () =>
    {
        var routing = await first.GetRoutingAsync(forceRefresh: true);
        var source = routing.Map.GetPhysicalShardIndices()[0];
        split = grains.GetGrain<ITreeShardSplitGrain>($"{routing.PhysicalTreeId}/{source}");
        try
        {
            await split.SplitAsync(source);
        }
        catch (Exception)
        {
            splitStartFailed = true;
            throw;
        }
        finally
        {
            // Also after a start that timed out: it may have begun the split all the same.
            if (polling.IsCompleted)
            {
                polling = PollSplitAsync(split, ended);
            }
        }
    });

    // A split whose start fails after it saved its intent has no timer and no reminder, and a retry
    // is accepted without starting them. The resize would then be refused for the whole run.
    if (splitStartFailed && split is not null && !await split.IsIdleAsync())
    {
        counters.Add("ok:adaptive-split-driven-after-failed-start");
        await UntilAcceptedAsync("adaptive-split-drive", async () =>
        {
            await split.RunSplitPassAsync();
            if (!await split.IsIdleAsync())
            {
                throw new InvalidOperationException("the split is still in progress");
            }
        });
    }

    return (split, polling);
}

// Says which step the resize is in and which silo runs it, so that a silo stopped in the short switch
// from the old copy to the new one can be told from one stopped while the resize still copies (#7018).
async Task WatchResizeAsync(Task structuralEnded)
{
    var resize = grains.GetGrain<ITreeResizeGrain>(trees.First);
    var management = grains.GetGrain<IManagementGrain>(0);
    var seen = "idle";
    for (var ended = false; !ended;)
    {
        try
        {
            // One more look after the end, so that the last line says how it ended.
            ended = structuralEnded.IsCompleted;
            var (idle, _, progress) = await resize.GetStatusAsync();
            var address = await management.GetActivationAddress(resize);
            var silo = address is null ? null : (await management.GetDetailedHosts(onlyActive: false)).Where(h => h.SiloAddress.Equals(address)).Select(h => h.SiloName).FirstOrDefault();
            var now = progress.InProgress ? $"{progress.Phase} silo={silo}" : idle ? "idle" : "ending";
            if (now != seen)
            {
                Console.WriteLine($"[oracle] resize at={DateTime.UtcNow:HH:mm:ss.fff} step={seen = now} done={progress.CompletedUnits} of {progress.TotalUnits}");
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[oracle] resize at={DateTime.UtcNow:HH:mm:ss.fff} gave no answer: {ex.GetType().Name}");
        }

        await Task.Delay(200);
    }
}

// One more resize of the first tree. A silo is killed in it, so a call that fails says nothing about
// whether the resize goes on: once it is accepted, only its own answer ends the wait.
async Task ResizeAgainAsync(int leafKeys)
{
    await UntilAcceptedAsync($"resize-to-{leafKeys}-started", () => first.ResizeAsync(leafKeys, resizeChildren));
    for (var complete = false; !complete;)
    {
        await Task.Delay(500);
        try
        {
            complete = await first.IsResizeCompleteAsync();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[oracle] resize at={DateTime.UtcNow:HH:mm:ss.fff} completion unknown: {ex.GetType().Name}");
        }
    }

    Console.WriteLine($"[oracle] resize-to-{leafKeys} complete at={DateTime.UtcNow:HH:mm:ss.fff}");
}

async Task MeasureWritesAsync(CancellationToken ended)
{
    await using var file = new StreamWriter("/tmp/writes.tsv") { AutoFlush = true };
    while (!ended.IsCancellationRequested)
    {
        var (at, total) = (DateTime.UtcNow, counters.Sum(OracleWriteRate.Counted));
        writes.Sample(at, total);
        await file.WriteLineAsync($"{at:HH:mm:ss.fff}\t{total}");
        await Task.Delay(1000);
    }
}

async Task PollSplitAsync(ITreeShardSplitGrain split, CancellationToken ended)
{
    while (!ended.IsCancellationRequested)
    {
        var asked = DateTime.UtcNow;
        try
        {
            if (await split.IsIdleAsync())
            {
                return;
            }

            overlap.InProgress(asked);
        }
        catch (Exception)
        {
            // Its silo is the one being replaced.
        }

        await Task.Delay(250);
    }
}

async Task WatchStopsAsync()
{
    var watches = new List<Task>();
    while (!File.Exists("/tmp/stop"))
    {
        foreach (var file in Directory.GetFiles("/tmp", "silo-stopped-*"))
        {
            var stopTook = TimeSpan.FromSeconds(int.Parse(File.ReadAllText(file)));
            File.Delete(file);
            writes.Stopped(Path.GetFileName(file)["silo-stopped-".Length..], DateTime.UtcNow - stopTook);
            overlap.Stopped(Path.GetFileName(file)["silo-stopped-".Length..], DateTime.UtcNow - stopTook + TimeSpan.FromSeconds(1), DateTime.UtcNow);
            watches.Add(watch.WatchAsync(
                Path.GetFileName(file),
                recent: stopTook + TimeSpan.FromSeconds(20),
                duration: TimeSpan.FromSeconds(60),
                interval: TimeSpan.FromSeconds(1),
                async (tree, key) => OracleModel.VersionOf(key, await grains.GetGrain<ILattice>(tree).GetAsync(key)),
                LocateAsync));
            watches.Add(ReadKnownAsync(Path.GetFileName(file), "batches-after-stop", TimeSpan.FromMinutes(4), OracleWorkload.IsBatchKey));
        }

        foreach (var file in Directory.GetFiles("/tmp", "before-stop-*"))
        {
            File.Delete(file);
            watches.Add(ReadKnownAsync(Path.GetFileName(file), "batches-before-stop", TimeSpan.FromSeconds(30), OracleWorkload.IsBatchKey));
        }

        foreach (var file in Directory.GetFiles("/tmp", "silo-started-*"))
        {
            File.Delete(file);
            watches.Add(ReadKnownAsync(Path.GetFileName(file), "after-start", TimeSpan.FromSeconds(ReadInt("UPGRADE_READ_PATIENCE_SEC", 240)), only: null));
        }

        await Task.Delay(200);
    }

    await Task.WhenAll(watches);
}

Task ReadKnownAsync(string label, string kind, TimeSpan patience, Func<string, bool>? only) =>
    watch.ReadAllAsync(
        label,
        patience,
        duration: TimeSpan.FromSeconds(60),
        interval: TimeSpan.FromSeconds(1),
        async (tree, keys) =>
        {
            var read = await grains.GetGrain<ILattice>(tree).GetManyAsync([.. keys]);
            return keys.ToDictionary(static key => key, key => OracleModel.VersionOf(key, read.GetValueOrDefault(key)), StringComparer.Ordinal);
        },
        async (tree, key) => OracleModel.VersionOf(key, await grains.GetGrain<ILattice>(tree).GetAsync(key)),
        LocateAsync,
        kind,
        only);

async Task<string> LocateAsync(string tree, string key)
{
    try
    {
        var routing = await grains.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true);
        var shard = $"{routing.PhysicalTreeId}/{routing.Map.Resolve(key)}";
        var leaf = await grains.GetGrain<IShardRootGrain>(shard).GetLeafIdForKeyAsync(key);
        var management = grains.GetGrain<IManagementGrain>(0);
        var silo = leaf is { } id ? await management.GetActivationAddress(grains.GetGrain<IBPlusLeafGrain>(id)) : null;
        return $"shard={shard} leaf={leaf} silo={silo}";
    }
    catch (Exception ex)
    {
        return $"leaf unknown: {ex.GetType().Name}";
    }
}

// Merges and splits the second tree's shards for as long as silos are being replaced, so that every
// replacement meets keys that are moving.
async Task ReshardBackAndForthAsync()
{
    var second = grains.GetGrain<ILattice>(trees.Second);
    for (var shards = 2; !File.Exists("/tmp/stop"); shards = shards == 2 ? 4 : 2)
    {
        await UntilAcceptedAsync($"reshard-second-to-{shards}", () => ReshardAsync(second, shards));
        counters.Add($"ok:reshard-to-{shards}");
    }
}

async Task UntilAcceptedAsync(string name, Func<Task> operation)
{
    for (var attempt = 1; attempt <= 60; attempt++)
    {
        try
        {
            await operation();
            Console.WriteLine($"[oracle] structural {name} done attempt={attempt}");
            return;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[oracle] structural {name} attempt={attempt} {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
            await Task.Delay(5000);
        }
    }

    counters.Add($"live:structural-{name}-never-accepted");
}
