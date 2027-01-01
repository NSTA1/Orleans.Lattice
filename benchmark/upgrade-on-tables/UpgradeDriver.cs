using System.Diagnostics;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Configuration;
using Orleans.Hosting;

namespace Orleans.Lattice.Benchmark.UpgradeOnTables;

/// <summary>Runs the upgrade, step by step, and says after each what is wrong.</summary>
internal static class UpgradeDriver
{
    private static readonly List<string> Failures = [];
    private static StreamWriter? s_report;

    internal static async Task<int> RunAsync(string[] args)
    {
        string Option(string name, string otherwise) => Array.IndexOf(args, name) is >= 0 and var at && at + 1 < args.Length ? args[at + 1] : otherwise;
        var (old, @new) = (Option("--old", "old"), Option("--new", "new"));
        var keys = int.Parse(Option("--keys", "24000"));
        var soak = TimeSpan.FromSeconds(int.Parse(Option("--soak", "90")));
        if (args.Contains("--evidence"))
        {
            Environment.SetEnvironmentVariable("UPGRADE_KEEPLOG", "1");
        }

        if (args.Contains("--defaults"))
        {
            Environment.SetEnvironmentVariable("UPGRADE_DEFAULTS", "1");
        }

        Environment.SetEnvironmentVariable("UPGRADE_RUN", $"up{DateTime.UtcNow:MMddHHmmss}{UpgradeStorage.Ports}");
        var directory = Directory.CreateDirectory(Option("--out", UpgradeStorage.Run)).FullName;
        s_report = new StreamWriter(Path.Combine(directory, "report.txt")) { AutoFlush = true };
        Say($"run {UpgradeStorage.Run}, {keys} keys, {soak.TotalSeconds} s a step, logs in {directory}");
        var silos = new Silo?[2];
        await using var log = new UpgradeLogWatch();
        try
        {
            silos[0] = await Silo.StartAsync(0, old, "v10.6.0", directory);
            silos[1] = await Silo.StartAsync(1, old, "v10.6.0", directory);
            using var client = await ConnectAsync();
            var work = new UpgradeWorkload(client.Services.GetRequiredService<IClusterClient>()).Prepare();
            work.InBatches.BatchPause = int.Parse(Option("--batch-pause", args.Contains("--hot") ? "2000" : "200"));
            work.InBatches.Singles = int.Parse(Option("--singles", "1"));
            log.Start();
            await work.FillAsync(keys);
            Say($"filled: {work}");
            if (args.Contains("--hot"))
            {
                work.Hot = new(client.Services.GetRequiredService<IClusterClient>(), work) { CounterReaders = int.Parse(Option("--counter-readers", "16")), Growing = int.Parse(Option("--growing", "0")), Crowd = int.Parse(Option("--crowd", "10")) };
                await work.Hot.FillAsync();
                Say($"filled the shards that get hot: {work}");
                foreach (var (fault, times) in work.TakeFaults().Take(4))
                {
                    Say($"         not confirmed, {times} times: {fault}");
                }

                await work.Hot.TakeAsync();
                work.Hot.Watch();
            }

            work.InBatches.TakePhase();
            work.TakeDurations();
            work.Start(keys);
            var before = (work.Confirmed, work.Failed);

            async Task StepAsync(string what)
            {
                await Task.Delay(soak);
                var gap = work.TakeLongestGap();
                var faults = work.TakeFaults();
                var durations = work.TakeDurations();
                var (confirmed, failed) = (work.Confirmed - before.Confirmed, work.Failed - before.Failed);
                before = (work.Confirmed, work.Failed);
                var watch = Stopwatch.StartNew();
                var (read, wrong) = await work.CheckAsync();
                Say($"{(wrong.Count == 0 ? "ok    " : what.StartsWith("(a)", StringComparison.Ordinal) ? "NOT OURS, v10.6.0 has lost confirmed writes by itself (issue #7016):" : "WRONG ")} {what}: {read} keys read back in {watch.Elapsed.TotalSeconds:F0} s, {wrong.Count} wrong, {work.Late} by calls that ended late; {confirmed} calls confirmed since the step before, {failed} not; longest time without a confirmed call {gap.TotalSeconds:F1} s; log lines so far: {log}");
                foreach (var kind in wrong.GroupBy(static one => one[..(one.IndexOf('/', StringComparison.Ordinal) + 2)]).OrderBy(static g => g.Key, StringComparer.Ordinal))
                {
                    Say($"         {kind.Count()} wrong in {kind.Key}");
                }

                foreach (var one in wrong.OrderBy(static one => one.StartsWith($"{UpgradeCounters.Free}/n", StringComparison.Ordinal)).Take(60))
                {
                    Say($"         {one}");
                }

                Say($"         confirmed calls took: {durations}{(work.TakeReads() is > 0 and var reads ? $"; {reads} reads beside them" : "")}");
                var (missing, forGood) = work.TakeMissing();
                if (missing.Count > 0 && !what.StartsWith("(a)", StringComparison.Ordinal))
                {
                    Failures.Add($"{what}: {missing.Count} reads for a moment did not find what is there");
                }

                Say($"         reads that for a moment did not find what is there: {missing.Count}; that did not find it the next five times either: {forGood}");
                foreach (var one in missing.Take(200))
                {
                    Say($"         MISSING: {one}");
                }

                if (work.Hot is { } hot)
                {
                    var (splits, told) = await hot.TakeAsync();
                    foreach (var one in told)
                    {
                        Say($"         {one}");
                    }

                    if (splits == 0 && what.StartsWith("(b)", StringComparison.Ordinal))
                    {
                        Failures.Add($"{what}: VOID, no shard was split");
                    }
                }

                foreach (var (fault, times) in faults.Take(work.Hot is null ? 4 : 12))
                {
                    Say($"         not confirmed, {times} times: {fault}");
                }

                foreach (var one in work.InBatches.TakePhase())
                {
                    Say($"         {one}");
                }

                if (args.Contains("--evidence") && work.TakeWrong() is { Count: > 0 } keysToTell)
                {
                    var file = Path.Combine(directory, $"log-{what[1]}.txt");
                    await UpgradeEvidence.SaveAsync(file, keysToTell);
                    Say($"         the log of {keysToTell.Count} keys is in {file}");
                }

                foreach (var silo in silos.Where(static silo => silo is { HasEnded: true }))
                {
                    Say($"         VOID: {silo!.Name} has ended by itself");
                    Failures.Add($"{what}: VOID, {silo.Name} has ended by itself");
                }

                foreach (var member in await UpgradeEvidence.NotEndedByUsAsync(Silo.EndedAt))
                {
                    Say($"         suspected, and not ended by this program: {member}");
                }

                TellTwice(what);
                if (wrong.Count > 0 && !what.StartsWith("(a)", StringComparison.Ordinal))
                {
                    Failures.Add($"{what}: {wrong.Count} wrong");
                }

                work.Resume();
            }

            void Heat(int step)
            {
                if (work.Hot is { } hot)
                {
                    hot.Step = step;
                }
            }

            void TellTwice(string what)
            {
                foreach (var twice in log.TakeTwice())
                {
                    Say($"         the same place in the log twice: {twice}");
                    Failures.Add($"{what}: a place in the log is there twice");
                }
            }

            async Task GoAsync(Silo silo)
            {
                if (args.Contains("--quiet"))
                {
                    await work.InBatches.HoldBatchesAsync();
                    Say("the batches that increase counters have ended");
                }

                await (Option("--way", "stop") == "kill" ? silo.KillAsync() : silo.StopAsync());
            }

            // With the same build on both sides: what v10.6.0 does by itself in the same steps.
            var isControl = Path.GetFullPath(old) == Path.GetFullPath(@new);
            var ours = isControl ? "v10.6.0 again" : "this build";
            await StepAsync("(a) v10.6.0 alone");
            Heat(1);
            await GoAsync(silos[0]!);
            work.Build = $"v10.6.0 or {ours}";
            silos[0] = await Silo.StartAsync(0, @new, ours, directory);
            work.InBatches.LetBatchesGo();
            await StepAsync("(b) one silo of each");
            Heat(2);
            if (log.FirstPacked is { } early)
            {
                Failures.Add($"a packed line was stored at {early:HH:mm:ss.fff}, while a silo of v10.6.0 was there");
            }

            var last = silos[1]!;
            await GoAsync(last);
            work.Build = ours;
            silos[1] = await Silo.StartAsync(1, @new, ours, directory);
            work.InBatches.LetBatchesGo();
            await StepAsync($"(c) both of {ours}");
            Say($"{work.InBatches.Batches} batches that increase counters were confirmed");
            Say($"the last silo of v10.6.0 began to stop at {last.Stopping:HH:mm:ss.fff} and was gone at {last.Gone:HH:mm:ss.fff}; the first packed line was stored at {(log.FirstPacked is { } first ? $"{first:HH:mm:ss.fff}" : "no time")}");
            if (!isControl && log.FirstPacked is null)
            {
                Failures.Add("no batch was packed after the upgrade, so its form was not tested");
            }
            else if (!isControl && log.FirstPacked < last.Silent - TimeSpan.FromSeconds(2))
            {
                // A silo leaves the membership table when it has let go of everything, and says that it has stopped a moment later.
                Failures.Add("a packed line was stored before the last silo of v10.6.0 was gone");
            }

            await Task.WhenAll(silos.Select(static silo => silo!.StopAsync()));
            await RestartAsync();
            await StepAsync("(d) every leaf opened again, after a stop of all silos");
            foreach (var silo in silos)
            {
                await silo!.KillAsync();
            }

            await RestartAsync();
            await StepAsync("(e) every leaf opened again, after a kill of all silos");
            work.Resume();
            await work.StopAsync();
            await (work.Hot?.StopWatchingAsync() ?? Task.CompletedTask);
            foreach (var one in args.Contains("--evidence") ? await UpgradeEvidence.LateBatchesAsync(last.Gone) : [])
            {
                Say($"         {one}");
            }

            await client.StopAsync();

            async Task RestartAsync()
            {
                silos[0] = await Silo.StartAsync(0, @new, ours, directory);
                silos[1] = await Silo.StartAsync(1, @new, ours, directory);
            }
        }
        catch (Exception ex)
        {
            Failures.Add($"the run ended early: {ex}");
            await Task.Delay(TimeSpan.FromSeconds(5));
            foreach (var twice in log.TakeTwice())
            {
                Failures.Add($"the same place in the log twice: {twice}");
            }
        }

        foreach (var silo in silos)
        {
            if (silo is not null)
            {
                await silo.StopAsync();
            }
        }

        // Also after a failure, if its evidence is saved.
        if ((Failures.Count == 0 || args.Contains("--evidence")) && !args.Contains("--keep"))
        {
            foreach (var table in new[] { UpgradeStorage.Members, UpgradeStorage.State, UpgradeStorage.Reminders, UpgradeStorage.Log })
            {
                await UpgradeStorage.Client().DeleteTableAsync(table);
            }
        }

        foreach (var failure in Failures)
        {
            Say($"FAILED: {failure}");
        }

        Say(Failures.Count == 0 ? "PASSED" : $"FAILED in {Failures.Count} points");
        return Failures.Count == 0 ? 0 : 1;
    }

    private static void Say(string what)
    {
        var line = $"{DateTimeOffset.UtcNow:HH:mm:ss.fff} {what}";
        Console.WriteLine(line);
        s_report?.WriteLine(line);
    }

    private static async Task<IHost> ConnectAsync()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Critical);
        builder.UseOrleansClient(static client =>
        {
            client.Configure<ClusterOptions>(static o => { o.ClusterId = UpgradeStorage.Run; o.ServiceId = "upgrade"; });
            client.Configure<GatewayOptions>(static o => o.GatewayListRefreshPeriod = TimeSpan.FromSeconds(3));
            client.UseAzureStorageClustering(static o => { o.TableServiceClient = UpgradeStorage.Client(); o.TableName = UpgradeStorage.Members; });
        });
        var host = builder.Build();
        await host.StartAsync();
        return host;
    }

    private sealed class Silo(Process process, string name, int port, System.Runtime.CompilerServices.StrongBox<DateTimeOffset?> lastWord)
    {
        private static int s_started;

        /// <summary>When this program ended the silo on each port.</summary>
        internal static Dictionary<int, DateTimeOffset> EndedAt { get; } = [];

        internal string Name => name;

        internal bool HasEnded => process.HasExited;

        internal DateTimeOffset Stopping { get; private set; }

        internal DateTimeOffset Gone { get; private set; }

        /// <summary>When the silo had stopped, by its own word. Its process can linger for half a minute after that. One that was killed says nothing.</summary>
        internal DateTimeOffset Silent => lastWord.Value ?? Gone;

        internal static async Task<Silo> StartAsync(int slot, string build, string version, string directory)
        {
            var name = $"silo{slot}-{++s_started}";
            var process = Process.Start(new ProcessStartInfo("dotnet", [Path.Combine(Path.GetFullPath(build), "upgrade-on-tables.dll"), "silo", $"{slot}"])
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            })!;
            var log = TextWriter.Synchronized(new StreamWriter(Path.Combine(directory, $"{name}.log")) { AutoFlush = true });
            var ready = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var lastWord = new System.Runtime.CompilerServices.StrongBox<DateTimeOffset?>();
            process.OutputDataReceived += (_, line) =>
            {
                log.WriteLine(line.Data);
                if (line.Data?.StartsWith("[silo] ready", StringComparison.Ordinal) == true)
                {
                    ready.TrySetResult(line.Data);
                }
                else if (line.Data?.StartsWith("[silo] stopped", StringComparison.Ordinal) == true)
                {
                    lastWord.Value = DateTimeOffset.UtcNow;
                }
            };
            process.ErrorDataReceived += (_, line) => log.WriteLine(line.Data);
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            process.Exited += (_, _) => ready.TrySetException(new InvalidOperationException($"{name} ended before it was ready; see its log."));
            process.EnableRaisingEvents = true;
            var banner = await ready.Task.WaitAsync(TimeSpan.FromMinutes(3));
            Say($"started {name} with {version}: {banner["[silo] ready ".Length..]}");
            return new Silo(process, name, 11311 + UpgradeStorage.Ports + slot, lastWord);
        }

        internal async Task StopAsync()
        {
            if (process.HasExited)
            {
                return;
            }

            EndedAt[port] = Stopping = DateTimeOffset.UtcNow;
            process.StandardInput.Close();
            await WaitForEndAsync();
            Gone = DateTimeOffset.UtcNow;
            Say($"stopped {name} in {(Gone - Stopping).TotalSeconds:F1} s");
        }

        internal async Task KillAsync()
        {
            EndedAt[port] = Stopping = DateTimeOffset.UtcNow;
            process.Kill();
            await WaitForEndAsync();
            Gone = DateTimeOffset.UtcNow;
            Say($"killed {name}");
        }

        private async Task WaitForEndAsync()
        {
            using var limit = new CancellationTokenSource(TimeSpan.FromMinutes(3));
            try
            {
                await process.WaitForExitAsync(limit.Token);
            }
            catch (OperationCanceledException)
            {
                process.Kill(entireProcessTree: true);
                throw new TimeoutException($"{name} did not end within 3 minutes and was killed; see its log.");
            }
        }
    }
}
