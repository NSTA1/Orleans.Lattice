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
        Environment.SetEnvironmentVariable("UPGRADE_RUN", $"up{DateTime.UtcNow:MMddHHmmss}");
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
            var work = new UpgradeWorkload(client.Services.GetRequiredService<IClusterClient>());
            log.Start();
            await work.FillAsync(keys);
            Say($"filled: {work}");
            work.Start(keys);
            var before = (work.Confirmed, work.Failed);

            async Task StepAsync(string what)
            {
                await Task.Delay(soak);
                var gap = work.TakeLongestGap();
                var faults = work.TakeFaults();
                var (confirmed, failed) = (work.Confirmed - before.Confirmed, work.Failed - before.Failed);
                before = (work.Confirmed, work.Failed);
                var watch = Stopwatch.StartNew();
                var (read, wrong) = await work.CheckAsync();
                Say($"{(wrong.Count == 0 ? "ok    " : what.StartsWith("(a)", StringComparison.Ordinal) ? "NOT OURS, v10.6.0 has lost confirmed writes by itself (issue #7016):" : "WRONG ")} {what}: {read} keys read back in {watch.Elapsed.TotalSeconds:F0} s, {wrong.Count} wrong, {work.Late} by calls that ended late; {confirmed} calls confirmed since the step before, {failed} not; longest time without a confirmed call {gap.TotalSeconds:F1} s; log lines so far: {log}");
                foreach (var one in wrong.Take(20))
                {
                    Say($"         {one}");
                }

                foreach (var (fault, times) in faults.Take(4))
                {
                    Say($"         not confirmed, {times} times: {fault}");
                }

                TellTwice(what);
                if (wrong.Count > 0 && !what.StartsWith("(a)", StringComparison.Ordinal))
                {
                    Failures.Add($"{what}: {wrong.Count} wrong");
                }

                work.Resume();
            }

            void TellTwice(string what)
            {
                foreach (var twice in log.TakeTwice())
                {
                    Say($"         the same place in the log twice: {twice}");
                    Failures.Add($"{what}: a place in the log is there twice");
                }
            }

            await StepAsync("(a) v10.6.0 alone");
            await silos[0]!.StopAsync();
            work.Build = "v10.6.0 or this build";
            silos[0] = await Silo.StartAsync(0, @new, "this build", directory);
            await StepAsync("(b) one silo of each");
            if (log.FirstPacked is { } early)
            {
                Failures.Add($"a packed line was stored at {early:HH:mm:ss.fff}, while a silo of v10.6.0 was there");
            }

            var last = silos[1]!;
            await last.StopAsync();
            work.Build = "this build";
            silos[1] = await Silo.StartAsync(1, @new, "this build", directory);
            await StepAsync("(c) both of this build");
            Say($"the last silo of v10.6.0 began to stop at {last.Stopping:HH:mm:ss.fff} and was gone at {last.Gone:HH:mm:ss.fff}; the first packed line was stored at {(log.FirstPacked is { } first ? $"{first:HH:mm:ss.fff}" : "no time")}");
            if (log.FirstPacked is null)
            {
                Failures.Add("no batch was packed after the upgrade, so its form was not tested");
            }
            else if (log.FirstPacked < last.Gone - TimeSpan.FromSeconds(2))
            {
                // A silo writes that it is dead when it has let go of everything, and its process ends a moment later.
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
            await client.StopAsync();

            async Task RestartAsync()
            {
                silos[0] = await Silo.StartAsync(0, @new, "this build", directory);
                silos[1] = await Silo.StartAsync(1, @new, "this build", directory);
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

        if (Failures.Count == 0 && !args.Contains("--keep"))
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

    private sealed class Silo(Process process, string name)
    {
        private static int s_started;

        internal DateTimeOffset Stopping { get; private set; }

        internal DateTimeOffset Gone { get; private set; }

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
            process.OutputDataReceived += (_, line) =>
            {
                log.WriteLine(line.Data);
                if (line.Data?.StartsWith("[silo] ready", StringComparison.Ordinal) == true)
                {
                    ready.TrySetResult(line.Data);
                }
            };
            process.ErrorDataReceived += (_, line) => log.WriteLine(line.Data);
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            process.Exited += (_, _) => ready.TrySetException(new InvalidOperationException($"{name} ended before it was ready; see its log."));
            process.EnableRaisingEvents = true;
            var banner = await ready.Task.WaitAsync(TimeSpan.FromMinutes(3));
            Say($"started {name} with {version}: {banner["[silo] ready ".Length..]}");
            return new Silo(process, name);
        }

        internal async Task StopAsync()
        {
            if (process.HasExited)
            {
                return;
            }

            Stopping = DateTimeOffset.UtcNow;
            process.StandardInput.Close();
            await WaitForEndAsync();
            Gone = DateTimeOffset.UtcNow;
            Say($"stopped {name} in {(Gone - Stopping).TotalSeconds:F1} s");
        }

        internal async Task KillAsync()
        {
            process.Kill();
            await WaitForEndAsync();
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
