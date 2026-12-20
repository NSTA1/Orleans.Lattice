using System.Globalization;
using System.Text.RegularExpressions;
using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Api.Schema.Grpc;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;
using Trees = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso.Trees;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.C2;

/// <summary>C2.1 and C2.2: a silo lost behind the gateway, and the silo holding an operation lost.</summary>
public sealed partial class C2Resilience
{
    /// <summary>The line feed's sensors, in the order it writes them (its first is the one C2.1 follows).</summary>
    private const string FollowedSensor = "press-1";

    /// <summary>How many sensors the line feed writes round-robin.</summary>
    private const int Sensors = 4;

    /// <summary>How long the scan of C2.2 is held on the silo running it, so it is Running when its silo is killed.</summary>
    private static readonly TimeSpan ScanHold = TimeSpan.FromSeconds(150);

    /// <summary>How long the Compliance tab is given to show the scan's end once its record's silo is lost.</summary>
    private static readonly TimeSpan ScanOutcomeBound = TimeSpan.FromMinutes(4);

    /// <summary>
    /// C2.1: priya follows ten telemetry readings that the line feed will write over the next
    /// half minute, live; the harness kills west silo 1 under her. The connection indicator
    /// reports the blip, the gateway routes to silo 0, and all ten readings arrive: the line
    /// feed retries a refused reading, so a reading missing from her view would be one the
    /// console lost. The harness restarts the silo afterwards.
    /// </summary>
    /// <remarks>
    /// The indicator moves only when one of the console's own calls fails, so the silo killed
    /// has to be one serving priya's tab. The gateway would otherwise place her live feed on
    /// either silo, and a feed it happened to place, with everything the feed reads, on the
    /// survivor never fails: the indicator then truthfully stays Connected and the blip is
    /// missed. While she opens the tab every other west silo is drained at the gateway, so her
    /// calls are served by the silo about to fail; they return to rotation once it is killed.
    /// </remarks>
    private static async Task SiloFailoverAsync(JourneyEstate estate, PersonaSession priya, C2Step step)
    {
        var survivors = estate.WestRegion.Silos.Select(silo => silo.Index).Where(index => index != FailoverSilo).ToList();
        await estate.WaitForGatewayToMatchSilosAsync(JourneyEstate.West);
        await DrainAsync(estate, survivors, drained: true);
        try
        {
            var keys = new DataKeysView(priya);
            await keys.OpenTreeAsync(Trees.FactoryTelemetry);

            var feed = await estate.LineFeed.StatusAsync();
            Assert.That(feed is { Started: true, Paused: false }, Is.True, $"the line feed is writing telemetry ({feed})");

            // The readings of the followed sensor are reading/press-1/{n:D8}, one every four writes.
            // Follow the next whole decade of them: it starts after the kill and spans the outage.
            var next = (feed.TelemetryWritten + Sensors - 1) / Sensors;
            var decade = (next / 10) + 1;
            var prefix = $"reading/{FollowedSensor}/{decade.ToString("D7", CultureInfo.InvariantCulture)}";
            var expected = Enumerable.Range(0, 10).Select(i => $"{prefix}{i}").ToList();
            await keys.FilterAsync(prefix);
            await keys.ExpectLiveAsync();
            await step.CaptureAsync(priya, "following", $"priya follows the readings under {prefix}, live, before the line feed writes them");

            var watch = await ConnectionPillWatch.StartAsync(priya.Page);
            try
            {
                await estate.KillSiloAsync(JourneyEstate.West, FailoverSilo);
                await DrainAsync(estate, survivors, drained: false);
                step.Log($"killed west silo {FailoverSilo}, which served priya's tab; following {prefix}");
                await estate.WaitForGatewayToMatchSilosAsync(JourneyEstate.West, TimeSpan.FromMinutes(1));
                var routes = await estate.GatewayDestinationsAsync(JourneyEstate.West);
                Assert.That(routes.Where(route => route.Healthy).Select(route => route.Id), Is.EqualTo(new[] { "silo-0" }), "the gateway routes to silo 0 alone");

                var (notes, missing) = await keys.WaitForKeysOrTimeoutAsync(expected, TimeSpan.FromMinutes(4));
                if (missing.Count > 0)
                {
                    step.Log($"live updates did not resume; still missing {string.Join(", ", missing)}; notes: {(notes.Count == 0 ? "none" : string.Join(" | ", notes))}");
                    await step.CaptureAsync(priya, "did-not-resume", $"Live updates stayed paused after the silo's loss; readings under {prefix} did not arrive");
                    Assert.Fail($"the followed readings under {prefix} arrived after the silo's loss (still missing {string.Join(", ", missing)})");
                }

                step.Log("live updates resumed on their own; the tab's notes on the way: " + (notes.Count == 0 ? "none" : string.Join(" | ", notes)));
                await priya.Shell.ExpectConnectionAsync("Connected");
                await Expect(keys.Notes).ToHaveCountAsync(0);

                if (watch.IsWatching)
                {
                    var history = await watch.HistoryAsync();
                    step.Log("connection indicator read: " + string.Join(" -> ", history));
                    Assert.That(
                        history.Any(reading => Blip().IsMatch(reading)),
                        Is.True,
                        $"the connection indicator reported the silo's loss (it read {string.Join(" -> ", history)})");
                }
                else
                {
                    step.Log("the compact chrome folds the connection indicator into the closed Menu sheet, so its readings during the blip were not recorded");
                }

                await step.CaptureAsync(
                    priya,
                    "resumed",
                    $"Live updates resumed on their own and all ten readings under {prefix} arrived; the indicator reads Connected");
                Coverage.Hit("tab:data/keys");
                Coverage.Hit("use-case:cluster/silo-failover");
            }
            finally
            {
                await RestoreSilosAsync(estate, JourneyEstate.West);
            }
        }
        finally
        {
            await DrainAsync(estate, survivors, drained: false);
        }
    }

    /// <summary>
    /// C2.2: olivia scans the scratch tree's compliance; the harness locates the activation of
    /// the scan's operation record and kills the silo hosting it while the scan is Running. The
    /// tab then shows an honest end within a bound - the report, once the record reactivated on
    /// the surviving silo, or the reason the scan failed - and never keeps saying it is scanning.
    /// </summary>
    private static async Task OperationSiloLostAsync(JourneyEstate estate, C2Step step)
    {
        await C2ScanTree.SeedAsync(estate);
        var schema = ContractFacades.Of(estate).Schema;
        int? killed = null;
        await using var olivia = await estate.SignInAsAsync(Personas.Olivia);
        try
        {
            await estate.DelayComplianceScanAsync(C2ScanTree.TreeId, ScanHold);
            var view = new SchemaComplianceView(olivia);
            await view.StartScanAsync(C2ScanTree.TreeId);
            await view.ExpectScanningAsync();

            var running = await RunningScanAsync(schema);
            var record = await RecordOfAsync(estate, running.OperationId);
            var located = await estate.LocateActivationAsync(record.GrainType, record.Key);
            Assert.That(located, Is.EqualTo(record.Silo), $"the management grain and the activation listing agree where {record.GrainId} lives");

            // The precondition the step stands on: the scan is Running at the moment of the kill.
            var status = await schema.GetComplianceScanStatusAsync(running.OperationId);
            Assert.That(status?.State, Is.EqualTo(LatticeOperationState.Running), $"scan {running.OperationId} is Running when its silo is killed");
            await step.CaptureAsync(olivia, "scanning", $"olivia's scan of {C2ScanTree.TreeId} is Running; its record lives on west silo {record.Silo}");

            await estate.KillSiloAsync(JourneyEstate.West, record.Silo);
            killed = record.Silo;
            step.Log($"killed west silo {record.Silo}, which hosted {record.GrainId} while scan {running.OperationId} was Running");
            await estate.ClearComplianceScanDelayAsync(C2ScanTree.TreeId);

            // The record reactivates on the surviving silo from storage; an operation whose silo was
            // lost is reported failed, never left running. The tab must reach that honest end - the
            // report, or the reason it failed - and the cluster's terminal status must agree with it.
            var reported = await view.WaitForOutcomeAsync(ScanOutcomeBound);
            var final = await schema.GetComplianceScanStatusAsync(running.OperationId);
            Assert.That(final?.IsTerminal, Is.True, $"scan {running.OperationId} has ended on the cluster once the tab shows its end");
            Assert.That(
                final!.State,
                reported ? Is.EqualTo(LatticeOperationState.Succeeded) : Is.Not.EqualTo(LatticeOperationState.Succeeded),
                $"the cluster's end of scan {running.OperationId} matches the tab ({(reported ? "a report" : "a failure")})");
            step.Log($"scan {running.OperationId} ended {final.State} after its record's silo was lost");
            await step.CaptureAsync(
                olivia,
                "outcome",
                reported
                    ? "The scan finished despite the lost silo: the tab shows its report"
                    : "The scan's silo was lost, so it is reported failed: the tab names why instead of scanning forever");
            Coverage.Hit("route:/schema");
            Coverage.Hit("route:/schema/{p1}/{p2?}/{p3?}/{p4?}/{p5?}/{p6?}");
            Coverage.Hit("use-case:cluster/operation-silo-lost");
        }
        finally
        {
            await TryAsync(() => estate.ClearComplianceScanDelayAsync(C2ScanTree.TreeId));
            await RestoreSilosAsync(estate, JourneyEstate.West);
            step.Log(killed is { } index ? $"restarted west silo {index}" : "no silo was killed");
            await C2ScanTree.PurgeAsync(estate);
        }
    }

    /// <summary>The newest scan of the scratch tree that has not ended, as the cluster lists it.</summary>
    private static async Task<LatticeOperationStatus> RunningScanAsync(LatticeSchemaApiGrpcClient schema)
    {
        LatticeOperationStatus? found = null;
        await ContractWait.UntilAsync($"the scan of {C2ScanTree.TreeId} to be listed", async () =>
        {
            var page = await schema.ListComplianceScansAsync(new LatticeOperationListRequest());
            found = page.Operations.FirstOrDefault(operation => !operation.IsTerminal && operation.Scope.TreeIds.Contains(C2ScanTree.TreeId));
            return found is not null;
        }, TimeSpan.FromSeconds(30));
        return found!;
    }

    /// <summary>The one activation of the operation's durable record, and the silo hosting it.</summary>
    private static async Task<JourneyActivation> RecordOfAsync(JourneyEstate estate, string operationId)
    {
        IReadOnlyList<JourneyActivation> records = [];
        await ContractWait.UntilAsync($"the record of operation {operationId} to be active", async () =>
        {
            records = [.. (await estate.FindActivationsAsync(operationId)).Where(activation => activation.GrainType.Contains("operation", StringComparison.OrdinalIgnoreCase))];
            return records.Count > 0;
        }, TimeSpan.FromSeconds(30));
        Assert.That(records, Has.Count.EqualTo(1), $"one record activation for operation {operationId}: {string.Join(", ", records)}");
        return records[0];
    }

    private static async Task DrainAsync(JourneyEstate estate, IReadOnlyList<int> silos, bool drained)
    {
        foreach (var index in silos)
        {
            await estate.DrainSiloAsync(JourneyEstate.West, index, drained);
        }
    }

    private static async Task TryAsync(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (Exception ex)
        {
            TestContext.Progress.WriteLine($"C2 cleanup step failed and was skipped: {ex.Message}");
        }
    }

    [GeneratedRegex(@"\b(Reconnecting|Disconnected|Connecting|Sign-in required)\b")]
    private static partial Regex Blip();
}
