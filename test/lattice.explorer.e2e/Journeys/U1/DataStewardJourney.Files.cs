using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using static Microsoft.Playwright.Assertions;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U1;

/// <summary>Steps 8 to 11: a tree seeded from a CSV, an import cancelled and its tree deleted, the corrections, and an export.</summary>
public sealed partial class DataStewardJourney
{
    private async Task SeedTheArchiveFromACsvAsync()
    {
        var archive = Names.Trees.FactoryOrdersArchive;
        var file = StoryData.WriteFile(_files, Names.Files.ArchiveCsv);
        await CreateTreeFromFileAsync(archive, "8");

        var import = new DataImportDialog(_priya.Page, archive);
        await import.WaitOpenAsync();
        await Expect(import.Mode).ToHaveValueAsync("Seed");
        await import.ChooseFileAsync(file);
        await Expect(import.Format).ToHaveValueAsync("Csv");
        await import.Key.FillAsync("order/{id}");
        await Expect(import.ValueSource).ToHaveValueAsync("Record");
        await Expect(import.Dialog.GetByLabel("Infer numbers and booleans")).Not.ToBeCheckedAsync();
        await CheckpointAsync("8", "seed-dialog", "archive-2026-10.csv: seed mode, key order/{id}, each row stored as a JSON object of its columns");

        await import.Start(seed: true).ClickAsync();
        await Expect(import.State).ToHaveAttributeAsync("data-lt-import-state", new Regex("^(succeeded|failed)$"), new() { Timeout = 300_000 });
        var rows = Names.Files.ArchiveRows.ToString("N0", CultureInfo.InvariantCulture);
        if (await import.State.GetAttributeAsync("data-lt-import-state") == "failed")
        {
            var failure = (await import.Dialog.InnerTextAsync()).ReplaceLineEndings(" ");
            if (!failure.Contains("did not answer in time", StringComparison.Ordinal))
            {
                Assert.Fail($"The archive's seed failed: {failure}");
            }

            // #6338: under story load the seed's bulk-load stream can time out after a partial
            // commit; the tree is then not empty, so a re-seed is refused. Finish with an upsert of
            // the same file, which is idempotent over the rows already written.
            TestContext.Progress.WriteLine($"[#6338] The archive's seed timed out; finishing with an upsert: {failure}");
            await SeedByUpsertAfterTimeoutAsync(import, file, rows);
        }
        else
        {
            Assert.That(await import.CommittedAsync(), Is.EqualTo(Names.Files.ArchiveRows), "every row of the archive was written");
            await Expect(import.Result).ToContainTextAsync($"Seeded {rows} entries.");
        }

        await CheckpointAsync("8", "seeded", "The archive is seeded: 5,000 entries");

        await import.Done.ClickAsync();
        await Expect(import.Dialog).ToHaveCountAsync(0);
        await Expect(_tree.KeyLinks.First).ToHaveTextAsync(StoryData.Archive[0].Key, new() { Timeout = PanelSettled.BoundMs });
        Coverage.Hit("use-case:data/import-csv-new-tree");
        await CheckpointAsync("8", "archive-keys", "The new tree holds the October orders");
    }

    private static async Task SeedByUpsertAfterTimeoutAsync(DataImportDialog import, string file, string rows)
    {
        await import.Dialog.GetByRole(AriaRole.Button, new() { Name = "Import another file", Exact = true }).ClickAsync();
        await Expect(import.State).ToHaveAttributeAsync("data-lt-import-state", "choose", new() { Timeout = 30_000 });
        await import.Mode.SelectOptionAsync("Upsert");
        await import.ChooseFileAsync(file);
        await import.Key.FillAsync("order/{id}");
        await import.Start(seed: false).ClickAsync();
        await import.ExpectEndAsync("succeeded", 300_000);
        Assert.That(await import.CommittedAsync(), Is.EqualTo(Names.Files.ArchiveRows), "every row of the archive was written");
        await Expect(import.Result).ToContainTextAsync($"Imported {rows} entries.");
    }

    private async Task CancelAnOversizedImportAndDeleteItsTreeAsync()
    {
        var history = Names.Trees.FactoryHistory;
        var file = StoryData.WriteHistoryFile(_files);
        await CreateTreeFromFileAsync(history, "9");

        var import = new DataImportDialog(_priya.Page, history);
        await import.WaitOpenAsync();
        await import.ChooseFileAsync(file);
        await Expect(import.Format).ToHaveValueAsync("Ndjson");
        await import.Key.FillAsync("order/{/id}");
        await import.Start(seed: true).ClickAsync();
        await Expect(import.Stop).ToBeVisibleAsync();
        await Task.Delay(TimeSpan.FromSeconds(2));
        await CheckpointAsync("9", "importing", "history-2025.ndjson, 500,000 lines, streams in");

        await import.Stop.ClickAsync();
        await ExpectStoppedAsync(import, history);
        var committed = await import.CommittedAsync();
        var unknown = await import.OutcomeUnknownAsync();
        var written = committed.ToString("N0", CultureInfo.InvariantCulture) + (committed == 1 ? " entry" : " entries");
        await Expect(import.Result).ToContainTextAsync(unknown
            ? $"Stopped. {written} were confirmed before the stop. The cluster did not answer for the write in flight, so some of it may still reach the tree."
            : $"Stopped. {written} were written before the stop, and nothing after it.");
        Assert.That(committed, Is.LessThan(Names.Files.History2025Lines), "stopped within seconds, the import did not finish");
        await CheckpointAsync("9", "stopped", $"Cancelled within seconds: the import reports exactly what it committed ({written})");

        await import.Done.ClickAsync();
        await Expect(import.Dialog).ToHaveCountAsync(0);
        if (unknown)
        {
            // The stop abandoned a write the cluster had not answered, so some of it may have
            // landed (#6673): the tree is either still empty or holds keys.
            await Expect(_tree.EmptyKeys.Or(_tree.KeyLinks.First)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        }
        else if (committed == 0)
        {
            await Expect(_tree.EmptyKeys).ToContainTextAsync("This tree holds no keys yet.", new() { Timeout = PanelSettled.BoundMs });
        }
        else
        {
            // What was committed is the file's head.
            await Expect(_tree.KeyLinks.First).ToHaveTextAsync(Names.Orders.Key(1), new() { Timeout = PanelSettled.BoundMs });
        }

        Coverage.Hit("use-case:data/import-cancel");

        await _tree.DeleteTree.ClickAsync();
        var confirm = await _tree.TypeConfirmationAsync("Delete this tree?", history);
        await CheckpointAsync("9", "delete-confirmation", "Delete tree... asks her to type the tree's name");
        await confirm.GetByRole(AriaRole.Button, new() { Name = "Delete tree", Exact = true }).ClickAsync();
        await ExpectToastAsync($"Tree {history} deleted. It can be recovered until its window closes.");
        await Expect(_tree.Deleted).ToHaveAttributeAsync("data-lt-tree-deleted", "recoverable", new() { Timeout = PanelSettled.BoundMs });
        Coverage.Hit("use-case:data/tree-delete-recover");
        await CheckpointAsync("9", "deleted", "factory-history is deleted, and recoverable until its window closes");
    }

    /// <summary>
    /// How long a stopped seed may go with neither its written count moving nor the cluster
    /// answering a probe of its tree. The chunk in flight when the stop lands is still committed,
    /// and the stream may resume it up to
    /// <see cref="TreeBulkLoadStreamOptions.DefaultMaxResumeAttempts"/> times at 30 s each before
    /// the commit, about 150 s in all.
    /// </summary>
    private static readonly TimeSpan StoppedSeedStall = TimeSpan.FromMinutes(4);

    /// <summary>
    /// The absolute deadline for a stopped seed to end, however steadily the cluster answers. It
    /// keeps U1 inside the story leg's 20-minute hang budget in explorer-journeys-plan.py: the
    /// rest of the chapter took about 7.5 minutes on a browned-out estate (#6644).
    /// </summary>
    private static readonly TimeSpan StoppedSeedCeiling = TimeSpan.FromMinutes(10);

    /// <summary>How long one probe of the stopped seed's tree may take before it counts as unanswered.</summary>
    private static readonly TimeSpan StoppedSeedProbe = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Waits for the stopped import to end. A seed still commits the chunk it holds when the stop
    /// lands, so the run ends once that commit does, and on a loaded estate that commit can take
    /// minutes. The wait is judged by progress, not one fixed deadline (#6644): it fails when the
    /// written count has not moved and the cluster has answered no probe of the tree for
    /// <see cref="StoppedSeedStall"/>, or after <see cref="StoppedSeedCeiling"/>. An import that
    /// ends Failed fails the step.
    /// </summary>
    /// <param name="import">The dialog of the stopped import.</param>
    /// <param name="tree">The tree the import seeds.</param>
    private async Task ExpectStoppedAsync(DataImportDialog import, string tree)
    {
        var admin = ContractFacades.Of(_context).TreeAdmin;
        var ended = new Regex("^(succeeded|failed|stopped|cancelled)$");
        string? state = null;
        string? committed = null;
        long written = 0;
        long answered = 0;
        var probes = 0;
        await ContractWait.UntilAdvancingAsync(
            $"the stopped import into {tree}",
            async () =>
            {
                state = await import.State.GetAttributeAsync("data-lt-import-state");
                if (state is not null && ended.IsMatch(state))
                {
                    return true;
                }

                var count = await import.Committed.GetAttributeAsync("data-lt-import-committed");
                if (count != committed)
                {
                    committed = count;
                    written++;
                }

                probes++;
                try
                {
                    await admin.CheckTreeExistsAsync(tree).WaitAsync(StoppedSeedProbe);
                    answered++;
                }
                catch (TimeoutException)
                {
                }

                return false;
            },
            () => written + answered,
            StoppedSeedStall,
            StoppedSeedCeiling,
            () => $"state {state ?? "unread"}, {committed ?? "no"} entries written, {answered} of {probes} tree probes answered");

        if (await import.State.GetAttributeAsync("data-lt-import-state") == "failed")
        {
            Assert.Fail($"The stopped import failed: {(await import.Dialog.InnerTextAsync()).ReplaceLineEndings(" ")}");
        }

        await import.ExpectEndAsync("stopped", PanelSettled.BoundMs);
    }

    private async Task ApplyTheCorrectionsAsync()
    {
        var orders = Names.Trees.FactoryOrders;
        var file = StoryData.WriteFile(_files, Names.Files.CorrectionsNdjson);
        await _priya.Shell.GotoAsync("/data/" + orders);
        await _tree.ExpectOpenAsync(orders);
        await _tree.WaitForKeysAsync();

        await _tree.Import.ClickAsync();
        var import = new DataImportDialog(_priya.Page, orders);
        await import.WaitOpenAsync();
        await Expect(import.Mode).ToHaveValueAsync("Upsert");
        await import.ChooseFileAsync(file);
        await Expect(import.Format).ToHaveValueAsync("Ndjson");
        await import.Key.FillAsync("order/{/id}");
        await Expect(import.ValueSource).ToHaveValueAsync("Record");
        Coverage.Hit("command:data.import");
        await CheckpointAsync("10", "upsert-dialog", "corrections.ndjson: 50 lines, upserted into factory-orders");

        await import.Start(seed: false).ClickAsync();
        await import.ExpectEndAsync("succeeded", 300_000);
        Assert.That(await import.CommittedAsync(), Is.EqualTo(Names.Files.CorrectionsApplied));
        await Expect(import.Refused).ToHaveAttributeAsync("data-lt-import-refused", Names.Files.CorrectionsRefused.ToString(CultureInfo.InvariantCulture));
        await Expect(import.RefusedRows).ToHaveCountAsync(Names.Files.CorrectionsRefused);
        await Expect(import.RefusedRows.Filter(new() { HasText = Names.Orders.Key(StoryData.RefusedNegativeOrder) })).ToHaveCountAsync(1);
        await Expect(import.RefusedRows.Filter(new() { HasText = Names.Orders.Key(StoryData.RefusedStatusOrder) })).ToHaveCountAsync(1);
        await CheckpointAsync("10", "upsert-result", "48 corrections apply; the schema refuses 2, each listed with its line");

        await import.PrepareRefused.ClickAsync();
        await Expect(import.DownloadRefused).ToBeVisibleAsync();
        var download = await _priya.Page.RunAndWaitForDownloadAsync(() => import.DownloadRefused.ClickAsync());
        var saved = Path.Combine(_files, "corrections-refused-" + download.SuggestedFilename);
        await download.SaveAsAsync(saved);
        var text = await File.ReadAllTextAsync(saved);
        Assert.Multiple(() =>
        {
            Assert.That(text, Does.Contain("lattice-import-rejections/1"));
            Assert.That(text, Does.Contain(Names.Orders.Key(StoryData.RefusedNegativeOrder)));
            Assert.That(text, Does.Contain(Names.Orders.Key(StoryData.RefusedStatusOrder)));
        });
        Coverage.Hit("use-case:data/import-upsert-rejections");
        await CheckpointAsync("10", "rejections-downloaded", "The full list of refused lines downloads");

        // C1 replays the same file.
        _context.Record(StoryKeys.CorrectionsFile, file);
        await import.Done.ClickAsync();
        await Expect(import.Dialog).ToHaveCountAsync(0);
    }

    private async Task ExportEvidenceAsync()
    {
        var orders = Names.Trees.FactoryOrders;
        var prefix = Names.Orders.ExportPrefix;
        await _tree.Export.ClickAsync();
        var export = new DataExportDialog(_priya.Page, orders);
        await export.WaitOpenAsync();
        await export.Scope.SelectOptionAsync("Prefix");
        await export.Prefix.FillAsync(prefix);
        await export.Format.SelectOptionAsync("Csv");
        await CheckpointAsync("11", "export-dialog", $"Export...: prefix {prefix}, as CSV");

        await export.Prepare.ClickAsync();
        await Expect(export.Download).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await CheckpointAsync("11", "download-ready", "The download is ready");

        var download = await _priya.Page.RunAndWaitForDownloadAsync(() => export.Download.ClickAsync());
        var saved = Path.Combine(_files, download.SuggestedFilename);
        await download.SaveAsAsync(saved);
        await Expect(export.Result).ToContainTextAsync("Every key in the scope is in the file.", new() { Timeout = PanelSettled.BoundMs });
        await CheckpointAsync("11", "export-complete", "The export streams to the end: every key in the scope is in the file");

        // She opens the file: a header, the hundred orders under the prefix, and the trailer.
        var rows = (await File.ReadAllTextAsync(saved)).Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        var corrected = Names.Orders.Key(StoryData.FirstCorrectedOrder);
        Assert.Multiple(() =>
        {
            Assert.That(download.SuggestedFilename, Does.EndWith(".csv"));
            Assert.That(rows[0], Is.EqualTo("key,value,encoding"));
            Assert.That(rows[1..^1], Has.Length.EqualTo(100), "order/000100 to order/000199");
            Assert.That(rows[1..^1], Has.All.Matches<string>(row => Regex.IsMatch(row, "^\"?" + Regex.Escape(prefix))));
            Assert.That(rows.Single(row => row.Contains(corrected, StringComparison.Ordinal)),
                Does.Contain(StoryData.CorrectedTotal(StoryData.FirstCorrectedOrder).ToString(CultureInfo.InvariantCulture)), "the export carries her corrections");
            Assert.That(rows[^1], Does.EndWith(",trailer"));
            Assert.That(rows[^1], Does.Contain("\"\"complete\"\":true"));
        });
        Coverage.Hit("command:data.export");
        Coverage.Hit("use-case:data/export-streamed");

        await export.Done.ClickAsync();
        await Expect(export.Dialog).ToHaveCountAsync(0);
    }

    /// <summary>Creates <paramref name="tree"/> with the Data directory's New tree from file..., which opens its Import dialog on a seed.</summary>
    private async Task CreateTreeFromFileAsync(string tree, string step)
    {
        await _directory.OpenAsync();

        // The control draws once the create gate's probes answer, which is after the listing on a loaded estate.
        await Expect(_directory.NewTreeFromFile).ToHaveTextAsync("New tree from file...", new() { Timeout = PanelSettled.BoundMs });
        await _directory.NewTreeFromFile.ClickAsync();
        var create = _priya.Page.GetByRole(AriaRole.Dialog, new() { Name = "New tree from file" });
        await Expect(create).ToBeVisibleAsync();
        await create.GetByLabel("Tree name", new() { Exact = true }).FillAsync(tree);
        await create.GetByRole(AriaRole.Button, new() { Name = "Review", Exact = true }).ClickAsync();
        await Expect(create.GetByRole(AriaRole.Button, new() { Name = "Create tree", Exact = true })).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        await CheckpointAsync(step, "create-review", $"New tree from file...: {tree}, reviewed before it is created");

        await create.GetByRole(AriaRole.Button, new() { Name = "Create tree", Exact = true }).ClickAsync();
        await Expect(_tree.Heading).ToHaveTextAsync(tree, new() { Timeout = PanelSettled.BoundMs });
        await Expect(_priya.Page).ToHaveURLAsync(new Regex("[?&]import=seed(&|$)"));
    }
}
