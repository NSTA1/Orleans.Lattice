using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.FeatureCoverage;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.U2;

/// <summary>The Compliance tab: a scan's progress, stopping it, and its result.</summary>
internal sealed partial class SchemaPage
{
    /// <summary>The sentence the tab shows once a scan was stopped before it finished.</summary>
    public const string ScanStoppedText = "The scan was stopped before it finished.";

    /// <summary>The scan's result section.</summary>
    public ILocator ScanResult => Content.Locator(".lt-schema-result");

    /// <summary>Asserts a scan of <paramref name="tree"/> is running: the tab says so and offers <b>Stop scanning</b>.</summary>
    /// <param name="tree">The tree.</param>
    public async Task ExpectScanningAsync(string tree)
    {
        await Expect(Content.Locator("p.lt-schema-status[role=status]")).ToHaveTextAsync($"Scanning every value of {tree}...", new() { Timeout = PanelSettled.BoundMs });
        await Expect(Button("Stop scanning")).ToBeEnabledAsync();
    }

    /// <summary>Stops the running scan, and asserts it ended cancelled, before it finished.</summary>
    public async Task StopScanAsync()
    {
        await Button("Stop scanning").ClickAsync();

        // A runner on another silo sees the request only at its next heartbeat (10 s by default),
        // and the tab sees the Cancelled record at its next poll after that.
        await Expect(Content.GetByRole(AriaRole.Alert).Filter(new() { HasText = ScanStoppedText }))
            .ToBeVisibleAsync(new() { Timeout = (float)OperationPatience.TotalMilliseconds });
        await Expect(Button("Stop scanning")).ToHaveCountAsync(0);
        await Expect(Button("Scan compliance")).ToBeVisibleAsync();
    }

    /// <summary>Runs the scan again from the tab's own button, and waits for its result.</summary>
    public async Task ScanAgainAsync()
    {
        // The previous scan's result stays on screen while the new one runs, so a visible result
        // proves nothing on its own. Wait for this scan to start and end: the status line appears
        // while it runs (or the Finished time moves on, if it ends before a render shows it), and
        // the Scan again button is back once it is over.
        var finished = Definition(ScanResult, "Finished");
        var before = await finished.CountAsync() > 0 ? (await finished.InnerTextAsync()).Trim() : null;
        await Button("Scan again").ClickAsync();

        var patience = (float)OperationPatience.TotalMilliseconds;
        var scanning = Content.Locator("p.lt-schema-status[role=status]");
        var deadline = DateTime.UtcNow + OperationPatience;
        while (await scanning.CountAsync() == 0
            && (await finished.CountAsync() == 0 || (await finished.InnerTextAsync()).Trim() == before))
        {
            if (DateTime.UtcNow > deadline)
            {
                Assert.Fail("Scan again neither started a scan nor produced a new result");
            }

            await Task.Delay(100);
        }

        await Expect(scanning).ToHaveCountAsync(0, new() { Timeout = patience });
        await Expect(Button("Scan again")).ToBeVisibleAsync(new() { Timeout = patience });
        await Expect(ScanResult).ToBeVisibleAsync(new() { Timeout = patience });
    }

    /// <summary>
    /// Asserts the last scan's result: <paramref name="nonCompliant"/> non-compliant values, the
    /// pill saying so, and - when any fail - the reasons accounting for every one of them.
    /// </summary>
    /// <param name="nonCompliant">How many values fail the policy.</param>
    /// <returns>The reasons and their counts, as the table lists them.</returns>
    public async Task<IReadOnlyList<(string Reason, int Count)>> ExpectScanResultAsync(int nonCompliant)
    {
        await Expect(ScanResult).ToBeVisibleAsync(new() { Timeout = (float)OperationPatience.TotalMilliseconds });
        var pill = nonCompliant == 0 ? "Compliant" : "Non-compliant";
        var patience = (float)OperationPatience.TotalMilliseconds;
        await Expect(ScanResult.Locator(".lt-schema-heading").GetByText(pill, new() { Exact = true }))
            .ToBeVisibleAsync(new() { Timeout = patience });
        await Expect(Definition(ScanResult, "Non-compliant")).ToHaveTextAsync(Values(nonCompliant), new() { Timeout = patience });

        var reasons = new List<(string, int)>();
        var rows = ScanResult.Locator("table tbody tr, .lt-table-list li.lt-table-list__row");
        if (nonCompliant == 0)
        {
            await Expect(rows).ToHaveCountAsync(0);
            return reasons;
        }

        await Expect(rows).Not.ToHaveCountAsync(0);
        var compact = await Shell.IsCompactAsync();
        for (var index = 0; index < await rows.CountAsync(); index++)
        {
            var row = rows.Nth(index);
            if (compact)
            {
                var count = (await row.Locator(".lt-compact-row__secondary").InnerTextAsync()).Trim();
                reasons.Add((
                    (await row.Locator(".lt-compact-row__primary").InnerTextAsync()).Trim(),
                    int.Parse(count[..count.IndexOf(' ')], NumberStyles.AllowThousands, CultureInfo.InvariantCulture)));
                continue;
            }

            var cells = row.Locator("th, td");
            reasons.Add((
                (await cells.First.InnerTextAsync()).Trim(),
                int.Parse(await cells.Last.InnerTextAsync(), NumberStyles.AllowThousands, CultureInfo.InvariantCulture)));
        }

        Assert.That(reasons.Sum(reason => reason.Item2), Is.EqualTo(nonCompliant), "the reasons account for every non-compliant value");
        return reasons;
    }

    /// <summary>
    /// Opens the deep link that starts a scan (<c>?tab=compliance&amp;scan=start</c>), and asserts
    /// the address drops <c>scan</c> once the scan has started, so a reload does not scan again.
    /// </summary>
    /// <param name="tree">The tree.</param>
    public async Task StartScanByAddressAsync(string tree)
    {
        await Shell.GotoAsync($"/schema/{tree}?tab=compliance&scan=start");
        await Expect(Shell.Heading).ToHaveTextAsync(tree);
        await Expect(Page).ToHaveURLAsync(new Regex($@"/schema/{Regex.Escape(tree)}\?tab=compliance$"));
        await Expect(Tab("Compliance")).ToHaveAttributeAsync("aria-selected", "true");
        Coverage.Hit("query:schema.scan");
        Coverage.Hit("query-value:schema.scan=start");
        Coverage.Hit("query:schema.tab");
        Coverage.Hit("tab:schema/compliance");
        Coverage.Hit("use-case:schema/addresses");
    }

    /// <summary>The description of <paramref name="term"/> in a definition list inside <paramref name="scope"/>.</summary>
    /// <param name="scope">Where the list is.</param>
    /// <param name="term">The term.</param>
    public static ILocator Definition(ILocator scope, string term) =>
        scope.Locator($"dt:text-is(\"{term}\") + dd").First;

    /// <summary>A count of values as the Schema area writes it, such as <c>2 values</c>.</summary>
    /// <param name="count">The count.</param>
    public static string Values(int count) => count == 1 ? "1 value" : $"{count.ToString("N0", CultureInfo.InvariantCulture)} values";
}
