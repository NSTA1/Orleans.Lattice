using System.Text.RegularExpressions;
using Microsoft.Playwright;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T1;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Sessions;
using static Microsoft.Playwright.Assertions;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.T2;

/// <summary>
/// One tenant's access explainer (<c>/t/{tenant}/access/explain</c>): asks whether a subject
/// may perform an operation on a tree and reads the deciding layer and rule.
/// </summary>
/// <param name="session">The tenant administrator's session.</param>
internal sealed class TenantExplainPage(PersonaSession session)
{
    private IPage Page => session.Page;

    /// <summary>The explain view of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator View(string tenant) =>
        session.Shell.Content.Locator($"section[data-lt-tenant-view=explain][aria-label=\"Explain access in tenant {tenant}\"]");

    /// <summary>The explain form of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator Form(string tenant) => session.Shell.Content.Locator($"form[data-lt-tenant-explain=\"{tenant}\"]");

    /// <summary>The explanation's outcome.</summary>
    /// <param name="tenant">The tenant id.</param>
    public ILocator Outcome(string tenant) => View(tenant).Locator("div[data-lt-explanation]");

    /// <summary>Opens the explainer of <paramref name="tenant"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    public async Task OpenAsync(string tenant)
    {
        await session.Shell.GotoAsync($"/t/{tenant}/access/explain");
        await Expect(Page).ToHaveURLAsync(new Regex($"/t/{Regex.Escape(tenant)}/access/explain"));
        await Expect(Form(tenant)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>Asks whether user <paramref name="user"/> may <paramref name="operation"/> on <paramref name="tree"/>.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="user">The cluster user id.</param>
    /// <param name="tree">The tree.</param>
    /// <param name="operation">The operation's label, such as <c>Read</c>.</param>
    public async Task ExplainAsync(string tenant, string user, string tree, string operation)
    {
        var form = Form(tenant);
        var kind = form.GetByRole(AriaRole.Combobox, new() { Name = "Subject kind", Exact = true });
        if (await kind.CountAsync() > 0)
        {
            await kind.SelectOptionAsync("user");
        }

        await T1Pickers.PickOrTypeAsync(Page, form.GetByRole(AriaRole.Combobox, new() { Name = "Subject", Exact = true }), user);
        await T1Pickers.PickOrTypeAsync(Page, form.GetByRole(AriaRole.Combobox, new() { Name = "Tree", Exact = true }), tree);
        await form.GetByRole(AriaRole.Combobox, new() { Name = "Operation", Exact = true })
            .SelectOptionAsync(new SelectOptionValue { Label = operation });
        await form.GetByRole(AriaRole.Button, new() { Name = "Explain", Exact = true }).ClickAsync();

        // A refused submit shows field errors and never an outcome: report them rather than time out.
        var errors = form.Locator(".lt-field__error")
            .Or(View(tenant).Locator(".lt-empty").Filter(new() { HasNotText = "Nothing explained yet" }));
        await Expect(Outcome(tenant).Or(errors).First).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
        if (await errors.CountAsync() > 0)
        {
            throw new InvalidOperationException($"The explain form refused the request: {string.Join(" | ", await errors.AllInnerTextsAsync())}");
        }

        await Expect(Outcome(tenant)).ToBeVisibleAsync(new() { Timeout = PanelSettled.BoundMs });
    }

    /// <summary>Asserts the explanation allowed the request through <paramref name="ruleId"/> in the tenant layer.</summary>
    /// <param name="tenant">The tenant id.</param>
    /// <param name="ruleId">The deciding rule.</param>
    public async Task ExpectAllowedByAsync(string tenant, string ruleId)
    {
        try
        {
            await Expect(Outcome(tenant)).ToHaveAttributeAsync("data-lt-explanation", "allowed");
        }
        catch (PlaywrightException ex)
        {
            var text = await View(tenant).InnerTextAsync();
            throw new AssertionException($"The explanation is not Allowed. It reads:\n{text}", ex);
        }

        await Expect(Outcome(tenant).GetByRole(AriaRole.Heading, new() { Name = "Allowed", Exact = true })).ToBeVisibleAsync();
        var deciding = View(tenant).Locator("li[data-lt-layer=tenant][data-lt-layer-state=deciding]");
        await Expect(deciding).ToBeVisibleAsync();
        await Expect(deciding.Locator($"li[data-lt-rule-id=\"{ruleId}\"]")).ToBeVisibleAsync();
    }
}
