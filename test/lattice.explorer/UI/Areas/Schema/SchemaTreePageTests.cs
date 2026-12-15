using Bunit;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.UI.Areas.Schema;
using Orleans.Lattice.Explorer.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Transport;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Schema;

/// <summary>
/// <c>/schema/{tree-path}</c>: the heading with the declaring app, the tab row and
/// its addresses, not-found, a restricted identity, load failure and tenancy.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class SchemaTreePageTests : SchemaTestContext
{
    [Test]
    public void The_heading_names_the_tree_its_schema_state_and_the_declaring_app()
    {
        UseEstate();
        Schema.Policies["a/crm/orders"] = SchemaTestData.Policy();

        var cut = RenderAt<SchemaTreePage>("schema/a/crm/orders", alsoShown: new FakeArea("apps", "Apps"));

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Find("h1").TextContent, Is.EqualTo("a/crm/orders"));
            Assert.That(cut.Find("h1").ClassList, Does.Contain("lt-shell-mono"));
            Assert.That(cut.FindAll(".lt-schema-heading .lt-pill__text").Select(pill => pill.TextContent), Is.EqualTo(new[] { "policy", "app: crm" }));
            var meta = cut.Find(".lt-schema-meta");
            Assert.That(meta.TextContent, Does.Contain("Declared by app crm 2.1.0"));
            Assert.That(meta.TextContent, Does.Contain("family orders-family, version 2, strict ingest"));
            Assert.That(meta.QuerySelector("a")!.GetAttribute("href"), Is.EqualTo("apps/crm"));
            Assert.That(meta.TextContent, Does.Contain("Policy: 3 rules"));
            Assert.That(meta.TextContent, Does.Contain("Versioning: Unversioned"));
            Assert.That(cut.FindAll("[role=tab]").Select(tab => tab.TextContent), Is.EqualTo(new[] { "Policy", "Versions", "Compliance", "Remediation", "Dead letters" }));
            Assert.That(cut.Find("[role=tab][aria-selected=true]").TextContent, Is.EqualTo("Policy"));
        });
    }

    [TestCase("versions", "Versions")]
    [TestCase("compliance", "Compliance")]
    [TestCase("remediation", "Remediation")]
    [TestCase("dead-letters", "Dead letters")]
    public void The_tab_is_the_tab_query_value(string tab, string title)
    {
        UseEstate();

        var cut = RenderAt<SchemaTreePage>($"schema/orders?tab={tab}");

        cut.WaitUntil(() => Assert.That(cut.Find("[role=tab][aria-selected=true]").TextContent, Is.EqualTo(title)));
    }

    [Test]
    public void Choosing_a_tab_moves_to_its_address()
    {
        UseEstate();
        var cut = RenderAt<SchemaTreePage>("schema/orders");
        cut.WaitUntil(() => Assert.That(cut.FindAll("[role=tab]"), Has.Count.EqualTo(5)));

        cut.FindAll("[role=tab]").Single(tab => tab.TextContent == "Dead letters").Click();

        cut.WaitUntil(() => Assert.That(Navigation.Uri, Does.EndWith("schema/orders?tab=dead-letters")));
    }

    [Test]
    public void A_tree_the_catalogue_does_not_list_is_not_found()
    {
        UseEstate();
        var notFound = 0;
        Navigation.OnNotFound += (_, _) => notFound++;

        var cut = RenderAt<SchemaTreePage>("schema/missing");

        cut.WaitUntil(() =>
        {
            Assert.That(notFound, Is.EqualTo(1));
            Assert.That(cut.Find(".lt-shell-page-lede").TextContent, Is.EqualTo("There is no tree with this id."));
            Assert.That(cut.FindAll("[role=tab]"), Is.Empty);
        });
    }

    [Test]
    public void A_tree_the_catalogue_omits_but_the_registry_holds_is_shown()
    {
        UseEstate();
        var admin = Substitute.For<ILatticeTreeAdmin>();
        admin.CheckTreeExistsAsync("transient", Arg.Any<CancellationToken>())
            .Returns(new TreeExistenceResult { TreeId = "transient", Exists = true });
        Services.AddKeyedSingleton(ShellFacades.Key, admin);
        var notFound = 0;
        Navigation.OnNotFound += (_, _) => notFound++;

        var cut = RenderAt<SchemaTreePage>("schema/transient");

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Find("h1").TextContent, Is.EqualTo("transient"));
            Assert.That(cut.FindAll("[role=tab]"), Has.Count.EqualTo(5));
        });
        Assert.That(notFound, Is.Zero);
    }

    [Test]
    public void A_registry_fault_for_a_tree_the_catalogue_omits_is_an_error_not_not_found()
    {
        UseEstate();
        var admin = Substitute.For<ILatticeTreeAdmin>();
        admin.CheckTreeExistsAsync("transient", Arg.Any<CancellationToken>())
            .Returns(Task.FromException<TreeExistenceResult>(new TimeoutException("registry timed out")));
        Services.AddKeyedSingleton(ShellFacades.Key, admin);
        var notFound = 0;
        Navigation.OnNotFound += (_, _) => notFound++;

        var cut = RenderAt<SchemaTreePage>("schema/transient");

        cut.WaitUntil(() => Assert.That(cut.Markup, Does.Contain("registry timed out")));
        Assert.That(notFound, Is.Zero);
    }

    [Test]
    public void A_tree_neither_the_catalogue_nor_the_registry_holds_is_not_found()
    {
        UseEstate();
        var admin = Substitute.For<ILatticeTreeAdmin>();
        admin.CheckTreeExistsAsync("missing", Arg.Any<CancellationToken>())
            .Returns(new TreeExistenceResult { TreeId = "missing", Exists = false });
        Services.AddKeyedSingleton(ShellFacades.Key, admin);
        var notFound = 0;
        Navigation.OnNotFound += (_, _) => notFound++;

        var cut = RenderAt<SchemaTreePage>("schema/missing");

        cut.WaitUntil(() => Assert.That(notFound, Is.EqualTo(1)));
    }

    [Test]
    public void A_restricted_identity_sees_the_tree_but_no_tabs()
    {
        UseEstate();
        Schema.Capabilities["orders"] = FakeSchemaControl.None;

        var cut = RenderAt<SchemaTreePage>("schema/orders");

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("You may not manage this tree's schema"));
            Assert.That(cut.FindAll("[role=tab]"), Is.Empty);
        });
    }

    [Test]
    public async Task An_identity_change_on_the_same_route_removes_old_controls_and_open_editors()
    {
        UseEstate();
        var cut = RenderAt<SchemaTreePage>("schema/orders");
        cut.WaitUntil(() => Assert.That(cut.FindAll("button").Any(button => button.TextContent == "Edit policy"), Is.True));
        cut.FindAll("button").Single(button => button.TextContent == "Edit policy").Click();
        Schema.Capabilities["orders"] = FakeSchemaControl.None;

        await cut.InvokeAsync(() => Auth.SignIn("restricted"));

        cut.WaitUntil(() =>
        {
            Assert.That(cut.FindAll("[role=tab]"), Is.Empty);
            Assert.That(cut.FindAll(".lt-schema-editor"), Is.Empty);
            Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("You may not manage this tree's schema"));
        });
    }

    [Test]
    public void A_tree_that_does_not_load_can_be_tried_again()
    {
        UseEstate();
        Services.AddSingleton<Orleans.Lattice.Explorer.Core.Configuration.IExplorerSession>(
            new Orleans.Lattice.Explorer.Tests.UI.Session.FakeExplorerSession(new Orleans.Lattice.Explorer.Tests.UI.Session.FakeStateConnection()));

        var cut = RenderAt<SchemaTreePage>("schema/orders");

        cut.WaitUntil(() =>
        {
            Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("This tree's schema did not load"));
            Assert.That(cut.Find(".lt-empty__body").TextContent, Is.EqualTo(SchemaTreeCatalog.NotConnected));
        });

        cut.Find(".lt-empty__actions button").Click();

        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("This tree's schema did not load")));
    }

    [Test]
    public async Task A_load_the_cluster_did_not_answer_is_tried_again_when_the_areas_are_rechecked()
    {
        // #6470: a call the server cancelled while a silo was lost left the page on
        // "did not load" for good, hiding the compliance scan's outcome.
        UseEstate();
        var reads = 0;
        Explorer.Connection
            .ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .Returns(_ => Interlocked.Increment(ref reads) == 1
                ? Task.FromException<TreeCatalogPage>(new LatticeStateApiException("The state-API call was cancelled before it completed. Try again.") { IsTransient = true })
                : Task.FromResult(new TreeCatalogPage { Entries = [SchemaTestData.Entry("orders")] }));

        var cut = RenderAt<SchemaTreePage>("schema/orders");
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("This tree's schema did not load")));

        await cut.InvokeAsync(() => Services.GetRequiredService<ExplorerAreaDirectory>().Invalidate());

        cut.WaitUntil(() => Assert.That(cut.FindAll("[role=tab]"), Has.Count.EqualTo(5)));
    }

    [Test]
    public async Task A_definite_load_failure_is_not_tried_again_when_the_areas_are_rechecked()
    {
        UseEstate();
        var reads = 0;
        Explorer.Connection
            .ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref reads);
                return Task.FromException<TreeCatalogPage>(new LatticeStateApiException("Refused.") { IsPermissionDenied = true });
            });

        var cut = RenderAt<SchemaTreePage>("schema/orders");
        cut.WaitUntil(() => Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("This tree's schema did not load")));
        var before = Volatile.Read(ref reads);

        await cut.InvokeAsync(() => Services.GetRequiredService<ExplorerAreaDirectory>().Invalidate());

        Assert.That(Volatile.Read(ref reads), Is.EqualTo(before));
        Assert.That(cut.Find(".lt-empty__title").TextContent, Is.EqualTo("This tree's schema did not load"));
    }

    [Test]
    public void Without_the_apps_area_shown_the_declaring_app_is_named_without_a_link()
    {
        UseEstate();
        Schema.Policies["a/crm/orders"] = SchemaTestData.Policy();

        var cut = RenderAt<SchemaTreePage>("schema/a/crm/orders");

        cut.WaitUntil(() => Assert.That(cut.Find(".lt-schema-meta").TextContent, Does.Contain("Declared by app crm 2.1.0")));
        Assert.That(cut.Find(".lt-schema-meta").QuerySelectorAll("a"), Is.Empty);
    }

    [Test]
    public void Under_tenancy_the_tabs_and_the_app_link_stay_in_the_tenant()
    {
        UseEstate();
        UseTenancy("acme");
        var cut = RenderAt<SchemaTreePage>("t/acme/schema/a/crm/orders", tenancy: true, alsoShown: new FakeArea("apps", "Apps"));
        cut.WaitUntil(() => Assert.That(cut.FindAll("[role=tab]"), Has.Count.EqualTo(5)));

        Assert.That(cut.Find(".lt-schema-meta a").GetAttribute("href"), Is.EqualTo("t/acme/apps/crm"));

        cut.FindAll("[role=tab]").Single(tab => tab.TextContent == "Versions").Click();

        cut.WaitUntil(() => Assert.That(Navigation.Uri, Does.EndWith("t/acme/schema/a/crm/orders?tab=versions")));
    }

    [Test]
    public void The_workspace_follows_the_page()
    {
        UseEstate();

        var cut = RenderAt<SchemaTreePage>("schema/orders?tab=versions");

        cut.WaitUntil(() =>
        {
            var workspace = cut.Instance.Workspace!;
            Assert.That(workspace.TreeId, Is.EqualTo("orders"));
            Assert.That(workspace.Tab, Is.EqualTo(SchemaTabs.Versions));
            Assert.That(workspace.ForTab(SchemaTabs.Compliance).Format(), Is.EqualTo("/schema/orders?tab=compliance"));
            Assert.That(workspace.Href(workspace.ForTab(SchemaTabs.DeadLetters)), Is.EqualTo("schema/orders?tab=dead-letters"));
            Assert.That(workspace.Grants.HasAny, Is.True);
            Assert.That(cut.Instance.TreeId, Is.EqualTo("orders"));
        });
    }
}
