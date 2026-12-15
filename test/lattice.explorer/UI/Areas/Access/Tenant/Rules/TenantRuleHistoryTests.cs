using Bunit;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Explorer.Tests.UI.Design;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;
using Orleans.Lattice.Explorer.UI.Areas.Access.Tenant;
using Orleans.Lattice.Explorer.UI.Areas.Access.Tenant.Rules;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Access.Tenant.Rules;

/// <summary>
/// Rule history's loading, empty, paging, refusal and component-lifetime
/// boundaries, read through the tenant policy facade's
/// <see cref="ILatticeTenantPolicyAdmin.GetRuleHistoryAsync"/> (issue #6398).
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class TenantRuleHistoryTests : ShellDesignTestContext
{
    private readonly ILatticeTenantPolicyAdmin _policy = Substitute.For<ILatticeTenantPolicyAdmin>();
    private static readonly TenantRuleView Rule = new()
    {
        RuleId = "read-orders",
        ScopeKind = TenantRuleScopeKind.Tree,
        TreeName = "orders",
    };
    private static readonly TenantAccessHistoryPage EmptyPage = new() { Status = StateQueryStatus.KeyNotFound };

    [Test]
    public void History_with_no_retained_revisions_says_so()
    {
        Serve(Task.FromResult(EmptyPage));

        var cut = RenderHistory();

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find("[data-lt-rule-history]").GetAttribute("data-lt-rule-history"), Is.EqualTo("loaded"));
            Assert.That(cut.Find(".lt-access-caveat").TextContent, Is.EqualTo("No revision of this rule is retained."));
            Assert.That(cut.FindAll("ol, button"), Is.Empty);
        });
    }

    [Test]
    public async Task History_pages_through_the_facade_and_renders_saved_and_removed_revisions_newest_first()
    {
        var second = new TaskCompletionSource<TenantAccessHistoryPage>(TaskCreationOptions.RunContinuationsAsynchronously);
        Serve(Task.FromResult(Found([Revision(14, 0, HistoryRowKind.Set, null)], "next-page")), second.Task);
        var cut = RenderHistory();
        var more = cut.Find("button");
        Assert.That(more.TextContent, Is.EqualTo("Load more revisions"));

        var loading = more.ClickAsync(new());
        cut.WaitUntil(() => Assert.That(cut.Find("button").HasAttribute("disabled"), Is.True));
        second.SetResult(Found([Revision(14, 5, HistoryRowKind.Set, "east"), Revision(14, 10, HistoryRowKind.Delete, "west")]));
        await loading;

        var requests = _policy.ReceivedCalls()
            .Where(call => call.GetMethodInfo().Name == nameof(ILatticeTenantPolicyAdmin.GetRuleHistoryAsync))
            .Select(call => call.GetArguments()).ToArray();
        var rows = cut.FindAll(".lt-access-history__rev");
        Assert.Multiple(() =>
        {
            Assert.That(requests, Has.Length.EqualTo(2));
            Assert.That(requests.Select(args => (string)args[0]!), Is.All.EqualTo("acme"));
            Assert.That(requests.Select(args => (string)args[1]!), Is.All.EqualTo("read-orders"));
            Assert.That(requests.Select(args => (int)args[2]!), Is.All.EqualTo(TenantRuleHistory.PageSize));
            Assert.That(requests.Select(args => (string?)args[3]), Is.EqualTo(new string?[] { null, "next-page" }));
            Assert.That(rows, Has.Count.EqualTo(3));
            Assert.That(rows.Select(row => row.QuerySelector(".lt-access-history__time")!.TextContent),
                Is.EqualTo(new[] { "2026-09-28 14:10:00 UTC", "2026-09-28 14:05:00 UTC", "2026-09-28 14:00:00 UTC" }));
            Assert.That(rows[0].TextContent, Does.Contain("Removed").And.Contain("from west"));
            Assert.That(rows[1].TextContent, Does.Contain("Saved").And.Contain("from east"));
            Assert.That(rows[2].TextContent, Does.Not.Contain("from"));
            Assert.That(rows[0].QuerySelector(".lt-node")!.ClassList, Does.Contain("lt-node--hollow"));
            Assert.That(rows[1].QuerySelector(".lt-node")!.GetAttribute("class"), Is.EqualTo("lt-node"));
            Assert.That(cut.Find("ol").GetAttribute("aria-label"), Is.EqualTo("Revisions of the rule, newest first"));
            Assert.That(cut.Markup, Does.Not.Contain("sys-auth-policy"), "a physical tree id is never shown");
            Assert.That(cut.FindAll("button"), Is.Empty);
        });
    }

    [Test]
    public void History_names_the_principal_that_wrote_each_revision_when_one_was_recorded()
    {
        Serve(Task.FromResult(Found([Revision(14, 0, HistoryRowKind.Set, null), Revision(14, 5, HistoryRowKind.Set, null) with { Principal = "ada" }])));

        var rows = RenderHistory().FindAll(".lt-access-history__rev");

        Assert.Multiple(() =>
        {
            Assert.That(rows[0].QuerySelector(".lt-access-history__author")!.TextContent, Is.EqualTo("by ada"));
            Assert.That(rows[1].QuerySelector(".lt-access-history__author"), Is.Null);
        });
    }

    [Test]
    public async Task History_shows_a_named_loading_state_until_the_read_answers()
    {
        var response = new TaskCompletionSource<TenantAccessHistoryPage>(TaskCreationOptions.RunContinuationsAsynchronously);
        Serve(response.Task);

        var cut = RenderHistory();

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find("[data-lt-rule-history]").GetAttribute("data-lt-rule-history"), Is.EqualTo("loading"));
            Assert.That(cut.Find("[role=status]").TextContent, Is.EqualTo("Loading the rule's history"));
            Assert.That(cut.FindAll(".lt-access-caveat, ol, button"), Is.Empty);
        });
        response.SetResult(EmptyPage);
        await cut.InvokeAsync(() => Task.CompletedTask);
        cut.WaitUntil(() => Assert.That(cut.Find("[data-lt-rule-history]").GetAttribute("data-lt-rule-history"), Is.EqualTo("loaded")));
    }

    [TestCase("")]
    [TestCase(null)]
    public void History_without_a_rule_id_is_unavailable_without_reading_the_policy(string? id)
    {
        Serve(Task.FromResult(EmptyPage));

        var cut = RenderHistory(Rule with { RuleId = id! });

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find("[data-lt-rule-history]").GetAttribute("data-lt-rule-history"), Is.EqualTo("unavailable"));
            Assert.That(cut.Find(".lt-access-caveat").TextContent, Is.EqualTo(TenantRuleHistory.UnreadableText));
            Assert.That(_policy.ReceivedCalls(), Is.Empty);
        });
    }

    [Test]
    public void History_where_the_tenant_policy_surface_is_not_served_says_so()
    {
        Services.AddSingleton(new TenantAccessCatalog(new Facades(null)));

        var cut = RenderHistory();

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find("[data-lt-rule-history]").GetAttribute("data-lt-rule-history"), Is.EqualTo("unavailable"));
            Assert.That(cut.Find(".lt-access-caveat").TextContent, Is.EqualTo(TenantRuleHistory.NotServedText));
        });
    }

    [Test]
    public void History_refused_for_the_caller_says_the_caller_may_not_read_it()
    {
        Serve(Task.FromException<TenantAccessHistoryPage>(new LatticeAuthorizationDeniedException("no")));

        var cut = RenderHistory();

        Assert.Multiple(() =>
        {
            Assert.That(cut.Find("[data-lt-rule-history]").GetAttribute("data-lt-rule-history"), Is.EqualTo("unavailable"));
            Assert.That(cut.Find(".lt-access-caveat").TextContent, Is.EqualTo(TenantRuleHistory.DeniedText));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task History_left_during_a_read_cancels_it_and_ignores_a_late_result(bool cancelled)
    {
        var response = new TaskCompletionSource<TenantAccessHistoryPage>();
        Serve(response.Task);
        var cut = RenderHistory();
        var token = (CancellationToken)_policy.ReceivedCalls().Single().GetArguments()[4]!;

        await DisposeComponentsAsync();
        Assert.That(token.IsCancellationRequested, Is.True);
        // Complete on the captured renderer context so the read resumes before the assertion.
        await cut.InvokeAsync(() =>
        {
            if (cancelled)
            {
                response.SetCanceled(token);
            }
            else
            {
                response.SetResult(Found([Revision(14, 0, HistoryRowKind.Set, "east")]));
            }
        });
        Assert.That(Renderer.UnhandledException.IsCompleted, Is.False, "leaving during a read must not fault the circuit");
    }

    [Test]
    public void History_parameters_changed_after_a_read_reset_the_rows_and_paging_cursor()
    {
        Serve(
            Task.FromResult(Found([Revision(14, 0, HistoryRowKind.Set, "old")], "old-cursor")),
            Task.FromResult(Found([Revision(15, 0, HistoryRowKind.Delete, "new")])));
        var cut = RenderHistory();

        cut.Render(p => p.Add(x => x.Rule, Rule with { RuleId = "new-rule" }));

        Assert.Multiple(() =>
        {
            Assert.That(cut.FindAll(".lt-access-history__rev"), Has.Count.EqualTo(1));
            Assert.That(cut.Find("ol").TextContent, Does.Contain("from new").And.Not.Contain("from old"));
            Assert.That(cut.FindAll("button"), Is.Empty);
            var args = _policy.ReceivedCalls().Last().GetArguments();
            Assert.That(args[1], Is.EqualTo("new-rule"));
            Assert.That(args[3], Is.Null);
        });
    }

    private void Serve(params Task<TenantAccessHistoryPage>[] pages)
    {
        Services.AddSingleton(new TenantAccessCatalog(new Facades(_policy)));
        var next = 0;
        _policy.GetRuleHistoryAsync(default!, default!, default, default, default)
            .ReturnsForAnyArgs(_ => pages[next++]);
    }

    private IRenderedComponent<TenantRuleHistory> RenderHistory(TenantRuleView? rule = null) =>
        Render<TenantRuleHistory>(p => p.Add(x => x.Tenant, "acme").Add(x => x.Rule, rule ?? Rule));

    private static TenantAccessHistoryPage Found(IReadOnlyList<EntryRevisionRecord> revisions, string? continuation = null) => new()
    {
        Status = StateQueryStatus.Found,
        Revisions = revisions,
        ContinuationToken = continuation,
    };

    private static EntryRevisionRecord Revision(int hour, int minute, HistoryRowKind kind, string? origin) => new()
    {
        SourceKey = "read-orders",
        Hlc = new HybridLogicalClock { WallClockTicks = new DateTimeOffset(2026, 9, 28, hour, minute, 0, TimeSpan.Zero).UtcTicks },
        Kind = kind,
        OriginClusterId = origin,
    };

    private sealed class Facades(ILatticeTenantPolicyAdmin? policy) : ITenantAccessFacades
    {
        public ILatticeTenantDirectoryAdmin? Directory => null;

        public ILatticeTenantPolicyAdmin? Policy => policy;
    }
}