using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Api.Replication;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Explorer.UI.Areas.Data;
using Orleans.Lattice.Explorer.UI.Areas.Replication;
using Orleans.Lattice.Explorer.Tests.UI.Navigation;
using Orleans.Lattice.Explorer.Tests.UI.Session;
using static Orleans.Lattice.Explorer.Tests.UI.Areas.Replication.ReplicationTestData;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Replication;

/// <summary>
/// The data source: paging the status report to its end, bounding a report that never
/// ends, caching briefly, forgetting on a sign-in or connection change, classifying
/// faults, and failing closed when a facade is not registered.
/// </summary>
[TestFixture]
[FixtureLifeCycle(LifeCycle.InstancePerTestCase)]
public sealed class ReplicationDataSourceTests
{
    private readonly ManualTimeProvider _time = new();
    private readonly FakeReplicationStatus _status = new();
    private readonly FakeReplicationControl _control = new();
    private readonly FakeAuthSession _auth = new();
    private readonly FakeExplorerSession _session = new(new FakeStateConnection());

    [Test]
    public async Task It_pages_the_status_report_to_its_end()
    {
        _status.Links.AddRange(Estate());
        _status.ServedPageSize = 2;
        using var data = Create();

        var read = await data.GetEstateAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(read.Succeeded, Is.True);
            Assert.That(read.Value!.LocalRegionId, Is.EqualTo("eu-west"));
            Assert.That(read.Value.Links, Has.Count.EqualTo(6));
            Assert.That(read.Value.Truncated, Is.False);
            Assert.That(read.Value.ReadAt, Is.EqualTo(_time.GetUtcNow()));
            Assert.That(_status.Calls, Is.EqualTo(3));
            Assert.That(_status.Queries.Select(query => query.PageSize).Distinct(), Is.EqualTo(new[] { 1000 }));
            Assert.That(_status.Queries[1].ContinuationToken, Is.EqualTo("offset:2"));
        });
    }

    [Test]
    public async Task A_report_longer_than_the_page_ceiling_is_marked_truncated()
    {
        _status.Links.AddRange(Estate());
        _status.ServedPageSize = 1;
        using var data = Create(new ReplicationOptions { MaxPages = 2 });

        var read = await data.GetEstateAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(read.Value!.Links, Has.Count.EqualTo(2));
            Assert.That(read.Value.Truncated, Is.True);
            Assert.That(_status.Calls, Is.EqualTo(2));
        });
    }

    [Test]
    public async Task A_continuation_token_that_repeats_stops_the_read()
    {
        _status.Links.Add(Link("orders", "us-east"));
        _status.StuckToken = "again";
        using var data = Create();

        var read = await data.GetEstateAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(_status.Calls, Is.EqualTo(2));
            Assert.That(read.Value!.Truncated, Is.True);
            Assert.That(read.Value.Links, Has.Count.EqualTo(1), "a page served twice adds no second copy of its links");
        });
    }

    [Test]
    public async Task A_read_is_reused_for_the_cache_lifetime_unless_refreshed()
    {
        _control.Trees.Add(Tree("orders"));
        using var data = Create();

        await data.GetEstateAsync(refresh: false, CancellationToken.None);
        await data.GetEstateAsync(refresh: false, CancellationToken.None);
        await data.GetConfigAsync(refresh: false, CancellationToken.None);
        await data.GetConfigAsync(refresh: false, CancellationToken.None);
        var reused = (_status.Calls, _control.Reads);

        await data.GetEstateAsync(refresh: true, CancellationToken.None);
        _time.Advance(new ReplicationOptions().CacheLifetime);
        await data.GetConfigAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(reused, Is.EqualTo((1, 1)));
            Assert.That(_status.Calls, Is.EqualTo(2));
            Assert.That(_control.Reads, Is.EqualTo(2));
        });
    }

    [Test]
    public async Task A_sign_in_or_a_connection_change_forgets_the_cache_and_says_so()
    {
        using var data = Create();
        var invalidated = 0;
        data.Invalidated += () => invalidated++;

        await data.GetEstateAsync(refresh: false, CancellationToken.None);
        _auth.SignIn("dana");
        await data.GetEstateAsync(refresh: false, CancellationToken.None);
        await _session.ApplyAsync(SessionTestContext.RemoteConfiguration());
        await data.GetEstateAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(_status.Calls, Is.EqualTo(3));
            Assert.That(invalidated, Is.EqualTo(2));
        });

        data.Dispose();
        Assert.Multiple(() =>
        {
            Assert.That(_auth.AuthenticationSubscribers, Is.Zero);
            Assert.That(_session.ConfigurationSubscribers, Is.Zero);
        });
    }

    [Test]
    public async Task A_read_in_flight_when_the_cache_is_forgotten_is_not_cached()
    {
        _status.Gate = new TaskCompletionSource();
        using var data = Create();

        var pending = data.GetEstateAsync(refresh: false, CancellationToken.None);
        data.Invalidate();
        _status.Gate.SetResult();
        await pending;
        _status.Gate = null;
        await data.GetEstateAsync(refresh: false, CancellationToken.None);

        Assert.That(_status.Calls, Is.EqualTo(2), "the stale read must not stand in for the fresh identity's");
    }

    [Test]
    public async Task Faults_are_classified_and_a_cancellation_escapes()
    {
        using var data = Create();
        _status.Failure = new LatticeAuthorizationDeniedException();
        var denied = await data.GetEstateAsync(refresh: true, CancellationToken.None);
        _status.Failure = new NotSupportedException();
        var unserved = await data.GetEstateAsync(refresh: true, CancellationToken.None);
        _control.ReadFailure = new TimeoutException();
        var failed = await data.GetConfigAsync(refresh: true, CancellationToken.None);

        _status.Failure = null;
        _status.Gate = new TaskCompletionSource();
        using var cancellation = new CancellationTokenSource();
        var cancelled = data.GetEstateAsync(refresh: true, cancellation.Token);
        cancellation.Cancel();

        Assert.Multiple(() =>
        {
            Assert.That(denied.Fault!.Kind, Is.EqualTo(ReplicationFaultKind.Denied));
            Assert.That(unserved.Fault!.Kind, Is.EqualTo(ReplicationFaultKind.NotServed));
            Assert.That(failed.Fault!.Kind, Is.EqualTo(ReplicationFaultKind.Failed));
            Assert.That(failed.Fault.Message, Does.Contain(ReplicationDataSource.ConfigSubject));
            Assert.That(async () => await cancelled, Throws.InstanceOf<OperationCanceledException>());
        });
    }

    [Test]
    public async Task The_enable_probe_asks_the_facade_about_the_reserved_tree_and_is_reused_until_forgotten()
    {
        _control.MayConfigure = false;
        using var data = Create();

        var first = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        _control.MayConfigure = true;
        var reused = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        var refreshed = await data.CanEnableAsync(refresh: true, CancellationToken.None);
        _control.MayConfigure = false;
        data.Invalidate();
        var forgotten = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(first, Is.False);
            Assert.That(reused, Is.False, "a fresh answer is reused");
            Assert.That(refreshed, Is.True);
            Assert.That(forgotten, Is.False);
            Assert.That(_control.Probes, Is.EqualTo(Enumerable.Repeat(ReplicationDataSource.ProbeTreeId, 3)));
        });
    }

    [Test]
    public async Task A_failed_enable_probe_fails_closed_and_is_not_remembered()
    {
        using var data = Create();
        _control.ProbeFailure = new TimeoutException();

        var failed = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        _control.ProbeFailure = null;
        var answered = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(failed, Is.False);
            Assert.That(answered, Is.True, "a fault proved nothing, so the next read asks again");
            Assert.That(_control.Probes, Has.Count.EqualTo(2));
        });
    }

    [Test]
    public void A_cancelled_enable_probe_escapes()
    {
        using var data = Create();
        _control.ProbeFailure = new OperationCanceledException();

        Assert.That(async () => await data.CanEnableAsync(refresh: false, CancellationToken.None), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task A_caller_granted_only_a_named_tree_is_offered_enable_through_the_listed_trees()
    {
        _control.MayConfigure = false;
        _control.ConfigurableTrees.Add("orders");
        using var data = Create();
        data.Catalogue = Listed(Listing("audit"), Listing("orders"));

        var canEnable = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        var reused = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(canEnable, Is.True, "issue #6380: the per-tree gate admits the named tree");
            Assert.That(reused, Is.True);
            Assert.That(_control.Probes, Is.EqualTo(new[] { ReplicationDataSource.ProbeTreeId, "audit", "orders" }), "a cluster answer is remembered");
        });
    }

    [Test]
    public async Task A_caller_granted_no_listed_tree_is_not_offered_enable_and_the_answer_is_remembered()
    {
        _control.MayConfigure = false;
        using var data = Create();
        data.Catalogue = Listed(Listing("audit"), Listing("orders"));

        var canEnable = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(canEnable, Is.False);
            Assert.That(_control.Probes, Has.Count.EqualTo(3));
        });
    }

    [Test]
    public async Task Views_app_trees_and_shared_trees_are_never_probed()
    {
        _control.MayConfigure = false;
        _control.ConfigurableTrees.UnionWith(["view", "a/billing/ledger", "t/other/orders"]);
        using var data = Create();
        data.Catalogue = Listed(
            Listing("view") with { Kind = DataTreeKind.View },
            Listing("a/billing/ledger") with { AppSlug = "billing" },
            Listing("t/other/orders") with { SharedBy = "other" });

        var canEnable = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(canEnable, Is.False);
            Assert.That(_control.Probes, Is.EqualTo(new[] { ReplicationDataSource.ProbeTreeId }));
        });
    }

    [Test]
    public async Task At_most_the_bounded_number_of_listed_trees_is_probed()
    {
        _control.MayConfigure = false;
        var trees = Enumerable.Range(0, ReplicationDataSource.MaximumTreeProbes + 10).Select(i => Listing($"tree-{i:D3}")).ToArray();
        _control.ConfigurableTrees.Add(trees[^1].LogicalId);
        using var data = Create();
        data.Catalogue = Listed(trees);

        var canEnable = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(canEnable, Is.False, "a grant beyond the bound is not found, which fails closed");
            Assert.That(_control.Probes, Has.Count.EqualTo(ReplicationDataSource.MaximumTreeProbes + 1));
        });
    }

    [Test]
    public async Task A_faulting_catalogue_fails_closed_and_is_not_remembered()
    {
        _control.MayConfigure = false;
        _control.ConfigurableTrees.Add("orders");
        using var data = Create();
        var fail = true;
        data.Catalogue = cancellationToken => fail
            ? Task.FromException<IReadOnlyList<DataTreeEntry>>(new TimeoutException())
            : Task.FromResult<IReadOnlyList<DataTreeEntry>>([Listing("orders")]);

        var failed = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        fail = false;
        var answered = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(failed, Is.False);
            Assert.That(answered, Is.True, "a fault proved nothing, so the next read asks again");
        });
    }

    [Test]
    public async Task A_faulting_tree_probe_counts_as_not_granted_and_is_not_remembered()
    {
        _control.MayConfigure = false;
        _control.FailingTrees.Add("orders");
        _control.ConfigurableTrees.Add("orders");
        using var data = Create();
        data.Catalogue = Listed(Listing("orders"));

        var failed = await data.CanEnableAsync(refresh: false, CancellationToken.None);
        _control.FailingTrees.Clear();
        var answered = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(failed, Is.False);
            Assert.That(answered, Is.True);
        });
    }

    [Test]
    public async Task A_granted_tree_wins_over_a_faulting_sibling()
    {
        _control.MayConfigure = false;
        _control.FailingTrees.Add("audit");
        _control.ConfigurableTrees.Add("orders");
        using var data = Create();
        data.Catalogue = Listed(Listing("audit"), Listing("orders"));

        Assert.That(await data.CanEnableAsync(refresh: false, CancellationToken.None), Is.True);
    }

    [Test]
    public void A_cancelled_tree_probe_escapes()
    {
        _control.MayConfigure = false;
        using var data = Create();
        using var cancellation = new CancellationTokenSource();
        data.Catalogue = _ =>
        {
            cancellation.Cancel();
            return Task.FromResult<IReadOnlyList<DataTreeEntry>>([Listing("orders")]);
        };

        Assert.That(async () => await data.CanEnableAsync(refresh: false, cancellation.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task Without_a_catalogue_only_the_reserved_tree_is_probed()
    {
        _control.MayConfigure = false;
        _control.ConfigurableTrees.Add("orders");
        using var data = Create();

        var canEnable = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(canEnable, Is.False);
            Assert.That(_control.Probes, Is.EqualTo(new[] { ReplicationDataSource.ProbeTreeId }));
        });
    }

    private static DataTreeEntry Listing(string id) => new() { LogicalId = id, StateId = id, Kind = DataTreeKind.Tree };

    private static Func<CancellationToken, Task<IReadOnlyList<DataTreeEntry>>> Listed(params DataTreeEntry[] entries) =>
        _ => Task.FromResult<IReadOnlyList<DataTreeEntry>>(entries);

    [Test]
    public async Task With_no_facade_registered_every_read_fails_closed_as_not_served()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        using var data = new ReplicationDataSource(provider, _time, new ReplicationOptions());

        var status = await data.GetEstateAsync(refresh: false, CancellationToken.None);
        var tree = await data.GetTreeLinksAsync("orders", CancellationToken.None);
        var config = await data.GetConfigAsync(refresh: false, CancellationToken.None);
        var canEnable = await data.CanEnableAsync(refresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(data.HasStatus, Is.False);
            Assert.That(data.HasControl, Is.False);
            Assert.That(data.HasTenantBackfill, Is.False);
            Assert.That(status.Fault!.Kind, Is.EqualTo(ReplicationFaultKind.NotServed));
            Assert.That(tree.Fault!.Kind, Is.EqualTo(ReplicationFaultKind.NotServed));
            Assert.That(config.Fault!.Kind, Is.EqualTo(ReplicationFaultKind.NotServed));
            Assert.That(canEnable, Is.False);
            Assert.That(async () => await data.EnableAsync("orders", LatticeMergeMode.LwwRegister, null, CancellationToken.None), Throws.InstanceOf<NotSupportedException>());
            Assert.That(async () => await data.DisableAsync("orders", CancellationToken.None), Throws.InstanceOf<NotSupportedException>());
        });
    }

    [Test]
    public async Task Tenant_backfill_progress_is_read_for_the_asserted_tenant_when_tenancy_is_registered()
    {
        var progress = new TenantRegionBackfillProgress
        {
            Phase = "Running",
            Trees = [new TenantRegionBackfillTreeProgress
            {
                TreeId = "t/acme/orders",
                Phase = "Snapshot",
                EntriesApplied = 4,
                SourceClusterId = "eu-east",
                ReadFenced = true,
            }],
        };
        var regionAdmin = new FakeTenantRegionAdmin(new TenantRegionStatusReport
        {
            TenantId = "acme",
            Regions = [new TenantRegionStatusDescriptor
            {
                RegionId = "eu-west",
                Status = TenantRegionLifecycleStatus.Backfilling,
                IsAllowed = true,
                BackfillProgress = progress,
            }],
        });
        using var data = Create(tenancy: true, tenant: "acme", regionAdmin: regionAdmin);

        var report = await data.GetTenantRegionStatusAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(data.HasTenantBackfill, Is.True);
            Assert.That(regionAdmin.ReadTenantIds, Is.EqualTo(new[] { "acme" }));
            Assert.That(report.Regions.Single().BackfillProgress, Is.SameAs(progress));
            Assert.That(report.Regions.Single().BackfillProgress!.Trees.Single().ReadFenced, Is.True);
        });
    }

    [Test]
    public void Replication_screen_does_not_resolve_or_call_tenant_admin_when_tenancy_is_disabled()
    {
        var regionAdmin = new FakeTenantRegionAdmin(new TenantRegionStatusReport { TenantId = "acme", Regions = [] });
        using var data = Create(regionAdmin: regionAdmin);

        Assert.Multiple(() =>
        {
            Assert.That(data.HasTenantBackfill, Is.False);
            Assert.That(regionAdmin.ReadTenantIds, Is.Empty);
        });
    }

    [Test]
    public async Task One_trees_links_are_read_afresh_with_the_tree_in_the_query()
    {
        _status.Links.AddRange(Estate());
        using var data = Create();

        var first = await data.GetTreeLinksAsync("a/crm/contacts", CancellationToken.None);
        await data.GetTreeLinksAsync("a/crm/contacts", CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(first.Value!.Links.Select(link => link.PeerRegionId), Is.EqualTo(new[] { "ap-south", "ap-south" }));
            Assert.That(_status.Queries.Select(query => query.TreeId), Is.EqualTo(new[] { "a/crm/contacts", "a/crm/contacts" }));
            Assert.That(async () => await data.GetTreeLinksAsync("", CancellationToken.None), Throws.ArgumentException);
        });
    }

    [Test]
    public async Task Enable_and_disable_go_through_the_facade_and_forget_the_cache()
    {
        using var data = Create();
        var invalidated = 0;
        data.Invalidated += () => invalidated++;

        var enabled = await data.EnableAsync("orders", LatticeMergeMode.OrSet, "  eu-north  ", CancellationToken.None);
        var enabledWithoutBootstrap = await data.EnableAsync("stock", LatticeMergeMode.LwwRegister, " ", CancellationToken.None);
        var disabled = await data.DisableAsync("orders", CancellationToken.None);
        _control.ChangeFailure = new LatticeAuthorizationDeniedException();

        Assert.Multiple(() =>
        {
            Assert.That(enabled.Mode, Is.EqualTo(LatticeMergeMode.OrSet));
            Assert.That(_control.Enables[0], Is.EqualTo(("orders", LatticeMergeMode.OrSet, (string?)"eu-north")));
            Assert.That(_control.Enables[1].Bootstrap, Is.Null);
            Assert.That(enabledWithoutBootstrap.BootstrapRequested, Is.False);
            Assert.That(disabled.AlreadyDisabled, Is.False);
            Assert.That(_control.Disables, Is.EqualTo(new[] { "orders" }));
            Assert.That(invalidated, Is.EqualTo(3));
            Assert.That(async () => await data.DisableAsync("orders", CancellationToken.None), Throws.InstanceOf<LatticeAuthorizationDeniedException>());
            Assert.That(invalidated, Is.EqualTo(4), "a failed change forgets the cache too");
            Assert.That(async () => await data.EnableAsync("", LatticeMergeMode.LwwRegister, null, CancellationToken.None), Throws.ArgumentException);
        });
    }

    [Test]
    public void It_rejects_null_dependencies()
    {
        var provider = new ServiceCollection().BuildServiceProvider();
        Assert.Multiple(() =>
        {
            Assert.That(() => new ReplicationDataSource(null!, _time, new ReplicationOptions()), Throws.ArgumentNullException);
            Assert.That(() => new ReplicationDataSource(provider, null!, new ReplicationOptions()), Throws.ArgumentNullException);
            Assert.That(() => new ReplicationDataSource(provider, _time, null!), Throws.ArgumentNullException);
        });
    }

    [Test]
    public async Task At_the_default_tenant_the_estate_and_the_enrolment_list_only_its_own_trees()
    {
        _status.Links.AddRange([Link("factory-floor", "west"), Link("sys-replication-config", "west"), Link("t/acme/a/task-board/tasks", "west")]);
        _control.Trees.AddRange([Tree("factory-floor"), Tree("sys-replication-config"), Tree("t/acme/a/task-board/tasks")]);
        using var data = Create(tenancy: true);

        var estate = await data.GetEstateAsync(refresh: false, CancellationToken.None);
        var config = await data.GetConfigAsync(refresh: false, CancellationToken.None);
        var addressed = await data.GetTreeLinksAsync("t/acme/a/task-board/tasks", CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(estate.Value!.Links.Select(link => link.TreeId), Is.EqualTo(new[] { "factory-floor" }));
            Assert.That(config.Value!.Trees.Select(tree => tree.TreeId), Is.EqualTo(new[] { "factory-floor" }));
            Assert.That(addressed.Value!.Links, Has.Count.EqualTo(1), "one tree's links, asked for by its address, are read as addressed");
        });
    }

    [Test]
    public async Task Under_a_tenant_the_estate_and_the_enrolment_list_its_own_trees_under_one_id()
    {
        // Both facades name a tenant's own trees by their qualified t/{tenant}/{name} id (#4000).
        _status.Links.AddRange([
            Link("t/acme/a/task-board/tasks", "west"),
            Link("t/acme/orders", "west"),
            Link("t/globex/orders", "west"),
            Link("orders", "west"),
            Link("sys-replication-config", "west")]);
        _control.Trees.AddRange([
            Tree("t/acme/a/task-board/tasks"),
            Tree("t/acme/orders"),
            Tree("t/globex/orders"),
            Tree("orders"),
            Tree("sys-replication-config")]);
        using var data = Create(tenancy: true, tenant: "acme");

        var estate = await data.GetEstateAsync(refresh: false, CancellationToken.None);
        var config = await data.GetConfigAsync(refresh: false, CancellationToken.None);
        var rows = ReplicationTreeRow.Build(config.Value!, estate.Value!.Links);

        Assert.Multiple(() =>
        {
            Assert.That(estate.Value!.Links.Select(link => link.TreeId), Is.EqualTo(new[] { "t/acme/a/task-board/tasks", "t/acme/orders" }));
            Assert.That(config.Value!.Trees.Select(tree => tree.TreeId), Is.EqualTo(new[] { "t/acme/a/task-board/tasks", "t/acme/orders" }));
            Assert.That(rows.Select(row => (row.TreeId, row.Links)), Is.EqualTo(new[] { ("t/acme/a/task-board/tasks", 1), ("t/acme/orders", 1) }), "every enrolled tree joins to its links");
            Assert.That(rows[0].AppSlug, Is.EqualTo("task-board"), "a tenant's app tree is still recognised as app-owned");
        });
    }
    [Test]
    public async Task Without_tenancy_nothing_is_narrowed()
    {
        _control.Trees.AddRange([Tree("factory-floor"), Tree("t/acme/orders")]);
        using var data = Create();

        var config = await data.GetConfigAsync(refresh: false, CancellationToken.None);

        Assert.That(config.Value!.Trees, Has.Count.EqualTo(2));
    }

    [Test]
    public void Scoping_a_report_that_needs_no_narrowing_returns_it_unchanged()
    {
        var report = new ReplicationConfigReport([Tree("t/acme/orders")]);

        Assert.Multiple(() =>
        {
            Assert.That(ReplicationDataSource.ScopeToTenant(report, "acme"), Is.SameAs(report));
            Assert.That(ReplicationDataSource.ScopeToTenant(report, "globex").Trees, Is.Empty);
            Assert.That(() => ReplicationDataSource.ScopeToTenant(null!, "acme"), Throws.ArgumentNullException);
        });
    }

    private ReplicationDataSource Create(
        ReplicationOptions? options = null,
        bool tenancy = false,
        string? tenant = null,
        FakeTenantRegionAdmin? regionAdmin = null)
    {
        var services = new ServiceCollection()
            .AddKeyedSingleton<ILatticeReplicationStatus>(ShellFacades.Key, _status)
            .AddKeyedSingleton<ILatticeReplicationControl>(ShellFacades.Key, _control)
            .AddSingleton<Orleans.Lattice.Explorer.Core.Authentication.IExplorerAuthSession>(_auth)
            .AddSingleton<Orleans.Lattice.Explorer.Core.Configuration.IExplorerSession>(_session);
        if (regionAdmin is not null)
        {
            services.AddKeyedSingleton<ILatticeTenantRegionAdmin>(ShellFacades.Key, regionAdmin);
        }
        if (tenancy)
        {
            // With tenancy on, the reserved default tenant is the one a call that asserts nothing is for.
            services.AddSingleton(new ShellAssertedTenant(new Orleans.Lattice.Explorer.Tests.Connection.FakeActiveTenantProvider(tenant)));
        }

        return new ReplicationDataSource(services.BuildServiceProvider(), _time, options ?? new ReplicationOptions());
    }

    private sealed class FakeTenantRegionAdmin(TenantRegionStatusReport report) : ILatticeTenantRegionAdmin
    {
        public List<string> ReadTenantIds { get; } = [];

        public Task<TenantRegionStatusReport> GetTenantRegionStatusAsync(string tenantId, CancellationToken cancellationToken = default)
        {
            ReadTenantIds.Add(tenantId);
            return Task.FromResult(report);
        }

        public Task<TenantRegionAuthorizationResult> AuthorizeAllowedRegionsAsync(
            string tenantId, IReadOnlyCollection<string> allowedRegions, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TenantResidencyChangeResult> SetResidencyAsync(
            string tenantId, IReadOnlyCollection<string> residencyRegions, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TenantRegionStatusReport> AdvanceRegionAsync(
            string tenantId, string regionId, bool acknowledgeDataInPlace, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
