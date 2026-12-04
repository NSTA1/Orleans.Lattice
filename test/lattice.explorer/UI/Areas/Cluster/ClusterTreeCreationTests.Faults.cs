using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Api.State;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.Core.Configuration;
using Orleans.Lattice.Explorer.Core.Connection;
using Orleans.Lattice.Explorer.UI.Areas.Cluster;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Cluster;

/// <summary>
/// The fail-closed edges of <see cref="ClusterTreeCreation"/>: a head with no tree
/// administration or no connection, probes and reads that fault or are
/// cancelled, and a create the cluster answers with nothing.
/// </summary>
public sealed partial class ClusterTreeCreationTests
{
    [Test]
    public void Every_dependency_is_required()
    {
        var facades = new ClusterFacades(new ServiceCollection().BuildServiceProvider());
        var catalog = new ClusterTreeCatalog(facades, TimeProvider.System);
        var services = new ServiceCollection().BuildServiceProvider();
        var changes = new ClusterTreeChanges(services);

        Assert.Multiple(() =>
        {
            Assert.That(() => new ClusterTreeCreation(null!, catalog, changes, services, TimeProvider.System), Throws.ArgumentNullException);
            Assert.That(() => new ClusterTreeCreation(facades, null!, changes, services, TimeProvider.System), Throws.ArgumentNullException);
            Assert.That(() => new ClusterTreeCreation(facades, catalog, null!, services, TimeProvider.System), Throws.ArgumentNullException);
            Assert.That(() => new ClusterTreeCreation(facades, catalog, changes, null!, TimeProvider.System), Throws.ArgumentNullException);
            Assert.That(() => new ClusterTreeCreation(facades, catalog, changes, services, null!), Throws.ArgumentNullException);
        });
    }

    [Test]
    public void A_missing_request_is_refused_before_the_cluster_is_asked()
    {
        Assert.Multiple(() =>
        {
            Assert.That(() => Creation.CheckAsync(null!, scope: null), Throws.ArgumentNullException);
            Assert.That(() => Creation.CreateAsync(null!, scope: null), Throws.ArgumentNullException);
        });
    }

    [Test]
    public async Task A_head_without_tree_administration_may_not_create_and_says_why()
    {
        var creation = Standalone(admin: null, configured: true);

        Assert.That(await creation.CanCreateAsync(), Is.False);
        Assert.That(await creation.CheckAsync(Request, scope: null), Is.EqualTo("This Explorer does not serve tree administration."));

        var outcome = await creation.CreateAsync(Request, scope: null);
        Assert.Multiple(() =>
        {
            Assert.That(outcome.IsCreated, Is.False);
            Assert.That(outcome.Refusal, Is.Not.Null.And.Not.Empty);
        });
    }

    [Test]
    public async Task A_head_with_no_connection_may_not_create_and_is_never_probed()
    {
        var admin = Substitute.For<ILatticeTreeAdmin>();
        var creation = Standalone(admin, configured: false);

        Assert.That(await creation.CanCreateAsync(), Is.False);
        await admin.DidNotReceiveWithAnyArgs().ProbeCapabilitiesAsync(default!, default);
    }

    [Test]
    public async Task A_probe_answering_nothing_is_a_no()
    {
        Admin.ProbeCapabilitiesAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<LatticeTreeAdminCapabilities>(null!));

        Assert.That(await Creation.CanCreateAsync(), Is.False);
        Assert.That(await Creation.CanCreateAsync(), Is.False, "a definitive no is remembered");
        await Admin.Received(1).ProbeCapabilitiesAsync(ClusterTreeCreation.ProbeTreeId, Arg.Any<CancellationToken>());
    }

    [Test]
    public void A_cancelled_probe_is_not_swallowed()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Admin.ProbeCapabilitiesAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cancelled.Token));

        Assert.That(async () => await Creation.CanCreateAsync(cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task An_unreadable_tree_list_fails_closed_and_is_not_remembered()
    {
        Granted = Grants.Read;
        Explorer.Connection.ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("slow"));

        Assert.That(await Creation.CanCreateAsync(), Is.False);
        Assert.That(await Creation.CanCreateAsync(), Is.False);
        await Admin.Received(2).ProbeCapabilitiesAsync(ClusterTreeCreation.ProbeTreeId, Arg.Any<CancellationToken>());
    }

    [Test]
    public void A_cancelled_tree_list_is_not_swallowed()
    {
        Granted = Grants.Read;
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Explorer.Connection.ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cancelled.Token));

        Assert.That(async () => await Creation.CanCreateAsync(cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task When_neither_the_cluster_nor_the_tree_list_will_say_the_review_leaves_it_to_the_create()
    {
        Admin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).ThrowsAsync(new TimeoutException("slow"));
        Explorer.Connection.ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("slow"));

        Assert.That(await Creation.CheckAsync(Request, scope: null), Is.Null);
    }

    [Test]
    public void A_cancelled_existence_check_is_not_swallowed()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Admin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cancelled.Token));

        Assert.That(async () => await Creation.CheckAsync(Request, scope: null, cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public void A_cancelled_tree_list_read_for_the_existence_check_is_not_swallowed()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Admin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).ThrowsAsync(new TimeoutException("slow"));
        Explorer.Connection.ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cancelled.Token));

        Assert.That(async () => await Creation.CheckAsync(Request, scope: null, cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task Under_a_tenant_with_no_quota_facade_the_review_cannot_warn_and_passes()
    {
        var admin = Substitute.For<ILatticeTreeAdmin>();
        admin.ProbeCapabilitiesAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => Capabilities(call.Arg<string>(), admin: true));
        admin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(new TreeExistenceResult { TreeId = "x" });

        Assert.That(await Standalone(admin, configured: true).CheckAsync(Request, scope: "acme"), Is.Null);
    }

    [Test]
    public async Task A_listed_tree_whose_probe_cannot_answer_leaves_the_answer_open()
    {
        UseTrees(Tree("orders"), Tree("lines"));
        Admin.ProbeCapabilitiesAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => call.Arg<string>() == "orders"
                ? Task.FromException<LatticeTreeAdminCapabilities>(new TimeoutException("slow"))
                : Task.FromResult(Capabilities(call.Arg<string>(), admin: false)));

        Assert.That(await Creation.CanCreateAsync(), Is.False);
        Assert.That(await Creation.CanCreateAsync(), Is.False);
        await Admin.Received(2).ProbeCapabilitiesAsync(ClusterTreeCreation.ProbeTreeId, Arg.Any<CancellationToken>());
        await Admin.Received(2).ProbeCapabilitiesAsync("lines", Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task A_cancellation_the_caller_did_not_ask_for_is_a_fault_not_a_cancel()
    {
        var stray = new OperationCanceledException("not the caller's");
        var quota = UseQuota(new TenantQuotaDimensionUsage { Usage = 3, Limit = 3 });
        Admin.ProbeCapabilitiesAsync(ClusterTreeCreation.ProbeTreeId, Arg.Any<CancellationToken>()).ThrowsAsync(stray);
        Explorer.Connection.ListTreesAsync(Arg.Any<CatalogRequest>(), Arg.Any<CancellationToken>()).ThrowsAsync(stray);
        Assert.That(await Creation.CanCreateAsync(), Is.False, "the probe and the tree list each fail closed");

        Admin.ProbeCapabilitiesAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => Capabilities(call.Arg<string>(), admin: true));
        Admin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).ThrowsAsync(stray);
        Assert.That(await Creation.CheckAsync(Request, scope: null), Is.Null, "the existence check and the tree list each fail open to the create");

        quota.GetQuotaUsageAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).ThrowsAsync(stray);
        Assert.That(await Creation.CheckAsync(Request, scope: "acme"), Is.Null, "an unreadable quota cannot warn");

        Admin.CreateTreeAsync(Arg.Any<string>(), Arg.Any<int?>(), Arg.Any<int?>(), Arg.Any<int?>(), Arg.Any<CancellationToken>()).ThrowsAsync(stray);
        var outcome = await Creation.CreateAsync(Request, scope: null);
        Assert.That(outcome.IsCreated, Is.False);
    }

    [Test]
    public void A_cancelled_quota_read_is_not_swallowed()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        var quota = UseQuota(new TenantQuotaDimensionUsage { Usage = 1, Limit = 3 });
        Admin.CheckTreeExistsAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(new TreeExistenceResult { TreeId = "x" });
        quota.GetQuotaUsageAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException(cancelled.Token));

        Assert.That(async () => await Creation.CheckAsync(Request, scope: "acme", cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task A_create_the_cluster_answers_with_nothing_is_refused()
    {
        Admin.CreateTreeAsync(Arg.Any<string>(), Arg.Any<int?>(), Arg.Any<int?>(), Arg.Any<int?>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<TreeCreationResult>(null!));

        var outcome = await Creation.CreateAsync(Request, scope: null);

        Assert.Multiple(() =>
        {
            Assert.That(outcome.IsCreated, Is.False);
            Assert.That(outcome.Refusal, Is.EqualTo("The cluster could not complete the request."));
        });
    }

    [Test]
    public void A_cancelled_create_is_not_swallowed()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Admin.CreateTreeAsync(Arg.Any<string>(), Arg.Any<int?>(), Arg.Any<int?>(), Arg.Any<int?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cancelled.Token));

        Assert.That(async () => await Creation.CreateAsync(Request, scope: null, cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    private static ClusterTreeCreation Standalone(ILatticeTreeAdmin? admin, bool configured)
    {
        var session = Substitute.For<IExplorerSession>();
        session.IsConfigured.Returns(configured);
        var collection = new ServiceCollection();
        collection.AddSingleton(session);
        if (admin is not null)
        {
            collection.AddKeyedSingleton(ShellFacades.Key, admin);
        }

        var services = collection.BuildServiceProvider();
        var facades = new ClusterFacades(services);
        return new ClusterTreeCreation(facades, new ClusterTreeCatalog(facades, TimeProvider.System), new ClusterTreeChanges(services), services, TimeProvider.System);
    }
}
