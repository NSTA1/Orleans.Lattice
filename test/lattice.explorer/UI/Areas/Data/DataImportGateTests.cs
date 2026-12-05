using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Explorer.Core.Authentication;
using Orleans.Lattice.Explorer.UI.Areas.Data;
using Orleans.Lattice.Explorer.UI.Transport;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Data;

/// <summary>
/// The import gate: which import modes the caller may use on a tree, fail-closed on
/// views, shared prefixes, missing facades, refusals and faults, and remembered per
/// tree only for the caller it was asked for.
/// </summary>
[TestFixture]
public sealed class DataImportGateTests
{
    private const string StateId = "t/acme/orders";

    private ILatticeDataApi _data = null!;
    private ILatticeTreeAdmin _admin = null!;
    private IExplorerAuthSession _auth = null!;

    [SetUp]
    public void SetUp()
    {
        _data = Substitute.For<ILatticeDataApi>();
        _admin = Substitute.For<ILatticeTreeAdmin>();
        _auth = Substitute.For<IExplorerAuthSession>();
        _auth.IsAuthenticated.Returns(true);
        _auth.Username.Returns("alice");
        AnswerData(canWrite: true);
        AnswerAdmin(canBulkLoad: true);
    }

    [Test]
    public void A_gate_needs_services()
    {
        Assert.That(() => new DataImportGate(null!), Throws.ArgumentNullException);
    }

    [Test]
    public void Asking_about_no_tree_is_refused()
    {
        var gate = new DataImportGate(Build());

        Assert.That(() => gate.ForTreeAsync(null!), Throws.ArgumentNullException);
    }

    [Test]
    public async Task A_tree_the_caller_may_write_and_bulk_load_allows_both_modes()
    {
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: true, CanSeed: true)));
    }

    [TestCase((int)DataTreeKind.View)]
    [TestCase((int)DataTreeKind.Prefix)]
    public async Task A_view_or_a_shared_prefix_allows_nothing_and_asks_nobody(int kind)
    {
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree() with { Kind = (DataTreeKind)kind });

        Assert.Multiple(() =>
        {
            Assert.That(rights, Is.EqualTo(DataImportRights.None));
            Assert.That(_data.ReceivedCalls(), Is.Empty);
            Assert.That(_admin.ReceivedCalls(), Is.Empty);
        });
    }

    [Test]
    public async Task A_tree_shared_by_another_tenant_allows_nothing_and_asks_nobody()
    {
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree() with { SharedBy = "globex" });

        Assert.Multiple(() =>
        {
            Assert.That(rights, Is.EqualTo(DataImportRights.None));
            Assert.That(_data.ReceivedCalls(), Is.Empty);
            Assert.That(_admin.ReceivedCalls(), Is.Empty);
        });
    }

    [Test]
    public async Task Without_a_write_gate_an_upsert_is_refused_but_a_seed_is_still_asked()
    {
        var gate = new DataImportGate(Build(writeGate: false));

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: false, CanSeed: true)));
    }

    [Test]
    public async Task A_write_gate_that_cannot_be_built_refuses_an_upsert()
    {
        var services = new ServiceCollection();
        services.AddSingleton<DataWriteGate>(_ => throw new InvalidOperationException("broken registration"));
        services.AddKeyedSingleton(ShellFacades.Key, _admin);
        var gate = new DataImportGate(services.BuildServiceProvider());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: false, CanSeed: true)));
    }

    [Test]
    public async Task A_read_only_caller_may_seed_but_not_upsert()
    {
        AnswerData(canWrite: false);
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: false, CanSeed: true)));
    }

    [Test]
    public async Task Without_a_tree_admin_facade_a_seed_is_refused()
    {
        var gate = new DataImportGate(Build(admin: false));

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: true, CanSeed: false)));
    }

    [Test]
    public async Task A_caller_without_the_bulk_load_grant_may_not_seed()
    {
        AnswerAdmin(canBulkLoad: false);
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: true, CanSeed: false)));
    }

    [Test]
    public async Task A_tree_admin_probe_that_answers_nothing_refuses_a_seed()
    {
        _admin.ProbeCapabilitiesAsync(StateId, Arg.Any<CancellationToken>()).Returns((LatticeTreeAdminCapabilities)null!);
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: true, CanSeed: false)));
    }

    [Test]
    public async Task A_tree_admin_probe_that_faults_refuses_a_seed()
    {
        _admin.ProbeCapabilitiesAsync(StateId, Arg.Any<CancellationToken>()).ThrowsAsync(new UnauthorizedAccessException());
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(new DataImportRights(CanUpsert: true, CanSeed: false)));
    }

    [Test]
    public async Task Faults_from_both_probes_allow_nothing()
    {
        _data.ProbeCapabilitiesAsync(StateId, null, Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException());
        _admin.ProbeCapabilitiesAsync(StateId, Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException());
        var gate = new DataImportGate(Build());

        var rights = await gate.ForTreeAsync(Tree());

        Assert.That(rights, Is.EqualTo(DataImportRights.None));
    }

    [Test]
    public async Task A_tree_is_probed_once_for_the_same_caller()
    {
        var gate = new DataImportGate(Build());

        var first = await gate.ForTreeAsync(Tree());
        var second = await gate.ForTreeAsync(Tree());

        Assert.Multiple(() =>
        {
            Assert.That(second, Is.EqualTo(first));
            Assert.That(_admin.ReceivedCalls().Count(), Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Different_trees_are_probed_separately()
    {
        var gate = new DataImportGate(Build());

        await gate.ForTreeAsync(Tree());
        await gate.ForTreeAsync(Tree() with { StateId = "t/acme/other", LogicalId = "other" });

        Assert.That(_admin.ReceivedCalls().Count(), Is.EqualTo(2));
    }

    [Test]
    public async Task Forgetting_makes_the_next_ask_probe_afresh()
    {
        var gate = new DataImportGate(Build());
        Assert.That(await gate.ForTreeAsync(Tree()), Is.EqualTo(new DataImportRights(true, true)));

        AnswerAdmin(canBulkLoad: false);
        gate.Forget();

        Assert.Multiple(async () =>
        {
            Assert.That(await gate.ForTreeAsync(Tree()), Is.EqualTo(new DataImportRights(true, false)));
            Assert.That(_admin.ReceivedCalls().Count(), Is.EqualTo(2));
        });
    }

    [Test]
    public async Task Answers_given_to_one_caller_are_not_given_to_the_next()
    {
        var gate = new DataImportGate(Build());
        Assert.That(await gate.ForTreeAsync(Tree()), Is.EqualTo(new DataImportRights(true, true)));

        AnswerAdmin(canBulkLoad: false);
        _auth.Username.Returns("bob");

        Assert.Multiple(async () =>
        {
            Assert.That(await gate.ForTreeAsync(Tree()), Is.EqualTo(new DataImportRights(true, false)));
            Assert.That(_admin.ReceivedCalls().Count(), Is.EqualTo(2));
        });
    }

    [Test]
    public void Waiting_on_a_probe_that_never_answers_stops_when_cancelled()
    {
        _admin.ProbeCapabilitiesAsync(StateId, Arg.Any<CancellationToken>()).Returns(new TaskCompletionSource<LatticeTreeAdminCapabilities>().Task);
        var gate = new DataImportGate(Build());
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        Assert.That(async () => await gate.ForTreeAsync(Tree(), cancelled.Token), Throws.InstanceOf<OperationCanceledException>());
    }

    private IServiceProvider Build(bool writeGate = true, bool admin = true)
    {
        var services = new ServiceCollection();
        services.AddSingleton(_auth);
        services.AddKeyedSingleton(ShellFacades.Key, _data);
        if (writeGate)
        {
            services.AddSingleton(sp => new DataWriteGate(sp));
        }

        if (admin)
        {
            services.AddKeyedSingleton(ShellFacades.Key, _admin);
        }

        return services.BuildServiceProvider();
    }

    private void AnswerData(bool canWrite) =>
        _data.ProbeCapabilitiesAsync(StateId, null, Arg.Any<CancellationToken>())
            .Returns(new LatticeDataCapabilities { TreeId = StateId, CanWrite = canWrite, CanDelete = canWrite });

    private void AnswerAdmin(bool canBulkLoad) =>
        _admin.ProbeCapabilitiesAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => new LatticeTreeAdminCapabilities
            {
                TreeId = call.ArgAt<string>(0),
                Schema = new LatticeSchemaCapabilities { TreeId = call.ArgAt<string>(0) },
                CanBulkLoad = canBulkLoad,
            });

    private static DataTreeEntry Tree() => new()
    {
        LogicalId = "orders",
        StateId = StateId,
        Kind = DataTreeKind.Tree,
    };
}
