using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Serialization;

// they stay supported until the next major version.

namespace Orleans.Lattice.Api.TreeAdmin.Grpc.Tests;

/// <summary>
/// Unit coverage for <see cref="LatticeTreeAdminGrpcService"/> driven directly
/// against a substituted <see cref="ILatticeTreeAdmin"/> facade - no live server
/// and no cluster. Pins the shared fault-to-status mapping every RPC funnels
/// through (each typed facade failure must keep its own status rather than
/// collapsing into the opaque <see cref="StatusCode.Internal"/> fallback), the
/// credential-bridge stamping, and the handler shapes whose facade call the
/// end-to-end fixture does not reach.
/// </summary>
[TestFixture]
public sealed class LatticeTreeAdminGrpcServiceUnitTests
{
    private ServiceProvider _services = null!;
    private LatticeTreeAdminGrpcMethods _methods = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _methods = LatticeTreeAdminGrpcMethods.FromServiceProvider(_services);
    }

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    private LatticeTreeAdminGrpcService CreateService(
        ILatticeTreeAdmin control,
        ILatticeTreeAdminApiCredentialBridge? credentialBridge = null,
        ILatticeTreeAdminApiAuthSchemeSource? authSchemeSource = null,
        LatticeTreeAdminApiGrpcOptions? options = null)
    {
        credentialBridge ??= Substitute.For<ILatticeTreeAdminApiCredentialBridge>();
        authSchemeSource ??= Substitute.For<ILatticeTreeAdminApiAuthSchemeSource>();
        return new LatticeTreeAdminGrpcService(
            _methods,
            control,
            credentialBridge,
            authSchemeSource,
            Options.Create(options ?? new LatticeTreeAdminApiGrpcOptions()),
            NullLogger<LatticeTreeAdminGrpcService>.Instance);
    }

    private static FakeServerCallContext Context(string methodName = "CheckTreeExists") =>
        new($"/{LatticeTreeAdminGrpcMethods.ServiceName}/{methodName}");

    private static TreeAdminTreeRequest TreeRequest => new() { TreeId = "orders" };

    [TestCase(false)]
    [TestCase(true)]
    public async Task Orphan_audit_selects_survey_only_when_requested(bool survey)
    {
        var control = Substitute.For<ILatticeTreeAdmin>();
        var expected = new TreeOrphanedLeafReport { TreeId = "orders", Survey = survey };
        control.SurveyOrphanedLeavesAsync("orders", "cursor", Arg.Any<CancellationToken>()).Returns(expected);
        control.AuditOrphanedLeavesAsync("orders", "cursor", Arg.Any<CancellationToken>()).Returns(expected);
        var actual = await CreateService(control).AuditOrphanedLeaves(
            new TreeAdminOrphanedLeafRequest { TreeId = "orders", ResumeFrom = "cursor", Survey = survey },
            Context("AuditOrphanedLeaves"));
        Assert.That(actual, Is.SameAs(expected));
        await control.Received(survey ? 1 : 0).SurveyOrphanedLeavesAsync("orders", "cursor", Arg.Any<CancellationToken>());
        await control.Received(survey ? 0 : 1).AuditOrphanedLeavesAsync("orders", "cursor", Arg.Any<CancellationToken>());
    }

    /// <summary>
    /// Drives one RPC whose facade call is arranged to throw <paramref name="thrown"/>
    /// and returns the resulting <see cref="RpcException"/>.
    /// </summary>
    private RpcException MapFault(Exception thrown)
    {
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.CheckTreeExistsAsync("orders", Arg.Any<CancellationToken>()).ThrowsAsync(thrown);
        var service = CreateService(control);

        return Assert.ThrowsAsync<RpcException>(async () =>
            await service.CheckTreeExists(TreeRequest, Context()))!;
    }

    // ----- Fault mapping -----

    [Test]
    public void SetTreeAlias_maps_ownership_denial_to_PermissionDenied_with_reason()
    {
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.SetTreeAliasAsync("orders", "physical", Arg.Any<CancellationToken>())
            .ThrowsAsync(new LatticeTreeOwnershipDeniedException("different owner"));
        var service = CreateService(control);

        var error = Assert.ThrowsAsync<RpcException>(() => service.SetTreeAlias(
            new TreeAdminSetAliasRequest { TreeId = "orders", PhysicalTreeId = "physical" },
            Context("SetTreeAlias")));

        Assert.That(error!.StatusCode, Is.EqualTo(StatusCode.PermissionDenied));
        Assert.That(error.Status.Detail, Does.Contain("different owner"));
    }

    [Test]
    public void SetTreeAlias_maps_a_held_alias_reservation_to_FailedPrecondition_naming_the_holder()
    {
        // Issue #5289: an explicit alias refused because a resize, restore, revert or
        // schema remediation holds the tree's alias reservation reaches a gRPC caller
        // as an actionable precondition failure, not an opaque Internal.
        const string refusal = "Cannot set the alias of tree 'orders': alias operation 'remediation:abc' holds its alias reservation.";
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.SetTreeAliasAsync("orders", "physical", Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException(refusal));
        var service = CreateService(control);

        var error = Assert.ThrowsAsync<RpcException>(() => service.SetTreeAlias(
            new TreeAdminSetAliasRequest { TreeId = "orders", PhysicalTreeId = "physical" },
            Context("SetTreeAlias")));

        Assert.That(error!.StatusCode, Is.EqualTo(StatusCode.FailedPrecondition));
        Assert.That(error.Status.Detail, Is.EqualTo(refusal));
    }

    [Test]
    public void InvokeAsync_rethrows_an_RpcException_unchanged()
    {
        var original = new RpcException(new Status(StatusCode.ResourceExhausted, "quota"));
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.CheckTreeExistsAsync("orders", Arg.Any<CancellationToken>()).ThrowsAsync(original);
        var service = CreateService(control);

        var ex = Assert.ThrowsAsync<RpcException>(async () =>
            await service.CheckTreeExists(TreeRequest, Context()));

        Assert.That(ex, Is.SameAs(original));
    }

    [Test]
    public void InvokeAsync_maps_the_callers_cancellation_to_Cancelled()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.CheckTreeExistsAsync("orders", Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException(cancelled.Token));
        var service = CreateService(control);

        var ex = Assert.ThrowsAsync<RpcException>(async () => await service.CheckTreeExists(
            TreeRequest,
            new FakeServerCallContext($"/{LatticeTreeAdminGrpcMethods.ServiceName}/CheckTreeExists", cancellationToken: cancelled.Token)))!;

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Cancelled));
            Assert.That(ex.Status.Detail, Does.Contain("cancelled"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_cluster_message_expiry_the_caller_did_not_request_to_DeadlineExceeded()
    {
        // A grain message that expired before placement surfaces as OperationCanceledException
        // while the caller's call is live; Cancelled would read as the caller's own cancellation
        // and is not retried, so it must report the retryable outcome-unknown DeadlineExceeded.
        var ex = MapFault(new OperationCanceledException("Message expired before placement could complete for grain viewmaintainer/secret-view."));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.DeadlineExceeded));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-view"));
        });
    }

    [Test]
    public void InvokeAsync_maps_an_authorization_denial_to_PermissionDenied()
    {
        var ex = MapFault(new LatticeAuthorizationDeniedException("denied for orders"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.PermissionDenied));
            Assert.That(ex.Status.Detail, Does.Contain("denied for orders"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_missing_key_to_NotFound()
    {
        var ex = MapFault(new KeyNotFoundException("no such tree"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.NotFound));
            Assert.That(ex.Status.Detail, Does.Contain("no such tree"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_non_empty_bulk_load_target_to_FailedPrecondition()
    {
        var ex = MapFault(new TreeNotEmptyException("orders"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.FailedPrecondition));
            Assert.That(ex.Status.Detail, Does.Contain("orders"));
        });
    }

    [Test]
    public void InvokeAsync_maps_an_out_of_order_bulk_load_chunk_to_InvalidArgument()
    {
        var ex = MapFault(new BulkLoadOrderException("orders", 7, "b", "c"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
            Assert.That(ex.Status.Detail, Does.Contain("chunk 7"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_precondition_failure_to_FailedPrecondition()
    {
        var ex = MapFault(new InvalidOperationException("the view subsystem is not enabled"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.FailedPrecondition));
            Assert.That(ex.Status.Detail, Does.Contain("view subsystem"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_bad_argument_to_InvalidArgument()
    {
        var ex = MapFault(new ArgumentException("treeId must not be empty"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
            Assert.That(ex.Status.Detail, Does.Contain("treeId"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_tenant_access_denial_to_PermissionDenied()
    {
        // A fail-closed tenant resolution is an authorization outcome, so it must
        // keep its actionable reason rather than collapsing into Internal, which
        // would invite the client to retry a decision that never changes.
        var ex = MapFault(new LatticeTenantAccessDeniedException("tenant-a is not in scope"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.PermissionDenied));
            Assert.That(ex.Status.Detail, Does.Contain("tenant-a"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_grain_call_timeout_to_DeadlineExceeded()
    {
        // #5742: the outcome is unknown, so a client must not read it as a server fault or a failure.
        var ex = MapFault(new TimeoutException("Response did not arrive on time for grain secret-grain"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.DeadlineExceeded));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-grain"));
        });
    }

    [Test]
    public void InvokeAsync_maps_an_unavailable_silo_to_Unavailable()
    {
        var ex = MapFault(new Orleans.Runtime.SiloUnavailableException("silo S10.0.0.1 secret-silo is dead"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-silo"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_wal_shard_quiesced_for_a_move_to_Unavailable()
    {
        // #5800: transient move back-pressure that commits nothing. It derives from
        // InvalidOperationException, which this ladder reports as FailedPrecondition, so
        // its own arm must come first: the client retries Unavailable, not a precondition.
        var ex = MapFault(new LatticeWalQuiescingException("WAL shard secret-tree/0 quiesced for a placement move"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-tree"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_reserved_tree_namespace_refusal_to_InvalidArgument()
    {
        // #6819: the facade now throws the data plane's typed refusal for a t/ id. It
        // derives from InvalidOperationException, so without its own arm it would be
        // reported as FailedPrecondition rather than the InvalidArgument it always was.
        var ex = MapFault(new LatticeReservedTreeNamespaceException("t/globex/x", "Tree id 't/globex/x' is reserved."));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
            Assert.That(ex.Status.Detail, Does.Contain("reserved"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_write_fence_to_a_non_revealing_Unavailable()
    {
        // #6611: a cross-cluster write fence derives from InvalidOperationException but is
        // transient, so it must be Unavailable rather than FailedPrecondition or Internal.
        var ex = MapFault(new LatticeWriteFencedException("fenced by secret-saga", "secret-tree", "secret-saga"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_settling_purge_to_a_non_revealing_Unavailable()
    {
        var ex = MapFault(new LatticeTreePurgeSettlingException("secret-tree purge settling", "secret-tree"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret"));
        });
    }

    [Test]
    public void InvokeAsync_maps_a_shutting_down_silo_to_a_non_revealing_Unavailable()
    {
        var ex = MapFault(new LatticeShuttingDownException("secret-silo is shutting down"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret"));
        });
    }

    [Test]
    public void InvokeAsync_maps_an_unexpected_fault_to_a_non_revealing_Internal()
    {
        var ex = MapFault(new BadImageFormatException("secret internal detail"));

        Assert.Multiple(() =>
        {
            Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.Internal));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret internal detail"));
            Assert.That(ex.Status.Detail, Does.Contain("tree-administration control-API request failed"));
        });
    }

    // ----- Argument guards -----

    [Test]
    public void InvokeAsync_rejects_a_null_request()
    {
        var service = CreateService(Substitute.For<ILatticeTreeAdmin>());

        Assert.ThrowsAsync<ArgumentNullException>(async () => await service.CheckTreeExists(null!, Context()));
    }

    [Test]
    public void InvokeAsync_rejects_a_null_context()
    {
        var service = CreateService(Substitute.For<ILatticeTreeAdmin>());

        Assert.ThrowsAsync<ArgumentNullException>(async () => await service.CheckTreeExists(TreeRequest, null!));
    }

    // ----- Credential bridging -----

    [Test]
    public async Task InvokeAsync_stamps_a_bridged_credential_for_the_duration_of_the_call()
    {
        var bridge = Substitute.For<ILatticeTreeAdminApiCredentialBridge>();
        bridge.Resolve(Arg.Any<ServerCallContext>()).Returns(new LatticeCredential("opaque-token", "Bearer"));
        LatticeCredential? observed = null;
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.CheckTreeExistsAsync("orders", Arg.Any<CancellationToken>()).Returns(_ =>
        {
            observed = LatticeCredentialContext.Current;
            return Task.FromResult(new TreeExistenceResult { TreeId = "orders", Exists = true });
        });
        var service = CreateService(control, bridge);

        await service.CheckTreeExists(TreeRequest, Context());

        Assert.That(observed, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(observed!.Value.Token, Is.EqualTo("opaque-token"));
            Assert.That(LatticeCredentialContext.Current, Is.Null, "the scope must not outlive the call");
        });
    }

    [Test]
    public async Task InvokeAsync_leaves_the_caller_anonymous_when_the_bridge_resolves_nothing()
    {
        var bridge = Substitute.For<ILatticeTreeAdminApiCredentialBridge>();
        bridge.Resolve(Arg.Any<ServerCallContext>()).Returns((LatticeCredential?)null);
        LatticeCredential? observed = new LatticeCredential("sentinel", null);
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.CheckTreeExistsAsync("orders", Arg.Any<CancellationToken>()).Returns(_ =>
        {
            observed = LatticeCredentialContext.Current;
            return Task.FromResult(new TreeExistenceResult { TreeId = "orders" });
        });
        var service = CreateService(control, bridge);

        await service.CheckTreeExists(TreeRequest, Context());

        Assert.That(observed, Is.Null);
    }

    // ----- Auth-scheme discovery -----

    [Test]
    public async Task GetAuthScheme_returns_the_source_advertisement_without_bridging_a_credential()
    {
        var advertisement = new AuthSchemeAdvertisement
        {
            Schemes = [new AuthSchemeDescriptor { SchemeId = "entra" }],
        };
        var source = Substitute.For<ILatticeTreeAdminApiAuthSchemeSource>();
        source.GetAdvertisement().Returns(advertisement);
        var bridge = Substitute.For<ILatticeTreeAdminApiCredentialBridge>();
        var service = CreateService(Substitute.For<ILatticeTreeAdmin>(), bridge, source);

        var result = await service.GetAuthScheme(new AuthSchemeAdvertisementRequest(), Context("GetAuthScheme"));

        Assert.That(result, Is.SameAs(advertisement));
        bridge.DidNotReceive().Resolve(Arg.Any<ServerCallContext>());
    }

    [Test]
    public void GetAuthScheme_rejects_a_null_request()
    {
        var service = CreateService(Substitute.For<ILatticeTreeAdmin>());

        Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await service.GetAuthScheme(null!, Context("GetAuthScheme")));
    }

    [Test]
    public void GetAuthScheme_rejects_a_null_context()
    {
        var service = CreateService(Substitute.For<ILatticeTreeAdmin>());

        Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await service.GetAuthScheme(new AuthSchemeAdvertisementRequest(), null!));
    }

    // ----- Handler shapes -----

    [Test]
    public async Task RestoreTreeSet_wraps_the_facade_member_results_in_the_set_response()
    {
        var member = new TreeRestoreResult
        {
            BackupId = "bk-1",
            TargetTreeId = "orders",
            Mode = TreeRestoreMode.InPlace,
            OperationId = "op-1",
            ManifestChain = ["m-1"],
            EntriesApplied = 2,
        };
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.RestoreTreeSetAsync("nightly-set", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<TreeRestoreResult>>([member]));
        var service = CreateService(control);

        var result = await service.RestoreTreeSet(
            new TreeAdminRestoreSetRequest { SetId = "nightly-set" }, Context("RestoreTreeSet"));

        Assert.That(result.Results, Is.EqualTo(new[] { member }));
    }

    [Test]
    public async Task RevertTreeRestore_echoes_the_request_back_as_the_completion_ack()
    {
        // The facade revert is void, so the unary RPC has to synthesise a typed
        // response; echoing the request keeps the call shape uniform.
        var request = new TreeRestoreResult
        {
            BackupId = "bk-1",
            TargetTreeId = "orders",
            Mode = TreeRestoreMode.ShadowCutover,
            OperationId = "op-1",
            ManifestChain = [],
            EntriesApplied = 0,
        };
        var control = Substitute.For<ILatticeTreeAdmin>();
        var service = CreateService(control);

        var result = await service.RevertTreeRestore(request, Context("RevertTreeRestore"));

        Assert.That(result, Is.SameAs(request));
        await control.Received(1).RevertTreeRestoreAsync(request, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task DropView_echoes_the_request_back_as_the_completion_ack()
    {
        var control = Substitute.For<ILatticeTreeAdmin>();
        var service = CreateService(control);
        var request = new TreeAdminViewRequest { ViewName = "by-region" };

        var result = await service.DropView(request, Context("DropView"));

        Assert.That(result, Is.SameAs(request));
        await control.Received(1).DropViewAsync("by-region", Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task PlanWalMove_forwards_the_tree_partition_and_target_provider()
    {
        var plan = new TreeWalMovePlan { TreeId = "orders", Partition = 3 };
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.PlanWalMoveAsync("orders", 3, "azure-table", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(plan));
        var service = CreateService(control);

        var result = await service.PlanWalMove(
            new TreeAdminWalMovePlanRequest { TreeId = "orders", Partition = 3, TargetProviderKey = "azure-table" },
            Context("PlanWalMove"));

        Assert.That(result, Is.SameAs(plan));
    }

    [Test]
    public async Task GetViewStatus_forwards_the_view_name()
    {
        var status = new TreeViewStatus { ViewName = "by-region", SourceTreeId = "orders" };
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.GetViewStatusAsync("by-region", Arg.Any<CancellationToken>()).Returns(Task.FromResult(status));
        var service = CreateService(control);

        var result = await service.GetViewStatus(
            new TreeAdminViewRequest { ViewName = "by-region" }, Context("GetViewStatus"));

        Assert.That(result, Is.SameAs(status));
    }

    [Test]
    public async Task ListTagIndexes_forwards_to_the_facade_catalog()
    {
        var catalog = new TreeTagIndexCatalog();
        var control = Substitute.For<ILatticeTreeAdmin>();
        control.ListTagIndexesAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(catalog));
        var service = CreateService(control);

        var result = await service.ListTagIndexes(new TreeAdminTagIndexListRequest(), Context("ListTagIndexes"));

        Assert.That(result, Is.SameAs(catalog));
    }
}
