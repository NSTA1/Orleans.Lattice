using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Membership;

namespace Orleans.Lattice.Api.Auth;

/// <summary>
/// Default <see cref="ILatticeAuthAdmin"/> implementation. Registered as a silo
/// singleton by <c>AddLatticeAuthApi</c>. It administers the membership
/// directory (<see cref="ILatticeMembershipDirectory"/>) and the authorization
/// policy store (<see cref="ILatticeAuthorizationPolicyStore"/>), and introspects
/// policy through the same access gate the data plane consults.
/// </summary>
/// <remarks>
/// <para>
/// <b>Administrator gate.</b> Every operation begins with
/// <see cref="AuthorizeAdminAsync"/>, which routes through
/// <see cref="LatticeAccessGateEnforcement.EnforceWholeTreeAsync"/> - the exact
/// enforcement primitive the in-cluster mutation choke points use - requiring an
/// <see cref="LatticeOperation.Admin"/> verdict on the authorization policy tree.
/// A bootstrap administrator (the root of trust) satisfies it; every other
/// subject is default-denied fail-closed. Only after that check passes does the
/// facade touch the directory or the store.
/// </para>
/// <para>
/// <b>System-origin underlay.</b> Once the administrator check has authorized the
/// caller, the underlying membership and policy tree operations run under
/// <see cref="LatticeAccessGateContext.EnterSystemOrigin"/> so the facade's
/// administrator check is the single, authoritative enforcement point and the
/// directory's own dogfooded reads cannot re-enter the gate. This mirrors the way
/// the policy store already runs its own tree operations system-origin while
/// delegating "who may edit policy" to a higher layer - here, this facade.
/// </para>
/// <para>
/// <b>Tenant tier.</b> Tenant groups (<c>t/{tenant}/{name}</c>) and tenant-tier
/// rules (<c>tenant:{tenant}:...</c>) belong to a tenant's own administrators and are
/// authored through the tenant administration surfaces. This facade refuses to
/// create a group in the reserved <c>t/</c> namespace or to author a tenant-tier rule
/// or tenant-wide scope, lists both (tenant groups on request), lets an operator
/// remove a tenant-tier rule as a break-glass action, and reports the deciding
/// policy layer from the decision engine's trace.
/// </para>
/// </remarks>
internal sealed class LatticeAuthAdmin(
    ILatticeAuthorizationPolicyStore store,
    ILatticeMembershipDirectory directory,
    ILatticeAccessGate gate,
    ILatticeMembershipContext membership,
    ILatticeIdentityDirectory identityDirectory,
    IEnumerable<ILatticeCredentialAuthenticator> authenticators,
    IOptions<LatticeApiAuthOptions> apiOptions,
    IOptionsMonitor<LatticeAuthOptions> authOptions,
    IOptionsMonitor<LatticeMembershipOptions> membershipOptions,
    IOptionsMonitor<LatticeIdentityDirectoryOptions> identityDirectoryOptions,
    ITenantContextResolver? tenants = null,
    ITenantRuleLayer? tenantRuleLayer = null,
    ILatticeDecisionEngine? decisionEngine = null,
    ILatticeAdminAuditTrail? auditTrail = null) : ILatticeAuthAdmin
{
    private const string RuleKeySeparator = "\u001f";

    /// <summary>
    /// The control-plane tree whose <see cref="LatticeOperation.Admin"/>
    /// capability defines "authorization administrator": the reserved policy
    /// tree. Absent a delegation grant, only a bootstrap administrator satisfies
    /// this under the recommended deny-by-default posture. When
    /// access-administration delegation is enabled
    /// (<c>LatticeAuthOptions.AccessAdministrationDelegationEnabled</c>), a subject
    /// holding the delegated whole-tree <see cref="LatticeOperation.Admin"/> grant
    /// on this policy tree also satisfies it; that transitive delegation is
    /// intended, so a delegated admin passes this same authorization check.
    /// </summary>
    private static readonly string AdminScopeTreeId = LatticeAuthReservedTrees.PolicyTreeId;

    /// <summary>
    /// The default group-listing filter: cluster groups only, every tenant group
    /// (<c>t/...</c>) excluded. Cached so a listing allocates no delegate.
    /// </summary>
    private static readonly Func<MembershipGroup, bool> IsClusterGroup = static g => !IsTenantTierGroupId(g.GroupId);

    private readonly ILatticeAuthorizationPolicyStore _store = store ?? throw new ArgumentNullException(nameof(store));
    private readonly ILatticeMembershipDirectory _directory = directory ?? throw new ArgumentNullException(nameof(directory));
    private readonly ILatticeAccessGate _gate = gate ?? throw new ArgumentNullException(nameof(gate));
    private readonly ILatticeMembershipContext _membership = membership ?? throw new ArgumentNullException(nameof(membership));
    private readonly ILatticeIdentityDirectory _identityDirectory = identityDirectory ?? throw new ArgumentNullException(nameof(identityDirectory));
    private readonly ILatticeCredentialAuthenticator[] _authenticators = (authenticators ?? throw new ArgumentNullException(nameof(authenticators))).ToArray();
    private readonly LatticeApiAuthOptions _apiOptions = (apiOptions ?? throw new ArgumentNullException(nameof(apiOptions))).Value;
    private readonly IOptionsMonitor<LatticeAuthOptions> _authOptions = authOptions ?? throw new ArgumentNullException(nameof(authOptions));
    private readonly IOptionsMonitor<LatticeMembershipOptions> _membershipOptions = membershipOptions ?? throw new ArgumentNullException(nameof(membershipOptions));
    private readonly IOptionsMonitor<LatticeIdentityDirectoryOptions> _identityDirectoryOptions = identityDirectoryOptions ?? throw new ArgumentNullException(nameof(identityDirectoryOptions));

    /// <summary>
    /// The admin audit request every read and introspection call authorizes under: a
    /// refused read is audited (#3638), a successful one is not.
    /// </summary>
    private static readonly LatticeAdminAuditRequest ReadRequest =
        new(LatticeAdminAuditAction.Read, LatticeAdminAuditRequest.ClusterScope, LatticeAdminAuditTargetKind.None, null);

    // ----- Membership administration -----

    /// <inheritdoc />
    public async Task UpsertGroupAsync(AuthGroup group, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(group);
        ArgumentException.ThrowIfNullOrEmpty(group.GroupId);
        var audit = new LatticeAdminAuditRequest(
            LatticeAdminAuditAction.GroupUpsert,
            LatticeAdminAuditRequest.ClusterScope,
            LatticeAdminAuditTargetKind.Group,
            group.GroupId,
            MembershipAuditAnchors.Group(group.GroupId));
        await AuthorizeAdminAsync(audit, cancellationToken).ConfigureAwait(false);

        using (LatticeAuthorContext.Enter(await ResolveAuthorAsync(cancellationToken).ConfigureAwait(false)))
        await LatticeAdminAudit.RunAsync(auditTrail, audit, async ct =>
        {
            // D2: the whole t/ namespace is reserved to the tenant tier, malformed ids
            // included, so the test is the prefix rather than the exact tenant-group shape.
            if (IsTenantTierGroupId(group.GroupId))
            {
                throw LatticeTenantOwnedGroupException.Rejected(group.GroupId, nameof(group));
            }

            await ValidateDirectoryPrincipalAsync(
                group.GroupId, DirectoryPrincipalKind.Group, nameof(group), ct).ConfigureAwait(false);

            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                await _directory
                    .UpsertGroupAsync(new MembershipGroup(group.GroupId, group.DisplayName), ct)
                    .ConfigureAwait(false);
            }
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<AuthGroup?> GetGroupAsync(string groupId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(groupId);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var group = await _directory.GetGroupAsync(groupId, cancellationToken).ConfigureAwait(false);
            return group is null ? null : ToAuthGroup(group);
        }
    }

    /// <inheritdoc />
    public async Task RemoveGroupAsync(string groupId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(groupId);
        var audit = new LatticeAdminAuditRequest(
            LatticeAdminAuditAction.GroupRemove,
            LatticeAdminAuditRequest.ClusterScope,
            LatticeAdminAuditTargetKind.Group,
            groupId,
            MembershipAuditAnchors.Group(groupId));
        await AuthorizeAdminAsync(audit, cancellationToken).ConfigureAwait(false);

        using (LatticeAuthorContext.Enter(await ResolveAuthorAsync(cancellationToken).ConfigureAwait(false)))
        await LatticeAdminAudit.RunAsync(auditTrail, audit, async ct =>
        {
            // D2: a tenant group is removed only by the tenant directory facade's
            // cascade. Deleting just its record here would leave its edges, registry
            // entries and rules in force, and the tenant facade treats a group without
            // a record as already removed, so nothing could clean them up.
            if (IsTenantTierGroupId(groupId))
            {
                throw LatticeTenantOwnedGroupException.RemovalRejected(groupId, nameof(groupId));
            }

            return await RemoveGroupReportingAsync(groupId, ct).ConfigureAwait(false);
        }, static removed => removed, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<AuthGroupPage> ListGroupsAsync(AuthPageRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var (page, next) = await PageAsync(
                _directory.ListGroupsAsync(cancellationToken),
                request.PageToken,
                request.EffectivePageSize,
                static g => g.GroupId,
                cancellationToken,
                request.IncludeTenantGroups ? null : IsClusterGroup).ConfigureAwait(false);

            var entries = new List<AuthGroup>(page.Count);
            foreach (var group in page)
            {
                entries.Add(ToAuthGroup(group));
            }

            return new AuthGroupPage { Entries = entries, NextPageToken = next };
        }
    }

    /// <inheritdoc />
    public async Task AddMemberAsync(
        string groupId,
        string memberId,
        MembershipMemberKind memberKind = MembershipMemberKind.User,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(groupId);
        ArgumentException.ThrowIfNullOrEmpty(memberId);
        var audit = new LatticeAdminAuditRequest(
            LatticeAdminAuditAction.GroupMemberAdd,
            LatticeAdminAuditRequest.ClusterScope,
            LatticeAdminAuditTargetKind.GroupMember,
            string.Concat(groupId, "/", memberId),
            MembershipAuditAnchors.Edge(groupId, memberId),
            new Dictionary<string, string>(1, StringComparer.Ordinal) { ["memberKind"] = memberKind.ToString() });
        await AuthorizeAdminAsync(audit, cancellationToken).ConfigureAwait(false);

        using (LatticeAuthorContext.Enter(await ResolveAuthorAsync(cancellationToken).ConfigureAwait(false)))
        await LatticeAdminAudit.RunAsync(auditTrail, audit, async ct =>
        {
            // A t/ id is a local tenant-tier group that no upstream identity directory
            // knows, so it is not validated there: the directory's tenant group nesting
            // invariant (D3) decides it, and its typed refusal surfaces unchanged.
            if (!IsTenantTierGroupId(memberId))
            {
                await ValidateDirectoryPrincipalAsync(
                    memberId, ToDirectoryPrincipalKind(memberKind), nameof(memberId), ct).ConfigureAwait(false);
            }

            if (!IsTenantTierGroupId(groupId))
            {
                await ValidateDirectoryPrincipalAsync(
                    groupId, DirectoryPrincipalKind.Group, nameof(groupId), ct).ConfigureAwait(false);
            }

            // The directory enforces the tenant group nesting invariant for every caller
            // and throws LatticeTenantGroupNestingException before any write.
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                await _directory.AddMemberAsync(groupId, memberId, memberKind, ct).ConfigureAwait(false);
            }
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task RemoveMemberAsync(string groupId, string memberId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(groupId);
        ArgumentException.ThrowIfNullOrEmpty(memberId);
        var audit = new LatticeAdminAuditRequest(
            LatticeAdminAuditAction.GroupMemberRemove,
            LatticeAdminAuditRequest.ClusterScope,
            LatticeAdminAuditTargetKind.GroupMember,
            string.Concat(groupId, "/", memberId),
            MembershipAuditAnchors.Edge(groupId, memberId));
        await AuthorizeAdminAsync(audit, cancellationToken).ConfigureAwait(false);

        using (LatticeAuthorContext.Enter(await ResolveAuthorAsync(cancellationToken).ConfigureAwait(false)))
        await LatticeAdminAudit.RunAsync(
            auditTrail,
            audit,
            ct => RemoveMemberReportingAsync(groupId, memberId, ct),
            static removed => removed,
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<string>> ListGroupMembersAsync(string groupId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(groupId);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        IReadOnlyCollection<string> members;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            members = await _directory.MembersOfAsync(groupId, cancellationToken).ConfigureAwait(false);
        }

        return Sorted(members);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<string>> ListSubjectGroupsAsync(string memberId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(memberId);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        IReadOnlyCollection<string> groups;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            groups = await _directory.GroupsOfAsync(memberId, cancellationToken).ConfigureAwait(false);
        }

        return Sorted(groups);
    }

    // ----- Policy administration -----

    /// <inheritdoc />
    public async Task PutRuleAsync(LatticeAuthorizationRule rule, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rule);
        ArgumentNullException.ThrowIfNull(rule.Scope);
        var audit = RuleRequest(LatticeAdminAuditAction.RuleUpsert, rule.Scope.TreeId, rule.RuleId, rule);
        await AuthorizeAdminAsync(audit, cancellationToken).ConfigureAwait(false);
        using (LatticeAuthorContext.Enter(await ResolveAuthorAsync(cancellationToken).ConfigureAwait(false)))
        await LatticeAdminAudit.RunAsync(auditTrail, audit, ct => PutRuleCoreAsync(rule, ct), cancellationToken).ConfigureAwait(false);
    }

    private async Task PutRuleCoreAsync(LatticeAuthorizationRule rule, CancellationToken cancellationToken)
    {
        // D7: operators list and remove tenant-tier rules but never author them. The
        // store refuses both of these off system origin too; refusing here, before the
        // store is reached, gives the operator an error that names the right surface.
        if (LatticeTenantRuleIds.IsTenantOwned(rule.RuleId))
        {
            throw LatticeTenantOwnedRuleException.Rejected(rule.RuleId, nameof(rule));
        }

        if (TenantRuleConfinement.IsTenantWideSentinelShape(rule.Scope.TreeId))
        {
            throw new ArgumentException(
                $"The rule '{rule.RuleId}' targets '{rule.Scope.TreeId}', a tenant-wide scope "
                + $"('{LatticeTenantTrees.SegmentPrefix}{{tenant}}/*'). Tenant-wide rules belong to the tenant tier: they are "
                + "authored by the tenant's own administrators through the tenant policy administration surface "
                + "(ILatticeTenantPolicyAdmin) and are evaluated only where no operator rule matches. To govern a "
                + "tenant's trees from the platform, author an operator rule on each tree, or a cluster-wide "
                + $"'{LatticeScope.ClusterWideTreeId}' rule; operator rules are evaluated first and their verdict is final.",
                nameof(rule));
        }

        // The store runs its own write system-origin (it edits the reserved policy
        // tree that feeds the gate); the administrator check above is the caller
        // authorization the store deliberately delegates upward.
        await _store.PutRuleAsync(rule, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<LatticeAuthorizationRule?> GetRuleAsync(string treeId, string ruleId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(ruleId);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        return await _store.GetRuleAsync(treeId, ruleId, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<bool> RemoveRuleAsync(string treeId, string ruleId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentException.ThrowIfNullOrEmpty(ruleId);
        var audit = RuleRequest(LatticeAdminAuditAction.RuleRemove, treeId, ruleId, rule: null);
        await AuthorizeAdminAsync(audit, cancellationToken).ConfigureAwait(false);
        using var author = LatticeAuthorContext.Enter(await ResolveAuthorAsync(cancellationToken).ConfigureAwait(false));
        return await LatticeAdminAudit
            .RunAsync(auditTrail, audit, ct => RemoveRuleCoreAsync(treeId, ruleId, ct), static removed => removed, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task<bool> RemoveRuleCoreAsync(string treeId, string ruleId, CancellationToken cancellationToken)
    {
        if (LatticeTenantRuleIds.IsTenantOwned(ruleId))
        {
            // Break-glass: an operator may remove a tenant-tier rule it cannot author.
            // The store refuses a tenant-tier delete off system origin, so the removal
            // runs under system origin now that the administrator check has passed;
            // the policy tree's per-key history records it like any other delete.
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                return await _store.RemoveRuleAsync(treeId, ruleId, cancellationToken).ConfigureAwait(false);
            }
        }

        return await _store.RemoveRuleAsync(treeId, ruleId, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<AuthRulePage> ListRulesAsync(AuthPageRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        // The store scans the policy tree system-origin internally.
        var source = _store.ListRulesAsync(cancellationToken);
        TenantId? tenant = null;
        if (request.ActiveTenantOnly)
        {
            // The tenant is the one the call is resolved to act as, never one the
            // request names; a denied assertion fails closed. Narrowing before the
            // page is cut keeps every page but the last full.
            var resolved = await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false);
            tenant = resolved;
            source = OwnedByAsync(source, resolved, cancellationToken);
        }

        var (page, next) = await PageAsync(
            source,
            request.PageToken,
            request.EffectivePageSize,
            RuleCatalogKey,
            cancellationToken).ConfigureAwait(false);

        return new AuthRulePage
        {
            Entries = page,
            NextPageToken = next,
            Tenant = tenant?.Value,
            TenantRuleTenants = TenantRuleTenantsOf(page),
        };
    }

    /// <summary>
    /// Whether <paramref name="rule"/> belongs to <paramref name="tenant"/>: its
    /// governed tree is one of that tenant's own trees. A cluster-wide
    /// <c>Tree:*</c> rule and a rule on a platform tree belong to no tenant.
    /// </summary>
    /// <param name="rule">The rule.</param>
    /// <param name="tenant">The tenant.</param>
    internal static bool IsOwnedBy(LatticeAuthorizationRule rule, TenantId tenant)
    {
        var treeId = rule.Scope.TreeId;
        if (string.Equals(treeId, LatticeScope.ClusterWideTreeId, StringComparison.Ordinal))
        {
            return false;
        }

        var owner = LatticeTenantTrees.GetOwner(treeId);
        return owner.IsTenantOwned && owner.Tenant.Equals(tenant);
    }

    private static async IAsyncEnumerable<LatticeAuthorizationRule> OwnedByAsync(
        IAsyncEnumerable<LatticeAuthorizationRule> source,
        TenantId tenant,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var rule in source.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (IsOwnedBy(rule, tenant))
            {
                yield return rule;
            }
        }
    }

    /// <summary>
    /// Resolves the tenant the call acts as: the caller's validated active-tenant
    /// assertion, or the reserved default tenant when there is none (or tenancy is
    /// off). An assertion the caller may not make is refused, never defaulted.
    /// </summary>
    private async ValueTask<TenantId> ResolveActiveTenantAsync(CancellationToken cancellationToken)
    {
        if (tenants is null)
        {
            return TenantId.Default;
        }

        var tenant = tenants.TryResolveCurrent(out var warm)
            ? warm
            : await tenants.ResolveCurrentAsync(cancellationToken).ConfigureAwait(false);
        if (tenant.Value is null)
        {
            throw new LatticeTenantAccessDeniedException();
        }

        return tenant;
    }

    /// <inheritdoc />
    public async Task<AuthRulePage> ListRulesForTreeAsync(string treeId, AuthPageRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentNullException.ThrowIfNull(request);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        // Fold the cluster-wide "*" wildcard bucket into the per-tree listing so a
        // Tree:* rule that effectively governs this tree is surfaced rather than
        // silently omitted (issue #1339), and likewise the owning tenant's
        // tenant-wide "t/{tenant}/*" bucket for a tree the tenant layer governs. The
        // reserved "*" tree lists only its own bucket. Paging is by (tree id, rule
        // id) - the same catalog key ListRulesAsync uses - so the merged,
        // wildcard-inclusive stream advances monotonically. Each store bucket is
        // ascending by rule id (hence by catalog key within its fixed tree-id
        // prefix), so a merge yields a globally catalog-key-ordered stream.
        IAsyncEnumerable<LatticeAuthorizationRule> source;
        if (string.Equals(treeId, LatticeScope.ClusterWideTreeId, StringComparison.Ordinal))
        {
            source = _store.ListRulesForTreeAsync(treeId, cancellationToken);
        }
        else
        {
            source = MergeByCatalogKeyAsync(
                _store.ListRulesForTreeAsync(LatticeScope.ClusterWideTreeId, cancellationToken),
                _store.ListRulesForTreeAsync(treeId, cancellationToken),
                cancellationToken);
            if (TryGetTenantWideTreeId(treeId, out var tenantWideTreeId))
            {
                source = MergeByCatalogKeyAsync(
                    source,
                    _store.ListRulesForTreeAsync(tenantWideTreeId, cancellationToken),
                    cancellationToken);
            }
        }

        var (page, next) = await PageAsync(
            source,
            request.PageToken,
            request.EffectivePageSize,
            RuleCatalogKey,
            cancellationToken).ConfigureAwait(false);

        return new AuthRulePage { Entries = page, NextPageToken = next, TenantRuleTenants = TenantRuleTenantsOf(page) };
    }

    /// <summary>
    /// Resolves the tenant-wide sentinel tree id (<c>t/{tenant}/*</c>) whose rules
    /// govern <paramref name="treeId"/> through the tenant layer: present only for a
    /// tree the tenant layer may govern (a tenant's own non-app, non-system tree of a
    /// tenant other than <c>default</c>).
    /// </summary>
    /// <param name="treeId">The governed tree id.</param>
    /// <param name="tenantWideTreeId">The owning tenant's tenant-wide tree id, when this returns <see langword="true"/>.</param>
    /// <returns><see langword="true"/> when the tenant layer governs <paramref name="treeId"/>.</returns>
    internal static bool TryGetTenantWideTreeId(string treeId, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out string? tenantWideTreeId)
    {
        if (TenantRuleConfinement.TryGetTenantLayerTree(treeId, out var tenant)
            && TenantId.TryParse(tenant.ToString(), out var tenantId))
        {
            tenantWideTreeId = LatticeScope.TenantWide(tenantId).TreeId;
            return true;
        }

        tenantWideTreeId = null;
        return false;
    }

    /// <summary>
    /// Builds <see cref="AuthRulePage.TenantRuleTenants"/> for a page: empty when no
    /// rule on it is tenant-tier (no allocation), otherwise index-aligned with
    /// <paramref name="rules"/>, carrying each tenant-tier rule's owning tenant.
    /// </summary>
    /// <param name="rules">The rules on the page.</param>
    /// <returns>The per-entry tenant marks.</returns>
    internal static IReadOnlyList<string?> TenantRuleTenantsOf(IReadOnlyList<LatticeAuthorizationRule> rules)
    {
        string?[]? tenants = null;
        for (var i = 0; i < rules.Count; i++)
        {
            if (LatticeTenantRuleIds.TryGetTenant(rules[i].RuleId, out var tenant))
            {
                tenants ??= new string?[rules.Count];
                tenants[i] = tenant.Value;
            }
        }

        return tenants ?? Array.Empty<string?>();
    }

    /// <summary>
    /// Builds <see cref="AuthEffectivePermissions.RuleLayers"/>: empty when every
    /// rule is an operator rule (no allocation), otherwise index-aligned with
    /// <paramref name="rules"/>.
    /// </summary>
    /// <param name="rules">The listed rules.</param>
    /// <returns>The per-rule layers.</returns>
    internal static IReadOnlyList<TenantRuleLayer> RuleLayersOf(IReadOnlyList<LatticeAuthorizationRule> rules)
    {
        TenantRuleLayer[]? layers = null;
        for (var i = 0; i < rules.Count; i++)
        {
            if (TenantRuleConfinement.LayerOf(rules[i].RuleId) == PolicyDecisionLayer.Tenant)
            {
                layers ??= new TenantRuleLayer[rules.Count];
                layers[i] = TenantRuleLayer.Tenant;
            }
        }

        return layers ?? Array.Empty<TenantRuleLayer>();
    }

    /// <summary>
    /// Merges two rule streams that are each ascending by <see cref="RuleCatalogKey"/>
    /// into a single ascending-by-catalog-key stream, streaming without buffering
    /// either source. Used to fold the cluster-wide <c>*</c> wildcard bucket into a
    /// per-tree rule listing.
    /// </summary>
    private static async IAsyncEnumerable<LatticeAuthorizationRule> MergeByCatalogKeyAsync(
        IAsyncEnumerable<LatticeAuthorizationRule> left,
        IAsyncEnumerable<LatticeAuthorizationRule> right,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await using var l = left.GetAsyncEnumerator(cancellationToken);
        await using var r = right.GetAsyncEnumerator(cancellationToken);

        var hasL = await l.MoveNextAsync().ConfigureAwait(false);
        var hasR = await r.MoveNextAsync().ConfigureAwait(false);

        while (hasL && hasR)
        {
            if (string.CompareOrdinal(RuleCatalogKey(l.Current), RuleCatalogKey(r.Current)) <= 0)
            {
                yield return l.Current;
                hasL = await l.MoveNextAsync().ConfigureAwait(false);
            }
            else
            {
                yield return r.Current;
                hasR = await r.MoveNextAsync().ConfigureAwait(false);
            }
        }

        while (hasL)
        {
            yield return l.Current;
            hasL = await l.MoveNextAsync().ConfigureAwait(false);
        }

        while (hasR)
        {
            yield return r.Current;
            hasR = await r.MoveNextAsync().ConfigureAwait(false);
        }
    }

    // ----- Policy introspection -----

    /// <inheritdoc />
    public async Task<AuthExplanation> ExplainAsync(
        string subjectId,
        LatticeOperation operation,
        LatticeScope scope,
        LatticeSubjectSelectorKind subjectKind = LatticeSubjectSelectorKind.User,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(subjectId);
        ArgumentNullException.ThrowIfNull(scope);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        var subject = await ResolveNamedSubjectAsync(subjectId, subjectKind, cancellationToken).ConfigureAwait(false);

        // Evaluate against the SAME access gate the data plane consults, so the
        // explained verdict is identical to the enforced decision by construction.
        var (key, rangeStart, rangeEnd) = TranslateScope(scope);
        var request = new LatticeAccessRequest(scope.TreeId, operation, subject, key, rangeStart, rangeEnd);
        var decision = await AuthorizeExplainedAsync(request, cancellationToken).ConfigureAwait(false);
        var (decidingLayer, decidingRuleId) = TraceDecidingRule(subject, request);

        var matched = await CollectMatchedRulesAsync(subject, operation, scope, cancellationToken).ConfigureAwait(false);

        return new AuthExplanation
        {
            SubjectId = subjectId,
            GroupIds = Sorted(subject.GroupIds),
            Operation = operation,
            Scope = scope,
            Allowed = decision.Allowed,
            Filtered = decision.KeyFilter is not null,
            Reason = decision.Reason,
            DefaultEffect = _authOptions.CurrentValue.DefaultEffect,
            MatchedRules = matched,
            Posture = CurrentPosture(),
            DecidingLayer = decidingLayer,
            DecidingRuleId = decidingRuleId,
        };
    }

    /// <summary>
    /// Runs the explained subject's request through the gate inside an
    /// <see cref="AuthExplainScope"/>, so the evaluation is not counted or audited
    /// as that subject's access attempt. The scope ends when this method returns.
    /// </summary>
    /// <param name="request">The explained request.</param>
    /// <param name="cancellationToken">Cancels the evaluation.</param>
    /// <returns>The gate's decision.</returns>
    private async ValueTask<LatticeAccessDecision> AuthorizeExplainedAsync(
        LatticeAccessRequest request,
        CancellationToken cancellationToken)
    {
        AuthExplainScope.Enter();
        return await _gate.AuthorizeAsync(in request, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Reports which policy layer, and which rule, decided <paramref name="request"/>,
    /// from the decision engine's explain trace. The verdict itself stays the gate's;
    /// this only labels it. Returns no layer when no engine trace is available (no
    /// policy engine registered, or a host-replaced engine), when no rule matched
    /// (the default effect decided), and for a collection request the engine
    /// resolves key by key rather than by one uniformly-deciding rule.
    /// </summary>
    /// <param name="subject">The resolved subject.</param>
    /// <param name="request">The explained request.</param>
    /// <returns>The deciding layer and rule id, or two <see langword="null"/>s.</returns>
    private (TenantRuleLayer? Layer, string? RuleId) TraceDecidingRule(LatticeSubject subject, in LatticeAccessRequest request)
    {
        if (decisionEngine is not LatticeDecisionEngine engine)
        {
            return (null, null);
        }

        engine.Evaluate(
            subject,
            request.TreeId,
            request.Operation,
            request.Key,
            request.RangeStart,
            request.RangeEnd,
            out var match);

        return match.Layer switch
        {
            PolicyDecisionLayer.Operator when match.Matched => (TenantRuleLayer.Platform, match.RuleId),
            PolicyDecisionLayer.Tenant when match.Matched => (TenantRuleLayer.Tenant, match.RuleId),
            _ => (null, null),
        };
    }

    /// <inheritdoc />
    public async Task<AuthEffectivePermissions> EffectivePermissionsAsync(
        string subjectId,
        LatticeSubjectSelectorKind subjectKind = LatticeSubjectSelectorKind.User,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(subjectId);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        var subject = await ResolveNamedSubjectAsync(subjectId, subjectKind, cancellationToken).ConfigureAwait(false);
        var groupSet = ToGroupSet(subject.GroupIds);

        var rules = new List<LatticeAuthorizationRule>();
        var cap = _apiOptions.MaxExplanationRules;

        // The store scans the policy tree system-origin internally.
        await foreach (var rule in _store.ListRulesAsync(cancellationToken).ConfigureAwait(false))
        {
            if (rules.Count >= cap)
            {
                break;
            }

            if (rule.Subject.Matches(subjectId, groupSet))
            {
                rules.Add(rule);
            }
        }

        rules.Sort(CompareRuleCatalogOrder);

        return new AuthEffectivePermissions
        {
            SubjectId = subjectId,
            GroupIds = Sorted(subject.GroupIds),
            Rules = rules,
            Posture = CurrentPosture(),
            RuleLayers = RuleLayersOf(rules),
        };
    }

    // ----- Identity directory -----

    /// <inheritdoc />
    public async Task<DirectorySearchResult> SearchDirectoryAsync(DirectorySearchRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        // No configured directory: fold to an explicit unavailable result rather
        // than calling the no-op provider and hiding the distinction between
        // "nothing matched" and "validation is off".
        if (!DirectoryAvailable)
        {
            return DirectorySearchResult.Unavailable;
        }

        var query = new DirectorySearchQuery(
            request.Term ?? string.Empty,
            request.Kind,
            request.PageSize,
            request.ContinuationToken);
        var startTimestamp = Stopwatch.GetTimestamp();
        var page = await _identityDirectory.SearchAsync(query, cancellationToken).ConfigureAwait(false);
        LatticeMembershipMetrics.RecordDirectorySearch(
            Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds,
            matched: page.Principals.Count > 0);

        var descriptors = new List<DirectoryPrincipalDescriptor>(page.Principals.Count);
        foreach (var principal in page.Principals)
        {
            descriptors.Add(ToDescriptor(principal));
        }

        return new DirectorySearchResult
        {
            Principals = descriptors,
            ContinuationToken = page.ContinuationToken,
            Available = true,
        };
    }

    /// <inheritdoc />
    public async Task<DirectoryPrincipalDescriptor?> ResolveDirectoryPrincipalAsync(string principalId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(principalId);
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        // With no directory configured the resolve is unresolvable: a null result
        // (the same "not found" answer) rather than an error, matching the no-op
        // provider's own behaviour.
        if (!DirectoryAvailable)
        {
            return null;
        }

        var principal = await _identityDirectory.ResolveAsync(principalId, cancellationToken).ConfigureAwait(false);
        return principal is null ? null : ToDescriptor(principal);
    }

    /// <inheritdoc />
    public async Task<AccessModelDescriptor> GetAccessModelAsync(CancellationToken cancellationToken = default)
    {
        await AuthorizeAdminAsync(cancellationToken).ConfigureAwait(false);

        return new AccessModelDescriptor
        {
            AuthenticationMode = DetermineAuthenticationMode(),
            RulesEnforced = _gate is not NullLatticeAccessGate,
            DirectoryAvailable = DirectoryAvailable,
            DirectoryProviderId = _identityDirectory.ProviderId,
            // One explanation serves every subject picker (group members, rule
            // subjects, explain), which accept users and groups alike, so surface
            // the kind-neutral guidance; the seam stays kind-aware.
            DirectoryExplanation = _identityDirectory.DescribeEntry(null),
            // Locally-defined membership is inert when the cluster resolves groups
            // solely from the identity-provider token (TokenOnly merge mode).
            LocalMembershipEffective =
                _membershipOptions.CurrentValue.GroupMergeMode != SubjectGroupMergeMode.TokenOnly,
            AllTreesGrantsEnabled = _authOptions.CurrentValue.AllTreesGrantsEnabled,
            AccessAdministrationDelegationEnabled =
                _authOptions.CurrentValue.AccessAdministrationDelegationEnabled,
            // Read from the tenant rule layer seam the tenancy add-on activates when
            // its delegated access administration flag is on; the null default (no
            // tenancy, or the flag off) reads false. This package never references
            // tenancy.
            DelegatedTenantAccessAdministrationEnabled = tenantRuleLayer?.IsActive ?? false,
            // Mirrors ValidateDirectoryPrincipalAsync: validation runs only when a
            // real directory is active and the option requires it.
            DirectoryValidationRequired = DirectoryAvailable && _identityDirectoryOptions.CurrentValue.ValidationRequired,
        };
    }

    // ----- Internals -----

    /// <summary>
    /// Authorizes the ambient caller as an administrator through the same
    /// enforcement primitive the in-cluster data path uses. Throws
    /// <see cref="LatticeAuthorizationDeniedException"/> when the caller is not an
    /// administrator (an anonymous caller included). Short-circuits at zero cost
    /// when no real access gate is registered.
    /// </summary>
    // The authenticated caller recorded as the author of the history revision each
    // administrative write produces (#6394). Resolved server-side, never from the wire.
    private ValueTask<string?> ResolveAuthorAsync(CancellationToken cancellationToken) =>
        LatticeAuthorContext.ResolvePrincipalAsync(_membership, cancellationToken);

    private ValueTask AuthorizeAdminAsync(CancellationToken cancellationToken) =>
        AuthorizeAdminAsync(ReadRequest, cancellationToken);

    /// <summary>
    /// Authorizes the ambient caller as an administrator for the audited call
    /// <paramref name="audit"/>: a refusal is recorded to the admin audit trail before
    /// it is rethrown (#3638).
    /// </summary>
    private ValueTask AuthorizeAdminAsync(LatticeAdminAuditRequest audit, CancellationToken cancellationToken) =>
        LatticeAdminAudit.AuthorizeAsync(
            auditTrail,
            audit,
            ct => LatticeAccessGateEnforcement.EnforceWholeTreeAsync(
                _gate, _membership, AdminScopeTreeId, LatticeOperation.Admin, ct),
            cancellationToken);

    /// <summary>
    /// Removes a group record and reports whether this call removed it. The admin audit
    /// trail records a commit only on the store's own report; a replaced directory that
    /// cannot report claims no change, which the trail accepts only if nothing wrote the
    /// record, and otherwise records the call as indeterminate.
    /// </summary>
    private async Task<bool> RemoveGroupReportingAsync(string groupId, CancellationToken cancellationToken)
    {
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            if (_directory is LatticeMembershipDirectory reporting)
            {
                return await reporting.RemoveGroupReportingAsync(groupId, cancellationToken).ConfigureAwait(false);
            }

            await _directory.RemoveGroupAsync(groupId, cancellationToken).ConfigureAwait(false);
            return false;
        }
    }

    /// <summary>
    /// Removes a membership edge and reports whether this call removed it; see
    /// <see cref="RemoveGroupReportingAsync"/>.
    /// </summary>
    private async Task<bool> RemoveMemberReportingAsync(string groupId, string memberId, CancellationToken cancellationToken)
    {
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            if (_directory is LatticeMembershipDirectory reporting)
            {
                return await reporting.RemoveMemberReportingAsync(groupId, memberId, cancellationToken).ConfigureAwait(false);
            }

            await _directory.RemoveMemberAsync(groupId, memberId, cancellationToken).ConfigureAwait(false);
            return false;
        }
    }

    /// <summary>
    /// The admin audit request for a rule write or removal. The detail carries the
    /// rule's shape (effect, operations, scope kind), never its subject or key.
    /// </summary>
    private static LatticeAdminAuditRequest RuleRequest(
        LatticeAdminAuditAction action, string treeId, string ruleId, LatticeAuthorizationRule? rule) =>
        new(
            action,
            LatticeAdminAuditRequest.ClusterScope,
            LatticeAdminAuditTargetKind.Rule,
            PolicyAuditAnchors.RuleTarget(treeId, ruleId),
            PolicyAuditAnchors.Rule(treeId, ruleId),
            rule is null
                ? null
                : new Dictionary<string, string>(3, StringComparer.Ordinal)
                {
                    ["effect"] = rule.Effect.ToString(),
                    ["operations"] = rule.Operations.ToString(),
                    ["scopeKind"] = rule.Scope.Kind.ToString(),
                });

    /// <summary>
    /// Snapshots the cluster's opt-in authorization posture (the two tier flags)
    /// from the live options, for surfacing on the policy-introspection results so
    /// a caller can tell an in-force rule from an authored-but-inert one.
    /// </summary>
    private AuthPolicyPosture CurrentPosture()
    {
        var o = _authOptions.CurrentValue;
        return new AuthPolicyPosture
        {
            AllTreesGrantsEnabled = o.AllTreesGrantsEnabled,
            AccessAdministrationDelegationEnabled = o.AccessAdministrationDelegationEnabled,
        };
    }

    /// <summary>
    /// Resolves a named subject id into a <see cref="LatticeSubject"/> carrying
    /// its full transitively-expanded group closure. The directory read runs
    /// system-origin so it bypasses the gate exactly as the in-cluster subject
    /// resolver does.
    /// </summary>
    /// <remarks>
    /// A <see cref="LatticeSubjectSelectorKind.User"/> subject carries the groups
    /// it belongs to (its own id is not a group and is excluded). A
    /// <see cref="LatticeSubjectSelectorKind.Group"/> subject is evaluated as a
    /// principal that is a member of the named group: its closure is the group
    /// itself plus every ancestor group (via
    /// <see cref="ILatticeMembershipDirectory.ExpandGroupsAsync"/>), so a
    /// <c>group</c>-scoped rule targeting it (or a parent) matches exactly as it
    /// would for any real member.
    /// </remarks>
    private async ValueTask<LatticeSubject> ResolveNamedSubjectAsync(
        string subjectId,
        LatticeSubjectSelectorKind subjectKind,
        CancellationToken cancellationToken)
    {
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var groups = subjectKind == LatticeSubjectSelectorKind.Group
                ? await _directory.ExpandGroupsAsync(new[] { subjectId }, cancellationToken).ConfigureAwait(false)
                : await _directory.GroupsOfAsync(subjectId, cancellationToken).ConfigureAwait(false);
            return new LatticeSubject(subjectId, groups);
        }
    }

    private async Task<IReadOnlyList<LatticeAuthorizationRule>> CollectMatchedRulesAsync(
        LatticeSubject subject,
        LatticeOperation operation,
        LatticeScope scope,
        CancellationToken cancellationToken)
    {
        var matched = new List<LatticeAuthorizationRule>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var cap = _apiOptions.MaxExplanationRules;
        var groupSet = ToGroupSet(subject.GroupIds);

        // Scan the target tree's own rules first, then the cluster-wide "*" bucket
        // so a Tree:* wildcard rule that grants (or denies) the request is cited in
        // the explanation rather than silently omitted (issue #1339). The gate's
        // verdict is authoritative; this only assembles the human-facing rule list.
        await CollectFromTreeAsync(scope.TreeId, subject, operation, scope, groupSet, matched, seen, cap, cancellationToken)
            .ConfigureAwait(false);

        if (!string.Equals(scope.TreeId, LatticeScope.ClusterWideTreeId, StringComparison.Ordinal))
        {
            await CollectFromTreeAsync(
                LatticeScope.ClusterWideTreeId, subject, operation, scope, groupSet, matched, seen, cap, cancellationToken)
                .ConfigureAwait(false);
        }

        // A tenant-wide rule of the tree's owning tenant governs it through the tenant
        // layer, so it is cited too. Its scope is the tenant-wide sentinel tree, which
        // overlaps every key of the explained tree, so it is matched as a tree rule.
        if (TryGetTenantWideTreeId(scope.TreeId, out var tenantWideTreeId))
        {
            await CollectFromTreeAsync(
                tenantWideTreeId, subject, operation, scope, groupSet, matched, seen, cap, cancellationToken)
                .ConfigureAwait(false);
        }

        matched.Sort(CompareRuleCatalogOrder);
        return matched;
    }

    /// <summary>
    /// Appends every rule stored under <paramref name="treeId"/> that governs the
    /// explain request (operation, subject, and scope overlap) to
    /// <paramref name="matched"/>, deduplicating by the composite catalog key
    /// (tree id plus rule id) and honouring the explanation cap. Used to fold both
    /// the target tree's exact rules and the cluster-wide "*" wildcard bucket into
    /// a single citation list. Keying dedup on the composite key rather than the
    /// rule id alone keeps a target-tree rule and a cluster-wide rule that happen
    /// to share a rule id as two distinct citations, since a rule id is only unique
    /// within its own tree.
    /// </summary>
    private async Task CollectFromTreeAsync(
        string treeId,
        LatticeSubject subject,
        LatticeOperation operation,
        LatticeScope scope,
        HashSet<string> groupSet,
        List<LatticeAuthorizationRule> matched,
        HashSet<string> seen,
        int cap,
        CancellationToken cancellationToken)
    {
        // ListRulesForTreeAsync scans the policy tree system-origin internally.
        await foreach (var rule in _store.ListRulesForTreeAsync(treeId, cancellationToken).ConfigureAwait(false))
        {
            if (matched.Count >= cap)
            {
                break;
            }

            if ((rule.Operations & operation) == 0)
            {
                continue;
            }

            if (!rule.Subject.Matches(subject.SubjectId, groupSet))
            {
                continue;
            }

            // A templated rule is cited when any scope it resolves to for this
            // subject overlaps the explained scope.
            if (!AnyScopeOverlaps(ScopeTemplate.ResolveFor(rule, subject), scope))
            {
                continue;
            }

            if (!seen.Add(RuleCatalogKey(rule)))
            {
                continue;
            }

            matched.Add(rule);
        }
    }

    private static (string? Key, string? RangeStart, string? RangeEnd) TranslateScope(LatticeScope scope) =>
        scope.Kind switch
        {
            LatticeScopeKind.Key => (scope.KeyOrPrefix, (string?)null, (string?)null),
            LatticeScopeKind.Prefix => ((string?)null, scope.KeyOrPrefix, PrefixUpperBound(scope.KeyOrPrefix!)),
            _ => ((string?)null, (string?)null, (string?)null),
        };

    /// <summary>
    /// Materializes a subject's group closure into an ordinal <see cref="HashSet{T}"/>
    /// once per introspection call so the per-rule group-membership test is an
    /// O(1) lookup rather than a linear scan with a boxed enumerator per rule.
    /// </summary>
    private static HashSet<string> ToGroupSet(IReadOnlyCollection<string> groupIds) =>
        new(groupIds, StringComparer.Ordinal);

    private static bool AnyScopeOverlaps(IReadOnlyList<LatticeScope> ruleScopes, LatticeScope target)
    {
        foreach (var ruleScope in ruleScopes)
        {
            if (ScopeOverlaps(ruleScope, target))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// <see langword="true"/> when a rule scope and an explain-target scope over
    /// the same tree can govern a common key. Advisory containment used only to
    /// surface debugging detail; the authoritative verdict is the gate's.
    /// </summary>
    private static bool ScopeOverlaps(LatticeScope rule, LatticeScope target) =>
        rule.Kind switch
        {
            LatticeScopeKind.Tree => true,
            LatticeScopeKind.Key => target.Kind switch
            {
                LatticeScopeKind.Tree => true,
                LatticeScopeKind.Key => string.Equals(rule.KeyOrPrefix, target.KeyOrPrefix, StringComparison.Ordinal),
                LatticeScopeKind.Prefix => rule.KeyOrPrefix!.StartsWith(target.KeyOrPrefix!, StringComparison.Ordinal),
                _ => false,
            },
            LatticeScopeKind.Prefix => target.Kind switch
            {
                LatticeScopeKind.Tree => true,
                LatticeScopeKind.Key => target.KeyOrPrefix!.StartsWith(rule.KeyOrPrefix!, StringComparison.Ordinal),
                LatticeScopeKind.Prefix =>
                    target.KeyOrPrefix!.StartsWith(rule.KeyOrPrefix!, StringComparison.Ordinal)
                    || rule.KeyOrPrefix!.StartsWith(target.KeyOrPrefix!, StringComparison.Ordinal),
                _ => false,
            },
            _ => false,
        };

    /// <summary>
    /// Reads one page from an ascending, id-ordered source: skips every element at
    /// or before <paramref name="token"/>, collects up to <paramref name="size"/>
    /// elements, and sets the continuation token to the last collected element's
    /// key when at least one further element remains.
    /// </summary>
    private static async Task<(List<T> Page, string? Next)> PageAsync<T>(
        IAsyncEnumerable<T> source,
        string? token,
        int size,
        Func<T, string> keyOf,
        CancellationToken cancellationToken,
        Func<T, bool>? include = null)
    {
        var page = new List<T>(Math.Min(size, 32));
        string? next = null;

        await foreach (var item in source.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (token is not null && string.CompareOrdinal(keyOf(item), token) <= 0)
            {
                continue;
            }

            if (include is not null && !include(item))
            {
                continue;
            }

            if (page.Count == size)
            {
                // A further element beyond this page exists: resume after the last
                // element we included.
                next = keyOf(page[^1]);
                break;
            }

            page.Add(item);
        }

        return (page, next);
    }

    private static string RuleCatalogKey(LatticeAuthorizationRule rule) =>
        string.Concat(rule.Scope.TreeId, RuleKeySeparator, rule.RuleId);

    private static int CompareRuleCatalogOrder(LatticeAuthorizationRule a, LatticeAuthorizationRule b)
    {
        var byTree = string.CompareOrdinal(a.Scope.TreeId, b.Scope.TreeId);
        return byTree != 0 ? byTree : string.CompareOrdinal(a.RuleId, b.RuleId);
    }

    /// <summary>
    /// The exclusive upper bound of every key sharing <paramref name="prefix"/>,
    /// used to translate a prefix scope into the half-open <c>[prefix, bound)</c>
    /// range handed to the access gate. Delegates to the shared
    /// <see cref="LatticeKeyRange.PrefixUpperBound(string)"/> so the rollover-safe
    /// algorithm has a single definition; returns <see langword="null"/> when the
    /// range is unbounded above.
    /// </summary>
    internal static string? PrefixUpperBound(string prefix) =>
        LatticeKeyRange.PrefixUpperBound(prefix);

    private static IReadOnlyList<string> Sorted(IReadOnlyCollection<string> values)
    {
        var list = new List<string>(values);
        list.Sort(OrdinalStringOrder.Comparison);
        return list;
    }

    private static AuthGroup ToAuthGroup(MembershipGroup group) =>
        new() { GroupId = group.GroupId, DisplayName = group.DisplayName };

    /// <summary>
    /// <see langword="true"/> when <paramref name="id"/> is in the namespace reserved
    /// to the tenant tier (it starts with <see cref="LatticeTenantTrees.SegmentPrefix"/>),
    /// whether or not it is a well-formed <see cref="LatticeTenantGroupId"/>.
    /// Allocation-free.
    /// </summary>
    /// <param name="id">The group or member id.</param>
    /// <returns><see langword="true"/> for a tenant-tier id.</returns>
    internal static bool IsTenantTierGroupId(string id) =>
        id.StartsWith(LatticeTenantTrees.SegmentPrefix, StringComparison.Ordinal);

    private static DirectoryPrincipalDescriptor ToDescriptor(DirectoryPrincipal principal) =>
        new()
        {
            Id = principal.Id,
            DisplayName = principal.DisplayName,
            Kind = principal.Kind,
            Claims = principal.Claims,
        };

    /// <summary>
    /// <see langword="true"/> when a real, searchable identity directory is
    /// configured; <see langword="false"/> when the default no-op
    /// <see cref="NullIdentityDirectory"/> is in force (ids are accepted without
    /// validation).
    /// </summary>
    private bool DirectoryAvailable => _identityDirectory is not NullIdentityDirectory;

    /// <summary>
    /// Enforces the fail-closed identity-directory validation contract on a
    /// membership-reference create path. When
    /// <see cref="LatticeIdentityDirectoryOptions.ValidationRequired"/> is set and a
    /// real provider is active (<see cref="DirectoryAvailable"/>), the supplied
    /// <paramref name="principalId"/> is resolved through
    /// <see cref="ILatticeIdentityDirectory.ResolveAsync"/> and the create is
    /// rejected when it resolves to nothing or to a principal whose
    /// <see cref="DirectoryPrincipal.Kind"/> does not match
    /// <paramref name="expectedKind"/>. Validation is skipped entirely when
    /// validation is not required or when the no-op
    /// <see cref="NullIdentityDirectory"/> is in force, matching the documented
    /// contract. Runs outside the system-origin write scope: the identity source is
    /// a separate seam from the membership tree, mirroring
    /// <see cref="ResolveDirectoryPrincipalAsync"/>.
    /// </summary>
    /// <param name="principalId">The candidate principal id being referenced.</param>
    /// <param name="expectedKind">The kind the id must resolve to.</param>
    /// <param name="paramName">The offending create-path parameter name for the rejection.</param>
    /// <param name="cancellationToken">Cancels the resolve.</param>
    /// <exception cref="LatticeDirectoryValidationException">
    /// The id does not resolve, or resolves to the wrong <see cref="DirectoryPrincipalKind"/>.
    /// </exception>
    private async Task ValidateDirectoryPrincipalAsync(
        string principalId,
        DirectoryPrincipalKind expectedKind,
        string paramName,
        CancellationToken cancellationToken)
    {
        if (!DirectoryAvailable || !_identityDirectoryOptions.CurrentValue.ValidationRequired)
        {
            return;
        }

        var principal = await _identityDirectory.ResolveAsync(principalId, cancellationToken).ConfigureAwait(false);
        if (principal is null)
        {
            throw LatticeDirectoryValidationException.Unresolved(principalId, expectedKind, paramName);
        }

        if (principal.Kind != expectedKind)
        {
            throw LatticeDirectoryValidationException.KindMismatch(principalId, expectedKind, principal.Kind, paramName);
        }
    }

    /// <summary>
    /// Maps a local <see cref="MembershipMemberKind"/> to the upstream-directory
    /// <see cref="DirectoryPrincipalKind"/> that a member reference of that kind
    /// must resolve to.
    /// </summary>
    private static DirectoryPrincipalKind ToDirectoryPrincipalKind(MembershipMemberKind memberKind) =>
        memberKind == MembershipMemberKind.Group ? DirectoryPrincipalKind.Group : DirectoryPrincipalKind.User;

    /// <summary>
    /// Best-effort authentication mode from the silo's registered credential
    /// authenticators: any real authenticator beyond the anonymous fallback means
    /// the silo can authenticate a caller from claims; only the anonymous
    /// fallback means no caller is ever authenticated; no authenticator at all is
    /// indeterminate. A transport-specific authorizer (for example the flat-Basic
    /// authorizer at the gRPC state layer) is not registered here and so is not
    /// visible - <see cref="AccessAuthenticationMode.Basic"/> is left to the
    /// transport capability probe layered above this facade.
    /// </summary>
    private AccessAuthenticationMode DetermineAuthenticationMode()
    {
        var hasAnyAuthenticator = false;
        foreach (var authenticator in _authenticators)
        {
            hasAnyAuthenticator = true;
            if (authenticator is not AnonymousCredentialAuthenticator)
            {
                return AccessAuthenticationMode.Claims;
            }
        }

        return hasAnyAuthenticator ? AccessAuthenticationMode.Anonymous : AccessAuthenticationMode.Unknown;
    }
}
