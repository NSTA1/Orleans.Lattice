namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// Transport-agnostic <b>per-tenant region-residency</b> control facade: one
/// coherent, discoverable, fail-closed surface for the three region-residency
/// operations - an operator authorizing a tenant's allowed region set, a tenant
/// admin setting the tenant's residency within that allowed set, and reading a
/// tenant's per-region status. It is a sibling of
/// <see cref="ILatticeTenantAdmin"/>, added append-only alongside it so the tenant
/// lifecycle surface is unchanged. Every transport binding (gRPC, MCP) is a thin
/// adapter over this single surface.
/// </summary>
/// <remarks>
/// <para>
/// <b>Two-tier, fail-closed authorization.</b> Authorizing the allowed region set
/// is an <i>operator</i> action, authorized as cluster-wide
/// <see cref="Orleans.Lattice.LatticeOperation.Admin"/> on the reserved auth policy
/// tree, which the auth gate's control-plane isolation grants only to a platform
/// operator and denies to every other caller <b>regardless of the data-plane
/// default effect</b>. Setting residency and reading status are <i>tenant-admin</i>
/// actions, authorized when the caller is that operator <b>or</b> a live admin
/// subject on the tenant record. Both tiers are independent of the data-plane
/// <c>DefaultEffect</c>, so an unmatched request always resolves to deny.
/// </para>
/// <para>
/// <b>Invariants.</b> Residency is always a subset of the allowed set; the last
/// resident region can never be removed (an unbypassable guard); the residency set
/// is runtime-mutable. Replication of a tenant's data is scoped to its resident
/// regions, while tenant definitions still converge everywhere.
/// </para>
/// </remarks>
public interface ILatticeTenantRegionAdmin
{
    /// <summary>
    /// Authorizes a tenant's allowed region set (an <b>operator</b> action). Sets
    /// the allowed set to exactly <paramref name="allowedRegions"/>: regions not
    /// currently allowed are authorized, and currently-allowed regions absent from
    /// the set are revoked. Revoking a region the tenant is still resident in is
    /// refused fail-closed (residency must stay a subset of the allowed set).
    /// </summary>
    /// <param name="tenantId">The tenant id. Must be a valid, non-empty tenant id.</param>
    /// <param name="allowedRegions">The complete desired allowed region set. Must not be <c>null</c>; each id must be non-empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The authorization result with the resulting allowed region ids.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is invalid, or an entry of <paramref name="allowedRegions"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="allowedRegions"/> is <c>null</c>.</exception>
    /// <exception cref="TenantNotFoundException">No tenant with that id is registered.</exception>
    /// <exception cref="TenantRegionNotAllowedException">A revoked region is still resident.</exception>
    /// <exception cref="Orleans.Lattice.LatticeAuthorizationDeniedException">The caller is not a platform operator.</exception>
    Task<TenantRegionAuthorizationResult> AuthorizeAllowedRegionsAsync(
        string tenantId, IReadOnlyCollection<string> allowedRegions, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets a tenant's residency set within its allowed regions (a <b>tenant-admin</b>
    /// action). Regions newly in the set begin adding (transition to
    /// <see cref="TenantRegionLifecycleStatus.Provisioning"/>); currently-resident
    /// regions absent from the set begin removing (transition to
    /// <see cref="TenantRegionLifecycleStatus.Draining"/>). Every region in the set
    /// must be allowed, and the change may never remove the last resident region -
    /// both are enforced fail-closed.
    /// </summary>
    /// <remarks>
    /// The last-resident-region guard is enforced twice: before the write, and
    /// again on the registry's committed CRDT join. The second check is what
    /// holds the invariant when two callers concurrently remove <i>different</i>
    /// regions - each passes the pre-write check, and the removals tombstone
    /// disjoint keys, so the join would otherwise keep both and empty residency.
    /// A call refused by the post-merge check first repairs the regions it
    /// removed (restoring their prior status at a strictly later stamp) and
    /// leaves the other caller's removal standing, so the operation is refused
    /// as a whole and the tenant keeps at least one resident region.
    /// <para>
    /// <b>What happens after this call.</b> A dropped region completes its drain
    /// on its own (<see cref="TenantRegionLifecycleStatus.Draining"/>, then
    /// <see cref="TenantRegionLifecycleStatus.Offline"/>, then
    /// <see cref="TenantRegionLifecycleStatus.Removed"/>) on the silos of that
    /// region. An added region advances automatically from Provisioning to
    /// Backfilling and then to Online only after all configured tenant trees have
    /// completed receiver bootstrap. Until Online it refuses client serving even
    /// though inbound replication is admitted to fill the replica.
    /// <see cref="GetTenantRegionStatusAsync"/> reports progress. A platform
    /// operator may use <see cref="AdvanceRegionAsync"/> to override a step after
    /// explicitly acknowledging that data is already present in the region.
    /// </para>
    /// </remarks>
    /// <param name="tenantId">The tenant id. Must be a valid, non-empty tenant id.</param>
    /// <param name="residencyRegions">The complete desired residency set. Must not be <c>null</c>; each id must be non-empty; must not be empty (a tenant must stay resident somewhere).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The residency-change result with the added, removed, and resulting regions.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is invalid, or an entry of <paramref name="residencyRegions"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="residencyRegions"/> is <c>null</c>.</exception>
    /// <exception cref="TenantNotFoundException">No tenant with that id is registered.</exception>
    /// <exception cref="TenantRegionNotAllowedException">A requested residency region is not in the allowed set.</exception>
    /// <exception cref="TenantLastRegionException">The change would remove the last resident region, either as submitted or once merged with a concurrent removal.</exception>
    /// <exception cref="TenantDrainStrandsTreesException">The change would drain a resident region while the tenant owns trees that are not enrolled for replication. Use the <see cref="SetResidencyAsync(string, IReadOnlyCollection{string}, bool, CancellationToken)"/> overload to drain knowingly.</exception>
    /// <exception cref="Orleans.Lattice.LatticeAuthorizationDeniedException">The caller is neither a platform operator nor a tenant admin.</exception>
    Task<TenantResidencyChangeResult> SetResidencyAsync(
        string tenantId, IReadOnlyCollection<string> residencyRegions, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets a tenant's residency set exactly as
    /// <see cref="SetResidencyAsync(string, IReadOnlyCollection{string}, CancellationToken)"/>
    /// does, with an explicit choice about stranding trees that are not enrolled
    /// for replication.
    /// </summary>
    /// <remarks>
    /// A region added to residency is filled only by replication backfill, which
    /// copies only enrolled trees. Draining a resident region while the tenant owns
    /// an unenrolled tree therefore leaves that tree with no resident region
    /// serving it once every region holding it has drained. By default such a
    /// drain is refused with <see cref="TenantDrainStrandsTreesException"/>, which
    /// names the trees; the check runs before anything is written and again on the
    /// committed record, so a tree created concurrently is also caught. Passing
    /// <paramref name="allowStrandingUnenrolledTrees"/> as <c>true</c> is the
    /// operator's explicit acknowledgement that those trees will stop being served,
    /// and lets the drain proceed. The override never bypasses the
    /// last-resident-region guard. An implementation that does not support the
    /// override refuses it with <see cref="NotSupportedException"/> rather than
    /// silently ignoring it.
    /// </remarks>
    /// <param name="tenantId">The tenant id. Must be a valid, non-empty tenant id.</param>
    /// <param name="residencyRegions">The complete desired residency set. Must not be <c>null</c>; each id must be non-empty; must not be empty.</param>
    /// <param name="allowStrandingUnenrolledTrees"><c>true</c> to drain even though unenrolled tenant trees will be stranded; <c>false</c> (the default behaviour) to refuse such a drain.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The residency-change result with the added, removed, and resulting regions.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is invalid, or an entry of <paramref name="residencyRegions"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="residencyRegions"/> is <c>null</c>.</exception>
    /// <exception cref="TenantNotFoundException">No tenant with that id is registered.</exception>
    /// <exception cref="TenantRegionNotAllowedException">A requested residency region is not in the allowed set.</exception>
    /// <exception cref="TenantLastRegionException">The change would remove the last resident region.</exception>
    /// <exception cref="TenantDrainStrandsTreesException"><paramref name="allowStrandingUnenrolledTrees"/> is <c>false</c> and the change would strand unenrolled tenant trees.</exception>
    /// <exception cref="NotSupportedException"><paramref name="allowStrandingUnenrolledTrees"/> is <c>true</c> and the implementation does not support the override.</exception>
    /// <exception cref="Orleans.Lattice.LatticeAuthorizationDeniedException">The caller is neither a platform operator nor a tenant admin.</exception>
    Task<TenantResidencyChangeResult> SetResidencyAsync(
        string tenantId,
        IReadOnlyCollection<string> residencyRegions,
        bool allowStrandingUnenrolledTrees,
        CancellationToken cancellationToken = default)
        => allowStrandingUnenrolledTrees
            ? throw new NotSupportedException(
                "This tenant region-admin implementation does not support draining with allowStrandingUnenrolledTrees.")
            : SetResidencyAsync(tenantId, residencyRegions, cancellationToken);

    /// <summary>
    /// Reads a tenant's per-region residency status (a <b>tenant-admin</b> action):
    /// one row per region that is either allowed or carries a non-<c>None</c>
    /// status, ordered by region id. The local region's <see
    /// cref="TenantRegionStatusDescriptor.BackfillProgress"/> reports per-tree
    /// bootstrap state and a visible stall reason while that region is
    /// <see cref="TenantRegionLifecycleStatus.Backfilling"/>.
    /// </summary>
    /// <param name="tenantId">The tenant id. Must be a valid, non-empty tenant id.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The per-region status report.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c>, empty, or not a valid tenant id.</exception>
    /// <exception cref="TenantNotFoundException">No tenant with that id is registered.</exception>
    /// <exception cref="Orleans.Lattice.LatticeAuthorizationDeniedException">The caller is neither a platform operator nor a tenant admin.</exception>
    Task<TenantRegionStatusReport> GetTenantRegionStatusAsync(
        string tenantId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Advances one legal step of a tenant region's add lifecycle. This is a
    /// platform-operator override for deployments that have independently placed
    /// the tenant's data in the region; the caller must explicitly acknowledge
    /// that data is already present. Normal deployments should allow automatic
    /// replication backfill to complete instead.
    /// </summary>
    /// <param name="tenantId">The tenant id. Must be a valid, non-empty tenant id.</param>
    /// <param name="regionId">The region to advance. Must not be null or empty.</param>
    /// <param name="acknowledgeDataInPlace">Must be true to acknowledge that the tenant data is already present.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated per-region status report.</returns>
    /// <exception cref="ArgumentException">An id is invalid, or data-in-place acknowledgement is false.</exception>
    /// <exception cref="TenantNotFoundException">No tenant with that id is registered.</exception>
    /// <exception cref="Orleans.Lattice.LatticeAuthorizationDeniedException">The caller is not a platform operator.</exception>
    Task<TenantRegionStatusReport> AdvanceRegionAsync(
        string tenantId, string regionId, bool acknowledgeDataInPlace, CancellationToken cancellationToken = default);
}
