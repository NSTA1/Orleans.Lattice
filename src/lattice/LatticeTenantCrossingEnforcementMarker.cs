namespace Orleans.Lattice;

/// <summary>
/// Sentinel service registered by the tenancy layer (<c>AddLatticeTenancy</c>)
/// alongside the active tenant gate enforcer. Its presence is the positive signal
/// that the registered access gate composes tenant isolation on top of its policy
/// decision, and therefore that a user-origin mutation crossing into another
/// tenant's <c>t/{tenant}/</c> tree is decided by that tenant's delegated grants
/// (issue #6386).
/// </summary>
/// <remarks>
/// The reserved-namespace guards (<c>LatticeGrain</c>'s user-origin guard and the
/// tree-administration facade's reserved-id guard) admit a cross-tenant crossing
/// to the access gate only when this marker is registered. Without it - tenancy
/// off, or an auth-only cluster whose tenant enforcer is the inert null default -
/// nothing downstream would refuse the crossing, so the guards deny it outright
/// instead of falling through. Keying on a marker rather than on "an active
/// tenant is set" keeps a caller-supplied assertion from ever being what opens
/// the gate.
/// </remarks>
internal sealed class LatticeTenantCrossingEnforcementMarker
{
}
