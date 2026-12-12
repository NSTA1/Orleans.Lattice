using Microsoft.Extensions.DependencyInjection.Extensions;
using Orleans.Lattice.Replication;

namespace Orleans.Lattice.Explorer.EndToEnd.Hosts.Silo;

/// <summary>
/// A fault seam (T6, #5399): holds one tenant's receiver bootstrap on this silo, as a slow or
/// unreachable source would, so the tenant's backfill into this region stays Running with its
/// stall shown and a journey can override it.
/// </summary>
/// <remarks>
/// While a tenant is held, the silo's <see cref="ILatticeBootstrapCoordinator"/> reports every
/// tree under the tenant's prefix as <see cref="LatticeBootstrapState.Idle"/> and does not start
/// a bootstrap of it, so the backfill step never sees the trees reach
/// <see cref="LatticeBootstrapState.LiveIncremental"/>. Trees of other tenants and non-tenant trees
/// pass through untouched. A hold lapses on its own after the duration it was given, so a harness
/// that never releases it cannot wedge the rest of the run.
/// </remarks>
internal sealed class JourneyTenantBackfillHold
{
    /// <summary>The longest hold the harness may arm.</summary>
    public static readonly TimeSpan MaximumHold = TimeSpan.FromMinutes(15);

    private readonly Lock _gate = new();
    private readonly Dictionary<string, DateTimeOffset> _held = new(StringComparer.Ordinal);

    /// <summary>
    /// Registers the hold and decorates the silo's registered <see cref="ILatticeBootstrapCoordinator"/>
    /// with it. Call after replication is registered.
    /// </summary>
    /// <param name="services">The silo's services.</param>
    public static void Decorate(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        var registered = services.LastOrDefault(descriptor => descriptor.ServiceType == typeof(ILatticeBootstrapCoordinator))
            ?? throw new InvalidOperationException("No ILatticeBootstrapCoordinator is registered to hold.");
        services.AddSingleton<JourneyTenantBackfillHold>();
        services.Replace(ServiceDescriptor.Singleton<ILatticeBootstrapCoordinator>(provider => new HeldBootstrapCoordinator(
            Resolve(registered, provider),
            provider.GetRequiredService<JourneyTenantBackfillHold>())));
    }

    /// <summary>Holds <paramref name="tenant"/>'s bootstrap from now on, for at most <paramref name="lapse"/>.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="lapse">How long the hold lasts unless released first.</param>
    /// <returns>When the hold lapses.</returns>
    public DateTimeOffset Hold(TenantId tenant, TimeSpan lapse)
    {
        var until = DateTimeOffset.UtcNow + lapse;
        lock (_gate)
        {
            _held[LatticeTenantTrees.ComposePrefix(tenant)] = until;
        }

        return until;
    }

    /// <summary>Releases <paramref name="tenant"/>'s hold.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <returns>Whether a hold was armed.</returns>
    public bool Release(TenantId tenant)
    {
        lock (_gate)
        {
            return _held.Remove(LatticeTenantTrees.ComposePrefix(tenant));
        }
    }

    /// <summary>Whether <paramref name="treeName"/> belongs to a tenant held now.</summary>
    /// <param name="treeName">The tree id, as the bootstrap coordinator sees it.</param>
    public bool IsHeld(string treeName)
    {
        var now = DateTimeOffset.UtcNow;
        lock (_gate)
        {
            foreach (var (prefix, until) in _held)
            {
                if (until > now && treeName.StartsWith(prefix, StringComparison.Ordinal))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static ILatticeBootstrapCoordinator Resolve(ServiceDescriptor descriptor, IServiceProvider provider) =>
        (ILatticeBootstrapCoordinator)(descriptor.ImplementationInstance
            ?? descriptor.ImplementationFactory?.Invoke(provider)
            ?? ActivatorUtilities.CreateInstance(provider, descriptor.ImplementationType
                ?? throw new InvalidOperationException("The registered ILatticeBootstrapCoordinator has no implementation.")));

    private sealed class HeldBootstrapCoordinator(ILatticeBootstrapCoordinator inner, JourneyTenantBackfillHold hold)
        : ILatticeBootstrapCoordinator
    {
        public Task<LatticeBootstrapState> GetStateAsync(string treeName, CancellationToken cancellationToken = default) =>
            hold.IsHeld(treeName)
                ? Task.FromResult(LatticeBootstrapState.Idle)
                : inner.GetStateAsync(treeName, cancellationToken);

        public Task<BootstrapCoordinatorStatus> GetStatusAsync(string treeName, CancellationToken cancellationToken = default) =>
            hold.IsHeld(treeName)
                ? Task.FromResult(new BootstrapCoordinatorStatus(LatticeBootstrapState.Idle, null))
                : inner.GetStatusAsync(treeName, cancellationToken);

        public Task BootstrapAsync(string treeName, string sourceClusterId, CancellationToken cancellationToken = default) =>
            hold.IsHeld(treeName)
                ? Task.CompletedTask
                : inner.BootstrapAsync(treeName, sourceClusterId, cancellationToken);
    }
}
