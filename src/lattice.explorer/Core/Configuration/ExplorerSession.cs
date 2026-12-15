using Orleans.Lattice.Explorer.Core.Connection;

namespace Orleans.Lattice.Explorer.Core.Configuration;

/// <summary>
/// The default <see cref="IExplorerSession"/>. Owns the load-then-connect
/// startup flow and the apply-then-reconfigure path used by the configuration
/// window.
/// </summary>
public sealed class ExplorerSession : IExplorerSession
{
    private readonly IExplorerConfigStore _store;
    private readonly IExplorerConfigurationSeed? _seed;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private bool _initialized;

    /// <summary>Creates a session over the config store and shared connection.</summary>
    /// <param name="store">The persisted configuration store.</param>
    /// <param name="connection">The shared state-API connection.</param>
    /// <param name="seed">
    /// Optional launcher-friendly first-run seed. When the store has no
    /// persisted configuration, the seed supplies the endpoint to connect to
    /// (it never persists and never carries a credential). Resolved from DI when
    /// registered; <see langword="null"/> otherwise.
    /// </param>
    public ExplorerSession(
        IExplorerConfigStore store,
        ILatticeStateConnection connection,
        IExplorerConfigurationSeed? seed = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(connection);
        _store = store;
        _seed = seed;
        Connection = connection;
    }

    /// <inheritdoc />
    public ILatticeStateConnection Connection { get; }

    /// <inheritdoc />
    public bool IsConfigured { get; private set; }

    /// <inheritdoc />
    public ExplorerConfiguration? Current { get; private set; }

    /// <inheritdoc />
    public event Action? ConfigurationChanged;

    /// <inheritdoc />
    public async Task<bool> InitializeAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initialized)
            {
                return IsConfigured;
            }

            var configuration = await _store.LoadAsync(cancellationToken).ConfigureAwait(false);

            // No persisted configuration yet: fall back to the launcher-friendly
            // first-run seed (an endpoint passed via environment variable). The
            // seed is connected to in memory only - it is never written back to
            // the store, and it never carries a credential.
            configuration ??= _seed?.TrySeed();

            if (configuration is not null &&
                TransportSecurityPolicy.TryValidateEndpoint(configuration.Endpoint, configuration.TransportMode, out _))
            {
                // Expose the configuration before driving the connection so an
                // observer reacting to the connection reaching Connected (for
                // example the area capability probe) sees a populated Current
                // rather than racing its assignment. ConfigureAsync degrades to a
                // faulted status instead of throwing when the endpoint is
                // unreachable, so setting Current first cannot leave a stale value.
                Current = configuration;
                IsConfigured = true;

                // Start connecting without waiting for the endpoint's first
                // answer: loading the configuration must not stall on a busy
                // cluster (#6594); the outcome lands on Connection.Status.
                ConnectionStart.Detach(Connection.ConfigureAsync(configuration.ToConnectionSettings(), cancellationToken));
            }

            _initialized = true;
            return IsConfigured;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <inheritdoc />
    public async Task ApplyAsync(ExplorerConfiguration configuration, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        if (!TransportSecurityPolicy.TryValidateEndpoint(configuration.Endpoint, configuration.TransportMode, out var error))
        {
            throw new ArgumentException(error, nameof(configuration));
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await _store.SaveAsync(configuration, cancellationToken).ConfigureAwait(false);
            // Expose the configuration before reconfiguring the connection (see
            // InitializeAsync) so connection-status observers see Current set.
            Current = configuration;
            IsConfigured = true;
            await Connection.ConfigureAsync(configuration.ToConnectionSettings(), cancellationToken).ConfigureAwait(false);
            _initialized = true;
        }
        finally
        {
            _gate.Release();
        }

        ConfigurationChanged?.Invoke();
    }
}
