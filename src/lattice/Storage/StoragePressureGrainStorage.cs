using System.Diagnostics;
using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice;

/// <summary>
/// Times every call to the Lattice grain-state provider - the grain storage
/// registered under <see cref="LatticeOptions.StorageProviderName"/> - and
/// records it as a <see cref="StorageCallKind.Request"/> against the
/// provider's storage target (epic #6907, item #6909).
/// <para>
/// <b>Why a decorator.</b> The grain-state provider is host-owned: its storage
/// client carries no Lattice pipeline policy, so this is the only seam at which
/// a slow, stalled or failing grain-state call can be attributed. Every call is
/// forwarded unchanged and its outcome, exception included, reaches the caller
/// exactly as the provider produced it; the decorator only observes.
/// </para>
/// <para>
/// <b>What counts as a failure.</b> A call that faulted, other than an ETag
/// conflict (<see cref="InconsistentStateException"/>), which is optimistic
/// concurrency doing its job rather than storage failing.
/// </para>
/// <para>
/// <b>What it forwards.</b> Orleans registers a provider's silo lifecycle
/// participant by casting the keyed <see cref="IGrainStorage"/> it resolves, so
/// the decorator forwards <see cref="ILifecycleParticipant{TLifecycleObservable}"/>,
/// or the provider would never initialise. It also forwards
/// <see cref="IStorageAccountIdentity"/>, so
/// <see cref="StorageTargetResolver.GrainStateTarget"/> names the same target
/// through the decorator, and <see cref="IRestExceptionDecoder"/>, which Orleans
/// reads to log a provider's error code.
/// </para>
/// <para>
/// One visible side effect: Orleans tags its own storage instruments and names
/// the storage logger by the resolved provider's type, so those read this
/// decorator's type name for the Lattice store.
/// </para>
/// </summary>
internal sealed class StoragePressureGrainStorage
    : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>, IStorageAccountIdentity, IRestExceptionDecoder
{
    private readonly IGrainStorage _inner;
    private readonly StoragePressureTally _pressure;

    /// <summary>Wraps <paramref name="inner"/>.</summary>
    /// <param name="inner">The grain storage provider to forward to.</param>
    internal StoragePressureGrainStorage(IGrainStorage inner)
    {
        ArgumentNullException.ThrowIfNull(inner);
        _inner = inner;
        _pressure = StoragePressureRecorder.For(StorageTargetResolver.IdentifyGrainStorage(inner))!;
    }

    /// <summary>The wrapped provider.</summary>
    internal IGrainStorage Inner => _inner;

    /// <summary>The tallies every call is recorded against.</summary>
    internal StoragePressureTally Pressure => _pressure;

    /// <inheritdoc />
    string? IStorageAccountIdentity.StorageAccountIdentity => (_inner as IStorageAccountIdentity)?.StorageAccountIdentity;

    /// <inheritdoc />
    public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
    {
        var started = Stopwatch.GetTimestamp();
        return Observe(_inner.ReadStateAsync(stateName, grainId, grainState), started);
    }

    /// <inheritdoc />
    public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
    {
        var started = Stopwatch.GetTimestamp();
        return Observe(_inner.WriteStateAsync(stateName, grainId, grainState), started);
    }

    /// <inheritdoc />
    public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
    {
        var started = Stopwatch.GetTimestamp();
        return Observe(_inner.ClearStateAsync(stateName, grainId, grainState), started);
    }

    /// <inheritdoc />
    public void Participate(ISiloLifecycle lifecycle)
    {
        if (_inner is ILifecycleParticipant<ISiloLifecycle> participant)
        {
            participant.Participate(lifecycle);
        }
    }

    /// <inheritdoc />
    public bool DecodeException(Exception exception, out HttpStatusCode httpStatusCode, out string restStatus, bool getExtendedErrors = false)
    {
        if (_inner is IRestExceptionDecoder decoder)
        {
            return decoder.DecodeException(exception, out httpStatusCode, out restStatus, getExtendedErrors);
        }

        httpStatusCode = default;
        restStatus = string.Empty;
        return false;
    }

    /// <summary>
    /// Wraps the keyed <see cref="IGrainStorage"/> registered last under
    /// <see cref="LatticeOptions.StorageProviderName"/> in
    /// <paramref name="services"/>, in place, so it resolves through this
    /// decorator. Does nothing when no provider is registered there yet or the
    /// registration is already decorated, so a repeated <c>AddLattice</c> call
    /// does not stack decorators.
    /// </summary>
    /// <param name="services">The silo's service collection.</param>
    /// <returns><see langword="true"/> when a registration was decorated.</returns>
    internal static bool Decorate(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        var registered = services.LastOrDefault(static d =>
            d.IsKeyedService
            && d.ServiceType == typeof(IGrainStorage)
            && Equals(d.ServiceKey, LatticeOptions.StorageProviderName));
        if (registered is null || registered.KeyedImplementationFactory?.Target is Registration)
        {
            return false;
        }

        var registration = new Registration(registered);
        services[services.IndexOf(registered)] = new ServiceDescriptor(
            typeof(IGrainStorage),
            LatticeOptions.StorageProviderName,
            registration.Create,
            registered.Lifetime);
        return true;
    }

    private Task Observe(Task call, long started)
    {
        if (call.IsCompleted)
        {
            Record(call, started);
            return call;
        }

        // Observing an incomplete provider task costs one async state machine
        // per call; recording itself allocates nothing, and the provider's own
        // storage round trip dwarfs it.
        return ObserveAsync(call, started);
    }

    private async Task ObserveAsync(Task call, long started)
    {
        try
        {
            await call.ConfigureAwait(false);
        }
        finally
        {
            Record(call, started);
        }
    }

    private void Record(Task call, long started) =>
        _pressure.RecordSince(StorageCallKind.Request, started, failed: call.IsFaulted && !IsConcurrencyConflict(call));

    private static bool IsConcurrencyConflict(Task faulted)
    {
        foreach (var fault in faulted.Exception!.InnerExceptions)
        {
            if (fault is not InconsistentStateException)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The factory that replaces a decorated registration; it builds the
    /// original provider exactly as its registration would have, then wraps it.
    /// Its type marks a registration as already decorated.
    /// </summary>
    private sealed class Registration(ServiceDescriptor inner)
    {
        public object Create(IServiceProvider services, object? key)
        {
            var provider = inner.KeyedImplementationInstance as IGrainStorage
                ?? (inner.KeyedImplementationFactory is { } factory
                    ? (IGrainStorage)factory(services, key)
                    : (IGrainStorage)ActivatorUtilities.CreateInstance(services, inner.KeyedImplementationType!));
            return new StoragePressureGrainStorage(provider);
        }
    }
}
