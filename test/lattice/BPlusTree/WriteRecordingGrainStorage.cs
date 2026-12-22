using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Records every write and clear made through the Lattice grain-storage provider, in the order
/// they landed, with the operation each belongs to. An operation is named by the request
/// context its caller set, which follows the operation's own grain calls and is absent from a
/// grain timer's turn, so a background flush is never charged to the operation it overlaps.
/// </summary>
internal sealed class WriteRecordingGrainStorage(IGrainStorage inner, WriteRecordingGrainStorage.Log log) : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>
{
    /// <summary>The request-context key that carries the operation's name.</summary>
    public const string OperationKey = "write-budget-operation";

    /// <summary>Decorates the keyed storage provider <paramref name="name"/> with a recorder writing to <paramref name="log"/>.</summary>
    public static void Decorate(IServiceCollection services, string name, Log log)
    {
        var registered = services.Last(d => d.IsKeyedService && d.ServiceType == typeof(IGrainStorage) && Equals(d.ServiceKey, name));
        services.Remove(registered);
        services.AddKeyedSingleton<IGrainStorage>(name, (sp, key) =>
            new WriteRecordingGrainStorage((IGrainStorage)registered.KeyedImplementationFactory!(sp, key), log));
    }

    /// <inheritdoc />
    public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
        inner.ReadStateAsync(stateName, grainId, grainState);

    /// <inheritdoc />
    public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
        RecordAsync(grainId, grainState.State, () => inner.WriteStateAsync(stateName, grainId, grainState));

    /// <inheritdoc />
    public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
        RecordAsync(grainId, null, () => inner.ClearStateAsync(stateName, grainId, grainState));

    /// <inheritdoc />
    public void Participate(ISiloLifecycle lifecycle) => (inner as ILifecycleParticipant<ISiloLifecycle>)?.Participate(lifecycle);

    private async Task RecordAsync(GrainId grainId, object? state, Func<Task> write)
    {
        var operation = RequestContext.Get(OperationKey) as string;

        // Read before the first await: the grain may go on changing the object it is writing.
        string[] pinned = operation is not null && state is WalMaterialiserPinState pins ? [.. pins.Pins.Keys] : [];
        if (operation is not null)
        {
            await Task.Delay(log.PricePerWrite);
        }

        await write();
        log.Add(new Entry(operation, grainId.Type.ToString()!, grainId.Key.ToString()!, pinned));
    }

    /// <summary>One landed write.</summary>
    /// <param name="Operation">The operation it belongs to, or <see langword="null"/> for background work.</param>
    /// <param name="RowType">The row's grain type.</param>
    /// <param name="Key">The row's grain key.</param>
    /// <param name="PinnedConsumers">For a WAL pin slot, the consumers the slot holds; empty for any other row.</param>
    public sealed record Entry(string? Operation, string RowType, string Key, IReadOnlyList<string> PinnedConsumers);

    /// <summary>The writes recorded by every silo of one cluster.</summary>
    public sealed class Log
    {
        private readonly ConcurrentQueue<Entry> _entries = new();

        /// <summary>
        /// How long each write of a named operation takes. Pricing separates the writes a call
        /// awaits from those it only sets off: a call that does not wait for a write returns
        /// before that write can land.
        /// </summary>
        public TimeSpan PricePerWrite { get; init; } = TimeSpan.FromMilliseconds(10);

        /// <summary>The writes landed so far.</summary>
        public IReadOnlyList<Entry> Landed => _entries.ToArray();

        internal void Add(Entry entry) => _entries.Enqueue(entry);
    }
}