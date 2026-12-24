using System.Collections.Concurrent;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Benchmark.UpgradeSilo;

/// <summary>
/// Refuses the first snapshot of every leaf while the file <c>/tmp/refuse-first-snapshots</c> exists, so
/// that a leaf born by a division has none yet when its silo is killed (#7080).
/// </summary>
/// <remarks>
/// It refuses rather than waits, because a leaf that waits for its snapshot does not end its division.
/// The refusal is an <see cref="InconsistentStateException"/>: Orleans then drops the grain that wrote.
/// v10.6.0 otherwise keeps the refused snapshot in memory, takes it for stored, and lets the log be
/// trimmed (#6999), which would be a loss that this class had made.
/// </remarks>
internal sealed class FirstSnapshotRefusal(IGrainStorage inner) : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>
{
    private const string Arm = "/tmp/refuse-first-snapshots";
    private readonly ConcurrentDictionary<GrainId, byte> _said = new();

    public void Participate(ISiloLifecycle lifecycle) => (inner as ILifecycleParticipant<ISiloLifecycle>)?.Participate(lifecycle);

    public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => inner.ReadStateAsync(stateName, grainId, grainState);

    public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
    {
        // By name, because the type is internal to the library.
        if (typeof(T).Name != "LeafSnapshotBlob" || grainState.RecordExists || !File.Exists(Arm))
        {
            return inner.WriteStateAsync(stateName, grainId, grainState);
        }

        if (_said.TryAdd(grainId, 0))
        {
            Console.WriteLine($"[silo] refuses the first snapshot of leaf={grainId.Key}");
        }

        throw new InconsistentStateException($"The test refuses the first snapshot of {grainId}.");
    }

    public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => inner.ClearStateAsync(stateName, grainId, grainState);
}
