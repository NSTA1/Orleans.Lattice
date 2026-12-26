using System.Collections.Concurrent;
using System.Reflection;
using Azure.Data.Tables;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Benchmark.UpgradeSilo;

/// <summary>
/// Holds the write with which a leaf ends its second division, for as long as the leaf's stored
/// snapshot is older than its first one, and says so. The runner then kills the silo. That state lasts
/// about a second, so a stop at any other moment hardly ever meets it (#6949).
/// </summary>
/// <remarks>
/// Works from the name of the state and of its properties, because the types differ between versions.
/// Armed by the file <c>/tmp/hold-division</c>, and holds one write only.
/// </remarks>
internal sealed class DivisionHold(IGrainStorage inner, TableServiceClient tables) : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>
{
    private const string Arm = "/tmp/hold-division";
    private static int _held;
    private readonly ConcurrentDictionary<GrainId, (string? High, DateTimeOffset? Narrowed)> _leaves = new();

    public void Participate(ISiloLifecycle lifecycle) => (inner as ILifecycleParticipant<ISiloLifecycle>)?.Participate(lifecycle);

    public async Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
    {
        await inner.ReadStateAsync(stateName, grainId, grainState).ConfigureAwait(false);
        if (High(grainState.State, out var high))
        {
            _leaves[grainId] = (high, null);
        }
    }

    public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
    {
        if (!High(grainState.State, out var high))
        {
            await inner.WriteStateAsync(stateName, grainId, grainState).ConfigureAwait(false);
            return;
        }

        var known = _leaves.TryGetValue(grainId, out var before);
        var narrows = known && high is not null && (before.High is null || string.CompareOrdinal(high, before.High) < 0);
        if (narrows && before.Narrowed is { } first && File.Exists(Arm)
            && await SnapshotTimeAsync(grainId).ConfigureAwait(false) is { } snapshot && snapshot < first
            && Interlocked.Exchange(ref _held, 1) == 0)
        {
            Console.WriteLine($"[silo] holds the end of a second division: leaf={grainId} from=[{before.High}) to=[{high}) snapshot={snapshot:HH:mm:ss.fff} first={first:HH:mm:ss.fff}");
            await Task.Delay(Timeout.Infinite).ConfigureAwait(false);
        }

        await inner.WriteStateAsync(stateName, grainId, grainState).ConfigureAwait(false);
        _leaves[grainId] = (high, narrows ? DateTimeOffset.UtcNow : before.Narrowed);
    }

    public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => inner.ClearStateAsync(stateName, grainId, grainState);

    private static bool High<T>(T? state, out string? high)
    {
        high = null;
        if (typeof(T).Name != "LeafNodeState" || state is null)
        {
            return false;
        }

        high = (string?)typeof(T).GetProperty("HighKeyExclusive", BindingFlags.Public | BindingFlags.Instance)!.GetValue(state);
        return true;
    }

    private async Task<DateTimeOffset?> SnapshotTimeAsync(GrainId leaf)
    {
        var key = $"upgrade_leafsnapshotstorage_{leaf.Key}";
        await foreach (var row in tables.GetTableClient("OrleansGrainState").QueryAsync<TableEntity>(e => e.PartitionKey == key, select: ["Timestamp"]).ConfigureAwait(false))
        {
            return row.Timestamp;
        }

        return null;
    }
}
