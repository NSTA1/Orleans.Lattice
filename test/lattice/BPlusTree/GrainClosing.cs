using Orleans.Lattice.Testing;
using Orleans.Runtime.Diagnostics;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Waits until grains have closed, by the event that the silo itself raises. Do not ask <see cref="IManagementGrain.GetActivationAddress(IAddressable)"/> for that: it
/// reads the grain directory and then writes what it found into the silo's address cache. If the grain closes between the two, its old address stays there, and the answer
/// never becomes <see langword="null"/> although the grain is gone (Orleans 10.4.2, <c>CachedGrainLocator.Lookup</c>).
/// </summary>
internal static class GrainClosing
{
    /// <summary>
    /// Runs <paramref name="ask"/>, which asks the grains to close, and returns once each of them has closed since. Something may have opened one again already.
    /// </summary>
    internal static async Task CloseAsync(IReadOnlyCollection<GrainId> grains, Func<Task> ask, string what, TimeSpan limit)
    {
        var open = new Open(grains);
        using var events = GrainLifecycleEvents.AllEvents.Subscribe(open);
        await ask();
        await TestPoll.UntilAsync(() => Task.FromResult(open.IsNone), what, limit, TimeSpan.FromMilliseconds(5));
    }

    /// <inheritdoc cref="CloseAsync(IReadOnlyCollection{GrainId}, Func{Task}, string, TimeSpan)"/>
    internal static Task CloseAsync(this IAddressable grain, Func<Task> ask, string what, TimeSpan limit) => CloseAsync([grain.GetGrainId()], ask, what, limit);

    private sealed class Open(IEnumerable<GrainId> grains) : IObserver<GrainLifecycleEvents.LifecycleEvent>
    {
        private readonly HashSet<GrainId> _open = [.. grains];

        internal bool IsNone
        {
            get
            {
                lock (_open)
                    return _open.Count == 0;
            }
        }

        public void OnNext(GrainLifecycleEvents.LifecycleEvent value)
        {
            if (value is not GrainLifecycleEvents.Deactivated)
                return;
            lock (_open)
                _open.Remove(value.GrainContext.GrainId);
        }

        public void OnCompleted()
        {
        }

        public void OnError(Exception error)
        {
        }
    }
}
