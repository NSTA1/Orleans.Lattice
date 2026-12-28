using System.Diagnostics;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The wait of one call in the router for a leaf that is opening (issue #7015). The leaf refuses at once, so that the
/// other leaves of its shard stay reachable, and the router asks again until the leaf is open or the call's time is over.
/// The last refusal then goes to the caller.
/// </summary>
/// <param name="waiters">The count of waiting calls of this silo, or <see langword="null"/> for no limit.</param>
/// <param name="treeId">The tree that is read.</param>
/// <param name="budget">How long the call may take in all, from <paramref name="startedTicks"/> on.</param>
/// <param name="startedTicks">The <see cref="Stopwatch"/> timestamp at which the call began.</param>
internal sealed class OpeningLeafWait(OpeningLeafWaiters? waiters, string treeId, TimeSpan budget, long startedTicks) : IDisposable
{
    internal static readonly TimeSpan InitialPause = TimeSpan.FromMilliseconds(100);

    internal static readonly TimeSpan MaxPause = TimeSpan.FromSeconds(1);

    private bool _counted;
    private bool _ended;

    /// <summary>
    /// Waits before the next try. <see langword="false"/> if there is none: the time is over, or too many calls wait already.
    /// </summary>
    /// <param name="pauses">How many pauses came before.</param>
    /// <param name="cancellationToken">Ends the pause at once.</param>
    public async Task<bool> PauseAsync(int pauses, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var left = budget - Stopwatch.GetElapsedTime(startedTicks);
        if (_ended || left <= TimeSpan.Zero)
            return false;
        if (!_counted && waiters?.TryEnter(treeId) == false)
            return false;
        _counted = true;
        var pause = NextPause(pauses, Random.Shared.NextDouble());
        await Task.Delay(pause < left ? pause : left, cancellationToken);
        return true;
    }

    /// <summary>
    /// The pause after <paramref name="pauses"/> others. <paramref name="chance"/>, from 0 to 1, makes it up to a quarter
    /// shorter or longer: callers that were refused together must not come back together.
    /// </summary>
    internal static TimeSpan NextPause(int pauses, double chance) =>
        TimeSpan.FromTicks((long)(Math.Min(MaxPause.Ticks, InitialPause.Ticks << Math.Min(pauses, 16)) * (0.75 + (chance / 2))));

    /// <summary>The call has ended.</summary>
    public void Dispose()
    {
        if (_counted && !_ended)
            waiters?.Leave(treeId);
        _ended = true;
    }
}