namespace Orleans.Lattice;

/// <summary>
/// One change of a storage target's estate load-shedding state, returned by
/// <see cref="EstateLoadTargetMachine"/> for the governor to count and log
/// (epic #6907, item #6910).
/// </summary>
/// <param name="Target">The storage target.</param>
/// <param name="From">The state before.</param>
/// <param name="To">The state after.</param>
/// <param name="Cause">The trip cause, or <see cref="EstateLoadCause.Recovered"/> / <see cref="EstateLoadCause.Released"/>.</param>
/// <param name="Evidence">The input readings that tripped a move into shedding, or <see langword="null"/>.</param>
/// <param name="EpisodeDuration">How long the episode has lasted, from its first trip to this transition.</param>
/// <param name="Deferred">Work items first deferred on this target during the episode.</param>
/// <param name="Overdue">Overdue work items granted this target's trickle token during the episode.</param>
/// <param name="Resumed">Deferred work items admitted by this target's paced release during the episode.</param>
internal readonly record struct EstateLoadTransition(
    StorageTargetKey Target,
    EstateLoadState From,
    EstateLoadState To,
    EstateLoadCause Cause,
    string? Evidence,
    TimeSpan EpisodeDuration,
    int Deferred,
    int Overdue,
    int Resumed);
