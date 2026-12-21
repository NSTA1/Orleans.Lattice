namespace Orleans.Lattice;

/// <summary>
/// The single seam every consumer of estate load shedding calls before it runs
/// background estate work (epic #6907, item #6910): may this work, touching
/// these storage targets, run now?
/// </summary>
/// <remarks>
/// <para>
/// <b>Calling pattern.</b> A consumer keeps one <see cref="DateTimeOffset"/>?
/// per pending item of work, starting <see langword="null"/>, and on each
/// opportunity calls <see cref="TryAdmit(EstateWorkKind, ReadOnlySpan{StorageTargetKey}, Nullable{DateTimeOffset})"/>
/// with it. On <see cref="EstateAdmissionDecision.Defer"/> it stores
/// <see cref="EstateAdmission.DeferredSince"/> and tries again later; otherwise
/// it clears the stamp, runs the work, and disposes the admission (which
/// returns an overdue admission's trickle tokens). The gate stamps the first
/// deferral itself, so a consumer needs no clock of its own.
/// </para>
/// <para>
/// <b>Never gate</b> foreground reads, writes, activations and their replays,
/// saga terminals, raising any hold, deactivation durability, operator-initiated
/// operations or replication shipping.
/// </para>
/// </remarks>
internal interface IEstateLoadGate
{
    /// <summary>
    /// Whether estate load shedding is enabled on this silo
    /// (<see cref="LatticeOptions.EstateLoadSheddingEnabled"/>). When it is not,
    /// every admission is <see cref="EstateAdmissionDecision.Admit"/>.
    /// </summary>
    bool IsEnabled { get; }

    /// <summary>
    /// Whether any storage target is <see cref="EstateLoadState.Shedding"/> on
    /// this silo now. One volatile read.
    /// </summary>
    bool IsAnyTargetShedding { get; }

    /// <summary>
    /// The state of <paramref name="target"/> as of the governor's latest
    /// evaluation, which is at most one evaluation window old. A target the
    /// governor has never seen trip is <see cref="EstateLoadState.Normal"/>.
    /// </summary>
    /// <param name="target">The storage target.</param>
    EstateLoadState GetState(StorageTargetKey target);

    /// <summary>
    /// Decides whether one item of <paramref name="kind"/> work touching a
    /// single storage target may run now.
    /// </summary>
    /// <param name="kind">The kind of work, for metrics.</param>
    /// <param name="target">The storage target the work touches. An empty key names no target and never defers.</param>
    /// <param name="deferredSince">When the work was first deferred, from a previous <see cref="EstateAdmission.DeferredSince"/>; <see langword="null"/> on the first attempt.</param>
    /// <returns>The admission; dispose it once the admitted work completes.</returns>
    EstateAdmission TryAdmit(EstateWorkKind kind, StorageTargetKey target, DateTimeOffset? deferredSince);

    /// <summary>
    /// Decides whether one item of <paramref name="kind"/> work touching every
    /// one of <paramref name="targets"/> may run now. It runs only if every
    /// target admits it; an overdue item takes the trickle token of every
    /// target that would otherwise defer it, or none of them.
    /// </summary>
    /// <param name="kind">The kind of work, for metrics.</param>
    /// <param name="targets">The storage targets the work touches. Duplicates and empty keys are ignored; an empty span never defers.</param>
    /// <param name="deferredSince">When the work was first deferred, from a previous <see cref="EstateAdmission.DeferredSince"/>; <see langword="null"/> on the first attempt.</param>
    /// <returns>The admission; dispose it once the admitted work completes.</returns>
    EstateAdmission TryAdmit(EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince);

    /// <summary>
    /// Returns every trickle token held under <paramref name="ticket"/>. Called
    /// by <see cref="EstateAdmission.Dispose"/>; a ticket holding nothing is a
    /// no-op.
    /// </summary>
    /// <param name="ticket">The ticket of an overdue admission.</param>
    void ReleaseTrickleTokens(long ticket);
}
