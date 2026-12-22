using Orleans.Concurrency;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A tree's range-delete fence (epic #5605, member 2; design note section 2, "Range
/// delete: fenced at the tree"). One activation per physical tree, keyed by its id.
/// A range delete opens an intent here before any shard appends, which opens a
/// range-scoped marker on every shard root and hands out the tree's range-delete
/// generation; every shard's walk is stamped with it. When every walk has returned,
/// or the intent's deadline has passed, the close re-claims a higher generation at
/// every WAL partition, so one re-claim fences every shard's walk, records the heads
/// in every marker and closes them.
/// </summary>
/// <remarks>
/// <para>
/// <b>The open check is atomic with the close.</b> The grain is non-reentrant and
/// <see cref="GetOpenIntentGenerationAsync"/> is neither
/// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> nor
/// <see cref="Orleans.Concurrency.ReadOnlyAttribute"/>, so the check and the
/// generation it hands out come from one state, in turns that never interleave with
/// a close; and a close marks its intent closing, durably, before its first
/// re-claim. No caller caches either answer.
/// </para>
/// <para>
/// It owns one reminder per tree, registered by the first open and unregistered by a
/// tick that finds no intent, whose tick closes every intent past its deadline and every
/// close left unfinished, so a fan-out whose stateless caller died is closed all the
/// same. Called only while the caller's append-fence gate is open.
/// </para>
/// <para>
/// <b>The close is not awaited by the delete (#6940).</b> A range delete reports the end
/// of its walks with <see cref="EndWalksAsync"/> and the fence closes ended intents
/// together, shortly after. An <see cref="OpenIntentAsync"/> that arrives while a close
/// runs still waits for it, because the open check must not interleave with one.
/// </para>
/// </remarks>
[Alias(TypeAliases.ITreeRangeDeleteFenceGrain)]
internal interface ITreeRangeDeleteFenceGrain : IGrainWithStringKey
{
    /// <summary>
    /// Opens intent <paramref name="intentId"/> over <c>[start, end)</c>, opening a
    /// range-scoped marker on each of <paramref name="shards"/>, and returns the tree's
    /// range-delete generation every walk of the delete is stamped with. Idempotent for
    /// an intent already open.
    /// </summary>
    /// <param name="intentId">The range delete's operation id.</param>
    /// <param name="startInclusive">The inclusive start of the range.</param>
    /// <param name="endExclusive">The exclusive end of the range.</param>
    /// <param name="deadlineUtcTicks">When the reminder may close the intent; liveness only.</param>
    /// <param name="shards">Every physical shard index of the tree the delete fans out to.</param>
    Task<long> OpenIntentAsync(Guid intentId, string startInclusive, string endExclusive, long deadlineUtcTicks, int[] shards);

    /// <summary>
    /// The current range-delete generation when intent <paramref name="intentId"/> is
    /// open and not closing, otherwise <see langword="null"/>. Asked only by a walk
    /// whose stamped append was rejected: it re-stamps under its own intent only (rule
    /// 3), and otherwise goes on unstamped.
    /// </summary>
    Task<long?> GetOpenIntentGenerationAsync(Guid intentId);

    /// <summary>
    /// Reports that every walk of intent <paramref name="intentId"/> has ended, so the fence
    /// may close it, and returns without closing it (#6940). The fence closes every ended
    /// intent together once it has been quiet for a short time, or after a short bound. An
    /// intent it does not hold yet is remembered: a caller whose open failed may report it
    /// while that open is still queued.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="AlwaysInterleaveAttribute"/>: it only records the intent in memory, and
    /// would otherwise queue behind a running close, which is the wait it removes. It is an
    /// ordinary call rather than a one-way one, so a caller learns from the definite
    /// "method unknown" failure that the fence runs an older build and calls
    /// <see cref="CloseIntentAsync"/> instead.
    /// </para>
    /// <para>
    /// A report lost with the activation costs latency only: the reminder closes the intent
    /// at its deadline.
    /// </para>
    /// </remarks>
    /// <param name="intentId">The range delete's operation id.</param>
    [AlwaysInterleave]
    Task EndWalksAsync(Guid intentId);

    /// <summary>
    /// Closes intent <paramref name="intentId"/>: marks it closing, re-claims a higher
    /// generation at every WAL partition, records the heads in every marker it opened,
    /// closes them, and forgets it. Idempotent; a no-op for an unknown intent. Awaited by a
    /// range delete running on an older build, and called by <see cref="EndWalksAsync"/>'s
    /// caller when the fence itself runs one.
    /// </summary>
    Task CloseIntentAsync(Guid intentId);

    /// <summary>
    /// Retires this fence when its tree is purged (#5668): raises the range-delete
    /// initiator's routing floor to at least every generation it has handed out or
    /// claimed, then clears its state and unregisters its reminder. Any open intent is
    /// dropped with it: the shards whose markers it opened are purged. Called only by
    /// the tree's purge, before its registry entry is removed; idempotent.
    /// </summary>
    Task RetireForPurgeAsync();

    /// <summary>
    /// The highest range-delete generation this fence has handed out or claimed, which
    /// a purge's retirement covers with every initiator's routing floor before it
    /// deletes any row (#5668). 0 for a fence that never held one.
    /// </summary>
    Task<long> GetRetiringGenerationAsync();

    /// <summary>
    /// Claims this fence's current range-delete generation at every WAL partition,
    /// seeding it above the range-delete initiator's routing floor first if it has none,
    /// and returns the claim heads, indexed by partition (#5668). Driven by a re-created
    /// incarnation's shard roots before their markers read initialised, so a straddling
    /// walk of the purged incarnation, stamped with the range-delete initiator, is below
    /// heads they record. Idempotent: a re-claim of the same generation is accepted again.
    /// </summary>
    Task<long[]> EnsureInitialisedAsync();
}
