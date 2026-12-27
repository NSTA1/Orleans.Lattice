namespace Orleans.Lattice;

using Orleans.Lattice.Primitives;

/// <summary>
/// Public entry point for a distributed B+ tree.
/// A stateless-worker grain that routes requests to the correct shard
/// based on a stable hash of the key.
/// Key format: <c>{treeId}</c> - the tree this grain manages.
/// </summary>
[Alias(TypeAliases.ILattice)]
public interface ILattice : IGrainWithStringKey
{
    /// <summary>Gets the value associated with <paramref name="key"/>, or <c>null</c> if not found.</summary>
    /// <exception cref="LatticeSaturatedException">The owning leaf's WAL replay did not finish within <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> (<see cref="LatticeSaturatedException.SaturationSource"/> <see cref="LatticeSaturationSource.ReplayPermitAdmission"/>, with the budget's <see cref="TimeoutException"/> inside), or the leaf refused the request while its replay is stalled. Nothing was applied; back off and retry.</exception>
    Task<byte[]?> GetAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets the value and its <see cref="HybridLogicalClock"/> version for
    /// <paramref name="key"/>. Returns a <see cref="VersionedValue"/> with <c>null</c>
    /// value and <see cref="HybridLogicalClock.Zero"/> version when the key is absent
    /// or tombstoned. Use the returned version with <see cref="SetIfVersionAsync"/>
    /// for optimistic concurrency.
    /// </summary>
    Task<VersionedValue> GetWithVersionAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Returns <c>true</c> if <paramref name="key"/> exists and is not tombstoned.</summary>
    /// <exception cref="LatticeSaturatedException">The owning leaf's WAL replay did not finish within <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> (<see cref="LatticeSaturatedException.SaturationSource"/> <see cref="LatticeSaturationSource.ReplayPermitAdmission"/>, with the budget's <see cref="TimeoutException"/> inside), or the leaf refused the request while its replay is stalled. Nothing was applied; back off and retry.</exception>
    Task<bool> ExistsAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the values for the given <paramref name="keys"/>, fanning out to shards in parallel.
    /// Keys that do not exist or are tombstoned are omitted from the result.
    /// </summary>
    Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the values for the given <paramref name="keys"/> exactly as
    /// <see cref="GetManyAsync"/> does, together with the number of keys the
    /// read-path access gate pruned before fan-out.
    /// <para>
    /// Use this overload instead of <see cref="GetManyAsync"/> when the caller
    /// draws a conclusion from a key's <em>absence</em> from the result. A pruned
    /// key and a key that was never written are the same observation through
    /// <see cref="GetManyAsync"/> - both are simply missing - so a caller that
    /// reads absence as "no such entry" silently misclassifies every entry an
    /// active gate hides from it. When
    /// <see cref="GatedMultiReadResult.PrunedByAccessGate"/> is <c>0</c> that
    /// reading is sound; when it is non-zero the caller must not classify on
    /// absence at all.
    /// </para>
    /// <para>
    /// The count never names the pruned keys. Identities would disclose the keys
    /// the caller is not authorized to see.
    /// </para>
    /// </summary>
    /// <param name="keys">The keys to read. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the routing and shard dispatch.</param>
    Task<GatedMultiReadResult> GetManyWithGateAccountingAsync(List<string> keys, CancellationToken cancellationToken = default);

    /// <summary>
    /// Reports how much of the half-open range
    /// <c>[<paramref name="startInclusive"/>, <paramref name="endExclusive"/>)</c>
    /// the read-path access gate admits, so a caller can tell an <em>empty</em>
    /// range read from a <em>restricted</em> one.
    /// <para>
    /// Every gated range read on this interface - <see cref="KeysAsync"/>,
    /// <see cref="EntriesAsync"/>, their predicate overloads,
    /// <see cref="CountAsync(CancellationToken)"/>,
    /// <see cref="CountAsync(string, string, CancellationToken)"/> and the
    /// snapshot cursors - reports a denial as a clean empty result rather than by
    /// throwing, because a denied range resolves to a reject-all key filter. That
    /// is deliberate and is not changed by this method: it keeps a denied scan
    /// cheap and non-fatal. The cost is that emptiness alone is uninterpretable,
    /// so a caller that concludes anything from "no rows" must call this to
    /// confirm the range was
    /// <see cref="LatticeRangeReadGateCoverage.Unrestricted"/> first.
    /// </para>
    /// <para>
    /// Intended to be called <em>only when a range read came back empty</em> and
    /// the caller is about to act on that emptiness. On the normal non-empty path
    /// it is unnecessary, so the scan hot path pays nothing.
    /// </para>
    /// </summary>
    /// <param name="startInclusive">
    /// Inclusive lower bound, or <see langword="null"/> for unbounded. Must match
    /// the bounds of the range read whose emptiness is being interpreted.
    /// </param>
    /// <param name="endExclusive">Exclusive upper bound, or <see langword="null"/> for unbounded.</param>
    /// <param name="cancellationToken">Cancels the authorization call.</param>
    Task<LatticeRangeReadGateCoverage> GetRangeReadGateCoverageAsync(
        string? startInclusive = null,
        string? endExclusive = null,
        CancellationToken cancellationToken = default);

    /// <summary>Inserts or updates the value for <paramref name="key"/>.</summary>
    /// <exception cref="LatticeSaturatedException">The write was refused because the tree's storage layer is back-pressured, or a transient storage fault failed its WAL append: <see cref="LatticeSaturatedException.SaturationSource"/> is then <see cref="LatticeSaturationSource.WalStorageFault"/>, the storage provider's exception is the <see cref="Exception.InnerException"/>, and the outcome is unknown - the write may have landed, so back off and retry it (a set is idempotent). With <see cref="LatticeSaturationSource.WalShardRefusal"/> the WAL refused the append before handing it to storage, so it was not written; with <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> and a <see cref="TimeoutException"/> inside, the owning leaf's WAL replay did not finish within <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> and nothing was applied.</exception>
    Task SetAsync(string key, byte[] value, CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts or updates the value for <paramref name="key"/> with a time-to-live.
    /// The entry is treated as tombstoned on all reads
    /// (<see cref="GetAsync"/>, <see cref="ExistsAsync"/>, <see cref="GetManyAsync"/>,
    /// <see cref="KeysAsync"/>, <see cref="EntriesAsync"/>, <see cref="Orleans.Lattice.ILattice.CountAsync(System.Threading.CancellationToken)"/>,
    /// etc.) once <paramref name="ttl"/> has elapsed since the server-side write.
    /// Expired entries are reaped by background tombstone compaction after the
    /// configured <see cref="LatticeOptions.TombstoneGracePeriod"/>.
    /// <para>
    /// The TTL is converted to an absolute UTC expiry at write time on the silo
    /// handling the call, so clock skew between clients does not shift individual
    /// entries' lifetimes. Throws <see cref="ArgumentOutOfRangeException"/> when
    /// <paramref name="ttl"/> is negative, zero, or large enough that the
    /// absolute expiry would exceed <see cref="DateTimeOffset.MaxValue"/>.
    /// </para>
    /// </summary>
    /// <param name="key">The key to write.</param>
    /// <param name="value">The value to store.</param>
    /// <param name="ttl">How long the entry remains live. Must be positive.</param>
    /// <param name="cancellationToken">Cancels the routing and shard dispatch. Once the write lands on a shard it completes normally.</param>
    /// <exception cref="LatticeSaturatedException">The write was refused because the tree's storage layer is back-pressured, or a transient storage fault failed its WAL append: <see cref="LatticeSaturatedException.SaturationSource"/> is then <see cref="LatticeSaturationSource.WalStorageFault"/>, the storage provider's exception is the <see cref="Exception.InnerException"/>, and the outcome is unknown - the write may have landed, so back off and retry it (a set is idempotent). With <see cref="LatticeSaturationSource.WalShardRefusal"/> the WAL refused the append before handing it to storage, so it was not written; with <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> and a <see cref="TimeoutException"/> inside, the owning leaf's WAL replay did not finish within <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> and nothing was applied.</exception>
    Task SetAsync(string key, byte[] value, TimeSpan ttl, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets <paramref name="key"/> to <paramref name="value"/> only if the entry's
    /// current <see cref="HybridLogicalClock"/> matches <paramref name="expectedVersion"/>.
    /// Returns <c>true</c> if the write was applied, <c>false</c> if the version did not
    /// match (another writer updated the key since it was read). Use
    /// <see cref="GetWithVersionAsync"/> to obtain the current version for the first attempt.
    /// For a new key, pass <see cref="HybridLogicalClock.Zero"/> as the expected version.
    /// </summary>
    Task<bool> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion, CancellationToken cancellationToken = default);

    /// <summary>
    /// Applies a producer-side typed CRDT delta to <paramref name="key"/>
    /// under the declared <paramref name="mode"/>. The owning leaf
    /// resolves the matching <see cref="CrdtShape"/> from the registered
    /// <see cref="CrdtShapeRegistry"/>, decodes the current state, folds
    /// the delta into the state via the shape's <c>MergeDelta</c>, and
    /// appends a single WAL record whose <see cref="WalRecord.Delta"/>
    /// slot carries the producer's typed delta bytes verbatim. Returns
    /// the <see cref="HybridLogicalClock"/> stamped on the committed
    /// entry. CRDT delta merges are convergent under any interleaving,
    /// so this surface deliberately omits the optimistic-CAS guard that
    /// <see cref="SetIfVersionAsync"/> carries. Hosts using OR-Map at
    /// this tree must register the matching <c>(TKey, TValue)</c> via
    /// <c>ISiloBuilder.AddOrMapShape</c>; every CRDT mode except
    /// <see cref="LatticeMergeMode.LwwRegister"/> and
    /// <see cref="LatticeMergeMode.OrMap"/> is a closed shape that resolves
    /// through the registry's global fallback without per-tree registration.
    /// <see cref="LatticeMergeMode.LwwRegister"/> is rejected with
    /// <see cref="ArgumentException"/>.
    /// <para>
    /// A delta that arrives while a delete of the same key is being written to the log waits for
    /// that write, normally some milliseconds and at most until it times out
    /// (<see cref="LatticeOptions.WalFlushTimeout"/>, <see cref="LatticeOptions.WalAppendDispatchTimeout"/>).
    /// </para>
    /// </summary>
    /// <param name="key">The key to apply the delta against.</param>
    /// <param name="mode">The CRDT merge mode declaring the delta's typed shape.</param>
    /// <param name="deltaBytes">The JSON-serialised typed delta DTO bytes.</param>
    /// <param name="cancellationToken">Cancels the per-key dispatch.</param>
    Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, CancellationToken cancellationToken = default);

    /// <summary>
    /// Time-to-live overload of
    /// <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[], CancellationToken)"/>
    /// that gives the merged CRDT entry a per-entry (whole-key) expiry. The
    /// handling silo resolves <paramref name="ttl"/> to an absolute UTC expiry
    /// (mirroring <see cref="SetAsync(string, byte[], System.TimeSpan, CancellationToken)"/>),
    /// so per-entry lifetimes are not shifted by client-clock skew and every
    /// replica applies the identical absolute tick.
    /// <para>
    /// Expiry converges across replicas by a max-absolute-ticks join
    /// (refresh-extends-life): a later or concurrent TTL'd write extends the
    /// entry's life to the larger absolute expiry, and the fold is commutative,
    /// associative, and idempotent. This intentionally differs from the LWW-TTL
    /// path, whose whole value (expiry included) is resolved
    /// last-writer-by-HLC - a CRDT has no single winning write to carry the
    /// expiry, so expiry needs its own independent join. A plain
    /// <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[], CancellationToken)"/>
    /// write (no TTL) leaves any existing expiry unchanged. Once the wall clock
    /// passes the expiry the entry is read-hidden and later reaped by tombstone
    /// compaction, exactly as an LWW-TTL entry.
    /// </para>
    /// </summary>
    /// <param name="key">The key to apply the delta against.</param>
    /// <param name="mode">The CRDT merge mode declaring the delta's typed shape.</param>
    /// <param name="deltaBytes">The JSON-serialised typed delta DTO bytes.</param>
    /// <param name="ttl">
    /// The positive time-to-live after which the entry expires. Must be greater
    /// than <see cref="System.TimeSpan.Zero"/>.
    /// </param>
    /// <param name="cancellationToken">Cancels the per-key dispatch.</param>
    Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, TimeSpan ttl, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets <paramref name="key"/> to <paramref name="value"/> only if the key does not
    /// already exist (or is tombstoned). Returns the existing value when the key is
    /// already live, or <c>null</c> when the value was newly written.
    /// </summary>
    Task<byte[]?> GetOrSetAsync(string key, byte[] value, CancellationToken cancellationToken = default);

    /// <summary>
    /// Inserts or updates multiple key-value pairs, fanning out to shards in parallel.
    /// <para>
    /// <b>Not atomic.</b> A partial failure leaves the batch half-applied with no
    /// compensating rollback. Use <see cref="Orleans.Lattice.ILattice.SetManyAtomicAsync(System.Collections.Generic.List{System.Collections.Generic.KeyValuePair{string, byte[]}}, System.Threading.CancellationToken)"/> when all-or-nothing
    /// semantics are required.
    /// </para>
    /// <para>
    /// <b>Fails fast.</b> The first branch to fault surfaces immediately rather than
    /// after the slowest branch has settled, so a batch that is already doomed does not
    /// pay the fan-out tail. Sibling branches are deliberately <i>not</i> cancelled and
    /// may still be in flight when the exception is observed: they would have committed
    /// either way, so the durable outcome is unchanged and only the moment the caller
    /// learns of the failure moves. A caller that needs the settled state must re-read
    /// the affected keys rather than assume the batch has quiesced. When no branch
    /// faults the call still awaits every one of them, because the per-entry
    /// <c>Set</c> events are published only once all shard writes have committed.
    /// A fault that the call answers by sending the batch again itself, such as a
    /// moved shard, is no failure: the call first waits for the other branches, within
    /// <see cref="LatticeOptions.SetManyFanOutBudget"/>, so that none of them can land
    /// after the batch was acknowledged.
    /// </para>
    /// <para>
    /// <b>Partial admission.</b> A batch refused with
    /// <see cref="Orleans.Lattice.LatticeSaturatedException"/> lists, in
    /// <see cref="Orleans.Lattice.LatticeSaturatedException.UnappliedKeys"/>, a
    /// superset of its keys that may not have landed, so a caller can retry only
    /// those keys rather than the whole batch. The keys left out landed, and their
    /// <c>Set</c> events were published before the refusal, so a caller that
    /// retries the whole batch instead publishes a second <c>Set</c> for each of
    /// them. The list is <see langword="null"/> when that cannot be determined,
    /// and retrying the whole batch is always correct. A branch still in flight
    /// when the refusal surfaced is not cancelled and can land after the retry,
    /// so re-read a key if the order of its writes matters.
    /// </para>
    /// </summary>
    /// <exception cref="LatticeSaturatedException">The write was refused because the tree's storage layer is back-pressured, or a transient storage fault failed its WAL append: <see cref="LatticeSaturatedException.SaturationSource"/> is then <see cref="LatticeSaturationSource.WalStorageFault"/>, the storage provider's exception is the <see cref="Exception.InnerException"/>, and the outcome is unknown - the write may have landed, so back off and retry it (a set is idempotent). With <see cref="LatticeSaturationSource.WalShardRefusal"/> the WAL refused the append before handing it to storage, so it was not written; with <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> and a <see cref="TimeoutException"/> inside, the owning leaf's WAL replay did not finish within <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> and nothing was applied.</exception>
    Task SetManyAsync(List<KeyValuePair<string, byte[]>> entries, CancellationToken cancellationToken = default);

    /// <summary>
    /// Applies multiple typed CRDT deltas, fanning out to shards in parallel and
    /// collapsing each leaf's slice into a single batched commit-log dispatch.
    /// The CRDT counterpart of
    /// <see cref="SetManyAsync(List{KeyValuePair{string, byte[]}}, CancellationToken)"/>,
    /// and the batched counterpart of
    /// <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[], CancellationToken)"/>.
    /// <para>
    /// Applying N deltas one at a time costs N full traversals with N commit-log
    /// appends; this collapses them to one batched RPC per leaf, which is what
    /// makes a wide CRDT write viable on a large tree.
    /// </para>
    /// <para>
    /// <b>Not atomic.</b> A partial failure leaves the batch half-applied with no
    /// compensating rollback, exactly as
    /// <see cref="SetManyAsync(List{KeyValuePair{string, byte[]}}, CancellationToken)"/>.
    /// Because every entry folds a CRDT delta rather than overwriting a value, a
    /// caller retry converges instead of clobbering a concurrent writer. Use the
    /// staged cross-tree atomic path
    /// (<see cref="LatticeAtomicWriteBuilder.SetMany(System.Collections.Generic.IEnumerable{LatticeStagedCrdtWrite})"/>)
    /// when all-or-nothing semantics are required.
    /// </para>
    /// </summary>
    /// <param name="deltas">
    /// The key / JSON-serialised typed delta DTO byte pairs to apply. Must not
    /// be <see langword="null"/>.
    /// </param>
    /// <param name="mode">
    /// The CRDT merge mode declaring the typed shape of every delta in the batch.
    /// A tree resolves exactly one CRDT shape, so the mode is declared once per
    /// batch rather than per entry; mixing shapes within a tree converges locally
    /// but diverges at replication.
    /// </param>
    /// <param name="cancellationToken">Cancels the batch before it is dispatched.</param>
    /// <exception cref="System.ArgumentNullException"><paramref name="deltas"/> is <see langword="null"/>.</exception>
    /// <exception cref="System.ArgumentException">
    /// <paramref name="mode"/> is <see cref="LatticeMergeMode.LwwRegister"/>; use
    /// <see cref="SetManyAsync(List{KeyValuePair{string, byte[]}}, CancellationToken)"/> for LWW writes.
    /// </exception>
    Task ApplyCrdtDeltaManyAsync(
        List<KeyValuePair<string, byte[]>> deltas,
        LatticeMergeMode mode,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Conditional bulk write: writes each entry only if the key's
    /// <b>current</b> stored value satisfies the server-side predicate IR
    /// <paramref name="predicate"/> (a compare-then-set guard evaluated once,
    /// server-side, at write time against each key's JSON document view). A key
    /// with no live stored value is treated as non-matching and is skipped.
    /// Returns the set of keys actually written, so the caller can distinguish
    /// guarded-out keys. Committed entries become ordinary Set writes that
    /// replicate without re-evaluating the predicate.
    /// <para>
    /// <b>Not atomic.</b> Like <see cref="SetManyAsync"/>, a partial failure
    /// leaves the batch half-applied; use the guarded atomic variant when
    /// all-or-nothing semantics are required. Intended to be reached through
    /// the typed <c>SetManyAsync&lt;T&gt;</c> extension, which compiles the
    /// predicate expression to IR.
    /// </para>
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<IReadOnlyList<string>> SetManyWherePredicateAsync(List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically writes <paramref name="entries"/> as a saga: stages the whole
    /// batch as prepared writes that readers cannot see, then makes it visible -
    /// or discards it - with a single commit or abort decision recorded in the
    /// tree's transaction registry, so the batch is either fully applied or not
    /// applied at all. An abort issues no per-key rollback writes; every key
    /// keeps its pre-saga value. Crash-recovery is reminder-driven: a silo
    /// failure mid-saga reactivates the coordinator grain on another silo,
    /// which resumes from its persisted progress and drives the saga to its
    /// commit or abort decision.
    /// <para>
    /// <b>Atomic visibility.</b> No reader observes a partial view of the batch:
    /// the staged writes stay hidden until the commit decision is recorded, at
    /// which point every key becomes visible together. Paths that stream across
    /// multiple grain calls keep this per underlying enumeration or cursor step;
    /// the one-shot <see cref="DeleteRangeAsync(string, string, CancellationToken)"/>
    /// observes it per key only.
    /// </para>
    /// <para>
    /// Throws <see cref="ArgumentException"/> when <paramref name="entries"/>
    /// contains duplicate keys, null values, or an entry that violates
    /// <see cref="LatticeOptions.MaxKeyLength"/> or
    /// <see cref="LatticeOptions.MaxValueSizeBytes"/>. An enforcing
    /// <see cref="LatticeOptions.MaxLiveKeys"/> or
    /// <see cref="LatticeOptions.MaxEstimatedBytes"/> cap throws
    /// <see cref="LatticeQuotaExceededException"/> before the saga starts.
    /// Throws <see cref="InvalidOperationException"/> if a write fails and the
    /// saga aborts - the original failure's message is included.
    /// </para>
    /// </summary>
    /// <param name="entries">The key-value pairs to write atomically.</param>
    /// <param name="cancellationToken">Cancels orchestration before the saga is submitted. Once the saga has accepted the batch it drives itself to a terminal state via reminders and is not cooperatively cancelled.</param>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the
    /// call does not hold a stateless-worker turn while it awaits its saga. The
    /// saga calls back into this interface on the same tree for its routing and
    /// prepare legs, and those callbacks land in the same per-silo worker pool;
    /// without interleaving, one outer call per worker exhausts the pool and the
    /// callbacks can never run, deadlocking every in-flight atomic write until
    /// the response timeout. Do not remove the attribute.
    /// </remarks>
    /// <exception cref="LatticeSaturatedException">The saga stopped because the tree's storage layer is back-pressured or a transient storage fault failed a WAL append (<see cref="LatticeSaturatedException.SaturationSource"/> is <see cref="LatticeSaturationSource.AtomicWriteSaga"/>; a storage fault is the <see cref="LatticeSaturationSource.WalStorageFault"/> refusal in its inner-exception chain). The saga keeps its progress; back off and retry under the same operation id to resume it.</exception>
    [Orleans.Concurrency.AlwaysInterleave]
    Task SetManyAtomicAsync(List<KeyValuePair<string, byte[]>> entries, CancellationToken cancellationToken = default);

    /// <summary>
    /// Caller-supplied idempotency-key overload of
    /// <see cref="SetManyAtomicAsync(List{KeyValuePair{string, byte[]}}, CancellationToken)"/>.
    /// The saga is keyed by <c>{treeId}/{operationId}</c>, so re-submitting
    /// with the same <paramref name="operationId"/> re-attaches to the
    /// original saga: if it has already completed the call returns
    /// immediately; if it is still in flight the call awaits its terminal
    /// state. This turns a transport-level timeout or silo crash mid-call
    /// into a recoverable retry - the client simply calls again with the
    /// same <paramref name="operationId"/>.
    /// <para>
    /// <b>Key-set stability.</b> An <paramref name="operationId"/> is bound
    /// to the exact set of keys submitted on the first call. Re-submitting
    /// the same <paramref name="operationId"/> with a different set of keys
    /// (added, removed, or renamed) throws
    /// <see cref="LatticeIdempotencyKeyMismatchException"/>. Reordering the keys or
    /// changing their values is allowed - the fingerprint hashes the
    /// sorted key set only.
    /// </para>
    /// <para>
    /// <b>Retention.</b> Completed saga state is retained for
    /// <see cref="LatticeOptions.AtomicWriteRetention"/> (default 48h) so
    /// delayed retries within the window still observe the original
    /// outcome. The entry write-size and quota checks run before the retry
    /// can re-attach, so a retry can be refused by a current bound before it
    /// observes the original outcome. After the retention window the saga is
    /// purged and the same <paramref name="operationId"/> becomes eligible
    /// for a fresh saga.
    /// </para>
    /// </summary>
    /// <param name="entries">The key-value pairs to write atomically.</param>
    /// <param name="operationId">Stable caller-supplied idempotency key. Must be non-empty and must not contain <c>'/'</c> (reserved as the grain-key separator).</param>
    /// <param name="cancellationToken">Cancels orchestration before the saga is submitted. Once the saga has accepted the batch it drives itself to a terminal state via reminders and is not cooperatively cancelled.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="operationId"/> is null, empty, whitespace, or contains <c>'/'</c>; or when <paramref name="entries"/> contains duplicate keys or null values.</exception>
    /// <exception cref="LatticeIdempotencyKeyMismatchException">Thrown when <paramref name="operationId"/> was previously submitted with a different key set.</exception>
    /// <exception cref="InvalidOperationException">Thrown when a write fails and compensation completes.</exception>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the
    /// call does not hold a stateless-worker turn while it awaits its saga. The
    /// saga calls back into this interface on the same tree for its routing and
    /// prepare legs, and those callbacks land in the same per-silo worker pool;
    /// without interleaving, one outer call per worker exhausts the pool and the
    /// callbacks can never run, deadlocking every in-flight atomic write until
    /// the response timeout. Do not remove the attribute.
    /// </remarks>
    /// <exception cref="LatticeSaturatedException">The saga stopped because the tree's storage layer is back-pressured or a transient storage fault failed a WAL append (<see cref="LatticeSaturatedException.SaturationSource"/> is <see cref="LatticeSaturationSource.AtomicWriteSaga"/>; a storage fault is the <see cref="LatticeSaturationSource.WalStorageFault"/> refusal in its inner-exception chain). The saga keeps its progress; back off and retry under the same operation id to resume it.</exception>
    [Orleans.Concurrency.AlwaysInterleave]
    Task SetManyAtomicAsync(List<KeyValuePair<string, byte[]>> entries, string operationId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Mixed atomic bulk write: applies a batch of <paramref name="upserts"/>
    /// (key-value writes) <b>and</b> <paramref name="deletes"/> (key removals)
    /// all-or-nothing, so no reader ever observes a partial application of the
    /// batch. The defining use is a <i>re-key retraction</i>: a source mutation
    /// that moves a projected row from one view key to another flips the upsert
    /// at the new key and the delete at the old key inside the <b>same</b>
    /// atomic visibility flip, so a reader never sees both keys (or neither)
    /// simultaneously.
    /// <para>
    /// The two collections are unioned into a single atomic batch. The same
    /// key may not appear in both <paramref name="upserts"/> and
    /// <paramref name="deletes"/>, nor more than once within either collection;
    /// a duplicate key throws <see cref="ArgumentException"/>. Each delete is
    /// staged as a tombstone that becomes visible on the saga's commit terminal
    /// and is dropped on abort, exactly like the upserts it rides with.
    /// </para>
    /// <para>
    /// The saga is keyed by <c>{treeId}/{operationId}</c> with the same
    /// idempotency, key-set-stability, and retention semantics as
    /// <see cref="SetManyAtomicAsync(List{KeyValuePair{string, byte[]}}, string, CancellationToken)"/>.
    /// The fingerprinted key set is the union of upsert and delete keys.
    /// </para>
    /// </summary>
    /// <param name="upserts">The key-value pairs to write atomically. May be empty when the batch is delete-only.</param>
    /// <param name="deletes">The keys to delete atomically. May be empty when the batch is upsert-only.</param>
    /// <param name="operationId">Stable caller-supplied idempotency key. Must be non-empty and must not contain <c>'/'</c> (reserved as the grain-key separator).</param>
    /// <param name="cancellationToken">Cancels orchestration before the saga is submitted. Once the saga has accepted the batch it drives itself to a terminal state via reminders and is not cooperatively cancelled.</param>
    /// <exception cref="ArgumentException">Thrown when <paramref name="operationId"/> is null, empty, whitespace, or contains <c>'/'</c>; or when the combined batch contains a duplicate or null key, or a null upsert value.</exception>
    /// <exception cref="LatticeIdempotencyKeyMismatchException">Thrown when <paramref name="operationId"/> was previously submitted with a different key set.</exception>
    /// <exception cref="InvalidOperationException">Thrown when a write fails and compensation completes, including a delete key that violates <see cref="LatticeOptions.MaxKeyLength"/> inside the saga.</exception>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the
    /// call does not hold a stateless-worker turn while it awaits its saga. The
    /// saga calls back into this interface on the same tree for its routing and
    /// prepare legs, and those callbacks land in the same per-silo worker pool;
    /// without interleaving, one outer call per worker exhausts the pool and the
    /// callbacks can never run, deadlocking every in-flight atomic write until
    /// the response timeout. Do not remove the attribute.
    /// </remarks>
    /// <exception cref="LatticeSaturatedException">The saga stopped because the tree's storage layer is back-pressured or a transient storage fault failed a WAL append (<see cref="LatticeSaturatedException.SaturationSource"/> is <see cref="LatticeSaturationSource.AtomicWriteSaga"/>; a storage fault is the <see cref="LatticeSaturationSource.WalStorageFault"/> refusal in its inner-exception chain). The saga keeps its progress; back off and retry under the same operation id to resume it.</exception>
    [Orleans.Concurrency.AlwaysInterleave]
    Task SetManyAtomicAsync(
        List<KeyValuePair<string, byte[]>> upserts,
        IReadOnlyList<string> deletes,
        string operationId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Guarded atomic bulk write: commits <paramref name="entries"/>
    /// all-or-nothing, but only if <b>every</b> targeted key's pre-saga value
    /// satisfies the server-side predicate IR <paramref name="predicate"/>
    /// (evaluated once, during the saga's prepare phase, against each key's
    /// captured pre-saga JSON document view). A key with no live pre-saga value
    /// counts as a non-match. When any key fails the saga aborts before any
    /// write and the call returns
    /// <see cref="AtomicWriteOutcome.PreconditionFailed"/> with nothing
    /// committed; when all match it returns
    /// <see cref="AtomicWriteOutcome.Committed"/>. A precondition miss is
    /// reported as a value, not an exception. The entry write-size and quota
    /// checks run before the saga starts and can throw
    /// <see cref="ArgumentException"/> or
    /// <see cref="LatticeQuotaExceededException"/> without evaluating the
    /// predicate. Genuine write failures still throw and compensate exactly as
    /// in <see cref="Orleans.Lattice.ILattice.SetManyAtomicAsync(System.Collections.Generic.List{System.Collections.Generic.KeyValuePair{string, byte[]}}, System.Threading.CancellationToken)"/>.
    /// <para>
    /// Intended to be reached through the typed
    /// <c>SetManyAtomicAsync&lt;T&gt;</c> extension, which compiles the
    /// predicate expression to IR.
    /// </para>
    /// </summary>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the
    /// call does not hold a stateless-worker turn while it awaits its saga. The
    /// saga calls back into this interface on the same tree for its routing and
    /// prepare legs, and those callbacks land in the same per-silo worker pool;
    /// without interleaving, one outer call per worker exhausts the pool and the
    /// callbacks can never run, deadlocking every in-flight atomic write until
    /// the response timeout. Do not remove the attribute.
    /// </remarks>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    [Orleans.Concurrency.AlwaysInterleave]
    Task<AtomicWriteOutcome> SetManyAtomicWhereAsync(List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, CancellationToken cancellationToken = default);

    /// <summary>
    /// Caller-supplied idempotency-key overload of
    /// <see cref="SetManyAtomicWhereAsync(List{KeyValuePair{string, byte[]}}, LatticePredicateNode, CancellationToken)"/>.
    /// Re-attaching with the same <paramref name="operationId"/> returns the
    /// original memoized <see cref="AtomicWriteOutcome"/> without re-evaluating
    /// the predicate against possibly-moved data; the predicate must be pure.
    /// The entry write-size and quota checks still run first, so a retry can be
    /// refused by a current bound before it observes the memoized outcome.
    /// </summary>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the
    /// call does not hold a stateless-worker turn while it awaits its saga. The
    /// saga calls back into this interface on the same tree for its routing and
    /// prepare legs, and those callbacks land in the same per-silo worker pool;
    /// without interleaving, one outer call per worker exhausts the pool and the
    /// callbacks can never run, deadlocking every in-flight atomic write until
    /// the response timeout. Do not remove the attribute.
    /// </remarks>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    [Orleans.Concurrency.AlwaysInterleave]
    Task<AtomicWriteOutcome> SetManyAtomicWhereAsync(List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, string operationId, CancellationToken cancellationToken = default);

    /// <summary>Deletes the value for <paramref name="key"/>. Returns <c>true</c> if it existed.</summary>
    /// <exception cref="LatticeSaturatedException">The owning leaf's WAL replay did not finish within <see cref="LatticeOptions.LeafReplayBarrierWaitBudget"/> (<see cref="LatticeSaturatedException.SaturationSource"/> <see cref="LatticeSaturationSource.ReplayPermitAdmission"/>, with the budget's <see cref="TimeoutException"/> inside), or the leaf refused the request while its replay is stalled. Nothing was applied; back off and retry.</exception>
    Task<bool> DeleteAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes all keys within the lexicographic range [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>)
    /// by walking the leaf chain and tombstoning matching entries in bulk.
    /// Returns the total number of keys that were tombstoned across all shards.
    /// While a shard split or merge is moving keys, the number can be wrong for the keys it moves:
    /// some may be counted twice or not at all.
    /// <para>
    /// A value written at the same time as the delete either stays or is deleted with the range. A counter or other
    /// CRDT value that is changed meanwhile is deleted with the change, or holds only what came later. A delete under
    /// an idempotency key leaves such a value alone, with what was in it before.
    /// </para>
    /// </summary>
    /// <exception cref="TimeoutException">
    /// The tree's shards were still being split or merged after the delete's budget for that
    /// ran out, or the call timed out. Part of the range may have been deleted, and a delete that is
    /// on its way can still take effect. Repeating the call is safe.
    /// </exception>
    Task<int> DeleteRangeAsync(string startInclusive, string endExclusive, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="DeleteRangeAsync"/>, but tombstones only the in-range
    /// keys whose value matches the server-side predicate IR
    /// <paramref name="predicate"/>, evaluated once at write time against each
    /// candidate value's JSON document view inside the owning leaf. The matched
    /// key set is persisted to the WAL and shipped to replication consumers so
    /// replay and cross-cluster apply reproduce exactly that set without
    /// re-evaluating the predicate. Returns the total number of keys tombstoned
    /// across all shards. Intended to be reached through the typed
    /// <c>DeleteRangeAsync&lt;T&gt;</c> extension, which compiles the predicate
    /// expression to IR.
    /// </summary>
    /// <exception cref="TimeoutException">
    /// The tree's shards were still being split or merged after the delete's budget for that
    /// ran out, or the call timed out. Part of the range may have been deleted. Repeating the
    /// call is safe.
    /// </exception>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<int> DeleteRangeWherePredicateAsync(LatticePredicateNode predicate, string startInclusive, string endExclusive, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the total number of live (non-tombstoned) keys across all shards.
    /// Fans out to every shard in parallel and sums the per-shard counts.
    /// While a resize, a split or a merge of the tree is switching over, the call waits for it, for up to
    /// five sixths of the silo's response timeout (25 seconds by default) and never more than a minute.
    /// </summary>
    /// <exception cref="TimeoutException">The switch did not end in that time. Counting again later works.</exception>
    Task<int> CountAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the number of live (non-tombstoned) keys whose key falls in the
    /// half-open range [<paramref name="startInclusive"/>,
    /// <paramref name="endExclusive"/>) across all shards. A
    /// <see langword="null"/> bound is unbounded on that side, so
    /// <c>CountAsync(null, null)</c> is equivalent to <see cref="CountAsync(CancellationToken)"/>.
    /// Reuses the whole-tree count machinery: fully-covered leaves contribute
    /// their full count and only boundary leaf(s) are partial-counted, so no
    /// keys are materialised across the wire. Carries the same
    /// strong-consistency and concurrent-split reconciliation guarantees as
    /// <see cref="CountAsync(CancellationToken)"/>; bounded by
    /// <see cref="LatticeOptions.MaxScanRetries"/>.
    /// While a resize, a split or a merge of the tree is switching over, the call waits for it, for up to
    /// five sixths of the silo's response timeout (25 seconds by default) and never more than a minute.
    /// </summary>
    /// <exception cref="TimeoutException">The switch did not end in that time. Counting again later works.</exception>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<int> CountAsync(string? startInclusive, string? endExclusive, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the number of live (non-tombstoned) keys in each physical shard as
    /// an ordered list: one count per shard, in ascending physical shard-index
    /// order - the order of <see cref="ShardMap.GetPhysicalShardIndices"/>. A list
    /// position is a physical shard index only while those indices run
    /// contiguously from <c>0</c>, which an adaptive split preserves but a shard
    /// consolidation that folds a shard away does not; read the indices from
    /// <see cref="GetRoutingAsync(CancellationToken)"/> to address a shard.
    /// Useful for diagnostics and load-balancing analysis.
    /// While a resize, a split or a merge of the tree is switching over, the call waits for it, for up to
    /// five sixths of the silo's response timeout (25 seconds by default) and never more than a minute.
    /// </summary>
    /// <exception cref="TimeoutException">The switch did not end in that time. Counting again later works.</exception>
    Task<IReadOnlyList<int>> CountPerShardAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns all live keys in the tree as an ordered async stream.
    /// Keys are returned in lexicographic order (or reverse if <paramref name="reverse"/> is <c>true</c>).
    /// Optionally filters to keys in the range [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// When <paramref name="prefetch"/> is <c>true</c> (or <c>null</c> and
    /// <see cref="LatticeOptions.PrefetchKeysScan"/> is enabled), the next page from
    /// each shard is fetched in parallel while the current page is being consumed.
    /// </summary>
    /// <remarks>
    /// This raw stream surfaces <c>Orleans.Runtime.EnumerationAbortedException</c>
    /// if the remote enumerator is reclaimed mid-scan. Four of the five causes
    /// are rare environmental events - silo failover, cold start, enumerator
    /// idle expiry, scale-down. The fifth is not: the tree grain behind this
    /// interface is <c>[StatelessWorker]</c>, and Orleans keeps enumerator state
    /// on the activation that served <c>StartEnumeration</c> while routing every
    /// subsequent <c>MoveNext</c> independently, so a <c>MoveNext</c> can land on
    /// a sibling worker that has no record of the enumeration. That cause is
    /// <b>load-proportional rather than environmental</b>: it rises with
    /// concurrency on the tree, not with the age or duration of the scan, and it
    /// is a steady-state background rate rather than an incident. Prefer
    /// <see cref="LatticeExtensions.ScanKeysAsync"/> for scans of any length,
    /// which transparently recovers from that abort and resumes deterministically
    /// (no duplicates, no gaps).
    /// </remarks>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    IAsyncEnumerable<string> KeysAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="KeysAsync"/>, but evaluates the server-side predicate IR
    /// <paramref name="predicate"/> against each candidate value's JSON document
    /// view inside the owning leaf, yielding only the <b>keys</b> whose value
    /// matches. No values cross the wire. The predicate travels as an explicit
    /// argument (not ambient state), so it is applied consistently on every
    /// per-shard page and reconciliation drain across the whole scan.
    /// </summary>
    /// <remarks>
    /// Raw stream: see <see cref="KeysAsync"/> for the aborts it surfaces.
    /// Prefer the public extension helper that returns scanned keys with predicate
    /// evaluation and paging semantics.
    /// </remarks>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    IAsyncEnumerable<string> KeysWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns all live key-value entries in the tree as an ordered async stream.
    /// Entries are returned in lexicographic key order (or reverse if <paramref name="reverse"/> is <c>true</c>).
    /// Optionally filters to keys in the range [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// When <paramref name="prefetch"/> is <c>true</c> (or <c>null</c> and
    /// <see cref="LatticeOptions.PrefetchEntriesScan"/> is enabled), the next page from
    /// each shard is fetched in parallel while the current page is being consumed.
    /// Because entries carry <c>byte[]</c> values, pre-fetched pages hold extra
    /// memory proportional to <c>shardCount × KeysPageSize × avgValueSize</c>.
    /// </summary>
    /// <remarks>
    /// This raw stream surfaces <c>Orleans.Runtime.EnumerationAbortedException</c>
    /// if the remote enumerator is reclaimed mid-scan; see
    /// <see cref="KeysAsync"/> for the five causes, one of which - per-message
    /// stateless-worker mis-routing - is load-proportional rather than
    /// environmental. Prefer <see cref="LatticeExtensions.ScanEntriesAsync"/> for
    /// exports of any length, which transparently recovers from that abort and
    /// resumes deterministically (no duplicates, no gaps).
    /// </remarks>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    IAsyncEnumerable<KeyValuePair<string, byte[]>> EntriesAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="EntriesAsync"/>, but evaluates the server-side predicate IR
    /// <paramref name="predicate"/> against each candidate value's JSON document
    /// view inside the owning leaf, yielding only the entries whose value matches.
    /// Non-matching values are dropped server-side before paging. The predicate
    /// travels as an explicit argument (not ambient state), so it is applied
    /// consistently on every per-shard page and reconciliation drain across the
    /// whole scan.
    /// </summary>
    /// <remarks>
    /// Raw stream: see <see cref="KeysAsync"/> for the aborts it surfaces.
    /// Prefer <c>TypedLatticeExtensions.ScanEntriesAsync&lt;T&gt;</c> with a predicate.
    /// </remarks>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    IAsyncEnumerable<KeyValuePair<string, byte[]>> EntriesWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool? prefetch = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Bulk-loads key-value pairs into an empty tree, building leaves and
    /// internal nodes bottom-up without any splits. This is a one-shot
    /// initial-import primitive: it requires every shard to be empty at call
    /// time and is not safe to call repeatedly against a continuously-fed
    /// tree. Significantly faster than individual <see cref="Orleans.Lattice.ILattice.SetAsync(string, byte[], System.Threading.CancellationToken)"/>
    /// calls for initial data seeding. Entries do not need to be pre-sorted;
    /// the implementation sorts them internally.
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> if any shard already
    /// contains data, so the second and subsequent calls fail once the first
    /// import has populated the tree. Streaming append-style ingestion
    /// must use <see cref="SetAsync(string, byte[], CancellationToken)"/>
    /// or the streaming bulk-load extension, which appends sorted chunks to each
    /// shard's right edge instead.
    /// </para>
    /// </summary>
    Task BulkLoadAsync(IReadOnlyList<KeyValuePair<string, byte[]>> entries, CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends one chunk of an ascending-ordered bulk-load stream, grafting the
    /// entries onto the right edge of each physical shard without splits. Unlike
    /// the one-shot <see cref="BulkLoadAsync(IReadOnlyList{KeyValuePair{string, byte[]}}, CancellationToken)"/>
    /// this is the incremental primitive behind a resumable, chunk-paged
    /// bulk-load (tree creation) protocol: a control-plane facade drives it once
    /// per chunk, carrying a caller-derived <paramref name="operationId"/> so a
    /// re-driven chunk is an idempotent no-op.
    /// <para>
    /// <paramref name="operationId"/> must be <b>stable per chunk</b>: the
    /// implementation derives a per-shard operation id of the form
    /// <c>"{operationId}-{shardIndex}-{hash of the keys}"</c>, and each shard records the last
    /// completed id, so re-driving the <b>same</b> chunk after a dropped
    /// connection reapplies nothing. Re-driving an <b>older</b> chunk - one a
    /// later chunk has already superseded on a shard, as a resumed stream that
    /// re-sends its whole unacknowledged window does - is a no-op too: a shard that
    /// holds every entry at or below its highest live key with the identical value
    /// recognises them as already grafted and skips them, so a re-driven chunk never
    /// grafts an entry twice. A chunk that changes any of those values is applied.
    /// </para>
    /// <para>
    /// The entries within a chunk, and the chunks across the whole stream, should
    /// be in <b>ascending key order</b>: per-shard order is preserved because
    /// hash-partitioning a globally sorted stream preserves the relative order
    /// within each partition, and that keeps every append on its shard's right
    /// edge. A chunk whose entries sort at or below rows a shard already holds is
    /// not refused: those entries are merged into the leaves that own their keys,
    /// and every key resolves last-writer-wins on its stamp, as on a replica.
    /// This mirrors the streaming
    /// <c>BulkLoadAsync(IAsyncEnumerable&lt;...&gt;, IGrainFactory, int)</c>
    /// extension, but with a caller-supplied, idempotent operation id per chunk.
    /// Enforces the whole-tree <see cref="LatticeOperation.BulkLoad"/> gate.
    /// </para>
    /// </summary>
    /// <param name="operationId">A stable-per-chunk operation id used to derive the idempotent per-shard operation ids. Must not be <c>null</c> or empty.</param>
    /// <param name="sortedEntries">The chunk's entries in ascending key order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of entries appended from this chunk (after any write interception).</returns>
    Task<int> BulkAppendChunkAsync(string operationId, IReadOnlyList<KeyValuePair<string, byte[]>> sortedEntries, CancellationToken cancellationToken = default);

    /// <summary>
    /// Soft-deletes the tree. The delete keeps one deletion record per tree id and
    /// immediately marks the tree's shards deleted, so subsequent reads and writes
    /// throw <see cref="InvalidOperationException"/>, and a grain reminder is
    /// registered to permanently purge them after the configured
    /// <see cref="LatticeOptions.SoftDeleteDuration"/> has elapsed. A call on an id
    /// already recorded as deleted is a no-op. If a purged tree id has been
    /// registered again, the retained purge record is cleared first and the
    /// delete acts on the live tree the id now names.
    /// <para>
    /// The delete acts on the logical tree. On a tree a resize, a shadow-cutover
    /// restore or a schema remediation has aliased to a physical copy, it marks the
    /// live copy the alias targets, which must have been created for this tree and
    /// be aliased by no other tree, and pins that copy for the recovery and purge
    /// that follow. It throws <see cref="InvalidOperationException"/> when the alias
    /// targets a tree this tree does not own, when another tree aliases this one,
    /// or while a resize, restore or remediation holds the tree's alias. A resize's
    /// retirement of its old copy is not a delete: it does not make the tree read as
    /// deleted.
    /// </para>
    /// </summary>
    Task DeleteTreeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Recovers a soft-deleted tree, restoring it to normal operation and
    /// cancelling its deferred purge. All data written before the delete is
    /// accessible again. Throws <see cref="InvalidOperationException"/> if the tree
    /// has not been deleted, while a purge is in progress, or if the purge has
    /// already completed (data is gone). Like <see cref="DeleteTreeAsync"/>, it acts
    /// on the logical tree: on an aliased tree it recovers the live copy the delete
    /// pinned. A live resized tree is not deleted, so recovering it throws.
    /// Recovery is accept-then-poll: the walk runs in the background and this call
    /// waits a bounded time for it, so it can return while the recovery is still in
    /// progress; a repeat call joins the running recovery rather than restarting it.
    /// </summary>
    Task RecoverTreeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Immediately purges a soft-deleted tree without waiting for the
    /// <see cref="LatticeOptions.SoftDeleteDuration"/> window to elapse.
    /// Permanently removes the tree's leaf and internal node state - including
    /// every leaf's persisted snapshot, its manifest and segment rows - and unregisters
    /// it. On an aliased tree it purges the live copy the delete pinned and
    /// unregisters both that copy and the logical tree. Throws <see cref="InvalidOperationException"/> if the tree has not been
    /// deleted. Once the purge completes, a read or delete of the id answers as
    /// an empty tree without registering it again; a write or an explicit create
    /// reuses the id for a new tree.
    /// <para>
    /// Accept-then-poll: the purge is recorded as in progress and its shard walk
    /// runs in the background on the tree's deletion coordinator, where no
    /// caller's response timeout can stop it part-way; a purge interrupted by a
    /// silo restart resumes from the last shard it recorded. This call then waits
    /// a bounded time - 15 seconds, or half the silo response timeout when that is
    /// shorter - and returns once the purge has completed or, for a tree too large
    /// to purge in that time, with it still running. Follow a running purge
    /// through the tree-admin deletion status, which reports it in progress with
    /// the number of shards finished. A call while a purge is running, or after it
    /// has completed, returns without error.
    /// </para>
    /// </summary>
    Task PurgeTreeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Resizes the tree by creating an online snapshot with new leaf and
    /// internal-node sizing values into a new physical tree, then swapping the
    /// tree alias so that all
    /// subsequent reads and writes are redirected to the resized tree. The old
    /// physical tree is soft-deleted and will be purged after the configured
    /// <see cref="LatticeOptions.SoftDeleteDuration"/>.
    /// <para>
    /// The tree ID is preserved - it becomes an alias to the new physical tree.
    /// The snapshot runs online: the tree stays available for reads and writes
    /// throughout, with writes accepted during the copy - typed CRDT delta
    /// applies and bulk appends included - shadow-forwarded to the new physical
    /// tree (see <see cref="SnapshotAsync"/>). After the alias swap, the tree
    /// serves the new sizing.
    /// Cache invalidation is automatic: different physical trees produce different
    /// leaf grain IDs, which create fresh cache grain instances.
    /// </para>
    /// <para>
    /// The copy is the same shard copy <see cref="SnapshotAsync"/> performs: it
    /// follows the tree's shard map, so every physical shard the map routes to -
    /// including one an adaptive shard split added above the pinned shard count -
    /// is copied and shadow-forwarded, and the alias swap carries the map over to
    /// the resized tree.
    /// </para>
    /// </summary>
    /// <param name="newMaxLeafKeys">The new maximum number of keys per leaf node. Must be greater than 1.</param>
    /// <param name="newMaxInternalChildren">The new maximum number of children per internal node. Must be greater than 2.</param>
    /// <param name="cancellationToken">Cancels orchestration before the resize coordinator is submitted. Once the coordinator accepts the request it runs to completion via reminders.</param>
    Task ResizeAsync(int newMaxLeafKeys, int newMaxInternalChildren, CancellationToken cancellationToken = default);

    /// <summary>
    /// Undoes the most recent resize by recovering the old physical tree,
    /// moving the logical tree back onto it together with the shard map that
    /// addresses its shards (one registry write), restoring the original
    /// registry configuration, and deleting the new snapshot tree. Available while a resize is still
    /// in flight - at any phase - and afterwards for as long as the old tree
    /// is within its <see cref="LatticeOptions.SoftDeleteDuration"/> window
    /// (before purge completes).
    /// <para>
    /// <b>Accept, then poll.</b> The undo is admitted even while a resize phase is
    /// in flight: the intent is persisted immediately and the resize coordinator
    /// unwinds at its next phase or snapshot-slice boundary. This call then waits a
    /// bounded time (well inside the default response timeout) for the unwind and
    /// returns either once it has finished or once the budget is spent with the
    /// undo still accepted and unwinding. Use <see cref="IsResizeUndoPendingAsync"/>
    /// to follow an unwind that outlasted the call. Retrying while an undo is
    /// pending is acknowledged again rather than refused.
    /// </para>
    /// <para>
    /// <b>Replicated trees.</b> A replicated tree cannot be undone once its alias
    /// has swapped onto the resized copy: writes that copy took may already have
    /// been shipped to a peer, and cross-cluster shipping never retracts them, so
    /// the undo would discard them on this cluster only. Resize the tree again,
    /// back to its previous sizing, instead. An undo before the swap is
    /// unaffected.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the call before the undo is accepted, or stops waiting for an accepted undo to finish; an accepted undo still runs to completion.</param>
    /// <exception cref="InvalidOperationException">
    /// Thrown if no resize exists to undo (the message names the most recent
    /// resize when it was already undone, so a retry after success is not read as a
    /// failure), or if the accepted unwind could not be applied - for example
    /// because the old tree has already been purged, or because the tree is
    /// replicated and its alias has already swapped onto the resized copy.
    /// </exception>
    Task UndoResizeAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Creates a snapshot of this tree into a new tree with the given
    /// <paramref name="destinationTreeId"/>, copying the live (not deleted, not
    /// expired) entries shard by shard with their versions and absolute
    /// expiries.
    /// <para>
    /// In <see cref="SnapshotMode.Offline"/> mode, every source shard the copy
    /// reads is locked (marked deleted, so its reads and writes fail) before
    /// any is copied, and stays locked until it has been copied, so no write can
    /// change a shard while it is copied.
    /// In <see cref="SnapshotMode.Online"/> mode, the source tree remains
    /// available for reads and writes throughout, and the writes it accepts
    /// while the copy runs are shadow-forwarded to the destination: point,
    /// batched and conditional writes, point and range deletes, merges, and the
    /// commit or abort of an atomic write. For each key the destination keeps
    /// whichever of the copied and the forwarded versions has the higher hybrid
    /// logical clock timestamp, so it is a mirror maintained while the copy
    /// runs rather than a point-in-time image. Typed CRDT delta applies
    /// (<see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[], CancellationToken)"/>,
    /// <see cref="ApplyCrdtDeltaManyAsync(List{KeyValuePair{string, byte[]}}, LatticeMergeMode, CancellationToken)"/>
    /// and the typed CRDT accessors built on them) and bulk appends
    /// (<see cref="BulkAppendChunkAsync"/>) are forwarded as the rows they
    /// stored, and where a CRDT row meets one the destination holds of its own
    /// the destination joins the two states rather than keeping the higher
    /// timestamp.
    /// </para>
    /// <para>
    /// In both modes the destination is registered with the source's shard map
    /// and split allocation mark, captured once no shard split or consolidation
    /// is running - the snapshot waits for one, and none starts until it ends -
    /// and the copy - and online the shadow forward - addresses every physical shard
    /// that map routes to, including one an adaptive shard split added above
    /// the pinned shard count, writing each into the destination shard with the
    /// same index. An entry is copied only when the map routes its key to the
    /// shard it was read from, so the stale copies a split leaves behind on the
    /// shard that gave its keys up are not carried over.
    /// </para>
    /// <para>
    /// The destination tree must not already exist: the snapshot creates it,
    /// and it inherits the source tree's shard count.
    /// </para>
    /// </summary>
    /// <param name="destinationTreeId">The ID for the new tree. Must not already exist.</param>
    /// <param name="mode">Whether to lock the source tree during the snapshot.</param>
    /// <param name="maxLeafKeys">Optional leaf sizing for the destination. If <c>null</c>, uses the library default.</param>
    /// <param name="maxInternalChildren">Optional internal node sizing for the destination. If <c>null</c>, uses the library default.</param>
    /// <param name="cancellationToken">Cancels orchestration before the snapshot coordinator is submitted. Once the coordinator accepts the request it runs to completion via reminders.</param>
    Task SnapshotAsync(string destinationTreeId, SnapshotMode mode, int? maxLeafKeys = null, int? maxInternalChildren = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns <c>true</c> if this tree is registered in the internal tree registry.
    /// A tree is registered on first use (its first options resolution or shard-root
    /// operation, reads included) and unregistered when its purge completes.
    /// <para>
    /// Authorized as a whole-tree <see cref="LatticeOperation.Read"/> through the
    /// registered access gate. A caller the gate denies is told the tree does not
    /// exist (<c>false</c>) rather than that it may not look, so existence is never
    /// disclosed to an unauthorized caller. With no authorization add-on registered
    /// every caller is allowed, at zero cost.
    /// </para>
    /// </summary>
    Task<bool> TreeExistsAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the IDs of all registered trees in sorted order.
    /// System-internal trees (prefixed with <c>_lattice_</c>) are excluded.
    /// Physical trees created by <see cref="ResizeAsync"/> and
    /// <see cref="SnapshotAsync"/> are included.
    /// </summary>
    Task<IReadOnlyList<string>> GetAllTreeIdsAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets or clears the per-tree override for event publication. When an
    /// override is set it takes priority over the silo-wide
    /// <see cref="LatticeOptions.PublishEvents"/>; when cleared (<paramref name="enabled"/>
    /// is <c>null</c>) the tree falls back to the silo option. The override
    /// is persisted on the tree's registry entry and survives silo restarts.
    /// <para>
    /// Propagation is best-effort: the silo activation that handled this call
    /// observes the change immediately; other activations refresh their cached
    /// value within a few seconds. Writes in flight at the moment of the change
    /// may emit events under the previous setting.
    /// </para>
    /// </summary>
    /// <param name="enabled">
    /// <c>true</c> to force publication on for this tree, <c>false</c> to force
    /// it off, or <c>null</c> to remove the override and inherit the silo default.
    /// </param>
    /// <param name="cancellationToken">Cancels the registry write.</param>
    Task SetPublishEventsEnabledAsync(bool? enabled, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets or clears this tree's durable-history retention policy: the
    /// <see cref="HistoryRetentionMode"/> applied to LWW value bytes in history
    /// revision rows and the age-bound <paramref name="window"/> after which a row
    /// expires. Each argument is independent - pass <c>null</c> for
    /// <paramref name="mode"/> to fall back to the default
    /// <see cref="HistoryRetentionMode.MetadataOnly"/>, or <c>null</c> for
    /// <paramref name="window"/> to remove the age bound. The override is persisted
    /// on the tree's registry entry and survives silo restarts.
    /// <para>
    /// This configures retention only; it does not by itself create or remove the
    /// history view. The retention policy is read by the view maintainer at drain
    /// time and never trips a view rebuild, so a change is absorbed forward
    /// (already-written rows keep their stamped shape; new rows adopt the new
    /// policy). Propagation is best-effort, mirroring
    /// <see cref="SetPublishEventsEnabledAsync"/>.
    /// </para>
    /// </summary>
    /// <param name="mode">
    /// The retention mode for LWW value bytes, or <c>null</c> to clear the override
    /// (defaulting to <see cref="HistoryRetentionMode.MetadataOnly"/>).
    /// </param>
    /// <param name="window">
    /// The age after which a revision row expires, or <c>null</c> for no age bound.
    /// Must be strictly positive when supplied.
    /// </param>
    /// <param name="cancellationToken">Cancels the registry write.</param>
    Task SetHistoryRetentionAsync(HistoryRetentionMode? mode, TimeSpan? window, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns this tree's effective durable-history retention policy: the
    /// resolved <see cref="HistoryRetentionMode"/> and the age-bound window (or
    /// <see cref="TimeSpan.Zero"/> for no age bound). Reflects the persisted
    /// per-tree override, falling back to the documented defaults
    /// (<see cref="HistoryRetentionMode.MetadataOnly"/>, no age bound) when no
    /// override is set.
    /// <para>
    /// Authorized as a whole-tree <see cref="LatticeOperation.Read"/> through the
    /// registered access gate, which throws
    /// <see cref="LatticeAuthorizationDeniedException"/> when the caller is denied.
    /// With no authorization add-on registered every caller is allowed, at zero cost.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the registry read.</param>
    Task<HistoryRetentionSettings> GetHistoryRetentionAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Merges all entries from <paramref name="sourceTreeId"/> into this tree
    /// using LWW semantics, preserving original timestamps. For each key present
    /// in both trees, the entry with the higher <see cref="Orleans.Lattice.HybridLogicalClock"/>
    /// timestamp wins. Tombstones are also merged, ensuring deletes propagate correctly.
    /// <para>
    /// The source tree remains unmodified. Source and target trees may have different
    /// shard counts - entries are re-hashed to the correct target shard during merge.
    /// </para>
    /// </summary>
    /// <param name="sourceTreeId">The tree to merge from. Must exist and differ from this tree.</param>
    /// <param name="cancellationToken">Cancels orchestration before the merge coordinator is submitted. Once the coordinator accepts the request it runs to completion via reminders.</param>
    Task MergeAsync(string sourceTreeId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns <c>true</c> if no merge operation is in progress for this tree -
    /// either the most recent merge has completed or no merge has ever been initiated.
    /// </summary>
    Task<bool> IsMergeCompleteAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns <c>true</c> if no snapshot operation is in progress for this tree -
    /// either the most recent snapshot has completed or no snapshot has ever been initiated.
    /// </summary>
    Task<bool> IsSnapshotCompleteAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns <c>true</c> if no resize operation is in progress for this tree -
    /// either the most recent resize has completed or no resize has ever been initiated.
    /// Answers without waiting for an in-flight resize phase. A completed resize
    /// reports <c>true</c> only once it has released the tree's alias reservation,
    /// so a <see cref="DeleteTreeAsync"/> issued as soon as this returns
    /// <c>true</c> is not refused as an alias operation in progress.
    /// </summary>
    Task<bool> IsResizeCompleteAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns <c>true</c> while an undo accepted by <see cref="UndoResizeAsync"/>
    /// is still unwinding, and <c>false</c> once it has finished or when no undo has
    /// been requested. Together with <see cref="IsResizeCompleteAsync"/> this
    /// distinguishes a resize that is running, one whose undo was accepted and is
    /// unwinding, and no resize at all: a pending undo takes precedence, since an
    /// undo of an already completed resize leaves <see cref="IsResizeCompleteAsync"/>
    /// reporting <c>true</c>. Answers without waiting for an in-flight resize phase.
    /// </summary>
    Task<bool> IsResizeUndoPendingAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Online reshard - grows or shrinks the tree to <paramref name="newShardCount"/>
    /// distinct physical shards. A larger count iteratively splits the
    /// largest-slot-owning existing shards; a smaller count iteratively folds
    /// the cheapest adjacent pairs of shards together through online shard
    /// consolidation. The tree continues to serve reads and writes throughout;
    /// every underlying split or fold drains the moving virtual slots online and
    /// then atomically swaps the <see cref="ShardMap"/>, so key routing shifts
    /// transparently. Returns once orchestration has been accepted by the
    /// coordinator grain; the migration then runs anchored by reminders so
    /// it survives silo restarts. Poll completion with
    /// <see cref="IsReshardCompleteAsync"/>.
    /// <para>
    /// <b>Grow or shrink.</b> <paramref name="newShardCount"/>
    /// must be at least <c>2</c> and at most the smaller of
    /// <see cref="Orleans.Lattice.BPlusTree.LatticeConstants.DefaultVirtualShardCount"/>
    /// (4096) and the number of virtual slots in the tree's
    /// <see cref="ShardMap"/> (fewer on a tree an installed app created with a
    /// declared virtual shard count); a value outside that range throws
    /// <see cref="ArgumentOutOfRangeException"/>. A request for the count the
    /// tree already has is a no-op. A shrink completes only once every fold it
    /// started has finished. A committed fold attempts to release each retired
    /// donor shard's leaves, internal nodes and write-ahead-log retention pins,
    /// leaving only a routing tombstone that redirects callers still holding an
    /// older shard map, but falls back to a routing-only retirement when the live
    /// map still routes a slot to the donor or the donor refuses retirement.
    /// An observably empty tree is instead re-pinned directly to any count in
    /// range, smaller or larger, without running a migration; its shard map is
    /// rebuilt over the same virtual slot count. Throws
    /// <see cref="InvalidOperationException"/> when a resize is in flight, and
    /// after a resize completes for as long as it can still be undone and the
    /// tree's previous physical copy still mirrors into the resized one - until
    /// that copy is purged, <see cref="LatticeOptions.SoftDeleteDuration"/> after
    /// the resize - because that shard-for-shard mirror cannot follow the splits
    /// and folds a reshard is made of.
    /// </para>
    /// <para>
    /// Idempotent: a call with the same <paramref name="newShardCount"/>
    /// while a reshard is in progress is a no-op. A call with a different
    /// target throws <see cref="InvalidOperationException"/>.
    /// </para>
    /// </summary>
    /// <param name="newShardCount">The desired number of distinct physical shards.</param>
    /// <param name="cancellationToken">Cancels orchestration before the reshard coordinator is submitted. Once the coordinator accepts the request it runs to completion via reminders.</param>
    Task ReshardAsync(int newShardCount, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns <c>true</c> if no reshard operation is in progress for this tree -
    /// either the most recent reshard has completed or no reshard has ever been initiated.
    /// </summary>
    Task<bool> IsReshardCompleteAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the effective routing context for this tree - the resolved
    /// physical tree ID (after registry alias resolution) and the per-tree
    /// <see cref="ShardMap"/>. Used by infrastructure helpers (e.g. the
    /// streaming bulk loader) that need to address shard grains directly
    /// without re-implementing alias resolution and shard-map fetching.
    /// <para>
    /// The snapshot is cached per activation and is not invalidated when a
    /// reshard, split or fold changes the map, or when a resize, resize undo,
    /// restore, restore revert, schema remediation or set-alias operation swaps the alias: a routed operation corrects it on its first
    /// stale-routing refusal, but a read that only enumerates the shards, names a
    /// shard by index or resolves the physical tree for a non-routed read never
    /// meets one. Such a caller, or one whose correctness depends on seeing a
    /// just-landed map, must use
    /// <see cref="GetRoutingAsync(bool, CancellationToken)"/> with
    /// <c>forceRefresh: true</c>. Every unforced caller in the library is listed,
    /// with its reason, by a structural guard test.
    /// </para>
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    ValueTask<RoutingInfo> GetRoutingAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Force-refresh overload of <see cref="GetRoutingAsync(CancellationToken)"/>.
    /// When <paramref name="forceRefresh"/> is <see langword="true"/>, the
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain"/> activation's cached <see cref="ShardMap"/>,
    /// cached resolved physical tree id (alias), and <see cref="RoutingInfo"/>
    /// are all invalidated before the routing snapshot is re-resolved.
    /// Used by external coordinators (e.g. the atomic-write saga's
    /// <c>CaptureShardAsync</c> / <c>MarkOneShardAsync</c> retry loops)
    /// whose stale-routing recovery would otherwise spin against the
    /// activation's cached snapshot indefinitely - the
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain"/> is a
    /// <c>StatelessWorkerPlacement</c> with
    /// per-activation routing caching, and its private invalidation
    /// hooks only fire on the grain's own internal stale-routing throws,
    /// so an external caller cannot otherwise force the cache to refresh.
    /// Clearing the alias as well is required to escape a
    /// <see cref="StaleTreeRoutingException"/> retry loop after an online
    /// resize or other alias cutover swapped the alias; refreshing only the shard map
    /// would re-resolve to the same stale physical tree id.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    ValueTask<RoutingInfo> GetRoutingAsync(bool forceRefresh, CancellationToken cancellationToken = default);

    // ── Diagnostics ─────────────────────────────────────

    /// <summary>
    /// Returns a <see cref="TreeDiagnosticReport"/> aggregating per-shard
    /// health - depth, live-key count, hotness, migration/bulk state - plus a
    /// bounded ring buffer of recent adaptive shard-split events. Consolidation
    /// folds are reflected in shard counts and per-shard migration state, but
    /// are not recorded in that split-event ring. Repeated calls
    /// are served from a short in-memory cache configured via
    /// <see cref="LatticeOptions.DiagnosticsCacheTtl"/> (default 5 seconds).
    /// <para>
    /// When <paramref name="deep"/> is <c>true</c>, each shard walks its leaf
    /// chain to aggregate tombstone-and-expired counts - populating
    /// <see cref="TreeDiagnosticReport.TotalTombstones"/> and the per-shard
    /// <see cref="ShardDiagnosticReport.Tombstones"/> /
    /// <see cref="ShardDiagnosticReport.TombstoneRatio"/> fields. Deep mode
    /// is cached independently of shallow mode; both modes page through the leaf
    /// chain, but deep mode asks each visited leaf to count tombstoned/expired rows
    /// instead of relying only on live-count metadata.
    /// </para>
    /// <para>
    /// Authorized as a whole-tree <see cref="LatticeOperation.Read"/> through the
    /// registered access gate, which throws
    /// <see cref="LatticeAuthorizationDeniedException"/> when the caller is denied.
    /// The report aggregates counts over every key in the tree, so a partial
    /// (prefix) grant is refused rather than narrowed. With no authorization
    /// add-on registered every caller is allowed, at zero cost.
    /// </para>
    /// </summary>
    /// <param name="deep">Whether to compute tombstone counts (walks the leaf chain per shard).</param>
    /// <param name="cancellationToken">Cancels the diagnostics fan-out between shard and leaf reads.</param>
    Task<TreeDiagnosticReport> DiagnoseAsync(bool deep = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns a byte-accurate <see cref="TreeStorageUsageReport"/> for this
    /// tree - WAL physical occupancy plus the logical row-payload footprint cached
    /// for snapshots and leaves. Snapshot and leaf bytes count UTF-8 key bytes
    /// plus value bytes, with a tombstone counting its key only. Unlike
    /// <see cref="DiagnoseAsync"/> (which reports entry counts), this surface
    /// reports retained bytes so operators can size storage and drive retention
    /// policy.
    /// <para>
    /// Repeated calls are served from a short in-memory cache configured via
    /// <see cref="LatticeOptions.StorageUsageCacheTtl"/> (default 10 seconds).
    /// A cache-miss fans out to every physical shard root (leaf and snapshot
    /// row-payload bytes) and every WAL partition (retained WAL bytes).
    /// </para>
    /// <para>
    /// When the configured <see cref="IWalStorageProvider"/> does not support
    /// byte accounting (it does not override
    /// <see cref="IWalStorageProvider.GetRetainedByteSizeAsync"/>), the WAL
    /// surface contributes <c>0</c> and
    /// <see cref="TreeStorageUsageReport.Partial"/> is set - the reported
    /// total is then a lower bound. The default in-memory provider and the
    /// Azure Table provider both support byte accounting.
    /// </para>
    /// <para>
    /// A shard root or WAL partition that fails or times out during the
    /// fan-out likewise contributes nothing and sets
    /// <see cref="TreeStorageUsageReport.Partial"/>, rather than contributing
    /// zeroes that would understate the tree while still presenting the total
    /// as complete. One failing surface never aborts the whole report. The
    /// fan-out is bounded by
    /// <see cref="LatticeOptions.MaxConcurrentStorageUsageSurfaces"/>, so a
    /// wide tree queries its shard roots in waves rather than all at once; the
    /// assembled figures are identical under any bound.
    /// </para>
    /// <para>
    /// Authorized as a whole-tree <see cref="LatticeOperation.Read"/> through the
    /// registered access gate, which throws
    /// <see cref="LatticeAuthorizationDeniedException"/> when the caller is denied.
    /// The report aggregates over every key in the tree, so a partial (prefix)
    /// grant is refused rather than narrowed. With no authorization add-on
    /// registered every caller is allowed, at zero cost.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the storage-usage fan-out before it begins.</param>
    Task<TreeStorageUsageReport> GetStorageUsageAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Pre-activates every <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain"/> for this tree so the
    /// first hot-path write does not pay first-touch Orleans activation cost
    /// (placement-directory round-trip, grain-storage <c>ReadStateAsync</c>,
    /// constructor execution) inline with caller latency. Resolves routing
    /// once, enumerates the physical shard indices from the current
    /// <see cref="ShardMap"/>, and issues a bounded-concurrency fan-out of
    /// the cheapest read-only probe on each shard root (currently
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.IsDeletedAsync"/>). Returns once every probe
    /// has completed.
    /// <para>
    /// Idempotent and safe to call repeatedly: re-activating an already-live
    /// shard root is a placement-directory lookup plus a single
    /// in-activation field read. Failures during warm-up are propagated as
    /// an <see cref="AggregateException"/> via <c>Task.WhenAll</c>; the
    /// caller decides whether to fail-fast or proceed with a partially-warm
    /// tree.
    /// </para>
    /// <para>
    /// Intended as an operational hook for ingest gateways and benchmark
    /// silos that need a non-zero warm-start: call after the silo has
    /// reported ready but before the first external write lands, so the
    /// cold-start placement-directory storm is absorbed while the silo is
    /// idle rather than against producer-driven flush concurrency.
    /// </para>
    /// <para>
    /// Requires whole-tree <see cref="LatticeOperation.Read"/> authorization on
    /// this tree, the same authority as <see cref="DiagnoseAsync"/> and
    /// <see cref="GetStorageUsageAsync"/>. Warm-up returns no key data, but it does
    /// fan out real activation work across every shard, so an unauthorized caller
    /// must not be able to direct that cost at a tree it does not hold a grant on.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the warm-up fan-out before the next shard probe is dispatched. In-flight probes are not cooperatively cancelled.</param>
    /// <exception cref="LatticeAuthorizationDeniedException">The caller is not authorized to read this tree.</exception>
    Task WarmUpAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns a deterministic XxHash128 <see cref="LeafProjectionDigest"/>
    /// for the physical shard at <paramref name="shardIndex"/>. Used by
    /// operators and chaos tests to detect cross-silo divergence the
    /// moment the per-shard write-ahead log (WAL) becomes the rebuild
    /// source of truth - two silos that have applied the same
    /// prefix of the same WAL produce byte-identical digests.
    /// <para>
    /// The shard digest is read in a single grain call from the shard's root:
    /// every internal node maintains an XOR fold of its descendant leaves'
    /// running projection hashes, updated incrementally as each leaf publishes
    /// its digest upward, and the shard digest is XxHash128 of that fold, the
    /// summed entry count and the maximum projection-checkpoint offset across
    /// descendant leaves (a single-leaf shard returns that leaf's own digest).
    /// Divergence at any leaf therefore surfaces in the shard total, and the
    /// reported entry count and checkpoint offset let a digest mismatch be
    /// triaged quickly.
    /// </para>
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> when the per-tree
    /// <see cref="LatticeOptions.MaintainProjectionDigest"/> opt-out is
    /// set to <c>false</c>: the persisted aggregates are not maintained
    /// in that mode, so polling the digest would return stale bytes; the
    /// API fails loudly instead.
    /// </para>
    /// </summary>
    /// <param name="shardIndex">The physical shard index resolved from the per-tree <c>ShardMap</c>.</param>
    /// <param name="cancellationToken">Cancels the read before the shard's digest is fetched.</param>
    Task<LeafProjectionDigest> GetLeafProjectionDigestAsync(int shardIndex, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns a deterministic XxHash128 <see cref="LeafProjectionDigest"/>
    /// for the half-open key range [<paramref name="startKeyInclusive"/>,
    /// <paramref name="endKeyExclusive"/>) of the physical shard at
    /// <paramref name="shardIndex"/> - the range-scoped analogue of
    /// <see cref="GetLeafProjectionDigestAsync"/>. A <see langword="null"/>
    /// bound denotes negative infinity (<paramref name="startKeyInclusive"/>)
    /// or positive infinity (<paramref name="endKeyExclusive"/>); passing
    /// both as <see langword="null"/> yields a digest byte-identical to
    /// <see cref="GetLeafProjectionDigestAsync"/> for the same shard.
    /// <para>
    /// This is the core primitive that backs the cross-cluster anti-entropy
    /// Merkle-walk localisation: a host-supplied digest-probe transport (e.g.
    /// the gRPC binding) folds an arbitrary separator-key-bounded subtree
    /// into a comparable digest so a divergent shard can be narrowed to a
    /// leaf or key range rather than re-shipping the whole in-range WAL. The
    /// fold is content-only: the per-entry contribution does not depend on
    /// the local WAL replay position, so two clusters holding the same
    /// logical entries in the range compute the same raw fold independent of
    /// how each cluster physically split its leaves. The shape still folds
    /// the max-reduced checkpoint offset (so a full-range probe matches the
    /// same-cluster whole-shard digest), but cross-cluster repair precision
    /// is delivered by the peer high-water-mark bound, not by this hash.
    /// </para>
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> when the per-tree
    /// <see cref="LatticeOptions.MaintainProjectionDigest"/> opt-out is set
    /// to <c>false</c>, and <see cref="ArgumentOutOfRangeException"/> when
    /// <paramref name="shardIndex"/> is not a physical shard of this tree -
    /// matching <see cref="GetLeafProjectionDigestAsync"/>.
    /// </para>
    /// </summary>
    /// <param name="shardIndex">The physical shard index resolved from the per-tree <c>ShardMap</c>.</param>
    /// <param name="startKeyInclusive">Inclusive lower key bound, or <see langword="null"/> for unbounded below.</param>
    /// <param name="endKeyExclusive">Exclusive upper key bound, or <see langword="null"/> for unbounded above.</param>
    /// <param name="cancellationToken">Cancels the range descent before the next node.</param>
    Task<LeafProjectionDigest> GetLeafProjectionDigestForRangeAsync(
        int shardIndex,
        string? startKeyInclusive,
        string? endKeyExclusive,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Operator-tooling rebuild: clears the materialised projection
    /// state (entries, projection hash, persisted checkpoint offset,
    /// pending-tx machinery) on every leaf in the shard's chain and
    /// forces each leaf to deactivate, so its next activation
    /// re-materialises the projection through the ordinary
    /// activation-time path. That path first reloads the leaf's
    /// captured snapshot where a usable one exists - the rebuild neither
    /// clears nor bypasses a readable one - and then replays the write-ahead log
    /// after it: each partition the snapshot covers replays only the
    /// entries after the snapshot's captured offset, and a partition no
    /// snapshot covers replays from its oldest readable entry.
    /// Topology-bearing slots (tree id, shard index, sibling pointers,
    /// key range bounds, parent pointer, split markers) are preserved
    /// verbatim so the rebuild observes the same WAL-filter ownership
    /// context the pre-rebuild leaves used.
    /// <para>
    /// Only the part of the projection no snapshot covers is re-derived
    /// from the write-ahead log. A row the snapshot captured wrongly -
    /// after a corrupt-projection incident or a projection bug - survives
    /// the rebuild unless a later log entry for that key replaces it, and
    /// log entries trimmed before any snapshot captured them are not
    /// recovered: the leaf rebuilds from what survives. For the same
    /// reason, a rebuild is how a leaf refused with
    /// <see cref="LeafProjectionStaleException"/> is brought back into
    /// service once the loss of the trimmed range is accepted. A replay over
    /// <see cref="LatticeOptions.MaxLeafReplayEntries"/> is not a reason to
    /// rebuild: that budget is advisory, and an over-budget leaf replays
    /// anyway.
    /// </para>
    /// <para>
    /// It is also how a leaf whose snapshot is permanently unreadable is brought
    /// back. Such a leaf fails every replay closed, because under coverage-gated
    /// write-ahead-log trimming the snapshot may be the only durable copy of the
    /// prefix it covers. The rebuild clears a snapshot that is present but proven
    /// unreadable (an unreadable row payload, or a missing or unreadable segment),
    /// logging a warning that names the accepted loss, so the next activation
    /// rebuilds from the log that survives. A readable or absent snapshot is left
    /// alone, and a snapshot load that throws fails the rebuild rather than
    /// discarding a snapshot that may merely have been unreachable.
    /// </para>
    /// <para>
    /// The operator surface deliberately does not expose "edit the
    /// projection in place" or "skip a WAL entry" - those would defeat
    /// the determinism contract. The recourse for a deterministically
    /// failing entry is the replication dead-letter queue or, for a
    /// structural rewrite, an explicit compensating WAL entry committed
    /// via <c>MutationCategory.Maintenance</c>.
    /// </para>
    /// <para>
    /// Failures propagate. A transient storage failure on a single leaf
    /// aborts the fan-out with the unaffected leaves' rebuilds already
    /// applied; the operation is safe to retry because every leaf
    /// rebuild is independently idempotent. The leaf that failed keeps its
    /// persisted state, but its live activation has already discarded its
    /// in-memory projection and is not deactivated, so retry until the
    /// call succeeds.
    /// </para>
    /// </summary>
    /// <param name="shardIndex">The physical shard index resolved from the per-tree <c>ShardMap</c>.</param>
    /// <param name="cancellationToken">Cancels the rebuild fan-out before the next leaf.</param>
    Task RebuildLeafProjectionAsync(int shardIndex, CancellationToken cancellationToken = default);

    /// <summary>
    /// Operator-tooling tombstone-compaction request: schedules an
    /// out-of-cycle compaction pass scoped to a single physical shard,
    /// bypassing the per-shard cooldown gate that the policy-trigger
    /// path enforces. Useful for triage when an operator suspects a
    /// shard has accumulated a tombstone backlog and wants to reap
    /// before the next reminder tick. Returns <see langword="false"/>
    /// when compaction is disabled
    /// (<see cref="LatticeOptions.TombstoneGracePeriod"/> =
    /// <see cref="Timeout.InfiniteTimeSpan"/>) or when a pass is
    /// already in flight; returns <see langword="true"/> when the
    /// request was accepted and the coordinator transitioned into a
    /// scoped pass.
    /// </summary>
    /// <param name="shardIndex">The physical shard index resolved from the per-tree <c>ShardMap</c>.</param>
    /// <param name="cancellationToken">Cancels the dispatch before the coordinator grain call.</param>
    Task<bool> CompactShardAsync(int shardIndex, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the largest materialiser-lag estimate across every physical
    /// shard of this tree. For each shard the lag is the sum, over the tree's
    /// WAL partitions, of the partition's WAL head minus the minimum
    /// projection checkpoint across that shard's leaf chain, each term clamped
    /// at zero. A WAL head is the next offset to be assigned and a checkpoint
    /// the last offset applied, so a caught-up shard with a non-empty WAL
    /// still reports a small positive value; the result is <c>0</c> only when
    /// every term clamps to zero, as on an empty WAL. The per-leaf checkpoint
    /// read is each leaf's partition-0 checkpoint, applied to every
    /// partition's head, so on a multi-partition tree the figure is an
    /// estimate. Read a steady value as caught up and a growing one as falling
    /// behind; it is the back-pressure signal that complements the
    /// replication receiver's apply-lag gauge.
    /// </summary>
    /// <param name="cancellationToken">Cancels the per-shard fan-out before the next shard.</param>
    Task<long> GetMaterialiserLagAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Reports every leaf in this tree that is spliced into a shard's sibling
    /// chain but unreachable by descent from that shard's root, without
    /// changing anything.
    /// <para>
    /// Such a leaf - an <i>orphan</i> - is left behind by a split interrupted
    /// after it linked the new sibling into the chain but before its parent
    /// learned about it. It is not cosmetic. Every leaf publishes a
    /// write-ahead-log materialiser pin and the trim floor is the minimum over
    /// all of them, so a leaf nothing routes to never checkpoints, its pin
    /// never advances, and the floor never rises. The WAL then never trims,
    /// and because compaction runs strictly downstream of trim it never
    /// compacts: <b>one orphan removes every bound on the tree's WAL
    /// growth</b>, permanently, and no amount of ordinary maintenance recovers
    /// it. The cause was fixed in issue 3265; this pair of verbs is the repair
    /// path for a tree that had already acquired one (issue 3269).
    /// </para>
    /// <para>
    /// This verb reaches its verdict with the same code
    /// <see cref="RepairOrphanedLeavesAsync"/> uses, so a leaf reported
    /// <see cref="OrphanedLeafDisposition.Repairable"/> here is one the repair
    /// would act on, and a refusal here is the refusal the repair would make.
    /// Run it first.
    /// </para>
    /// <para>
    /// <b>One call is one bounded batch.</b> It walks until its work budget is
    /// spent and then returns, naming where to resume in
    /// <see cref="OrphanedLeafRepairReport.ResumeFrom"/>; drive it until
    /// <see cref="OrphanedLeafRepairReport.IsComplete"/> is
    /// <see langword="true"/>. Until then an empty
    /// <see cref="OrphanedLeafRepairReport.Findings"/> says only that the part
    /// of the tree this batch reached was clean, which is not the same claim.
    /// </para>
    /// </summary>
    /// <param name="resumeFrom">
    /// The previous batch's <see cref="OrphanedLeafRepairReport.ResumeFrom"/>,
    /// passed back unaltered, or <see langword="null"/> to start a new pass at
    /// the first shard. Rejected if it is not a token this surface produced.
    /// </param>
    /// <param name="cancellationToken">Cancels the walk before the next batch.</param>
    Task<OrphanedLeafRepairReport> InspectOrphanedLeavesAsync(
        string? resumeFrom = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Opt-in read-only orphan audit that examines every key, up to the per-leaf
    /// 100,000-key safety bound, rather than stopping at the first miss. Costs
    /// O(KeyCount) descents and owner reads per orphan. The ordinary inspection
    /// and repair keep their first-miss behavior. Drive bounded batches with
    /// ResumeFrom, and read gaps before interpreting totals as a complete census.
    /// The default implementation throws <see cref="NotSupportedException"/> so
    /// existing implementations remain compatible without falsely reporting zero damage.
    /// </summary>
    Task<OrphanedLeafRepairReport> SurveyOrphanedLeavesAsync(
        string? resumeFrom = null,
        CancellationToken cancellationToken = default) =>
        throw new NotSupportedException(
            "This implementation does not support the orphaned-leaf survey. Implement SurveyOrphanedLeavesAsync to provide a census.");

    /// <summary>
    /// Unsplices the descent-unreachable leaves of this tree that can be
    /// proven safe to remove, retiring the write-ahead-log materialiser pins
    /// that were gating the trim floor, and reports what it did.
    /// <para>
    /// See <see cref="InspectOrphanedLeavesAsync"/> for what an orphaned leaf
    /// is and why one is worth an operator's attention. Run that verb first:
    /// it makes the same decisions this one does and mutates nothing.
    /// </para>
    /// <para>
    /// <b>It fails closed, and that is the load-bearing property.</b> A leaf
    /// is removed only once this has proven that no descent reaches it - which
    /// makes its rows frozen, because routing is a total function and nothing
    /// can be routed there - and, key by key, that every row it holds is
    /// readable from the descent-reachable leaf that owns that key. A leaf
    /// that fails any check is left exactly as it was found and reported with
    /// a <see cref="OrphanedLeafDisposition"/> saying which check it failed.
    /// Nothing is assumed about whether an orphan's keys are duplicated
    /// elsewhere; they are checked.
    /// </para>
    /// <para>
    /// Safe to re-run, and that is what makes a retry safe rather than
    /// dangerous. A leaf already removed is gone from the chain, a leaf
    /// refused is refused again on the same evidence, and an interrupted
    /// removal is completed by the next pass. Re-running from
    /// <see langword="null"/> therefore cannot double-repair anything; it costs
    /// only the walk.
    /// </para>
    /// <para>
    /// <b>One call is one bounded batch, and this is the fix for issue
    /// 3302.</b> An earlier revision drove every shard and every batch inside
    /// one grain call, so on a damaged tree it outran the client's response
    /// deadline: the caller was handed a <c>TimeoutException</c> while the
    /// grain went on to complete the repair, discarding the report of what it
    /// had done. Drive this verb until
    /// <see cref="OrphanedLeafRepairReport.IsComplete"/> is
    /// <see langword="true"/>, passing each report's
    /// <see cref="OrphanedLeafRepairReport.ResumeFrom"/> to the next call.
    /// </para>
    /// <para>
    /// <b>If you do see a timeout, the return value is not authoritative -
    /// the audit is.</b> A lost reply is indistinguishable from a failure at
    /// the call site, so do not infer from it that nothing happened. Run
    /// <see cref="InspectOrphanedLeavesAsync"/>, which mutates nothing and
    /// reaches its verdict with this same code, and let it establish the true
    /// state before deciding anything. The whole loop is
    /// <c>audit -&gt; repair to completion -&gt; re-audit</c>, and the
    /// re-audit is not optional.
    /// </para>
    /// </summary>
    /// <param name="resumeFrom">
    /// The previous batch's <see cref="OrphanedLeafRepairReport.ResumeFrom"/>,
    /// passed back unaltered, or <see langword="null"/> to start a new pass at
    /// the first shard. Rejected if it is not a token this surface produced.
    /// </param>
    /// <param name="cancellationToken">Cancels the walk before the next batch.</param>
    Task<OrphanedLeafRepairReport> RepairOrphanedLeavesAsync(
        string? resumeFrom = null,
        CancellationToken cancellationToken = default);

    // ── Stateful cursors ────────────────────────────────

    /// <summary>
    /// Opens a stateful key-enumeration cursor over the given range and
    /// returns an opaque cursor ID that callers pass to
    /// <see cref="NextKeysAsync"/> and <see cref="CloseCursorAsync"/>.
    /// Unlike <see cref="KeysAsync"/> (stateless, bounded by
    /// <see cref="LatticeOptions.MaxScanRetries"/>), a cursor checkpoints its
    /// progress server-side after every page so long-running scans survive
    /// silo failovers, client restarts, and topology changes (shard splits).
    /// </summary>
    /// <param name="startInclusive">Inclusive lower bound, or <c>null</c> for the first key.</param>
    /// <param name="endExclusive">Exclusive upper bound, or <c>null</c> for the end of the tree.</param>
    /// <param name="reverse">When <c>true</c>, the cursor walks keys in descending lexicographic order.</param>
    /// <param name="pointInTime">
    /// When <c>true</c>, the cursor captures a saga-decision snapshot at
    /// open time and serves every subsequent <see cref="NextKeysAsync"/>
    /// page against that same snapshot, so a multi-page scan is
    /// linearizable against atomic-write sagas committing concurrently
    /// with the cursor. The captured snapshot is pinned by the
    /// tree's saga-decision registry shards against tombstone-prune eviction
    /// for the cursor's lifetime; a step past
    /// <see cref="LatticeOptions.MaxCursorSnapshotPinTtl"/> throws
    /// <see cref="LatticeCursorSnapshotExpiredException"/>, and opening a
    /// point-in-time cursor when any touched registry shard would exceed its
    /// pin footprint cap throws
    /// <see cref="LatticeCursorRegistryPinExhaustedException"/>.
    /// </param>
    /// <param name="cancellationToken">Cancels the open before any state is persisted.</param>
    /// <returns>An opaque cursor handle scoped to this tree.</returns>
    Task<string> OpenKeyCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="OpenKeyCursorAsync"/>, but persists the predicate IR
    /// <paramref name="predicate"/> on the cursor spec so every page yields
    /// only keys whose value matches, server-side. The IR survives silo
    /// failover (the spec is persisted) and composes with point-in-time mode.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<string> OpenKeyCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a stateful entry-enumeration cursor. Semantically identical to
    /// <see cref="OpenKeyCursorAsync"/> but yields
    /// <see cref="KeyValuePair{TKey,TValue}"/> via <see cref="NextEntriesAsync"/>.
    /// </summary>
    Task<string> OpenEntryCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="OpenEntryCursorAsync"/>, but persists the predicate IR
    /// <paramref name="predicate"/> on the cursor spec so every page yields
    /// only entries whose value matches, server-side.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<string> OpenEntryCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, bool pointInTime = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a zero-observable-writes snapshot key cursor over the given
    /// range. Every page is served against a tree-wide
    /// <see cref="LatticeSnapshotCoordinate"/> captured at open time, so
    /// foreground non-saga writes, atomic-write sagas, range deletes,
    /// replication apply, and topology changes that commit after the
    /// capture are all invisible to the cursor's view. The
    /// <see cref="LatticeOptions.MaxSnapshotReplayEntries"/> gate
    /// rejects an open whose deepest shard's frozen baseline would
    /// exceed that many rows; a snapshot whose frozen baseline can no
    /// longer be loaded (lost before it became durable, or reclaimed
    /// after <see cref="LatticeOptions.SnapshotBaselineTtl"/> of
    /// inactivity) throws <see cref="LatticeSnapshotExpiredException"/>
    /// on the next step.
    /// <para>
    /// The capture is bounded by the cursor, not by this call: the open admits
    /// the cursor and returns once the capture completes or a bounded wait
    /// elapses, so it cannot overrun the response timeout on a wide or loaded
    /// tree. While the capture is still pending, a step returns an empty page
    /// with <c>HasMore</c> set; keep paging until <c>HasMore</c> is
    /// <c>false</c>. A capture failure (including the replay-budget refusal)
    /// is thrown once, from the open or from the next step. If the silo
    /// hosting the cursor is lost before the capture completes, later steps
    /// fail closed because the cursor was never opened; reopen it.
    /// </para>
    /// </summary>
    /// <param name="startInclusive">Inclusive lower bound, or <c>null</c> for the first key.</param>
    /// <param name="endExclusive">Exclusive upper bound, or <c>null</c> for the end of the tree.</param>
    /// <param name="reverse">When <c>true</c>, the cursor walks keys in descending lexicographic order.</param>
    /// <param name="cancellationToken">Cancels the open before any state is persisted.</param>
    /// <returns>An opaque cursor handle scoped to this tree.</returns>
    Task<string> OpenSnapshotKeyCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="OpenSnapshotKeyCursorAsync"/>, but persists the
    /// predicate IR <paramref name="predicate"/> on the cursor spec so every
    /// snapshot page yields only matching keys. The filter composes with the
    /// frozen per-shard baselines the snapshot serves.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<string> OpenSnapshotKeyCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a zero-observable-writes snapshot entry cursor. Semantically
    /// identical to <see cref="OpenSnapshotKeyCursorAsync"/> but yields
    /// <see cref="KeyValuePair{TKey,TValue}"/> via
    /// <see cref="NextEntriesAsync"/>.
    /// </summary>
    Task<string> OpenSnapshotEntryCursorAsync(string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="OpenSnapshotEntryCursorAsync"/>, but persists the
    /// predicate IR <paramref name="predicate"/> on the cursor spec so every
    /// snapshot page yields only matching entries.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<string> OpenSnapshotEntryCursorWherePredicateAsync(LatticePredicateNode predicate, string? startInclusive = null, string? endExclusive = null, bool reverse = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Opens a stateful, resumable range-delete cursor over
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// Each <see cref="DeleteRangeStepAsync"/> call tombstones at most
    /// <c>maxToDelete</c> keys and persists progress so the operation can be
    /// resumed across silo failovers. The unbounded
    /// <see cref="DeleteRangeAsync"/> remains available for short ranges.
    /// </summary>
    Task<string> OpenDeleteRangeCursorAsync(string startInclusive, string endExclusive, CancellationToken cancellationToken = default);

    /// <summary>
    /// Like <see cref="OpenDeleteRangeCursorAsync"/>, but each
    /// <see cref="DeleteRangeStepAsync"/> tombstones only the in-range keys whose
    /// value matches the server-side predicate IR <paramref name="predicate"/>.
    /// The predicate is persisted on the cursor spec, so a durable cursor that
    /// reactivates after a silo failover re-applies the identical filter and the
    /// continuation tombstones the same logical set. Each step records its matched
    /// key set in the WAL so replay and replication reproduce it without
    /// re-evaluating the predicate. Intended to be reached through the typed
    /// <c>OpenDeleteRangeCursorAsync&lt;T&gt;</c> extension, which compiles the
    /// predicate expression to IR.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    Task<string> OpenDeleteRangeCursorWherePredicateAsync(LatticePredicateNode predicate, string startInclusive, string endExclusive, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the next page of up to <paramref name="pageSize"/> keys from
    /// the cursor identified by <paramref name="cursorId"/>. Returns an empty
    /// page with <see cref="LatticeCursorKeysPage.HasMore"/> <c>false</c>
    /// once the cursor is fully drained. Throws
    /// <see cref="InvalidOperationException"/> if the cursor was not opened,
    /// has been closed, or was opened for a different kind of scan.
    /// </summary>
    Task<LatticeCursorKeysPage> NextKeysAsync(string cursorId, int pageSize, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the next page of up to <paramref name="pageSize"/> entries
    /// from the cursor identified by <paramref name="cursorId"/>. See
    /// <see cref="NextKeysAsync"/> for exhaustion and error semantics.
    /// </summary>
    Task<LatticeCursorEntriesPage> NextEntriesAsync(string cursorId, int pageSize, CancellationToken cancellationToken = default);

    /// <summary>
    /// Advances a delete-range cursor by up to <paramref name="maxToDelete"/>
    /// keys and returns the resulting progress. Safe to call again after
    /// <see cref="LatticeCursorDeleteProgress.IsComplete"/> becomes <c>true</c> -
    /// subsequent calls are idempotent no-ops.
    /// </summary>
    Task<LatticeCursorDeleteProgress> DeleteRangeStepAsync(string cursorId, int maxToDelete, CancellationToken cancellationToken = default);

    /// <summary>
    /// Closes the cursor identified by <paramref name="cursorId"/>, clears
    /// its persisted state, and releases the underlying grain activation.
    /// Idempotent - calling on an unknown or already-closed cursor is a
    /// no-op.
    /// </summary>
    Task CloseCursorAsync(string cursorId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads one page of a key's revision timeline, oldest revision first. The
    /// primary path is a prefix scan over this tree's durable per-key history view
    /// (enabled via a runtime <c>LatticeHistoryView</c>): the view stores one
    /// append-only revision row per source mutation at <c>{key}/{encodedHlc}</c>, so
    /// a single half-open range scan returns the key's timeline in hybrid-logical-
    /// clock order. That path is bounded only by the view's configured retention age
    /// - it stays readable after source write-ahead-log garbage collection has
    /// trimmed the original entries - so it never reports truncation
    /// (<see cref="EntryHistoryPage.Truncated"/> is <see langword="false"/> and
    /// <see cref="EntryHistoryPage.Source"/> is <see cref="EntryHistorySource.View"/>).
    /// <para>
    /// When no history view is enabled the call falls back, best-effort, to the
    /// retained source write-ahead-log window: the surviving suffix of mutations for
    /// the key above the current per-partition garbage-collection trim point. That
    /// window is bounded below by write-ahead-log garbage collection, so it honestly
    /// reports truncation (<see cref="EntryHistoryPage.Truncated"/> and
    /// <see cref="EntryHistoryPage.EarliestAvailable"/>) and tags the page
    /// <see cref="EntryHistorySource.WalWindow"/>. The fallback reads through the
    /// commit-log read seam registered by <c>AddLattice</c>; on a host that did not
    /// register it the page is empty and tagged
    /// <see cref="EntryHistorySource.None"/>.
    /// </para>
    /// <para>
    /// The read is non-mutating: it scans the history-view tree (or the
    /// write-ahead-log) directly and never perturbs the view maintainer or its
    /// cursor pins.
    /// </para>
    /// </summary>
    /// <param name="key">The source key whose revision timeline is read. Must not be <see langword="null"/>.</param>
    /// <param name="fromHlc">Inclusive lower bound on revision timestamp, or <see langword="null"/> for the oldest available.</param>
    /// <param name="toHlc">Inclusive upper bound on revision timestamp, or <see langword="null"/> for the newest available.</param>
    /// <param name="limit">Maximum revisions in the page; clamped to a bounded ceiling. Must be greater than zero.</param>
    /// <param name="continuation">An opaque token from a prior page's <see cref="EntryHistoryPage.Continuation"/>, or <see langword="null"/> to start from the beginning.</param>
    /// <param name="cancellationToken">Cancels the scan.</param>
    Task<EntryHistoryPage> ScanEntryHistoryAsync(
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int limit,
        string? continuation,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads one page of a key's revision timeline in the chosen direction. With
    /// <paramref name="reverse"/> <see langword="false"/> this is exactly
    /// <see cref="ScanEntryHistoryAsync(string, HybridLogicalClock?, HybridLogicalClock?, int, string?, CancellationToken)"/>.
    /// With <paramref name="reverse"/> <see langword="true"/> the first page holds the
    /// newest in-range revisions, newest first, and each continuation pages backwards
    /// to older revisions, so a newest-first timeline can show its latest changes
    /// without first paging through the whole retained history. A continuation token
    /// is only meaningful to a call made in the same direction as the call that
    /// returned it.
    /// </summary>
    /// <param name="key">The source key whose revision timeline is read. Must not be <see langword="null"/>.</param>
    /// <param name="fromHlc">Inclusive lower bound on revision timestamp, or <see langword="null"/> for the oldest available.</param>
    /// <param name="toHlc">Inclusive upper bound on revision timestamp, or <see langword="null"/> for the newest available.</param>
    /// <param name="limit">Maximum revisions in the page; clamped to a bounded ceiling. Must be greater than zero.</param>
    /// <param name="continuation">An opaque token from a prior page's <see cref="EntryHistoryPage.Continuation"/> read in the same direction, or <see langword="null"/> to start from the first page.</param>
    /// <param name="reverse">When <see langword="true"/>, pages from the newest revision backwards and orders each page newest first.</param>
    /// <param name="cancellationToken">Cancels the scan.</param>
    Task<EntryHistoryPage> ScanEntryHistoryAsync(
        string key,
        HybridLogicalClock? fromHlc,
        HybridLogicalClock? toHlc,
        int limit,
        string? continuation,
        bool reverse,
        CancellationToken cancellationToken = default);
}
