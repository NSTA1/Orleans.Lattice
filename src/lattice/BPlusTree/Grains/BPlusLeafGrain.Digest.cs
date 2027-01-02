using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Leaf-side projection-digest implementation. Maintains a running
/// 16-byte XOR-fold over per-entry XxHash128 contributions in
/// <c>state.State.ProjectionHash</c>, updated incrementally on every
/// mutation through <see cref="UpdateProjectionHash(string, in LwwValue{byte[]}?, in LwwValue{byte[]}?)"/>.
/// The public <see cref="BPlusLeafGrain.GetProjectionDigestAsync"/>
/// reads that field and folds in the entry count and
/// <c>ProjectionCheckpointOffset</c> via XxHash128, so two silos that have
/// applied the same prefix of the same WAL produce byte-identical
/// digests in O(1) per call rather than O(entries). XxHash128 is a
/// non-cryptographic hash chosen for its uniform output distribution
/// (which the XOR-fold algebra requires) and ~10x lower CPU cost than
/// SHA-256 on the per-mutation hot path; the digest is a drift-detection
/// fingerprint, not an authentication tag, so collision resistance against
/// an adversary is not required.
/// <para>
/// When <see cref="LatticeOptions.MaintainProjectionDigest"/> is set to
/// <c>false</c> the funnels (<c>StoreEntry</c> / <c>RemoveEntry</c>) take a
/// trimmed path that skips both the XOR fold and the upward
/// <c>ChildDigestSnapshot</c> publication, and
/// <see cref="GetProjectionDigestAsync"/> throws
/// <see cref="InvalidOperationException"/> so callers cannot observe a
/// stale aggregate. The persisted <c>ProjectionHash</c> column is left
/// untouched across the quiescent period; mutations resume incremental
/// maintenance from the persisted bytes the next time the option flips
/// back to <c>true</c>.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    private const int ProjectionHashSize = 16;

    /// <summary>
    /// Stack budget, in bytes, for the UTF-8 scratch a length-prefixed string
    /// field is transcoded into before it is fed to the contribution hasher.
    /// Comfortably covers every ordinary Lattice key, origin id and replica
    /// id, so a contribution stays allocation-free.
    /// </summary>
    private const int DigestScratchBytes = 256;

    /// <summary>
    /// Width, in bytes, of the fixed metadata block a single entry contributes:
    /// an 8-byte wall-clock tick count, a 4-byte HLC counter, a one-byte
    /// tombstone flag and an 8-byte expiry tick count, staged contiguously and
    /// emitted as one <c>Append</c>.
    /// </summary>
    private const int EntryFieldBlockBytes = 21;

    /// <summary>
    /// Stack budget for the per-contribution scratch span. Covers
    /// <see cref="EntryFieldBlockBytes"/> rounded up to a machine word, which
    /// also satisfies the widest span any field helper slices out of it
    /// (<see cref="FeedVectorClock"/> stages a 12-byte clock pair).
    /// </summary>
    private const int EntryScratchBytes = 24;

    /// <summary>
    /// Width, in bytes, of the staged (wall-clock ticks, counter) pair a single
    /// vector-clock replica contributes. Callers of
    /// <see cref="FeedVectorClock"/> must pass a scratch span at least this
    /// wide.
    /// </summary>
    private const int ClockPairBytes = 12;

    /// <summary>
    /// Width, in bytes, of the little-endian length prefix that precedes every
    /// string field, reserved at the head of the staging buffer so the prefix
    /// and the transcoded body leave as one <c>Append</c>.
    /// </summary>
    private const int LengthPrefixBytes = 4;

    /// <summary>
    /// Cached <see cref="T:System.IO.Hashing.XxHash128"/> reused across every per-entry
    /// contribution computed inside this grain activation. Lazily
    /// created on first use and reset (not recreated) between
    /// contributions via <c>TryGetHashAndReset</c>.
    /// Caching matters because every mutation may produce one or two
    /// contributions (insert vs replace), and a freshly-allocated
    /// hasher per call would dominate the fold's allocation profile
    /// on the hot path.
    /// </summary>
    private XxHash128? _entryHasher;

    /// <summary>
    /// Internal hook invoked from <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>'s
    /// <c>OnDeactivateAsync</c> to release the cached hasher.
    /// <see cref="T:System.IO.Hashing.XxHash128"/> is not <see cref="IDisposable"/>, so this
    /// helper merely drops the reference to allow it to be collected
    /// alongside the activation.
    /// </summary>
    internal void DisposeProjectionHasher()
    {
        _entryHasher = null;
    }

    /// <summary>
    /// Centralised entry-write funnel. LWW-merges <paramref name="incoming"/>
    /// against any existing entry, writes the merged value back into
    /// <c>Entries</c>, and XOR-folds the contribution
    /// delta into the running projection hash. Every leaf-state write that
    /// adds-or-replaces a key must funnel through this helper so the hash
    /// stays in sync with <c>Entries</c>.
    /// </summary>
    private LwwValue<byte[]> StoreEntry(string key, in LwwValue<byte[]> incoming)
    {
        if (_appliesOtherShardsRecord || _rowsOfOtherShards is not null)
            NoteWhoseRow(key, incoming);
        if (_rowsBelowOpenDeletes is not null && !(Cache.TryPeekRow(key, out var held, out _) && held.Timestamp >= incoming.Timestamp))
            _rowsBelowOpenDeletes.Remove(key);
        NoteOlderMayBeUnderValues(key, incoming.Timestamp, incoming.OriginClusterId);
        if (!_maintainProjectionDigest)
        {
            // Maintenance disabled - take the minimum-cost path: LWW merge
            // (or insert) the value, bump the delivery sequence, and skip
            // both the per-entry XOR fold and the upward ChildDigestSnapshot
            // publish. The persisted ProjectionHash is left untouched so
            // it remains a valid prefix of a previous-enabled state.
            if (Cache.TryGetRow(key, out var existingNoDigest))
            {
                var mergedNoDigest = LwwValue<byte[]>.Merge(existingNoDigest, incoming);
                StoreMergedRow(key, mergedNoDigest, incoming);
                if (mergedNoDigest.Timestamp != existingNoDigest.Timestamp || mergedNoDigest.IsTombstone != existingNoDigest.IsTombstone)
                    ForgetLateChange(key, mergedNoDigest.IsTombstone);
                BumpDeliverySequenceFor(key);
                return mergedNoDigest;
            }
            Cache.StoreRow(key, incoming);
            BumpDeliverySequenceFor(key);
            return incoming;
        }

        EnsureProjectionHashInitialized();
        if (Cache.TryGetRow(key, out var existing))
        {
            var merged = LwwValue<byte[]>.Merge(existing, incoming);
            StoreMergedRow(key, merged, incoming);
            if (merged.Timestamp != existing.Timestamp || merged.IsTombstone != existing.IsTombstone)
                ForgetLateChange(key, merged.IsTombstone);
            // No-op merges (incoming dominated by existing) leave the
            // entry's contribution bytes unchanged; the equality check
            // inside UpdateProjectionHash skips both XORs and avoids
            // flipping the dirty flag, so a re-application at or below
            // the persisted Timestamp does not trigger a redundant
            // upward publish.
            UpdateProjectionHash(key, existing, merged);
            BumpDeliverySequenceFor(key);
            return merged;
        }
        else
        {
            Cache.StoreRow(key, incoming);
            UpdateProjectionHash(key, oldValue: null, incoming);
            BumpDeliverySequenceFor(key);
            return incoming;
        }
    }

    /// <summary>
    /// Stores the row that won. If that is the old one, it is still the kind of value it was, which
    /// <see cref="LeafEntryCache.StoreRow"/> forgets.
    /// </summary>
    private void StoreMergedRow(string key, in LwwValue<byte[]> merged, in LwwValue<byte[]> incoming)
    {
        var kind = merged.Timestamp != incoming.Timestamp ? Cache.GetMergeMode(key) : null;
        Cache.StoreRow(key, merged);
        if (kind is { } mode)
            Cache.SetMergeMode(key, mode);
    }

    /// <summary>
    /// Centralised entry-removal funnel. Removes the entry (if present) and
    /// XOR-folds the removed contribution out of the running projection hash.
    /// Every leaf-state write that physically removes a key must funnel
    /// through this helper.
    /// </summary>
    private bool RemoveEntry(string key)
    {
        _rowsOfOtherShards?.Remove(key);
        _copiesUnderRows?.Remove(key);
        _raisedByEnds?.Remove(key);
        _valuesRaisedBeforeCopy?.Remove(key);
        _deletesFromPassedOnChanges?.Remove(key);
        ForgetLateChange(key, isDeleted: true);
        _rowsBelowOpenDeletes?.Remove(key);
        if (!Cache.TryGetRow(key, out var existing))
        {
            return false;
        }
        if (!_maintainProjectionDigest)
        {
            // Maintenance disabled - drop the entry and skip both the
            // XOR-out of its contribution and the upward publish.
            Cache.Remove(key);
            BumpDeliverySequenceFor(key);
            return true;
        }
        EnsureProjectionHashInitialized();
        Cache.Remove(key);
        UpdateProjectionHash(key, existing, newValue: null);
        BumpDeliverySequenceFor(key);
        return true;
    }

    /// <summary>
    /// Forces the stored entry for <paramref name="key"/> to carry the given
    /// absolute <paramref name="expiresAtTicks"/>, XOR-folding the resulting
    /// contribution change into the running projection digest. Used by the
    /// eager CRDT-apply path to keep the max-absolute-ticks expiry join intact
    /// when the row-level LWW merge (<see cref="StoreEntry"/>) kept an existing
    /// row whose expiry differs from the resolved join. A no-op when the key is
    /// absent or the stored expiry already matches. The stored value bytes,
    /// timestamp, origin, and vector clock are preserved verbatim - only the
    /// expiry field changes. A delete gets none: it has won over the change, and
    /// what is added to the key later would expire with it.
    /// </summary>
    private void ForceEntryExpiry(string key, long expiresAtTicks)
    {
        if (!Cache.TryGetRow(key, out var current) || current.IsTombstone || current.ExpiresAtTicks == expiresAtTicks)
        {
            return;
        }
        var corrected = current with { ExpiresAtTicks = expiresAtTicks };
        Cache.StoreRow(key, corrected);
        if (_maintainProjectionDigest)
        {
            EnsureProjectionHashInitialized();
            UpdateProjectionHash(key, current, corrected);
        }
    }

    /// <summary>
    /// Test-only accessor for the persisted projection-hash slot. Exposed
    /// internal so the walk-state oracle can compare the running
    /// XOR-fold against a fresh walk of <c>Entries</c>.
    /// </summary>
    internal byte[]? PersistedProjectionHash => state.State.ProjectionHash;

    /// <inheritdoc />
    public async Task<LeafProjectionDigest> GetProjectionDigestAsync()
    {
        await AwaitReplayBarrierAsync();

        // Read-path entry must observe the resolved opt-out, even on a
        // freshly-activated grain that has not yet seen a mutation. The
        // cached field defaults to the option's compile-time default;
        // a call to GetOptionsAsync() forces resolver hydration which
        // overwrites the cache from the per-tree configured value
        // before we branch on it.
        var options = await GetOptionsAsync();
        if (!options.MaintainProjectionDigest)
        {
            throw new InvalidOperationException(
                $"Projection-digest maintenance is disabled for this tree " +
                $"({nameof(LatticeOptions)}.{nameof(LatticeOptions.MaintainProjectionDigest)} = false), " +
                "so the persisted running hash is not the source of truth and the " +
                "digest API is unavailable. Set the option to true to resume maintenance.");
        }

        EnsureProjectionHashInitialized();
        ScheduleRecomputedFoldPublish();

        var hasher = new XxHash128();
        Span<byte> scratch = stackalloc byte[8];

        // Fold the persisted XOR running-hash directly into the trailing
        // XxHash128 block, then chain the entry count and the checkpoint
        // offset so two leaves with identical entries but different
        // applied-prefix positions report distinct digests.
        hasher.Append(state.State.ProjectionHash!);

        var entryCount = (long)Cache.Count;
        var checkpointOffset = state.State.ProjectionCheckpointOffset;

        BinaryPrimitives.WriteInt64LittleEndian(scratch, entryCount);
        hasher.Append(scratch[..8]);
        BinaryPrimitives.WriteInt64LittleEndian(scratch, checkpointOffset);
        hasher.Append(scratch[..8]);

        var hash = hasher.GetHashAndReset();
        return new LeafProjectionDigest
        {
            Hash = hash,
            EntryCount = entryCount,
            CheckpointOffset = checkpointOffset,
            Version = LeafProjectionDigest.CurrentVersion,
        };
    }

    /// <inheritdoc />
    public async Task<ChildDigestSnapshot> GetProjectionDigestForRangeAsync(string? startInclusive, string? endExclusive)
    {
        await AwaitReplayBarrierAsync();

        // Content-only range fold over the in-range subset of this leaf's
        // entry cache. Mirrors GetChildDigestSnapshotAsync (raw 16-byte XOR
        // hash + entry count + checkpoint offset) but restricts the XOR fold
        // and the count to entries whose key falls in
        // [startInclusive, endExclusive). A null bound denotes -infinity
        // (start) or +infinity (end); both null reproduces the whole-leaf
        // snapshot. The per-entry contribution is the same one the
        // whole-leaf fold uses, so the partial digest is content-convergent
        // across clusters - it does not depend on this leaf's WAL position
        // (the checkpoint is carried separately and intentionally folded by
        // the shard-root wrapper to keep the full-range result byte-identical
        // to the same-cluster whole-shard digest; cross-cluster precision is
        // delivered by the peer-high-water-mark bound, not by this hash).
        //
        // Only the pre-slot backfill runs here, never the stale-version
        // recompute: a range read folds the rows themselves and does not read
        // the persisted fold, and recomputing a whole stale fold would make a
        // bounded read cost the whole leaf. A stale fold is instead replaced
        // below when this read happens to fold every row anyway.
        EnsureProjectionHashPresent();

        var hash = new byte[ProjectionHashSize];
        long count = 0;

        // Walked in bounded key windows rather than over the whole-cache row
        // view, the same shape ComputeFullProjectionHashFromState uses. The
        // fold is an XOR, so it is order-independent, and the windows are
        // disjoint and exhaustive, so clipping each to the requested range
        // yields a disjoint, exhaustive cover of exactly the in-range rows -
        // making the result bit-for-bit identical to the one-pass walk this
        // replaced, count included.
        //
        // What changes is the frame. The whole-cache view calls HydrateAll,
        // which ends in DetachSnapshot and is irreversible: every row resident
        // for the life of the activation and no later eviction able to recover
        // the footprint. It also made a *bounded* digest read cost the whole
        // leaf, which is precisely the cost the range argument exists to
        // avoid. EnumerateRange materialises only the blocks spanning the
        // window and trims the previous window's blocks against the resident
        // budget, so the walk is bounded by the window rather than by the leaf
        // (issue #2852).
        //
        // A window granularity of one is the form-only failure mode here: a
        // fold that took the whole range as a single window would pin every
        // block and never evict. The windows come from
        // GetFullScanWindowsWithoutHydrating, which sizes them against the
        // cache's own resident budget and returns more than one whenever the
        // leaf exceeds it, so this call cannot collapse to a single window
        // except in the cases where streaming buys nothing (no attached frame,
        // or a leaf already inside the budget).
        Span<byte> contribution = stackalloc byte[ProjectionHashSize];
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            if (!OrdinalStrings.TryIntersectBounds(
                windowStart, windowEnd, startInclusive, endExclusive, out var start, out var end))
            {
                // The window lies wholly outside the requested range. Skipping
                // it costs two ordinal comparisons and hydrates nothing.
                continue;
            }

            foreach (var (key, lww) in Cache.EnumerateRange(start, end))
            {
                ComputeEntryContribution(key, in lww, contribution);
                for (var i = 0; i < ProjectionHashSize; i++) hash[i] ^= contribution[i];
                count++;
            }
        }

        // A read that folded every row of the leaf has just computed the
        // whole-leaf fold under the current contribution version, so a stale
        // persisted fold is replaced at no extra cost, and a coalesced publish
        // carries it to the parent. The Merkle walk reads exactly the leaves
        // under a mismatching subtree, so this is how a quiet leaf's stale fold
        // stops making its parent's aggregate mismatch.
        if (state.State.ProjectionHashVersion != LeafProjectionDigest.CurrentVersion
            && count == Cache.Count)
        {
            state.State.ProjectionHash = (byte[])hash.Clone();
            state.State.ProjectionHashVersion = LeafProjectionDigest.CurrentVersion;
            MarkDigestDirty();
            ScheduleRecomputedFoldPublish();
        }

        return new ChildDigestSnapshot
        {
            Hash = hash,
            EntryCount = count,
            CheckpointOffset = state.State.ProjectionCheckpointOffset,
        };
    }

    /// <summary>
    /// Lazily backfills <c>state.State.ProjectionHash</c> if persisted state
    /// pre-dates the slot, carries a hash from an older algorithm whose
    /// width no longer matches <see cref="ProjectionHashSize"/>, or carries a
    /// fold produced by another contribution-function version
    /// (<c>ProjectionHashVersion</c>). Cost is one full walk over
    /// <c>Entries</c>; every subsequent mutation maintains the field
    /// incrementally.
    /// <para>
    /// The version check is a correctness requirement, not an optimisation.
    /// The fold is maintained by XOR-ing an entry's old contribution out and
    /// its new one in, so a fold produced by version 0 (which hashed the
    /// origin stamp) and then updated by version 1 would XOR out a
    /// contribution it never XOR-ed in, and stay wrong for good. A recomputed
    /// fold differs from the one the parent last folded, so the leaf is
    /// marked dirty and its next publish carries the recomputed fold upward.
    /// </para>
    /// </summary>
    private void EnsureProjectionHashInitialized()
    {
        // Mutation funnels and the whole-leaf digest read call this: both need
        // the persisted fold to be correct under the current version.
        if (state.State.ProjectionHash is null
            || state.State.ProjectionHash.Length != ProjectionHashSize
            || state.State.ProjectionHashVersion != LeafProjectionDigest.CurrentVersion)
        {
            var stale = state.State.ProjectionHash is not null;
            state.State.ProjectionHash = ComputeFullProjectionHashFromState();
            state.State.ProjectionHashVersion = LeafProjectionDigest.CurrentVersion;
            if (stale)
            {
                MarkDigestDirty();
            }
        }
    }

    /// <summary>
    /// Backfills <c>state.State.ProjectionHash</c> only when it is absent or of
    /// the wrong width - the pre-slot backfill every read path has always run -
    /// and leaves a fold tagged with an older contribution version in place.
    /// Used by the reads that must stay bounded or that only report the fold:
    /// a range digest (which folds its own rows) and the snapshot a parent
    /// pulls on adoption. A stale fold reported upward makes the parent's
    /// aggregate mismatch a peer on equal content until it is recomputed, the
    /// over-trigger the anti-entropy walk already tolerates; it is never
    /// folded into, because every mutation goes through
    /// <see cref="EnsureProjectionHashInitialized"/> first.
    /// </summary>
    private void EnsureProjectionHashPresent()
    {
        if (state.State.ProjectionHash is null
            || state.State.ProjectionHash.Length != ProjectionHashSize)
        {
            state.State.ProjectionHash = ComputeFullProjectionHashFromState();
            state.State.ProjectionHashVersion = LeafProjectionDigest.CurrentVersion;
        }
    }

    /// <summary>
    /// After a digest read recomputed a fold produced by another
    /// contribution-function version, schedules a coalesced publish so the
    /// parent's chained fold picks up the recomputed fold without waiting
    /// for the leaf's next mutation. A mutation publishes on its own, so this
    /// only matters on a read; the Merkle walk reads exactly the leaves under
    /// a mismatching subtree, so the leaves whose stale folds made an
    /// aggregate mismatch are the ones that heal it.
    /// <para>
    /// Only the coalescing timer is used, never an inline publish: a read can
    /// arrive from a caller the publish would call back into, and the timer
    /// runs on its own turn. With coalescing disabled the dirty mark waits for
    /// the next mutation's publish.
    /// </para>
    /// </summary>
    private void ScheduleRecomputedFoldPublish()
    {
        if (_digestDirty
            && _maintainProjectionDigest
            && _digestCoalescingWindowMs > 0
            && _digestPublishTimer is null
            && DigestPublishParent is not null)
        {
            _ = PublishDigestUpwardAsync();
        }
    }

    /// <summary>
    /// XOR-folds the delta between an old and new entry value into the
    /// running projection hash. <paramref name="oldValue"/> is XOR'd out
    /// (self-inverse), <paramref name="newValue"/> is XOR'd in. Either may
    /// be <c>null</c> for pure insertion or pure deletion. Caller must have
    /// already invoked <see cref="EnsureProjectionHashInitialized"/>.
    /// <para>
    /// Flips <c>_digestDirty</c> when the running hash actually changes so
    /// the parent-publication path can elide no-op publishes. A merge that
    /// produces a contribution byte-identical to the prior contribution
    /// (replay of an already-applied LWW value at the same Timestamp,
    /// VectorClock, and value bytes) self-cancels under
    /// the XOR and leaves the hash unchanged - the dirty flag stays as
    /// it was.
    /// </para>
    /// </summary>
    private void UpdateProjectionHash(string key, in LwwValue<byte[]>? oldValue, in LwwValue<byte[]>? newValue)
    {
        var hash = state.State.ProjectionHash!;
        Span<byte> oldContribution = stackalloc byte[ProjectionHashSize];
        Span<byte> newContribution = stackalloc byte[ProjectionHashSize];
        var hasOld = false;
        var hasNew = false;

        if (oldValue is { } ov)
        {
            ComputeEntryContribution(key, in ov, oldContribution);
            hasOld = true;
        }
        if (newValue is { } nv)
        {
            ComputeEntryContribution(key, in nv, newContribution);
            hasNew = true;
        }

        // Short-circuit a no-op update: both contributions present and
        // byte-identical (a re-application of an already-applied LWW
        // value) - the XOR pair would self-cancel and the publication
        // would be a redundant cross-grain call.
        if (hasOld && hasNew && oldContribution.SequenceEqual(newContribution))
        {
            return;
        }

        if (hasOld)
        {
            for (var i = 0; i < ProjectionHashSize; i++) hash[i] ^= oldContribution[i];
        }
        if (hasNew)
        {
            for (var i = 0; i < ProjectionHashSize; i++) hash[i] ^= newContribution[i];
        }

        // At this point the running hash has changed (we did not take
        // the no-op fast path above), so the parent's snapshot for
        // this leaf is stale and must be refreshed.
        MarkDigestDirty();
    }

    /// <summary>
    /// XOR-folds a pair of pre-computed 16-byte contributions into the running
    /// projection hash: <paramref name="oldContribution"/> is XOR'd out (when
    /// <paramref name="hasOld"/>), <paramref name="newContribution"/> is XOR'd
    /// in (when <paramref name="hasNew"/>). This is the precomputed-span
    /// equivalent of <see cref="UpdateProjectionHash(string, in LwwValue{byte[]}?, in LwwValue{byte[]}?)"/>,
    /// used by the deferred CRDT-apply path which computes both contributions
    /// directly from streaming serialisation buffers (one of which - the
    /// post-merge value - is never materialised into a row). Applies the same
    /// no-op self-cancel fast path and sets <c>_digestDirty</c> identically, so
    /// the upward-publish elision behaves the same as the row-based funnel.
    /// Caller must have invoked <see cref="EnsureProjectionHashInitialized"/>.
    /// </summary>
    private void XorFoldContributionDelta(
        ReadOnlySpan<byte> oldContribution,
        bool hasOld,
        ReadOnlySpan<byte> newContribution,
        bool hasNew)
    {
        if (hasOld && hasNew && oldContribution.SequenceEqual(newContribution))
        {
            return;
        }

        var hash = state.State.ProjectionHash!;
        if (hasOld)
        {
            for (var i = 0; i < ProjectionHashSize; i++) hash[i] ^= oldContribution[i];
        }
        if (hasNew)
        {
            for (var i = 0; i < ProjectionHashSize; i++) hash[i] ^= newContribution[i];
        }

        MarkDigestDirty();
    }

    /// <summary>
    /// Walks the current <c>Entries</c> and produces the XOR-fold of
    /// every entry's contribution. Used for lazy backfill of legacy state
    /// and exposed (internal) as the regression-test oracle for the
    /// incremental fold.
    /// <para>
    /// Walks in bounded key windows rather than over the whole-cache view.
    /// The fold is an XOR, so it is order-independent and the windows are
    /// disjoint and exhaustive, which makes the result bit-for-bit identical
    /// to the one-pass walk this replaced - the invariant the chained
    /// internal-node fold depends on is preserved exactly. What changes is
    /// peak footprint: the whole-cache view calls <c>HydrateAll</c>, which
    /// ends in <c>DetachSnapshot</c> and leaves every row resident for the
    /// life of the activation, so on a leaf rehydrated from a large snapshot
    /// this backfill alone could exhaust the heap. That is not a hypothetical
    /// path: <c>TryRehydrateFromSnapshotAsync</c> deliberately nulls
    /// <c>ProjectionHash</c> to force this recompute, so <em>every</em>
    /// rehydrated leaf runs it at its first mutation - including the oversized
    /// leaf a division is trying to make smaller (issue #2771).
    /// </para>
    /// </summary>
    internal byte[] ComputeFullProjectionHashFromState()
    {
        var hash = new byte[ProjectionHashSize];
        Span<byte> contribution = stackalloc byte[ProjectionHashSize];
        foreach (var (startInclusive, endExclusive) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            foreach (var (key, lww) in Cache.EnumerateRange(startInclusive, endExclusive))
            {
                ComputeEntryContribution(key, in lww, contribution);
                for (var i = 0; i < ProjectionHashSize; i++) hash[i] ^= contribution[i];
            }
        }
        return hash;
    }

    /// <summary>
    /// Computes the deterministic 16-byte XxHash128 contribution of a single
    /// entry. The contribution shape is stable wire-format: changing it
    /// changes every silo's digest. Fields are length-prefixed where they
    /// can collide and follow the historical
    /// <c>(key, hlc, isTombstone, expiresAt, vectorClock, value)</c>
    /// ordering established by the on-demand walk this method replaced.
    /// <para>
    /// The entry's origin stamp is not part of the contribution (version 1 of
    /// <see cref="LeafProjectionDigest.CurrentVersion"/>). It is
    /// observer-relative: the authoring cluster stores its own write with a
    /// <see langword="null"/> origin and every peer stores the author's id, so
    /// folding it made two clusters holding the same converged rows disagree
    /// on every authored row, and the anti-entropy probe could never report
    /// a match. <see cref="LwwValue{T}.Merge"/> ranks the origin last for the
    /// same reason: two rows that agree on every other field have converged on
    /// everything observable, and no repair could make an author and its peer
    /// store the same origin anyway.
    /// </para>
    /// Reuses the activation-cached <see cref="_entryHasher"/> via
    /// <c>TryGetHashAndReset</c> so the
    /// hot path allocates no hasher instance per call.
    /// </summary>
    private void ComputeEntryContribution(string key, in LwwValue<byte[]> lww, Span<byte> dest16)
    {
        var hasValue = !lww.IsTombstone && lww.Value is not null;
        ComputeEntryContribution(
            key,
            in lww,
            hasValue ? lww.Value : ReadOnlySpan<byte>.Empty,
            hasValue,
            dest16);
    }

    /// <summary>
    /// Value-span overload of <see cref="ComputeEntryContribution(string, in LwwValue{byte[]}, Span{byte})"/>
    /// that takes the entry's serialised value bytes as a
    /// <see cref="ReadOnlySpan{T}"/> rather than reading them from
    /// <paramref name="lww"/>. All non-value metadata (timestamp, tombstone
    /// flag, expiry, vector clock) still comes from
    /// <paramref name="lww"/>; only <paramref name="value"/> /
    /// <paramref name="hasValue"/> supply the value field. Used by the deferred
    /// CRDT-apply path to fold the post-merge contribution directly from a
    /// reused streaming buffer without first allocating a <c>byte[]</c> row.
    /// The contribution is byte-identical to the array overload for the same
    /// metadata and value bytes, so a key folded through this overload and
    /// later materialised through the array overload produces the same digest.
    /// </summary>
    private void ComputeEntryContribution(
        string key,
        in LwwValue<byte[]> lww,
        ReadOnlySpan<byte> value,
        bool hasValue,
        Span<byte> dest16)
    {
        _entryHasher ??= new XxHash128();
        var hasher = _entryHasher;
        Span<byte> scratch = stackalloc byte[EntryScratchBytes];

        // (key) - UTF-8 bytes, length-prefixed so adjacent fields cannot collide.
        FeedString(hasher, key, scratch);

        // (hlc.WallClockTicks, hlc.Counter, isTombstone, expiresAtTicks)
        // Staged contiguously and emitted as a single append. XxHash128 hashes
        // the concatenation of everything appended, so folding four adjacent
        // appends into one is byte-identical by construction - and each Append
        // is a virtual dispatch into a streaming state machine that has to
        // reconcile its residual buffer, which is pure overhead when the
        // caller already knows the fields are adjacent.
        BinaryPrimitives.WriteInt64LittleEndian(scratch, lww.Timestamp.WallClockTicks);
        BinaryPrimitives.WriteInt32LittleEndian(scratch[8..12], lww.Timestamp.Counter);
        scratch[12] = lww.IsTombstone ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteInt64LittleEndian(scratch[13..EntryFieldBlockBytes], lww.ExpiresAtTicks);
        hasher.Append(scratch[..EntryFieldBlockBytes]);

        // (vector-clock fingerprint) - sorted (replicaId, hlc) pairs.
        FeedVectorClock(hasher, lww.VectorClock, scratch);

        // (value) - only for live, non-tombstone entries; tombstones encode -1.
        if (!lww.IsTombstone && hasValue)
        {
            BinaryPrimitives.WriteInt32LittleEndian(scratch[..4], value.Length);
            hasher.Append(scratch[..4]);
            hasher.Append(value);
        }
        else
        {
            BinaryPrimitives.WriteInt32LittleEndian(scratch[..4], -1);
            hasher.Append(scratch[..4]);
        }

        if (!hasher.TryGetHashAndReset(dest16, out var written) || written != ProjectionHashSize)
        {
            // Defensive: XxHash128 always produces 16 bytes; this branch is unreachable
            // unless the caller passed a smaller destination span.
            throw new InvalidOperationException("XxHash128 contribution did not produce 16 bytes.");
        }
    }

    /// <summary>
    /// Appends a length-prefixed UTF-8 encoding of <paramref name="value"/> to
    /// <paramref name="hasher"/>.
    /// <para>
    /// The string is transcoded exactly <em>once</em>: the byte count the
    /// length prefix carries is the count <see cref="Encoding.GetBytes(ReadOnlySpan{char}, Span{byte})"/>
    /// reports, which is by definition the same number a separate
    /// <see cref="Encoding.GetByteCount(string)"/> pass would have produced, so
    /// the emitted bytes are identical to the two-pass form this replaced while
    /// the string is scanned half as often.
    /// </para>
    /// <para>
    /// The prefix is reserved at the head of the staging buffer rather than
    /// written into <paramref name="scratch"/>, so the prefix and the
    /// transcoded body leave as a single <c>Append</c>; the digest stream is
    /// unchanged, because XxHash128 hashes the concatenation of everything
    /// appended. The staging buffer is a <em>constant</em> size rather than one
    /// sized to the key's own worst case: a variable-length <c>stackalloc</c>
    /// compiles to a real <c>localloc</c> with a stack probe on every call,
    /// which costs more than zero-filling the fixed budget it avoids, and this
    /// runs once per key and once per vector-clock replica
    /// on every folded row.
    /// </para>
    /// <para>
    /// Internal rather than private so the microbenchmark host can drive it
    /// against a verbatim copy of the two-pass body. Widening only; no public
    /// API surface changes.
    /// </para>
    /// </summary>
    internal static void FeedString(XxHash128 hasher, string value, Span<byte> scratch)
    {
        if (value.Length == 0)
        {
            // GetByteCount("") is 0 for every encoding, so the empty case can
            // skip the transcode entirely and still emit the same prefix.
            BinaryPrimitives.WriteInt32LittleEndian(scratch[..LengthPrefixBytes], 0);
            hasher.Append(scratch[..LengthPrefixBytes]);
            return;
        }

        if (Encoding.UTF8.GetMaxByteCount(value.Length) <= DigestScratchBytes)
        {
            // The whole worst case fits, so the exact byte count is not needed
            // before the transcode: encode once into a staging buffer whose
            // head reserves the length prefix, then emit prefix and body as a
            // single append. The buffer is a constant size rather than
            // max-byte-count sized so the method keeps a fixed stack frame
            // slot instead of emitting a variable localloc with a stack probe
            // on every call.
            Span<byte> staged = stackalloc byte[LengthPrefixBytes + DigestScratchBytes];
            var encoded = Encoding.UTF8.GetBytes(value, staged[LengthPrefixBytes..]);
            BinaryPrimitives.WriteInt32LittleEndian(staged[..LengthPrefixBytes], encoded);
            hasher.Append(staged[..(LengthPrefixBytes + encoded)]);
            return;
        }

        // Long string: the worst case overflows the stack budget, so the exact
        // count has to decide the buffer. This keeps the original two-pass
        // shape, because renting for a long-but-mostly-ASCII string would cost
        // more than the second scan it saves.
        var byteCount = Encoding.UTF8.GetByteCount(value);
        if (byteCount <= DigestScratchBytes)
        {
            Span<byte> buf = stackalloc byte[LengthPrefixBytes + DigestScratchBytes];
            var written = Encoding.UTF8.GetBytes(value, buf[LengthPrefixBytes..]);
            BinaryPrimitives.WriteInt32LittleEndian(buf[..LengthPrefixBytes], written);
            hasher.Append(buf[..(LengthPrefixBytes + written)]);
            return;
        }

        var rented = ArrayPool<byte>.Shared.Rent(LengthPrefixBytes + byteCount);
        try
        {
            var written = Encoding.UTF8.GetBytes(value, rented.AsSpan(LengthPrefixBytes));
            BinaryPrimitives.WriteInt32LittleEndian(rented.AsSpan(0, LengthPrefixBytes), written);
            hasher.Append(rented.AsSpan(0, LengthPrefixBytes + written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Folds <paramref name="vc"/> into <paramref name="hasher"/> in a
    /// replica order that does not depend on dictionary insertion order.
    /// Internal so the microbenchmark can drive it against a verbatim copy of
    /// its pre-trim shape; not part of the public surface.
    /// <paramref name="scratch"/> must be at least
    /// <see cref="ClockPairBytes"/> bytes wide.
    /// </summary>
    internal static void FeedVectorClock(XxHash128 hasher, VersionVector? vc, Span<byte> scratch)
    {
        if (vc is null || vc.Entries.Count == 0)
        {
            BinaryPrimitives.WriteInt32LittleEndian(scratch[..LengthPrefixBytes], -1);
            hasher.Append(scratch[..LengthPrefixBytes]);
            return;
        }

        // A single-replica clock is already sorted, so the rent, the copy, the
        // one-element Array.Sort and the cleared return are all pure overhead:
        // ArrayPool rounds a one-element rent up to its smallest bucket and
        // clearArray: true then wipes that whole bucket on the way back, per
        // folded row. Feed the one entry straight through instead. This is the
        // shape a non-replicated or single-region tree always has.
        var count = vc.Entries.Count;
        if (count == 1)
        {
            BinaryPrimitives.WriteInt32LittleEndian(scratch[..LengthPrefixBytes], 1);
            hasher.Append(scratch[..LengthPrefixBytes]);
            foreach (var (replica, clock) in vc.Entries)
            {
                FeedString(hasher, replica, scratch);
                AppendClock(hasher, clock, scratch);
            }

            return;
        }

        // Replica ids are sorted with Ordinal so the digest is stable
        // regardless of which replica the dictionary insertion order
        // happened to pick. Both the ids and their clocks are rented from the
        // shared pool and sorted together through the paired-array overload of
        // Array.Sort, which carries each clock along with its id. That removes
        // three costs the keys-only form paid: the per-replica dictionary
        // lookup needed to recover each clock after the sort, and - because
        // the keys-only Array.Sort(T[], int, int, IComparer<T>) overload
        // converts the comparer to a Comparison<T> method group internally - a
        // delegate allocation on every single call.
        var replicas = ArrayPool<string>.Shared.Rent(count);
        var clocks = ArrayPool<HybridLogicalClock>.Shared.Rent(count);
        var written = 0;
        try
        {
            foreach (var (replica, clock) in vc.Entries)
            {
                replicas[written] = replica;
                clocks[written] = clock;
                written++;
            }

            Array.Sort(replicas, clocks, 0, count, StringComparer.Ordinal);

            BinaryPrimitives.WriteInt32LittleEndian(scratch[..LengthPrefixBytes], count);
            hasher.Append(scratch[..LengthPrefixBytes]);

            for (var j = 0; j < count; j++)
            {
                FeedString(hasher, replicas[j], scratch);
                AppendClock(hasher, clocks[j], scratch);
            }
        }
        finally
        {
            // Only the prefix we actually wrote holds string references, so
            // clearing it is enough to avoid pinning them in the pool; the
            // clearArray: true form additionally wipes the whole rounded-up
            // bucket, which is work proportional to the rental rather than to
            // the write. The clock rental holds no references at all
            // (HybridLogicalClock is a pure-value struct), so it needs no
            // clear whatsoever.
            replicas.AsSpan(0, written).Clear();
            ArrayPool<string>.Shared.Return(replicas);
            ArrayPool<HybridLogicalClock>.Shared.Return(clocks);
        }
    }

    /// <summary>
    /// Stages a replica's (wall-clock ticks, counter) pair contiguously into
    /// <paramref name="scratch"/> and emits it as a single append. The two
    /// fields are adjacent in the digest stream, so one append over
    /// <see cref="ClockPairBytes"/> bytes is byte-identical to the separate
    /// 8-byte and 4-byte appends it replaces, while halving the streaming
    /// hasher's per-call bookkeeping. <paramref name="scratch"/> must be at
    /// least <see cref="ClockPairBytes"/> bytes wide.
    /// </summary>
    private static void AppendClock(XxHash128 hasher, HybridLogicalClock clock, Span<byte> scratch)
    {
        BinaryPrimitives.WriteInt64LittleEndian(scratch, clock.WallClockTicks);
        BinaryPrimitives.WriteInt32LittleEndian(scratch[8..ClockPairBytes], clock.Counter);
        hasher.Append(scratch[..ClockPairBytes]);
    }
}
