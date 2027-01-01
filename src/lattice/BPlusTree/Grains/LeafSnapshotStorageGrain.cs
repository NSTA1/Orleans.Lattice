using System.Globalization;
using System.Text;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Default <see cref="ILeafSnapshotStorageGrain"/> implementation.
/// Holds a single persisted <see cref="LeafSnapshotBlob"/> per leaf
/// via the lattice storage provider configured by
/// <see cref="LatticeOptions.StorageProviderName"/>.
/// <para>
/// The implementation is intentionally minimal: one read, one write,
/// one clear. No projection-side logic lives here; capture and
/// rehydrate logic is owned by <see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/> and the
/// maintenance grain that schedules captures.
/// </para>
/// </summary>
internal sealed class LeafSnapshotStorageGrain(
    IGrainContext context,
    [PersistentState("leaf-snapshot", LatticeOptions.StorageProviderName)]
    IPersistentState<LeafSnapshotBlob> state,
    IGrainFactory? grainFactory = null,
    IOptionsMonitor<LatticeOptions>? options = null) : ILeafSnapshotStorageGrain, IGrainBase
{
    /// <summary>
    /// Per-row allowance covering the frame's index entry and the row's own
    /// length and discriminator fields. Deliberately generous: over-reserving
    /// costs one extra segment, while under-reserving lets a run encode above
    /// the window, which is the failure the window exists to prevent.
    /// </summary>
    private const long PerRowOverheadBytes = LeafSnapshotSegmentPlan.PerRowOverheadBytes;

    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// <see langword="true"/> when this activation can address segment grains.
    /// <para>
    /// False only when the grain was constructed directly with the two-argument
    /// shape, which is a unit-test affordance rather than a deployment: under
    /// the silo both dependencies are registered and always injected. A grain
    /// built without a factory persists inline regardless of size, which is
    /// byte-for-byte the behaviour that existed before segmentation, so the
    /// fixtures that construct it that way are unaffected. It is stated here
    /// rather than left implicit because "segmentation silently never happens"
    /// is exactly the condition that would let a test asserting segmentation
    /// pass for the wrong reason - the segmentation fixtures therefore supply a
    /// factory and assert a non-zero segment count rather than only asserting a
    /// successful round-trip.
    /// </para>
    /// </summary>
    private bool CanSegment => grainFactory is not null;

    /// <summary>
    /// Generation a staged capture is writing frames into, or <c>-1</c> when no
    /// capture is staging.
    /// <para>
    /// Activation-scoped on purpose: a capture whose activation is lost
    /// mid-flight leaves only frames no manifest references, and the next
    /// capture starts afresh. Persisting the cursor would buy nothing, since a
    /// torn capture has to be redone either way.
    /// </para>
    /// <para>
    /// That self-clearing property holds for a lost activation and <b>only</b>
    /// for a lost activation. A capture that fails or is cancelled while this
    /// activation survives leaves the cursor mid-run, which is why
    /// <see cref="BeginStagedSnapshotAsync"/> resets it explicitly at the start
    /// of every run rather than relying on the reset inside
    /// <see cref="StageSnapshotSegmentAsync"/>.
    /// </para>
    /// </summary>
    private int stagingGeneration = -1;

    private int stagedSegmentCount;

    private long stagedFrameBytes;

    /// <summary>
    /// Set by a write of the manifest row that failed: it may have landed all the same, so
    /// memory no longer says what is stored. The next call reads the row again before it uses it.
    /// </summary>
    private bool storedRowUnknown;

    /// <summary>
    /// The segment runs of manifests whose write failed. Such a write may still land, so their
    /// generations are never staged into again; the next manifest that is stored retires them.
    /// </summary>
    private LeafSnapshotSegmentRange[] unconfirmedRuns = [];

    /// <summary>The highest generation a manifest has named, stored or not.</summary>
    private int NewestGeneration
    {
        get
        {
            var newest = state.State.SegmentGeneration;
            foreach (var run in unconfirmedRuns)
            {
                newest = Math.Max(newest, run.Generation);
            }

            return newest;
        }
    }

    /// <summary>
    /// Writes <paramref name="manifest"/> as the stored row (issue #6999). A failed write leaves the previous
    /// value in memory. Were the new one left there, a leaf that opened again would take a
    /// snapshot nobody stored for a durable one, and let the WAL GC trim the only copy of its rows.
    /// </summary>
    private async Task WriteManifestAsync(LeafSnapshotBlob manifest)
    {
        foreach (var run in unconfirmedRuns)
        {
            manifest.PendingSegmentRetirements = Owe(
                manifest.PendingSegmentRetirements, run.Generation, run.Start, run.Count, manifest);
        }

        var previous = state.State;
        state.State = manifest;
        try
        {
            await state.WriteStateAsync().ConfigureAwait(true);
        }
        catch
        {
            state.State = previous;
            storedRowUnknown = true;
            if (manifest.SegmentCount > 0)
            {
                unconfirmedRuns = [.. unconfirmedRuns, new LeafSnapshotSegmentRange(manifest.SegmentGeneration, 0, manifest.SegmentCount)];
            }

            throw;
        }

        unconfirmedRuns = [];
    }

    /// <summary>
    /// Reads the row again if a failed write has left it unknown, and otherwise costs nothing.
    /// It also refreshes the ETag. While the read fails, so does every call: a leaf takes that
    /// for a snapshot it could not load, not for one that does not exist.
    /// </summary>
    private Task EnsureStoredRowKnownAsync() => storedRowUnknown ? ReloadStoredRowAsync() : Task.CompletedTask;

    private async Task ReloadStoredRowAsync()
    {
        await state.ReadStateAsync().ConfigureAwait(true);
        unconfirmedRuns = [.. unconfirmedRuns.Where(run => run.Generation > state.State.SegmentGeneration)];
        storedRowUnknown = false;
    }

    /// <summary>
    /// Segment window in bytes, clamped to
    /// <see cref="LatticeOptions.MinimumLeafSnapshotSegmentBytes"/>.
    /// <para>
    /// Read from the unnamed (global) options rather than a per-tree named
    /// instance, because a snapshot storage grain is addressed by the owning
    /// leaf's Guid and carries no tree name to resolve one with. That is a real
    /// limitation and is stated rather than hidden: a per-tree override of
    /// <see cref="LatticeOptions.LeafSnapshotSegmentBytes"/> does not reach
    /// this grain, so the window must be set globally to take effect. It is an
    /// acceptable one because the value bounds a process-wide allocation
    /// property (the largest contiguous array a hydration will demand), which
    /// is a property of the host rather than of a tree.
    /// </para>
    /// </summary>
    private long SegmentWindowBytes => LeafSnapshotSegmentPlan.Window(
        options?.CurrentValue.LeafSnapshotSegmentBytes ?? LatticeOptions.DefaultLeafSnapshotSegmentBytes);

    /// <summary>
    /// Grain key of segment <paramref name="index"/> in generation
    /// <paramref name="generation"/> for this leaf: <c>{leafKey}/{index}</c> at
    /// generation zero, and <c>{leafKey}/g{generation}/{index}</c> above it.
    /// <para>
    /// Derived from the raw grain key rather than from a parsed Guid so the
    /// mapping holds for any key representation the runtime hands back, and so
    /// a key that does not parse as a Guid degrades to a distinct-but-valid
    /// segment address instead of silently collapsing every leaf onto
    /// <see cref="Guid.Empty"/>.
    /// </para>
    /// <para>
    /// Generation zero deliberately keeps the pre-generation address form, so a
    /// snapshot segmented by an earlier build stays addressable and no
    /// migration pass is needed. The <c>g</c> marker keeps the two forms
    /// unambiguous: a leaf key ending in a digit cannot make
    /// <c>{leafKey}/{index}</c> collide with a generation-qualified address.
    /// </para>
    /// </summary>
    private string SegmentKey(int generation, int index)
        => generation == 0
            ? string.Create(CultureInfo.InvariantCulture, $"{context.GrainId.Key}/{index}")
            : string.Create(CultureInfo.InvariantCulture, $"{context.GrainId.Key}/g{generation}/{index}");

    private ILeafSnapshotSegmentGrain Segment(int generation, int index)
        => grainFactory!.GetGrain<ILeafSnapshotSegmentGrain>(SegmentKey(generation, index));

    /// <summary>
    /// True when <paramref name="blob"/> is a snapshot a leaf can actually
    /// rehydrate from: it carries a durably-captured prefix <b>and</b> its row
    /// payload reads back in full. A truncated or corrupt row payload - in
    /// either encoding - must present as "no snapshot", never as a snapshot
    /// with fewer rows. A blob reporting coverage it cannot reproduce would let
    /// the coverage-gated WAL GC trim the last durable copy of that prefix, so
    /// this is a fail-closed gate rather than a nicety.
    /// <para>
    /// A snapshot whose claims were all lowered to nothing (<see cref="LowerClaimsAsync"/>) still counts while it has rows:
    /// no log may have them any more.
    /// </para>
    /// </summary>
    private static bool HasUsableSnapshot(LeafSnapshotBlob blob)
        => (HasCapturedPrefix(blob) || (blob.ClaimsWereLowered && (blob.IsSegmented() || blob.GetRowCount() > 0))) && blob.ValidateRowPayload();

    /// <inheritdoc />
    public async Task LowerClaimsAsync(long[] ceilings, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(ceilings);
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);
        if (!HasUsableSnapshot(state.State))
            return;

        var lowered = state.State.WithClaimsUpTo(ceilings);
        if (!ReferenceEquals(lowered, state.State))
            await WriteManifestAsync(lowered).ConfigureAwait(true);
    }

    /// <summary>
    /// True when <paramref name="blob"/> carries a durably-captured prefix that
    /// a leaf can rehydrate from. The scalar <see cref="LeafSnapshotBlob.SnapshotOffset"/>
    /// only describes partition 0; under the default <c>WalPartitions = 8</c> a
    /// leaf whose live keys hash entirely to a non-zero partition captures a
    /// blob whose scalar offset is the <c>-1</c> "partition 0 idle" sentinel yet
    /// whose <see cref="LeafSnapshotBlob.SnapshotOffsetsByPartition"/> covers the
    /// busy partition. Keying the load/clear guards on the scalar alone would
    /// discard that blob on cold restart - and because the coverage-gated WAL GC
    /// has already trimmed the busy partition's covered prefix, discarding the
    /// sole durable copy silently loses it. Treat a blob as captured when the
    /// scalar is non-negative OR any per-partition slot is. Legacy blobs
    /// (persisted before the per-partition slot existed) decode
    /// <see cref="LeafSnapshotBlob.SnapshotOffsetsByPartition"/> as <c>null</c>
    /// and so fall back to the scalar-only check, exactly as before.
    /// </summary>
    private static bool HasCapturedPrefix(LeafSnapshotBlob blob)
    {
        if (blob.ScalarOffsetOrSentinel() >= 0)
        {
            return true;
        }

        var perPartition = blob.SnapshotOffsetsByPartition;
        if (perPartition is not null)
        {
            foreach (var offset in perPartition)
            {
                if (offset >= 0)
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <inheritdoc />
    public async Task<LeafSnapshotSaveOutcome> SaveAsync(LeafSnapshotBlob blob, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(blob);
        cancellationToken.ThrowIfCancellationRequested();

        // Coverage-monotonicity invariant. The durable blob is what authorises
        // the coverage-gated WAL GC trim floor (a leaf reports its durable pin
        // as min(checkpoint, per-partition covered offset) from
        // BPlusLeafGrain.ResolveDurablePinForPartition), and once the GC has
        // trimmed a partition's [0, N] prefix the ONLY durable recovery of that
        // prefix is a snapshot that still covers >= N. A blind last-writer-wins
        // overwrite lets a later capture - one whose recomputed per-partition
        // coverage REGRESSED below an earlier blob (a partition checkpoint
        // lowered by a rehydrate reset or a projection rebuild, then recomputed
        // from current state on the next capture) - shrink the durable coverage
        // below the offset the earlier blob already authorised the GC to trim to.
        // The in-memory monotonic-max pin (RecordDurableSnapshotCoverage) cannot
        // regress, so the trim outlives the durable coverage that justified it,
        // and the next cold restart rehydrates from the under-covering blob,
        // advances the partition checkpoint only to the lower offset, and the
        // tail replay finds the WAL trimmed past checkpoint + 1
        // (LeafProjectionStaleException - "fall off the log"). Merge the incoming
        // blob with the stored one so per-partition coverage is monotonic
        // non-decreasing and the retained rows back the higher coverage; the
        // rehydrate path already relies on exactly this ("Coverage is monotonic
        // and we always load the latest blob" in TryRehydrateFromSnapshotAsync).
        //
        // Refuse an incoming blob whose own row payload does not read back:
        // overwriting a good durable snapshot with an unreadable one would
        // strand the coverage it already authorised the GC to trim to. An
        // unreadable incoming blob can only be a caller bug, and dropping the
        // write leaves the last known-good snapshot in place for the next
        // capture to supersede.
        //
        // Both refusals below are reported as Declined rather than returned
        // silently (issue #3421). The caller records the offered coverage as
        // durable - the figure that sets its WAL materialiser pin - only on
        // Kept, so a silent refusal made the leaf claim coverage no durable
        // snapshot reproduces, and the GC trimmed the only copy of that prefix.
        if (!blob.ValidateRowPayload())
        {
            return LeafSnapshotSaveOutcome.Declined;
        }

        await EnsureStoredRowKnownAsync().ConfigureAwait(true);
        var previousSegmentCount = state.State.SegmentCount;
        var merged = MergeMonotone(state.State, blob);

        // MergeMonotone returns the stored blob itself exactly when it declines
        // (a segmented stored snapshot, or a stored key the offer omits). Every
        // other answer is the offer verbatim or an element-wise-max merge, and
        // both cover the offer in every partition. The offer can only BE the
        // stored instance when a caller re-offers the very object it saved
        // without a serialization boundary between (an in-process caller); that
        // is already held, so it is kept with nothing to write.
        if (ReferenceEquals(merged, state.State))
        {
            return ReferenceEquals(merged, blob)
                ? LeafSnapshotSaveOutcome.Kept
                : LeafSnapshotSaveOutcome.Declined;
        }

        await PersistAsync(merged, previousSegmentCount, cancellationToken).ConfigureAwait(true);
        return LeafSnapshotSaveOutcome.Kept;
    }

    /// <summary>
    /// Persists <paramref name="merged"/>, splitting its row payload across
    /// segment grains when the encoded frame exceeds
    /// <see cref="SegmentWindowBytes"/>.
    /// <para>
    /// Write order is load-bearing and is the whole safety argument for
    /// segmentation. Segments are written first and the manifest last, so the
    /// manifest is the commit point: a capture that dies part-way leaves the
    /// previous manifest in place, still referencing the previous snapshot's
    /// segments, which have not been touched. A torn capture therefore
    /// degrades to "the older snapshot is still authoritative" rather than to a
    /// manifest pointing at segments that never landed - which would report
    /// coverage the snapshot cannot reproduce and let the coverage-gated WAL GC
    /// trim the sole durable copy of that prefix.
    /// </para>
    /// <para>
    /// Surplus segments from a longer previous snapshot are retired only AFTER
    /// the new manifest commits, because until then the old manifest still
    /// references them.
    /// </para>
    /// </summary>
    private async Task PersistAsync(LeafSnapshotBlob merged, int previousSegmentCount, CancellationToken cancellationToken)
    {
        var window = SegmentWindowBytes;
        var inlineFrame = merged.EncodedRows;
        var previousGeneration = state.State.SegmentGeneration;
        var owed = state.State.PendingSegmentRetirements;

        if (!CanSegment || inlineFrame is not { Length: > 0 } || inlineFrame.LongLength <= window)
        {
            merged.SegmentCount = 0;
            merged.SegmentFrameBytes = 0;
            merged.SegmentGeneration = NewestGeneration;

            // The superseded segments are recorded as owed in the same write that
            // stops referencing them (issue #4383), so a retirement that fails or
            // never runs is finished later rather than stranded for good.
            merged.PendingSegmentRetirements = Owe(owed, previousGeneration, 0, previousSegmentCount, merged);
            await WriteManifestAsync(merged).ConfigureAwait(true);
            await RetirePendingAsync(cancellationToken).ConfigureAwait(true);
            return;
        }

        // Stage into the NEXT generation, so nothing the live manifest
        // references is touched before the new manifest commits. Writing into
        // the live generation would leave a torn capture's manifest pointing at
        // a mixture of rewritten and untouched segments.
        var generation = NewestGeneration + 1;
        var runs = PlanSegments(merged, window);
        long totalFrameBytes = 0;
        for (var i = 0; i < runs.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var frame = LeafSnapshotCodec.Encode(runs[i]);
            totalFrameBytes += frame.LongLength;
            await Segment(generation, i).SaveAsync(frame, runs[i].Length, cancellationToken).ConfigureAwait(true);
        }

        // The manifest keeps the coverage and carries no rows: the segments are
        // the only copy of the row payload now.
        merged.Rows = Array.Empty<LeafSnapshotRow>();
        merged.EncodedRows = null;
        merged.SegmentCount = runs.Count;
        merged.SegmentFrameBytes = totalFrameBytes;
        merged.SegmentGeneration = generation;
        merged.PendingSegmentRetirements = Owe(owed, previousGeneration, 0, previousSegmentCount, merged);
        await WriteManifestAsync(merged).ConfigureAwait(true);

        // Retire the whole previous generation only now the new manifest has
        // committed: until this write landed, the old manifest was still the
        // authoritative one and still referenced every one of them.
        await RetirePendingAsync(cancellationToken).ConfigureAwait(true);
    }

    /// <summary>
    /// Splits <paramref name="merged"/>'s rows into contiguous row-aligned runs
    /// whose encoded frames are each intended to fit inside
    /// <paramref name="window"/>.
    /// <para>
    /// Runs are built greedily from each row's own payload cost rather than by
    /// dividing the row count evenly, because rows vary in size by orders of
    /// magnitude and an even split would size every segment by the average
    /// while the peak is what matters. Ascending key order is preserved: each
    /// run is a contiguous slice of an already-ordered sequence, which is what
    /// the frame's index table requires for a key-range seek to mean anything.
    /// </para>
    /// <para>
    /// Honest limit: a single row whose own payload exceeds the window still
    /// encodes into a frame above it. Splitting one row across segments would
    /// mean a partial row is not independently decodable, which is the property
    /// the whole design rests on, so the row wins and the window yields.
    /// </para>
    /// </summary>
    private static List<LeafSnapshotRow[]> PlanSegments(LeafSnapshotBlob merged, long window)
    {
        // Leave headroom for the frame header and index table, which scale with
        // the run rather than with any one row.
        var budget = LeafSnapshotSegmentPlan.Budget(window);
        var runs = new List<LeafSnapshotRow[]>();
        var current = new List<LeafSnapshotRow>();
        long currentCost = 0;

        foreach (var row in merged.EnumerateRows())
        {
            var rowCost = LeafSnapshotSegmentPlan.RowCost(row);

            if (LeafSnapshotSegmentPlan.MustCloseRun(current.Count, currentCost, rowCost, budget))
            {
                runs.Add(current.ToArray());
                current.Clear();
                currentCost = 0;
            }

            current.Add(row);
            currentCost += rowCost;
        }

        if (current.Count > 0)
        {
            runs.Add(current.ToArray());
        }

        return runs;
    }

    /// <summary>
    /// Whether a run of generation <paramref name="generation"/> starting at
    /// <paramref name="start"/> is one <paramref name="manifest"/> does not
    /// reference and never will again, and so may be deleted at any later time.
    /// <para>
    /// A generation below the manifest's is never written again: a segmented
    /// capture always stages into the generation ABOVE the live one. In the live
    /// generation itself, an index at or beyond the manifest's segment count is
    /// never written again for the same reason. A generation above the live one
    /// is excluded outright, because the next staged capture writes exactly there
    /// - recording it would let a later retry delete a capture in progress.
    /// </para>
    /// </summary>
    private static bool IsUnreferenced(int generation, int start, LeafSnapshotBlob manifest)
        => generation < manifest.SegmentGeneration
            || (generation == manifest.SegmentGeneration && start >= manifest.SegmentCount);

    /// <summary>
    /// Returns <paramref name="owed"/> with the run
    /// [<paramref name="start"/>, <paramref name="start"/> + <paramref name="count"/>)
    /// of <paramref name="generation"/> added, clipped to the part
    /// <paramref name="manifest"/> does not reference.
    /// <para>
    /// The clip is what keeps a retirement from ever deleting live segments. A
    /// capture that commits into the same generation as the one it supersedes
    /// references that generation's leading indices again, and retiring the
    /// whole superseded run there - which the code did before - deletes segments
    /// the just-written manifest points at.
    /// </para>
    /// </summary>
    private static LeafSnapshotSegmentRange[]? Owe(
        LeafSnapshotSegmentRange[]? owed,
        int generation,
        int start,
        int count,
        LeafSnapshotBlob manifest)
    {
        if (generation == manifest.SegmentGeneration && start < manifest.SegmentCount)
        {
            var clippedStart = manifest.SegmentCount;
            count -= clippedStart - start;
            start = clippedStart;
        }

        if (count <= 0 || !IsUnreferenced(generation, start, manifest))
        {
            return owed;
        }

        // Deliberately unbounded. A record is added only when its retirement is
        // about to be attempted and dropped as soon as it succeeds, so the list
        // grows only while deletes keep failing - by one 12-byte record per
        // capture. Dropping a record instead would strand rows no probe can
        // find, which is the leak this list exists to close.
        var list = new List<LeafSnapshotSegmentRange>(owed ?? []);
        list.Add(new LeafSnapshotSegmentRange(generation, start, count));
        return list.ToArray();
    }

    /// <summary>
    /// Deletes every run the live manifest records as owed, dropping each from
    /// the in-memory record as it completes. The trimmed record is not written
    /// on its own: the next manifest write carries it, and until then a retry
    /// re-clears segments that are already gone, which is idempotent.
    /// </summary>
    /// <returns><see langword="true"/> when nothing is left owed.</returns>
    private async Task<bool> RetirePendingAsync(CancellationToken cancellationToken)
    {
        var owed = state.State.PendingSegmentRetirements;
        if (owed is not { Length: > 0 })
        {
            return true;
        }

        if (!CanSegment)
        {
            return false;
        }

        var remaining = new List<LeafSnapshotSegmentRange>(owed.Length);
        foreach (var range in owed)
        {
            // Defensive: a record that would touch a referenced segment is
            // dropped, never acted on. Owe never produces one.
            if (range.Count <= 0 || !IsUnreferenced(range.Generation, range.Start, state.State))
            {
                continue;
            }

            if (await RetireRangeAsync(range, cancellationToken).ConfigureAwait(true) is { } left)
            {
                remaining.Add(left);
            }
        }

        state.State.PendingSegmentRetirements = remaining.Count == 0 ? null : remaining.ToArray();
        return remaining.Count == 0;
    }

    /// <summary>
    /// Deletes <paramref name="range"/> from its highest index down, so that a
    /// failure leaves a contiguous prefix of the run in place rather than a run
    /// with gaps. That shape is what lets both the owed record (by shrinking its
    /// count) and <see cref="ClearAsync"/>'s ascending probe (which stops at the
    /// first index that holds nothing) find every row that is left.
    /// </summary>
    /// <returns>The part of the run left in place, or <see langword="null"/> when all of it was deleted.</returns>
    private async Task<LeafSnapshotSegmentRange?> RetireRangeAsync(
        LeafSnapshotSegmentRange range,
        CancellationToken cancellationToken)
    {
        for (var i = range.Start + range.Count - 1; i >= range.Start; i--)
        {
            try
            {
                await Segment(range.Generation, i).ClearAsync(cancellationToken).ConfigureAwait(true);
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                return range with { Count = i - range.Start + 1 };
            }
        }

        return null;
    }

    /// <summary>
    /// Clears segments <paramref name="keepCount"/> through
    /// <paramref name="previousCount"/> - 1 of generation
    /// <paramref name="generation"/>, which no manifest references. Best-effort
    /// and not recorded: used for the frames of an abandoned, declined or stale
    /// staged capture. Those usually sit in the generation above the live one,
    /// which the next staged capture writes into, so a durable record of them
    /// could later delete a capture in progress. Rows a failure leaves behind
    /// form a contiguous run from <paramref name="keepCount"/>, which
    /// <see cref="ClearAsync"/>'s probes of the live generation's tail and the
    /// generation above it find.
    /// </summary>
    private async Task RetireSegmentsAsync(int generation, int keepCount, int previousCount, CancellationToken cancellationToken)
    {
        if (!CanSegment || previousCount <= keepCount)
        {
            return;
        }

        await RetireRangeAsync(
            new LeafSnapshotSegmentRange(generation, keepCount, previousCount - keepCount),
            cancellationToken).ConfigureAwait(true);
    }

    /// <inheritdoc />
    public async Task<byte[]?> LoadSegmentFrameAsync(int index, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);

        if (!CanSegment || index < 0 || index >= state.State.SegmentCount)
        {
            return null;
        }

        return await Segment(state.State.SegmentGeneration, index)
            .LoadFrameAsync(cancellationToken)
            .ConfigureAwait(true);
    }

    /// <inheritdoc />
    public async Task BeginStagedSnapshotAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);

        if (stagingGeneration < 0)
        {
            return;
        }

        // A run is already open, so a previous capture staged into it and never
        // committed. Retire its frames and drop the cursor, so this capture
        // starts at index zero instead of appending to a partial snapshot whose
        // rows are stale.
        var abandonedGeneration = stagingGeneration;
        var abandonedCount = stagedSegmentCount;

        stagingGeneration = -1;
        stagedSegmentCount = 0;
        stagedFrameBytes = 0;

        // Retire only a generation that is genuinely above the live one. A
        // staged run always targets SegmentGeneration + 1, but an inline
        // SaveAsync can commit into that same generation while the run sits
        // abandoned, at which point those frames are the live snapshot and
        // deleting them would strand the coverage the manifest already claims.
        if (abandonedGeneration > state.State.SegmentGeneration)
        {
            await RetireSegmentsAsync(abandonedGeneration, 0, abandonedCount, cancellationToken).ConfigureAwait(true);
        }
    }

    /// <inheritdoc />
    public async Task<int> StageSnapshotSegmentAsync(byte[] frame, int rowCount, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(frame);
        cancellationToken.ThrowIfCancellationRequested();

        if (frame.Length == 0)
        {
            throw new ArgumentException("A staged segment frame must be non-empty.", nameof(frame));
        }

        if (rowCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(rowCount), rowCount, "A staged segment frame must encode at least one row.");
        }

        await EnsureStoredRowKnownAsync().ConfigureAwait(true);
        if (!CanSegment)
        {
            throw new InvalidOperationException(
                "Segment staging requires a grain factory. A host without one must capture through SaveAsync instead.");
        }

        if (stagingGeneration < 0)
        {
            // One generation above the live manifest's, so every address this
            // capture writes is one the live manifest does not reference.
            stagingGeneration = NewestGeneration + 1;
            stagedSegmentCount = 0;
            stagedFrameBytes = 0;
        }
        else if (stagingGeneration <= state.State.SegmentGeneration)
        {
            // A segmented SaveAsync committed into this run's generation while
            // the run was open, so the next index here may be a segment the live
            // manifest references. Writing it would overwrite part of the live
            // snapshot. Abandon the run instead; the capture fails and the next
            // one starts a fresh run above the new live generation.
            stagingGeneration = -1;
            stagedSegmentCount = 0;
            stagedFrameBytes = 0;
            throw new InvalidOperationException(
                "The staged run was overtaken by a committed snapshot in its own generation; restart the capture.");
        }

        var index = stagedSegmentCount;
        await Segment(stagingGeneration, index).SaveAsync(frame, rowCount, cancellationToken).ConfigureAwait(true);
        stagedSegmentCount = index + 1;
        stagedFrameBytes += frame.LongLength;
        return index;
    }

    /// <inheritdoc />
    public async Task<bool> CommitStagedSnapshotAsync(LeafSnapshotBlob manifest, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);

        if (stagingGeneration < 0 || stagedSegmentCount == 0)
        {
            throw new InvalidOperationException(
                "No staged segments to commit. Stage at least one frame with StageSnapshotSegmentAsync first.");
        }

        if (manifest.Rows.Count > 0 || manifest.EncodedRows is { Length: > 0 })
        {
            throw new ArgumentException(
                "A staged manifest carries coverage only; its rows live in the staged segments.",
                nameof(manifest));
        }

        var generation = stagingGeneration;
        var segmentCount = stagedSegmentCount;
        var frameBytes = stagedFrameBytes;
        stagingGeneration = -1;
        stagedSegmentCount = 0;
        stagedFrameBytes = 0;

        // The staged snapshot's rows live in segments, so the row-merging slow
        // path is unavailable to it for exactly the reason MergeMonotone
        // declines a segmented stored blob: there are no inline rows to merge,
        // and loading every segment to merge them would reinstate the
        // whole-snapshot residency segmentation exists to remove. Accept when
        // coverage does not regress, decline otherwise.
        var previousSegmentCount = state.State.SegmentCount;
        var previousGeneration = state.State.SegmentGeneration;

        // A run stages into the generation above the live one at the time it
        // starts. If the live manifest has since reached that generation - a
        // segmented SaveAsync committed into it while this run was open - the
        // run's leading frames have been overwritten by that save's, so
        // committing would publish a manifest over a mixture of two snapshots
        // while claiming this one's coverage. Decline instead, and retire only
        // the staged frames the live manifest does not reference: anything below
        // its segment count belongs to the live snapshot now.
        if (generation <= previousGeneration)
        {
            var unreferencedFrom = generation == previousGeneration ? previousSegmentCount : 0;
            await RetireSegmentsAsync(generation, unreferencedFrom, segmentCount, cancellationToken).ConfigureAwait(true);
            return false;
        }

        if (HasUsableSnapshot(state.State) && RegressesCoverage(state.State, manifest))
        {
            await RetireSegmentsAsync(generation, 0, segmentCount, cancellationToken).ConfigureAwait(true);
            return false;
        }

        manifest.Rows = Array.Empty<LeafSnapshotRow>();
        manifest.EncodedRows = null;
        manifest.SegmentCount = segmentCount;
        manifest.SegmentFrameBytes = frameBytes;
        manifest.SegmentGeneration = generation;

        // Owed in the same write that stops referencing them (issue #4383).
        manifest.PendingSegmentRetirements = Owe(
            state.State.PendingSegmentRetirements, previousGeneration, 0, previousSegmentCount, manifest);

        // Manifest last: until this write lands the previous snapshot is still
        // the authoritative one, and the frames backing it are untouched.
        await WriteManifestAsync(manifest).ConfigureAwait(true);

        await RetirePendingAsync(cancellationToken).ConfigureAwait(true);
        return true;
    }

    /// <summary>
    /// Whether <paramref name="incoming"/> covers any partition less far than
    /// <paramref name="existing"/> does. Shared by the inline merge and the
    /// staged commit so both admit exactly the same captures.
    /// </summary>
    private static bool RegressesCoverage(LeafSnapshotBlob existing, LeafSnapshotBlob incoming)
    {
        var slots = Math.Max(
            Math.Max(EffectiveLength(existing), EffectiveLength(incoming)),
            1);

        for (var p = 0; p < slots; p++)
        {
            if (EffectiveOffset(existing, p) > EffectiveOffset(incoming, p))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns a blob whose per-partition coverage is the element-wise maximum of
    /// <paramref name="existing"/> and <paramref name="incoming"/>, backed by the
    /// last-writer-wins union of both row sets so the retained higher coverage is
    /// always row-backed. The common case (the incoming capture advances every
    /// partition, or there is no prior durable prefix) returns
    /// <paramref name="incoming"/> verbatim so a normal save stays a plain
    /// overwrite; the row-merging slow path runs only when a partition would
    /// otherwise regress.
    /// <para>
    /// The slow path declines outright - keeping <paramref name="existing"/>
    /// verbatim - when <paramref name="incoming"/> does not carry every key the
    /// stored blob holds. A row union is a join only while an absence means
    /// "bottom"; once tombstone compaction has reaped a delete marker, absence
    /// instead means "deleted, and the evidence is gone", and retaining the
    /// stored row while advancing coverage past the delete resurrects the key
    /// permanently (issue #2436). See the decline below for the full argument.
    /// </para>
    /// <para>
    /// It declines as well when a counter, or another CRDT value, differs between the two (issue #7081).
    /// </para>
    /// </summary>
    private static LeafSnapshotBlob MergeMonotone(LeafSnapshotBlob existing, LeafSnapshotBlob incoming)
    {
        // No durable prefix yet (first capture, or post-clear), or a stored
        // blob whose row payload no longer reads back: the incoming blob
        // is authoritative verbatim. Preserves the exact first-save contract the
        // capture round-trip tests and the byte-size lazy back-fill rely on, and
        // makes a corrupt stored blob heal on the next capture instead of
        // poisoning the merge.
        if (!HasUsableSnapshot(existing))
        {
            return incoming;
        }

        var slots = Math.Max(
            Math.Max(EffectiveLength(existing), EffectiveLength(incoming)),
            1);

        // Fast path: the incoming capture covers every partition at least as far
        // as the stored blob, so its projection is a superset and a plain
        // overwrite cannot regress coverage. This is the steady-state case
        // (captures normally advance), so it stays allocation-free beyond the
        // pre-existing overwrite.
        if (!RegressesCoverage(existing, incoming))
        {
            return incoming;
        }

        // A segmented stored blob carries NO inline rows - the segments are the
        // only copy - so the row-merging slow path below would enumerate an
        // empty row set and produce a blob retaining the higher coverage with
        // none of the rows backing it. That is precisely the shape that lets
        // the coverage-gated WAL GC trim the last durable copy of a prefix, so
        // decline instead and keep the stored snapshot verbatim: the incoming
        // capture is dropped, and the next one supersedes it.
        //
        // Loading every segment to merge them would reintroduce the
        // whole-snapshot residency that segmentation exists to remove, so the
        // conservative answer is also the one that keeps the bound.
        //
        // Only `existing` can be segmented here: segmentation happens in
        // PersistAsync, after this merge, so `incoming` is always inline.
        if (existing.IsSegmented())
        {
            return existing;
        }

        // Slow path: the incoming capture would lower coverage for at least one
        // partition. Take the element-wise Math.Max of the per-partition coverage
        // and LWW-merge the two row sets (a CRDT join that cannot lose data), so
        // the partition whose coverage is retained from the stored blob keeps the
        // rows that back it while any partition the incoming blob advanced keeps
        // the fresher rows.
        var mergedOffsets = new long[slots];
        for (var p = 0; p < slots; p++)
        {
            mergedOffsets[p] = Math.Max(EffectiveOffset(existing, p), EffectiveOffset(incoming, p));
        }

        // Ordinal-sorted so the merged row set carries the same ascending key
        // order a capture produces, which is what the binary frame's index
        // table is required to be in for a key-range seek to be meaningful.
        //
        // Seeded from the INCOMING rows rather than the stored ones. The union
        // is identical either way - the per-key fold below keeps the same
        // (stored, incoming) argument order and the same incoming-wins-on-equal
        // tiebreak - but seeding this way makes a STORED-ONLY key observable as
        // a lookup miss, which the seed-from-existing shape could not see at
        // all.
        var mergedRows = new SortedDictionary<string, LeafSnapshotRow>(StringComparer.Ordinal);
        var belowOpenDeletes = new Dictionary<string, RowBelowOpenDelete>(incoming.RowsBelowOpenDeletes ?? []);
        foreach (var row in incoming.EnumerateRows())
        {
            mergedRows[row.Key] = row;
        }
        foreach (var row in existing.EnumerateRows())
        {
            if (!mergedRows.TryGetValue(row.Key, out var fresh))
            {
                // Issue #2436 - the resurrection shape, and the reason this
                // union is not a join.
                //
                // A row union treats an absence as the bottom element: "this
                // side never saw the key, so keep the other side's". That
                // reading is only true while every delete is still represented
                // by a tombstone row. CompactTombstonesAsync PHYSICALLY REMOVES
                // a tombstone once it is older than the grace period, so after
                // a reap the deleted key is simply absent from every later
                // capture, and absence now means "deleted, and the marker that
                // said so is gone" - a value strictly ABOVE the stored live
                // row in the lattice, not below it.
                //
                // Retaining the stored row is therefore not conservative, it is
                // a resurrection, and the merged coverage is what makes it
                // permanent: the element-wise max claims the incoming capture's
                // higher offset for the partitions it advanced, so the replay
                // that would have re-applied the delete now starts PAST it. The
                // key is live in the snapshot and there is nothing left in the
                // WAL to contradict it, on every subsequent cold restart.
                //
                // Nothing here can tell the two absences apart. The blob
                // records no per-key WAL partition, and re-deriving one would
                // need the partition count the leaf hashed with, which the blob
                // does not carry either - guessing it wrong would drop a live
                // row, which is worse than the defect. So decline the write and
                // keep the stored snapshot verbatim, exactly as the segmented
                // case above does: coverage cannot regress (it is unchanged),
                // no row is lost, and the stored blob's own coverage still
                // predates the delete, so a rehydrate replays it and the key
                // dies again. The incoming capture is dropped - a capture is a
                // bonus, never a correctness requirement - and the next
                // non-regressing capture supersedes the blob outright via the
                // fast path.
                return existing;
            }

            // Of two states of one CRDT value the newer need not hold more: a leaf that opened again can
            // show a fuller one with an older stamp. The merged coverage would claim the changes that
            // the chosen one lacks, and nobody would read them again. Joining the two takes the shape of
            // the value, which this grain does not have.
            if ((row.MergeMode ?? fresh.MergeMode) is not null && !row.Value.IsTombstone && !fresh.Value.IsTombstone
                && !row.Value.Value.AsSpan().SequenceEqual(fresh.Value.Value))
            {
                return existing;
            }

            // LWW.Merge returns one of its two arguments verbatim, so the
            // winning row is the one whose value the merge kept - preserving
            // that row's per-key MergeMode discriminator alongside its value.
            var winner = LwwValue<byte[]>.Merge(row.Value, fresh.Value);
            mergedRows[row.Key] = EqualityComparer<LwwValue<byte[]>>.Default.Equals(winner, fresh.Value)
                ? fresh
                : row;

            // A note speaks of the row at this stamp, and stays true if the batch it names has ended since. So it goes with
            // the row that is kept. Without it the batch's delete would leave the row alone.
            if (fresh.Value.Timestamp != winner.Timestamp)
                belowOpenDeletes.Remove(row.Key);
            if (row.Value.Timestamp == winner.Timestamp && existing.RowsBelowOpenDeletes?.TryGetValue(row.Key, out var noted) == true)
                belowOpenDeletes.TryAdd(row.Key, noted);
        }

        var rows = new LeafSnapshotRow[mergedRows.Count];
        var index = 0;
        foreach (var row in mergedRows.Values)
        {
            rows[index++] = row;
        }

        // Preserve the incoming capture's encoding so a merge never silently
        // downgrades a frame-encoded blob back to the legacy row graph (nor
        // upgrades one while the write-side switch is off - the switch is what
        // decided the incoming shape).
        var encodeBinary = incoming.HasBinaryRowPayload();

        return new LeafSnapshotBlob
        {
            SnapshotOffset = LeafSnapshotBlob.NormalizeScalarOffset(mergedOffsets[0]),
            Rows = encodeBinary ? Array.Empty<LeafSnapshotRow>() : rows,
            EncodedRows = encodeBinary ? LeafSnapshotCodec.Encode(rows) : null,
            CapturedAtTicks = Math.Max(existing.CapturedAtTicks, incoming.CapturedAtTicks),
            // The row set changed, so the incoming blob's precomputed footprint no
            // longer describes it. Leave the slot at 0 so GetSnapshotByteSizeAsync
            // lazily recomputes and caches the correct total from the merged rows.
            SnapshotBytes = 0L,
            SnapshotOffsetsByPartition = mergedOffsets,
            UnappliedReplayRecords = MergeUnappliedReplayRecords(existing, incoming),
            // An entry too many changes nothing, so both sides' are kept.
            DeletesUnderRows = NewestStamps(existing.DeletesUnderRows, incoming.DeletesUnderRows),
            // Each names the stamp it is for, so one that belongs to the older row counts for nothing.
            ReplacedAt = (existing.ReplacedAt ?? []).Concat(incoming.ReplacedAt ?? []).GroupBy(static one => one.Key)
                .ToDictionary(static one => one.Key, static one => one.MaxBy(static known => known.Value[0]).Value) is { Count: > 0 } replaced ? replaced : null,
            CopiesUnderRows = NewestStamps(existing.CopiesUnderRows, incoming.CopiesUnderRows),
            UnplacedChanges = NewestStamps(existing.UnplacedChanges, incoming.UnplacedChanges),
            CarriedPreparesUpTo = HighestOffsets(existing.CarriedPreparesUpTo, incoming.CarriedPreparesUpTo),
            // Both sides': an entry too many changes nothing, one that is missing can lose a value.
            BatchesOpenElsewhere = BatchesOfBoth(existing.BatchesOpenElsewhere, incoming.BatchesOpenElsewhere),
            // It counts only with all the names, and a side that does not know it may lack some.
            SettledAtBirth = existing.SettledAtBirth is { } settled && incoming.SettledAtBirth is { } same && settled.AsSpan().SequenceEqual(same) ? settled : null,
            SettledChangesOfDeletedKeys = BatchesOfBoth(existing.SettledChangesOfDeletedKeys, incoming.SettledChangesOfDeletedKeys),
            // The stamps tell of the merged row whether such a change is still in it. Of one that both name, the newer stamp counts.
            SettledChangesInRows = (existing.SettledChangesInRows ?? []).Concat(incoming.SettledChangesInRows ?? [])
                .GroupBy(static change => (change.Key, change.Batch)).Select(static named => named.MaxBy(static change => change.HeldAt)).ToArray() is { Length: > 0 } inRows
                    ? inRows
                    : null,
            RowsBelowOpenDeletes = belowOpenDeletes.Count > 0 ? belowOpenDeletes : null,
            UnstoredWitnesses = WitnessesOfBoth(existing.UnstoredWitnesses, incoming.UnstoredWitnesses),
            StampsOfBatchesOpenElsewhere = (existing.StampsOfBatchesOpenElsewhere ?? []).Union(incoming.StampsOfBatchesOpenElsewhere ?? []).ToArray() is { Length: > 0 } stamps
                ? stamps
                : null,
            DeletesUnknownUpTo = existing.DeletesUnknownUpTo is { } stored && incoming.DeletesUnknownUpTo is { } offered
                ? (stored > offered ? stored : offered)
                : null,
            LeafClock = existing.LeafClock is { } older && incoming.LeafClock is { } newer
                ? older > newer ? older : newer
                : null,
            // A key only one side names may have become this shard's own since.
            RowsOfOtherShards = existing.RowsOfOtherShards is { } known && incoming.RowsOfOtherShards is { } named
                ? [.. known.Intersect(named)]
                : null,
        };
    }

    private static Dictionary<string, Guid[]>? BatchesOfBoth(Dictionary<string, Guid[]>? stored, Dictionary<string, Guid[]>? offered) =>
        stored is null || offered is null
            ? stored ?? offered
            : stored.Concat(offered)
                .GroupBy(static batches => batches.Key, static batches => batches.Value)
                .ToDictionary(static batches => batches.Key, static batches => batches.SelectMany(static one => one).Distinct().ToArray());

    private static AppliedTerminalWitness[]? WitnessesOfBoth(AppliedTerminalWitness[]? stored, AppliedTerminalWitness[]? offered) =>
        stored is null || offered is null
            ? stored ?? offered
            : [.. stored.Concat(offered)
                .GroupBy(static witness => witness.TransactionId)
                .Select(static of => new AppliedTerminalWitness(
                    of.Key, [.. of.SelectMany(static witness => witness.Keys).Distinct()], of.Min(static witness => witness.RecordedAtTicks))
                {
                    IsAborted = of.Any(static witness => witness.IsAborted), IsInDoubt = of.Any(static witness => witness.IsInDoubt),
                })];

    private static long[]? HighestOffsets(long[]? stored, long[]? offered)
    {
        if (stored is null || offered is null)
            return stored ?? offered;

        var (longer, shorter) = stored.Length >= offered.Length ? (stored, offered) : (offered, stored);
        return [.. longer.Select((offset, p) => p < shorter.Length ? Math.Max(offset, shorter[p]) : offset)];
    }

    private static Dictionary<string, HybridLogicalClock>? NewestStamps(
        Dictionary<string, HybridLogicalClock>? stored, Dictionary<string, HybridLogicalClock>? offered)
    {
        if (stored is null || offered is null)
            return stored ?? offered;

        var merged = new Dictionary<string, HybridLogicalClock>(stored);
        foreach (var (key, stamp) in offered)
            merged[key] = merged.TryGetValue(key, out var other) && other > stamp ? other : stamp;
        return merged;
    }

    /// <summary>
    /// The records missing from the merged rows (issue #6964). A record one side names is
    /// still missing unless the other side covers it and does not name it, in which case that
    /// side's rows, and so the merged ones, hold its effect. Unknown when either side is.
    /// </summary>
    private static UnappliedReplayRecord[]? MergeUnappliedReplayRecords(LeafSnapshotBlob existing, LeafSnapshotBlob incoming)
    {
        if (existing.UnappliedReplayRecords is not { } stored || incoming.UnappliedReplayRecords is not { } offered)
        {
            return null;
        }

        return [.. stored.Where(record => !Holds(incoming, offered, record))
            .Union(offered.Where(record => !Holds(existing, stored, record)))];

        static bool Holds(LeafSnapshotBlob blob, UnappliedReplayRecord[] missing, UnappliedReplayRecord record) =>
            EffectiveOffset(blob, record.Partition) >= record.Offset && !missing.Contains(record);
    }

    /// <summary>
    /// Effective per-partition coverage array length for <paramref name="blob"/>:
    /// the explicit per-partition array length, or <c>1</c> for a legacy blob that
    /// carries only the scalar partition-0 offset.
    /// </summary>
    private static int EffectiveLength(LeafSnapshotBlob blob)
        => blob.SnapshotOffsetsByPartition is { Length: > 0 } perPartition ? perPartition.Length : 1;

    /// <summary>
    /// Effective covered offset of partition <paramref name="partition"/> for
    /// <paramref name="blob"/>, folding the legacy scalar-only shape (a
    /// <see langword="null"/> per-partition array covers only partition 0 at the
    /// scalar <see cref="LeafSnapshotBlob.SnapshotOffset"/>) into the same view as
    /// an explicit per-partition array.
    /// </summary>
    private static long EffectiveOffset(LeafSnapshotBlob blob, int partition)
    {
        var perPartition = blob.SnapshotOffsetsByPartition;
        if (perPartition is not null && partition < perPartition.Length)
        {
            return perPartition[partition];
        }
        return partition == 0 ? blob.ScalarOffsetOrSentinel() : -1L;
    }

    /// <inheritdoc />
    public async Task<LeafSnapshotBlob?> LoadAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);

        // A null (or legacy -1) SnapshotOffset is the "nothing captured" reading,
        // but the scalar only describes partition 0.
        // A blob captured for a leaf whose live data is in a non-zero partition
        // (partition 0 idle) carries a -1 scalar yet a >= 0 per-partition slot;
        // it is loadable and MUST NOT be discarded (see HasCapturedPrefix). A
        // blob whose row payload does not read back is reported as absent, so
        // the caller falls through to WAL replay rather than treating an
        // unreadable snapshot as coverage.
        // Returns state.State BY REFERENCE, not a projection of it. That is an
        // invariant later changes depend on and it is invisible at the call
        // site, so: the deep copy Orleans performs on this response is what
        // isolates the caller from the grain's live persisted state. The blob's
        // payload members are marked [Immutable] so the bulk is shared rather
        // than reallocated (issue #2481 - the second contiguous copy is what
        // exhausts the heap on a large leaf), but the SHELL is still copied,
        // deliberately, and must stay that way. Do not mark the blob type
        // [Immutable] or wrap this return in Immutable<T>: either would alias a
        // caller to state this grain still writes to, since
        // GetSnapshotByteSizeAsync back-fills SnapshotBytes on it below.
        if (!HasUsableSnapshot(state.State))
        {
            return null;
        }

        state.State.StoreKeepsUnappliedReplayRecords = true;
        return state.State;
    }

    /// <inheritdoc />
    public async Task<long> GetSnapshotByteSizeAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);

        if (!HasUsableSnapshot(state.State))
        {
            return 0L;
        }

        // O(1) field read for blobs persisted with the precomputed byte
        // total. Legacy blobs (persisted before the SnapshotBytes slot
        // existed) decode the slot as 0; recompute once from the rows and
        // cache the answer on the in-memory state (no WriteStateAsync) so
        // a subsequent reactivation reading the legacy blob picks the
        // same value back up on first read and the next foreground
        // capture-overwrite stamps the slot durably.
        if (state.State.SnapshotBytes > 0 || state.State.GetRowCount() == 0)
        {
            // A segmented manifest holds no inline rows, so GetRowCount() is 0
            // and SnapshotBytes was never stamped. Report the manifest's
            // recorded segment total rather than reading any segment: reading
            // them to measure them would reintroduce exactly the whole-payload
            // residency segmentation exists to remove, and this is a reporting
            // call, not a correctness one.
            if (state.State.SnapshotBytes == 0 && state.State.IsSegmented())
            {
                return state.State.SegmentFrameBytes;
            }

            return state.State.SnapshotBytes;
        }

        // A binary frame carries every length it needs inline, so the total is
        // summed by walking the frame without materialising a single key string
        // or value array.
        if (state.State.EncodedRows is { Length: > 0 } frame
            && LeafSnapshotCodec.TryComputeStateBytes(frame, out var framedBytes))
        {
            state.State.SnapshotBytes = framedBytes;
            return framedBytes;
        }

        long bytes = 0;
        foreach (var row in state.State.EnumerateRows())
        {
            bytes += System.Text.Encoding.UTF8.GetByteCount(row.Key)
                + (row.Value.IsTombstone ? 0 : (row.Value.Value?.Length ?? 0));
        }
        state.State.SnapshotBytes = bytes;
        return bytes;
    }

    /// <inheritdoc />
    public async Task ClearAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await EnsureStoredRowKnownAsync().ConfigureAwait(true);

        var manifest = state.State;
        var liveGeneration = manifest.SegmentGeneration;
        var newestGeneration = NewestGeneration;
        var liveCount = manifest.SegmentCount;
        var owed = manifest.PendingSegmentRetirements;

        // Abandon any staged run. Its frames sit in the generation above the live
        // one, which the probe below deletes, so a commit after this clear must
        // fail for want of a run rather than publish a manifest over frames that
        // are gone.
        stagingGeneration = -1;
        stagedSegmentCount = 0;
        stagedFrameBytes = 0;

        if (!state.RecordExists
            && !HasCapturedPrefix(manifest)
            && liveCount == 0
            && owed is not { Length: > 0 }
            && !CanSegment)
        {
            // Nothing stored and no segment grains to probe; keep an
            // idempotent clear free of provider traffic.
            return;
        }

        if (CanSegment && liveCount > 0)
        {
            // Stop claiming coverage BEFORE deleting a single segment, and record
            // every segment still owed in the same write (issue #4383). The
            // manifest is the only record of which segment rows exist, so
            // removing it first - the previous order - meant a segment delete
            // that failed could never be retried: the next attempt found no
            // manifest and returned. Deleting segments under a manifest that
            // still claims coverage would instead leave, if interrupted, a
            // snapshot reporting coverage it cannot reproduce. The tombstone
            // claims nothing, so a load reads it as absent, and it still names
            // every row a retry has to finish.
            await WriteManifestAsync(new LeafSnapshotBlob
            {
                SegmentGeneration = newestGeneration,
                PendingSegmentRetirements = Owe(owed, liveGeneration, 0, liveCount, new LeafSnapshotBlob
                {
                    SegmentGeneration = newestGeneration,
                }),
            }).ConfigureAwait(true);
        }

        var cleared = await RetirePendingAsync(cancellationToken).ConfigureAwait(true);

        if (CanSegment)
        {
            // Rows no manifest records: a staged capture that never committed
            // writes into the generation above the live one, and a superseded
            // run retired best-effort by an earlier build may have left the
            // live generation's tail. Retirement deletes from the top down, so
            // whatever survives is a contiguous run from its first index and an
            // ascending probe that stops at the first empty index finds all of it.
            // A manifest that was never segmented (generation 0, no segments)
            // has no live-generation tail to look at, which keeps the common
            // small-leaf clear to a single probe.
            if (liveGeneration > 0 || liveCount > 0)
            {
                cleared &= await ProbeAndClearAsync(liveGeneration, liveCount, cancellationToken).ConfigureAwait(true);
            }

            for (var generation = liveGeneration + 1; generation <= newestGeneration + 1; generation++)
            {
                cleared &= await ProbeAndClearAsync(generation, 0, cancellationToken).ConfigureAwait(true);
            }
        }

        if (!cleared)
        {
            // The tombstone still names every segment left, so the caller's
            // retry finishes the job. Surfacing the failure is what makes the
            // caller keep the clear owed rather than recording it as done.
            throw new InvalidOperationException(
                $"Leaf snapshot {context.GrainId.Key} could not delete every segment row; the clear is incomplete and must be retried.");
        }

        // The manifest row goes last: until every segment is gone it is the only
        // record of what is left to delete.
        if (state.RecordExists || HasCapturedPrefix(state.State))
        {
            try
            {
                await state.ClearStateAsync().ConfigureAwait(true);
            }
            catch
            {
                storedRowUnknown = true;
                throw;
            }
        }

        // After ClearStateAsync the in-memory state is reset by the
        // provider; defensively re-seed the sentinel so LoadAsync's
        // null contract holds without relying on the provider's
        // post-clear state shape.
        state.State = new LeafSnapshotBlob();
        unconfirmedRuns = [];
    }

    /// <summary>
    /// Finds the contiguous run of stored segments of <paramref name="generation"/>
    /// from <paramref name="start"/> upward, without changing anything, and then
    /// deletes it from the top down.
    /// <para>
    /// Discovery and deletion are separate on purpose. Deleting as the probe
    /// ascended would, if a delete failed part-way, leave the run's head gone
    /// and its tail in place, and a retry probing from the same start would
    /// stop at the first index - now empty - and report the generation clean.
    /// Deleting top-down after a read-only discovery means any failure leaves a
    /// contiguous run from <paramref name="start"/>, which the retry's
    /// discovery finds again in full.
    /// </para>
    /// </summary>
    /// <returns><see langword="false"/> when a check or delete failed, so rows may remain.</returns>
    private async Task<bool> ProbeAndClearAsync(int generation, int start, CancellationToken cancellationToken)
    {
        var end = start;
        try
        {
            while (await Segment(generation, end).HasFrameAsync(cancellationToken).ConfigureAwait(true))
            {
                end++;
            }
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        if (end == start)
        {
            return true;
        }

        return await RetireRangeAsync(
            new LeafSnapshotSegmentRange(generation, start, end - start),
            cancellationToken).ConfigureAwait(true) is null;
    }
}
