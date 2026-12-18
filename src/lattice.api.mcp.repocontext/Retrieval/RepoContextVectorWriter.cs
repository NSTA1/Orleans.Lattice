using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Serialization;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// Persists a source's embedding onto the reserved vector trees using a
/// content-addressed presence-key layout, so a re-embed under real churn keeps
/// the <b>live</b> footprint bounded and lets the per-tree compactor reclaim the
/// space of a retired vector.
/// <para>
/// For each source (a file or symbol key) the writer stamps a stable
/// <see cref="VectorCodec.SourceId(string)"/> and stores one metadata record per
/// live embedding under the presence key <c>{sourceId}.{unit}.{contentAddress}</c>
/// in the <see cref="RepoContextTrees.VectorMetadata"/> tree, where <c>unit</c> is
/// the zero-based ordinal of a passage within the source. A file is embedded as
/// several overlapping windows and a symbol as a single passage, so a source may
/// hold more than one live vector - one per unit - all grouped under the same
/// <c>{sourceId}.</c> prefix. On re-embed the writer stores the fresh set of units
/// and <b>deletes every prior presence key for the source that is not in that
/// set</b>, so a source that changed content, gained, or lost passages ends the
/// write holding exactly its current vectors and the superseded keys become
/// tree-level tombstones the compactor collects - never a single ever-growing
/// value. The immutable, content-addressed payload
/// lands once per content address in the <see cref="RepoContextTrees.VectorPayload"/>
/// tree (deduplicated and never rewritten), and each live source is recorded as its
/// own presence key <c>{sourceId}</c> in the
/// <see cref="RepoContextTrees.VectorMembership"/> tree - one tiny keyed row per
/// source rather than a single aggregate set - so a write touches only the sources
/// that changed and never reads or re-ships a growing whole-set value.
/// </para>
/// <para>
/// <b>Config-only multi-cluster.</b> All three vector trees are keyed per unit
/// (payload per content address, metadata per vector, membership per source), so
/// enabling cross-cluster replication is pure configuration: enrol the trees in the
/// replication package and each write ships only its own small keyed delta, never a
/// whole-set blob, letting one cluster compute the (expensive) embedding index once
/// and replicate it rather than every cluster re-deriving it. Membership presence is
/// <b>always</b> an enable-wins <see cref="OrFlag"/> - single-cluster and replicated
/// hosts share one on-disk format, so the layout never depends on whether replication
/// happens to be enabled and turning replication on needs no re-index. A source
/// embedded on one cluster and pruned on another therefore converges add-wins by CRDT
/// merge rather than by a re-embed, and the gap scanner stays a purely local heal for
/// interrupted runs, never load-bearing for cross-cluster convergence.
/// </para>
/// </summary>
internal sealed class RepoContextVectorWriter
{
    /// <summary>The dot-authoring replica id used when the host is not a replicated
    /// cluster and the replication seam reports no local replica id. A fixed value is
    /// safe because a single-cluster host is a single logical writer; once replication
    /// is enabled the seam supplies a real, per-cluster id and the union-based flag
    /// merge folds the two authors together with no migration.</summary>
    private const string LocalReplicaFallback = "local";

    /// <summary>
    /// The reserved prefix that distinguishes a "considered, no passages" marker
    /// from a real embedded-source flag inside the shared membership tree. A marker
    /// records that a structural file was read and found to carry no embeddable
    /// content (an empty or whitespace-only file, or one that chunks to zero
    /// passages), so the always-on gap sweep and the unchanged-file selection stop
    /// classifying it as a missing embedding and re-driving the index forever.
    /// Because a source identifier is always 16 lower-case hex characters (see
    /// <see cref="VectorCodec.SourceId(string)"/>), a non-hex prefix can never
    /// collide with one, and the distinction is read from the decoded collection so
    /// the on-key encoding is irrelevant. A marker carries no vector and is excluded
    /// from <see cref="CountEmbeddedAsync"/>, so <c>embeddedVectorCount</c> stays an
    /// honest count of sources that actually have a landed embedding.
    /// </summary>
    internal const string ContentlessMarkerPrefix = "nil-";

    /// <summary>
    /// The marker prefixing the collection component of a membership flag that
    /// records an embedded MEMORY entry, keyed by the entry's own record key rather
    /// than by its one-way source id. Distinguishes it from an ordinary source-id
    /// flag in the same tree, exactly as <see cref="ContentlessMarkerPrefix"/> does,
    /// and is what makes an orphaned memory embedding discoverable: an entry that
    /// expires by its own time-to-live is removed with nothing observing it, so the
    /// only way to find its abandoned vector is to compare the recorded keys against
    /// the live ones.
    /// </summary>
    internal const string MemoryKeyMarkerPrefix = "memkey-";

    /// <summary>
    /// The exact key range a memory-key lookup scans: the membership prefix
    /// narrowed by <see cref="MemoryKeyMarkerPrefix"/>.
    /// <para>
    /// Exposed as its own function so the RANGE is directly assertable. Filtering
    /// markers out inside the loop makes the lookup's *result* correct whether the
    /// scan is narrow or wide, so a test that only checks the returned keys passes
    /// either way and guards nothing - the difference is purely cost, and cost is
    /// what matters here: the membership tree carries one record per embedded
    /// source (tens of thousands of files and symbols on a real repository) against
    /// a few hundred memory markers, and this lookup runs on every reconcile pass.
    /// </para>
    /// <para>
    /// The narrowing is sound because the collection component is percent-encoded
    /// with only '%' and '/' escaped, so the literal marker survives at the head of
    /// the encoded key and bounds the range exactly.
    /// </para>
    /// </summary>
    /// <param name="repoId">The repository identity.</param>
    /// <returns>The bounded scan prefix.</returns>
    internal static string MemoryKeysScanPrefix(string repoId)
        => RepoContextKeys.VectorMembershipsPrefix(repoId) + MemoryKeyMarkerPrefix;

    /// <summary>
    /// The width, in digits, of the zero-padded unit ordinal embedded in a
    /// presence key. Fixed-width so the lexical key order matches the numeric unit
    /// order, and wide enough for the chunker's per-file cap.
    /// </summary>
    internal const int UnitDigits = 4;

    /// <summary>
    /// The maximum number of distinct source identifiers folded into a single
    /// bounded <see cref="ILattice.GetManyAsync(System.Collections.Generic.List{string}, CancellationToken)"/>
    /// point-probe. Chosen to match the paged-scan page size so a probe RPC
    /// touches a comparable, bounded key count.
    /// <para>
    /// Bounding the batch bounds the FAN-OUT, not the latency on its own: a
    /// probe's keys are source-id hashes, so they scatter across the membership
    /// tree and bucket into many distinct leaves. The shard's batch read
    /// dispatches those buckets in parallel, which is what keeps a batch this
    /// wide inside the Orleans response deadline - when it awaited one leaf at a
    /// time the cost was the SUM of every bucket's round trip and a probe over a
    /// large tree timed out. Treat this constant and that fan-out
    /// as a pair: raising it without the parallel dispatch reintroduces the
    /// timeout.
    /// </para>
    /// </summary>
    private const int MembershipProbeBatchSize = 256;

    /// <summary>
    /// The page size used to walk the embedded-memory-key marker range, held well
    /// below <see cref="RepoContextPortability.DefaultPageSize"/> on purpose.
    /// <para>
    /// This is the interval at which the walk BANKS its progress. A page is one
    /// bounded range read that either completes - in which case its keys and its
    /// continuation token are durable across reconcile passes - or fails, in which
    /// case only that page's rows are lost. The shard's own batch size is a
    /// separate tree-level option and is unaffected by this value, so what a small
    /// page buys is not a cheaper individual read but a finer-grained, more
    /// frequently checkpointed one.
    /// </para>
    /// <para>
    /// That matters because this range is pathologically sparse: a few hundred
    /// markers spread over a membership tree of tens of thousands of rows whose
    /// leaves were split when presence flags were far larger than they are now, and
    /// leaves do not merge back. A shard filling a page walks its leaf chain until
    /// the page is full and abandons the fill once it exceeds
    /// <c>LatticeOptions.MaxScanPageStallDuration</c>, so on a range this
    /// fragmented a walk can be interrupted repeatedly. With one whole-range page
    /// every interruption discarded everything and the walk never finished, on any
    /// pass, ever (issue #2071); with small pages each surviving page is kept and
    /// the walk converges.
    /// </para>
    /// <para>
    /// Paired with the resumable cursor in <see cref="_memoryKeyScans"/>: small
    /// pages checkpoint often, and the cursor makes each checkpoint durable across
    /// passes, so the two together are what stop the walk being permanently
    /// defeated rather than merely made likelier to succeed.
    /// </para>
    /// </summary>
    private const int MemoryKeyMarkerPageSize = 32;

    private readonly IGrainFactory _grainFactory;
    private readonly Serializer _serializer;
    private readonly ILatticeReplicationContext _replication;
    private readonly RepoContextVectorCache _cache;
    private readonly RepoContextVectorPlaneReDeriver _reDeriver;
    private readonly IRepoContextAnnIndex? _annIndex;
    private readonly RepoContextCoverageDigestStore? _coverageDigest;
    private readonly ILogger<RepoContextVectorWriter> _logger;

    /// <summary>
    /// Memoized embedded-source counts per repository, keyed by the cache generation
    /// they were scanned at.
    /// <para>
    /// <c>CountEmbeddedAsync</c> feeds <c>embeddedVectorCount</c> on every
    /// <c>repocontext_list_repos</c> call, and computing that exactly means walking the
    /// WHOLE membership prefix and JSON-decoding every row - over 81,000 records on a
    /// real repository, on the largest and slowest tree in the store. That is the direct
    /// cause of the "list_repos times out on first call after a restart" symptom in
    /// issue #1819: a diagnostic field was paying a full-tree scan per call.
    /// </para>
    /// <para>
    /// Membership writes already invalidate the vector cache, which advances the
    /// repository's generation, so that generation is exactly the right key for
    /// <em>exactness</em>: a memo stamped with the generation a reader captures is
    /// current by construction. It is the wrong key for <em>availability</em>, because
    /// an active back-fill advances the generation continuously and the memo then never
    /// hits (issue #1992). So the generation still decides whether the memo is exact,
    /// but a miss no longer blocks the caller on a re-scan: the stale value is served,
    /// labelled pending, and refreshed out of band through
    /// <see cref="_countRefreshes"/>.
    /// </para>
    /// </summary>
    private readonly ConcurrentDictionary<string, EmbeddedCountMemo> _countMemo = new();
    private long _countScanSequence;

    /// <summary>
    /// The single-flight guard for the out-of-band embedded-count refresh: at most one
    /// membership scan per repository is ever in flight, however many callers observe a
    /// generation miss. Without it, a back-fill (which misses on every call) would let
    /// each <c>list_repos</c> stack another whole-tree scan on the same shard - trading
    /// one slow synchronous call for an unbounded number of concurrent background ones,
    /// which is strictly worse for the partition that was already the bottleneck.
    /// </summary>
    private readonly ConcurrentDictionary<string, Task> _countRefreshes = new();
    private readonly Func<Func<Task>, Task> _scheduleCountRefresh;

    /// <summary>
    /// The resumable cursor of the embedded-memory-key marker scan, per repository.
    /// <para>
    /// Without it, a marker scan that lost a page read discarded every page it had
    /// already paid for and restarted from the beginning on the next pass - so on a
    /// tree where the range costs more than one page-fill ceiling to walk, the scan
    /// got a little further each pass and never once finished (issue #2071 observed
    /// 950, 1139, 1366, then 1867 leaves before the same ceiling fired). Keeping the
    /// keys observed so far and the continuation token to resume from makes the
    /// progress DURABLE across passes, so the walk completes within a bounded number
    /// of passes however large the range is.
    /// </para>
    /// <para>
    /// The entry lives only while a scan is incomplete: a scan that reaches the end
    /// of the range removes it, so the next pass starts a fresh full walk and
    /// observes markers that have since been added or disabled.
    /// </para>
    /// <para>
    /// Carrying keys across passes is sound in both of the set's uses. As a skip
    /// signal a stale key can only suppress a re-embed of an entry that is no longer
    /// live, which is not walked anyway; as the recorded half of (recorded - live) a
    /// stale key names exactly an orphan, which is what the sweep is for.
    /// </para>
    /// </summary>
    private readonly ConcurrentDictionary<string, MemoryKeyMarkerCursor> _memoryKeyScans = new();

    /// <summary>
    /// Reports how each walk of the marker range above ended, or <see langword="null"/>
    /// when the host does not meter it. Whether the cursor actually converges is
    /// otherwise observable only as the presence or absence of a log warning, and an
    /// absence there cannot distinguish a scan that completed from one never reached.
    /// </summary>
    private readonly RepoContextMemoryMarkerScanReporter? _markerScanReporter;

    /// <summary>Creates the vector writer.</summary>
    /// <param name="grainFactory">The grain factory used to reach the reserved vector trees. Must not be <see langword="null"/>.</param>
    /// <param name="serializer">The Orleans serializer used to decode and re-encode vector records. Must not be <see langword="null"/>.</param>
    /// <param name="replication">The replication context that reports whether, and in what merge mode, the membership tree is replicated. Must not be <see langword="null"/>.</param>
    /// <param name="cache">The warm decoded-candidate cache invalidated after every local mutation. Must not be <see langword="null"/>.</param>
    /// <param name="reDeriver">The vector-plane self-healer that detects, meters, and re-derives a rebuildable vector tree that fell terminally off its write-ahead log. Must not be <see langword="null"/>.</param>
    /// <param name="annIndex">The approximate retrieval plane kept in step with every local mutation, or <see langword="null"/> when the host binds the exact scan and no index is maintained.</param>
    /// <param name="logger">Receives the membership probe's per-key accounting when a probe cannot account for every key it requested (issue #2287), or <see langword="null"/> to discard it.</param>
    /// <param name="coverageDigest">The digest of embedded coverage kept in step with membership, or <see langword="null"/> when the host does not maintain one.</param>
    /// <param name="markerScanReporter">Meters how each embedded-memory-key marker range walk ended, or <see langword="null"/> to leave the walk unmetered.</param>
    /// <param name="scheduleCountRefresh">Schedules an out-of-band count refresh; defaults to <see cref="Task.Run(Func{Task})"/>. Tests control this boundary to exercise publication and completion order.</param>
    /// <exception cref="ArgumentNullException">A required argument is null.</exception>
    public RepoContextVectorWriter(
        IGrainFactory grainFactory,
        Serializer serializer,
        ILatticeReplicationContext replication,
        RepoContextVectorCache cache,
        RepoContextVectorPlaneReDeriver reDeriver,
        IRepoContextAnnIndex? annIndex = null,
        ILogger<RepoContextVectorWriter>? logger = null,
        RepoContextCoverageDigestStore? coverageDigest = null,
        RepoContextMemoryMarkerScanReporter? markerScanReporter = null,
        Func<Func<Task>, Task>? scheduleCountRefresh = null)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(replication);
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(reDeriver);
        _grainFactory = grainFactory;
        _serializer = serializer;
        _replication = replication;
        _cache = cache;
        _reDeriver = reDeriver;
        _annIndex = annIndex;
        _coverageDigest = coverageDigest;
        _markerScanReporter = markerScanReporter;
        _logger = logger ?? NullLogger<RepoContextVectorWriter>.Instance;
        _scheduleCountRefresh = scheduleCountRefresh ?? (static work => Task.Run(work));
    }

    // ── Vector-plane self-heal guards ──────────────────────────────────────
    // Every operation against a rebuildable vector tree funnels through one of
    // these so a terminal LeafProjectionStaleException (the tree fell off its
    // write-ahead log) is detected at the narrowest seam where the target tree is
    // a known local constant, surfaced (logged + metered), and triggers a bounded
    // single-flight re-derivation before the fault is re-thrown. The payload tree
    // is not guarded: it is write-once and content-addressed, out of the
    // re-derivation allow-list, so its faults propagate unchanged.

    private Task GuardMetadataAsync(Func<Task> operation, CancellationToken cancellationToken)
        => _reDeriver.GuardAsync(RepoContextTrees.VectorMetadata, operation, cancellationToken);

    private Task<T> GuardMetadataAsync<T>(Func<Task<T>> operation, CancellationToken cancellationToken)
        => _reDeriver.GuardAsync(RepoContextTrees.VectorMetadata, operation, cancellationToken);

    private Task GuardMembershipAsync(Func<Task> operation, CancellationToken cancellationToken)
        => _reDeriver.GuardAsync(RepoContextTrees.VectorMembership, operation, cancellationToken);

    private Task<T> GuardMembershipAsync<T>(Func<Task<T>> operation, CancellationToken cancellationToken)
        => _reDeriver.GuardAsync(RepoContextTrees.VectorMembership, operation, cancellationToken);

    /// <summary>
    /// Enables a whole batch of membership flags in <b>one</b> batched CRDT write:
    /// a single read to mint every enable delta from the current flags, then a
    /// single <see cref="ILattice.ApplyCrdtDeltaManyAsync"/> to land them.
    /// <para>
    /// This is the single seam every presence-marking path on this tree goes
    /// through, and it exists because the per-key alternative -
    /// <c>foreach (key) await tree.OrFlag(key).EnableAsync(...)</c> - costs two
    /// sequential grain round trips per key and one leaf state write and
    /// write-ahead-log append per key. Under a wide batch that is not merely slow:
    /// the later writes in the chain time out, their markers never land, the
    /// sources they cover still look un-embedded on the next reconcile, and the
    /// same passages are re-embedded forever. Batching collapses the whole batch
    /// to one leaf write per leaf, which is the cost that actually drives the
    /// livelock.
    /// </para>
    /// <para>
    /// Keys are de-duplicated first: a batch may legitimately name the same source
    /// twice, and while a repeated enable is idempotent under OR-Flag merge, a
    /// repeated key would still probe and mint twice inside the one batch.
    /// </para>
    /// <para>
    /// <b>Not atomic</b>, like the underlying batch - a partial failure leaves some
    /// flags enabled. That is safe here precisely because enabling is idempotent
    /// and add-wins: a retried batch converges, and any marker that did not land
    /// simply re-embeds on a later pass.
    /// </para>
    /// </summary>
    /// <param name="keys">The fully-formed membership keys to enable.</param>
    /// <param name="cancellationToken">Cancels the batched read or the batched apply.</param>
    private Task EnableMembershipManyAsync(HashSet<string> keys, CancellationToken cancellationToken)
        => GuardMembershipAsync(
            () => _grainFactory
                .GetGrain<ILattice>(RepoContextTrees.VectorMembership)
                .EnableManyAsync(keys, ReplicaId(), cancellationToken),
            cancellationToken);

    /// <summary>
    /// Stores <paramref name="vectors"/> as the current embedding of
    /// <paramref name="sourceKey"/> - one vector per passage (a file's overlapping
    /// windows, or a symbol's single passage) - retiring any prior embedding of the
    /// same source. Each payload is content-addressed and written at most once; a
    /// metadata presence key is created per unit; every stale presence key for the
    /// source (a superseded content address or a unit the source no longer has) is
    /// deleted; and the caller records the source identifier in the bounded
    /// membership set once its vectors have landed.
    /// </summary>
    /// <param name="repoId">The repository the vectors belong to. Must not be <see langword="null"/>.</param>
    /// <param name="sourceKey">The canonical record key the vectors were derived from. Must not be <see langword="null"/>.</param>
    /// <param name="space">The embedding space the vectors were produced in. Must not be <see langword="null"/>.</param>
    /// <param name="vectors">The ordered passage vectors to store. An empty list retires the source's entire live embedding.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/>,
    /// <paramref name="sourceKey"/>, <paramref name="space"/>, or
    /// <paramref name="vectors"/> is null.</exception>
    public async Task StoreAsync(
        string repoId,
        string sourceKey,
        EmbeddingSpace space,
        IReadOnlyList<ReadOnlyMemory<float>> vectors,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(sourceKey);
        ArgumentNullException.ThrowIfNull(space);
        ArgumentNullException.ThrowIfNull(vectors);

        var tag = EmbeddingSpaceTag.FromSpace(space);
        var sourceId = VectorCodec.SourceId(sourceKey);

        // Only materialised when an approximate plane is bound: with the exact scan
        // configured there is no index to keep in step and the write path stays
        // exactly as it was.
        var updates = _annIndex is null ? null : new List<RepoContextAnnVectorUpdate>(vectors.Count);

        var keep = new HashSet<string>(StringComparer.Ordinal);

        // Derive every key and payload for the batch before touching the store, so the
        // durable writes below can be issued as two batched calls instead of the four
        // sequential round trips per vector this loop used to cost.
        var payloads = new Dictionary<string, byte[]>(vectors.Count, StringComparer.Ordinal);
        var units = new List<VectorUnit>(vectors.Count);
        for (var unit = 0; unit < vectors.Count; unit++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var payload = VectorCodec.Encode(vectors[unit]);
            var contentAddress = VectorCodec.ContentAddress(payload);
            var vectorId = FormatVectorId(sourceId, unit, contentAddress);
            keep.Add(vectorId);

            // Content-addressed, so a repeated address within one batch is by
            // definition the same bytes and the duplicate simply collapses.
            payloads[contentAddress] = payload;
            units.Add(new VectorUnit(vectorId, contentAddress));
            updates?.Add(new RepoContextAnnVectorUpdate(vectorId, sourceKey, vectors[unit]));
        }

        // Payloads first, then metadata. Batching widens the window in which a crash
        // can land one and not the other, so the order is load-bearing: a payload with
        // no metadata is unreachable and is re-written byte-identically on the next
        // pass, whereas metadata naming an absent payload would be a dangling
        // reference. The per-unit loop gave the same guarantee unit by unit; doing all
        // payloads first gives it for the whole batch.
        await WritePayloadsAsync(repoId, tag, payloads, cancellationToken).ConfigureAwait(false);
        await WriteMetadataManyAsync(repoId, sourceKey, tag, units, cancellationToken).ConfigureAwait(false);

        var retired = await RetireStaleAsync(repoId, sourceId, keep, cancellationToken).ConfigureAwait(false);

        // The metadata/payload trees the exact-kNN gather scans just changed for this
        // repository, so drop any warm cached candidate set precisely and immediately.
        _cache.Invalidate(repoId);

        // The same seam keeps the approximate index in step. It runs after the store
        // of record has landed and after the retirements are known, so the index can
        // never be ahead of the source, and a superseded vector is dropped before its
        // replacement is added.
        if (_annIndex is not null)
        {
            await _annIndex
                .ApplyWriteAsync(repoId, tag, updates!, retired, cancellationToken)
                .ConfigureAwait(false);
        }

        // Membership is recorded by the caller once per embed batch (see
        // AddMembersAsync), not per store: a batch's presence keys land in a single
        // bulk write after its vectors, so an interrupted run leaves at most one
        // batch of vectors unrecorded (re-embedded, idempotently, on the next pass).
    }

    /// <summary>
    /// Formats the per-repository vector identifier for a passage: the source
    /// identifier, the zero-padded unit ordinal, and the content address, joined so
    /// every unit of a source shares the <c>{sourceId}.</c> prefix a range delete
    /// retires in one call.
    /// </summary>
    /// <param name="sourceId">The stable source identifier. Must not be <see langword="null"/>.</param>
    /// <param name="unit">The zero-based passage ordinal within the source. Must be non-negative.</param>
    /// <param name="contentAddress">The payload content address. Must not be <see langword="null"/>.</param>
    /// <returns>The vector identifier <c>{sourceId}.{unit}.{contentAddress}</c>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="sourceId"/> or <paramref name="contentAddress"/> is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="unit"/> is negative.</exception>
    internal static string FormatVectorId(string sourceId, int unit, string contentAddress)
    {
        ArgumentNullException.ThrowIfNull(sourceId);
        ArgumentNullException.ThrowIfNull(contentAddress);
        ArgumentOutOfRangeException.ThrowIfNegative(unit);
        return $"{sourceId}.{unit.ToString($"D{UnitDigits}", System.Globalization.CultureInfo.InvariantCulture)}.{contentAddress}";
    }

    /// <summary>
    /// Retires the entire live embedding of <paramref name="sourceKey"/>: every
    /// metadata presence key for the source is deleted and its membership presence
    /// key is removed (deleted in last-writer-wins mode, disabled in flag mode). Used
    /// when the source itself is removed (its file was pruned), so a deleted file
    /// naturally drops its vector and the membership tree stays an honest tally of
    /// live embeddings. The immutable, content-addressed payload is left for the
    /// per-tree compactor to reclaim, since it may be shared by another source with
    /// identical content. Idempotent: retiring a source with no live vector is a no-op.
    /// </summary>
    /// <param name="repoId">The repository the source belongs to. Must not be <see langword="null"/>.</param>
    /// <param name="sourceKey">The canonical record key whose embedding to retire. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the retirement.</param>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="sourceKey"/> is null.</exception>
    public async Task RetireAsync(string repoId, string sourceKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(sourceKey);

        var sourceId = VectorCodec.SourceId(sourceKey);

        // With an approximate plane bound, the identifiers the range delete is about
        // to remove are collected first with a key-only walk of this one source's
        // prefix - no value is transferred - so the index can drop them and can
        // never return a vector the store of record no longer holds.
        var retired = _annIndex is null
            ? Array.Empty<string>()
            : await ListVectorIdsAsync(repoId, sourceId, cancellationToken).ConfigureAwait(false);

        await DeleteVectorsAsync(repoId, sourceId, cancellationToken).ConfigureAwait(false);
        await RemoveMemberAsync(repoId, sourceId, cancellationToken).ConfigureAwait(false);

        // Also clear any "considered, no passages" marker: a pruned file that was
        // contentless carries a marker but no vectors and no real membership flag,
        // so its marker must be retired too or it lingers past the file's deletion.
        await UnmarkContentlessAsync(repoId, sourceId, cancellationToken).ConfigureAwait(false);

        // The metadata tree the exact-kNN gather scans just lost this source's
        // vectors, so drop any warm cached candidate set precisely and immediately.
        _cache.Invalidate(repoId);

        if (_annIndex is not null && retired.Count > 0)
        {
            // A retirement is space-agnostic: a vector identifier is unique within a
            // repository, so it is applied to every embedding space the plane holds
            // an index for, and is a no-op in the ones that never held it.
            await _annIndex.ApplyRetirementAsync(repoId, retired, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Lists the live vector identifiers of one source with a key-only walk of its
    /// presence-key prefix, so no metadata value crosses the grain boundary.
    /// </summary>
    /// <remarks>
    /// Uses the abort-resilient <see cref="LatticeExtensions.ScanKeysAsync"/> rather
    /// than the raw <see cref="ILattice.KeysAsync"/> stream. This range is one
    /// source's vectors and so is normally small, but the raw stream surfaces
    /// <c>EnumerationAbortedException</c> when the remote enumerator is reclaimed
    /// (silo failover, cold start, idle expiry), and here that would surface as a
    /// retirement that silently listed FEWER identifiers than exist - leaving
    /// orphaned vectors behind rather than failing loudly.
    /// </remarks>
    private async Task<IReadOnlyList<string>> ListVectorIdsAsync(
        string repoId, string sourceId, CancellationToken cancellationToken)
    {
        var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMetadata);
        var prefix = $"{RepoContextKeys.VectorsPrefix(repoId)}{sourceId}.";
        var endExclusive = RepoContextPortability.PrefixUpperBound(prefix);

        var ids = new List<string>();
        await foreach (var key in tree
            .ScanKeysAsync(prefix, endExclusive, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (RepoContextKeys.TryParse(key, out var parsed)
                && parsed.Kind == RepoContextRecordKind.VectorMetadata
                && parsed.VectorId is not null)
            {
                ids.Add(parsed.VectorId);
            }
        }

        return ids;
    }

    private Task DeleteVectorsAsync(string repoId, string sourceId, CancellationToken cancellationToken)
        => GuardMetadataAsync(async () =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMetadata);

            // Every presence key for the source shares the prefix "{sourceId}." within
            // the repository's vector range, so a single range delete retires the whole
            // source in one call - no prefix scan and no per-key point deletes.
            var prefix = $"{RepoContextKeys.VectorsPrefix(repoId)}{sourceId}.";
            var endExclusive = RepoContextPortability.PrefixUpperBound(prefix);
            if (endExclusive is null)
            {
                return;
            }

            await tree.DeleteRangeAsync(prefix, endExclusive, cancellationToken).ConfigureAwait(false);
        }, cancellationToken);

    /// <summary>
    /// Writes every absent payload in the batch with <b>one</b> batched set: a
    /// presence probe per distinct content address, then a single
    /// <see cref="ILattice.SetManyAsync"/> for the addresses that are genuinely new.
    /// <para>
    /// The per-key alternative this replaced cost one sequential grain round trip
    /// <i>per vector</i>. Batching removes those round trips; it does <b>not</b>
    /// reduce write-ahead-log appends. A leaf coalesces only the entries that land on
    /// it, and content addresses are hashes, so a batch of a dozen vectors scatters
    /// across the shards and roughly one entry reaches each leaf - measured at 1.0
    /// entries per append both before and after this change. Do not cite this path
    /// as a log-growth fix.
    /// </para>
    /// <para>
    /// The probe is load-bearing and is deliberately <b>not</b> folded into a batched
    /// read. Payloads are immutable and content-addressed, so a present payload is
    /// byte-identical and re-writing it would append to the write-ahead log for no
    /// change; and <see cref="ILattice.ExistsAsync"/> avoids transferring the
    /// (multi-kilobyte) embedding back across the grain boundary just to discover it
    /// is already stored. Probes are reads and never touch the log, so they are
    /// issued together rather than in a serial chain; the fan-out is bounded by the
    /// number of passages in one source, not by the size of the repository.
    /// </para>
    /// <para>
    /// <b>Not atomic</b>, like the underlying batch. That is safe here because a
    /// payload write is idempotent under content addressing: a retried batch writes
    /// the same bytes to the same keys, and any payload that did not land is written
    /// again by the next pass that embeds the same passage.
    /// </para>
    /// </summary>
    private async Task WritePayloadsAsync(
        string repoId,
        EmbeddingSpaceTag tag,
        Dictionary<string, byte[]> payloads,
        CancellationToken cancellationToken)
    {
        if (payloads.Count == 0)
        {
            return;
        }

        var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorPayload);
        var addresses = new List<string>(payloads.Keys);

        var probes = new Task<bool>[addresses.Count];
        for (var i = 0; i < addresses.Count; i++)
        {
            probes[i] = tree.ExistsAsync(RepoContextKeys.VectorPayload(repoId, addresses[i]), cancellationToken);
        }

        var present = await Task.WhenAll(probes).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();

        var absent = new List<KeyValuePair<string, byte[]>>(addresses.Count);
        for (var i = 0; i < addresses.Count; i++)
        {
            if (present[i])
            {
                continue;
            }

            var contentAddress = addresses[i];
            var record = VectorPayloadRecord.Create(repoId, contentAddress, tag, payloads[contentAddress]);
            absent.Add(new KeyValuePair<string, byte[]>(
                RepoContextKeys.VectorPayload(repoId, contentAddress),
                _serializer.SerializeToArray(record)));
        }

        if (absent.Count == 0)
        {
            return;
        }

        await tree.SetManyAsync(absent, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes the metadata record for every vector in the batch with <b>one</b>
    /// batched read and <b>one</b> batched set, replacing the read-merge-write chain
    /// that previously cost two sequential grain round trips per vector. As with the
    /// payload path the saving is round trips, not log appends: the keys are
    /// hash-distributed, so each leaf still receives about one entry per batch.
    /// <para>
    /// Records are small, so unlike the payload tree the existing values can simply
    /// be fetched with <see cref="ILattice.GetManyAsync"/> and merged in memory. The
    /// merge itself is unchanged and still last-writer-wins per field, so a
    /// concurrent writer converges exactly as it did per key.
    /// </para>
    /// <para>
    /// <b>Not atomic</b>, like the underlying batch - a partial failure leaves some
    /// records written. That is safe because the batch is re-derived and re-merged
    /// from the same source on any retry, and a record that did not land leaves its
    /// vector looking un-embedded, which the next pass repairs.
    /// </para>
    /// </summary>
    private Task WriteMetadataManyAsync(
        string repoId,
        string sourceKey,
        EmbeddingSpaceTag tag,
        List<VectorUnit> units,
        CancellationToken cancellationToken)
        => units.Count == 0
            ? Task.CompletedTask
            : GuardMetadataAsync(async () =>
            {
                var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMetadata);

                var keys = new List<string>(units.Count);
                foreach (var unit in units)
                {
                    keys.Add(RepoContextKeys.Vector(repoId, unit.VectorId));
                }

                var existing = await tree.GetManyAsync(keys, cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();

                var entries = new List<KeyValuePair<string, byte[]>>(units.Count);
                for (var i = 0; i < units.Count; i++)
                {
                    var key = keys[i];
                    var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);

                    var record = new VectorMetadataRecord
                    {
                        RepoId = repoId,
                        VectorId = units[i].VectorId,
                        Space = tag,
                        SourceKey = RepoContextValues.Lww(sourceKey, clock),
                        ContentAddress = RepoContextValues.Lww(units[i].ContentAddress, clock),
                        CreatedAt = RepoContextValues.Lww(DateTime.UtcNow.Ticks, clock),
                    };

                    var merged = existing.TryGetValue(key, out var prior) && prior is not null
                        ? VectorMetadataRecord.Merge(record, _serializer.DeserializeRequired<VectorMetadataRecord>(prior))
                        : record;

                    entries.Add(new KeyValuePair<string, byte[]>(key, _serializer.SerializeToArray(merged)));
                }

                await tree.SetManyAsync(entries, cancellationToken).ConfigureAwait(false);
            }, cancellationToken);

    /// <summary>
    /// One vector's derived identity within a batch: the vector id the metadata tree
    /// is keyed by, and the content address the payload tree is keyed by.
    /// </summary>
    private readonly record struct VectorUnit(string VectorId, string ContentAddress);

    private Task<List<string>> RetireStaleAsync(
        string repoId, string sourceId, IReadOnlySet<string> keep, CancellationToken cancellationToken)
        => GuardMetadataAsync(async () =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMetadata);
            var prefix = $"{RepoContextKeys.VectorsPrefix(repoId)}{sourceId}.";

            string? token = null;
            var stale = new List<string>();
            var retiredIds = new List<string>();
            do
            {
                cancellationToken.ThrowIfCancellationRequested();
                var page = await RepoContextPortability
                    .EnumerateAsync(tree, prefix, token, RepoContextPortability.DefaultPageSize, vectorExport: null, cancellationToken)
                    .ConfigureAwait(false);

                foreach (var record in page.Records)
                {
                    if (RepoContextKeys.TryParse(record.Key, out var parsed)
                        && parsed.Kind == RepoContextRecordKind.VectorMetadata
                        && parsed.VectorId is not null
                        && !keep.Contains(parsed.VectorId))
                    {
                        stale.Add(record.Key);
                        retiredIds.Add(parsed.VectorId);
                    }
                }

                token = page.HasMore ? page.ContinuationToken : null;
            }
            while (token is not null);

            foreach (var key in stale)
            {
                await tree.DeleteAsync(key, cancellationToken).ConfigureAwait(false);
            }

            return retiredIds;
        }, cancellationToken);

    /// <summary>
    /// Records embedded presence for a whole batch of sources, one enable-wins flag
    /// per source. Each flag lives at key <c>{sourceId}</c> under the repository's
    /// membership range and carries only the 16-character source identifier derived
    /// from <paramref name="sourceKeys"/>, never the embedding itself. Presence is
    /// always an <see cref="OrFlag"/> so it converges add-wins under concurrent
    /// active-active enable/disable across clusters - a source embedded on one cluster
    /// and pruned on another survives by CRDT merge, never by a re-embed - and so the
    /// on-disk format never depends on whether replication happens to be enabled.
    /// Re-adding a source that is already present is idempotent.
    /// </summary>
    /// <param name="repoId">The repository the sources belong to. Must not be <see langword="null"/>.</param>
    /// <param name="sourceKeys">The canonical record keys whose embeddings just landed. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="sourceKeys"/> is null.</exception>
    public async Task AddMembersAsync(
        string repoId, IReadOnlyList<string> sourceKeys, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(sourceKeys);

        if (sourceKeys.Count == 0)
        {
            return;
        }

        var keys = new HashSet<string>(sourceKeys.Count, StringComparer.Ordinal);
        foreach (var sourceKey in sourceKeys)
        {
            cancellationToken.ThrowIfCancellationRequested();
            keys.Add(RepoContextKeys.VectorMembership(repoId, VectorCodec.SourceId(sourceKey)));
        }

        await EnableMembershipManyAsync(keys, cancellationToken).ConfigureAwait(false);

        // Membership FIRST, digest second (issue #2486). The digest is allowed to
        // trail membership - that under-reports coverage and costs a redundant,
        // idempotent embed - but must never lead it, which would report a source as
        // covered before its embedding landed and mask a real gap permanently.
        if (_coverageDigest is not null)
        {
            await _coverageDigest.RecordCoveredAsync(
                repoId,
                sourceKeys.Select(VectorCodec.SourceId),
                contentlessSourceIds: null,
                cancellationToken).ConfigureAwait(false);
        }

        // Membership does not feed the gather, but a batch's membership write always
        // trails its StoreAsync vectors, so invalidate defensively to keep the cache
        // consistent with any future gather that consults membership.
        _cache.Invalidate(repoId);
    }

    /// <summary>
    /// Records that each memory entry currently has a live embedding, as one
    /// add-wins flag per entry keyed by the entry's own record key.
    /// <para>
    /// Memory membership is otherwise indistinguishable from file and symbol
    /// membership - those flags are keyed by the one-way
    /// <see cref="VectorCodec.SourceId(string)"/>, so an embedded source cannot be
    /// mapped back to the key it came from - which would leave no way to find a
    /// memory vector whose entry has since vanished. Keeping the key itself, behind
    /// the <see cref="MemoryKeyMarkerPrefix"/> marker exactly as
    /// <see cref="ContentlessMarkerPrefix"/> does, makes that orphan set directly
    /// computable as (recorded - live).
    /// </para>
    /// <para>
    /// One flag per entry rather than a set of all keys, so the record stays an
    /// <see cref="OrFlag"/> like every other record in this tree - the CRDT shape is
    /// resolved per tree, so a set here would need its own tree to be replicable -
    /// and so a revision, which retires and re-embeds, touches only its own small
    /// record instead of churning dots and tombstones on one shared set.
    /// </para>
    /// </summary>
    /// <param name="repoId">The repository identity.</param>
    /// <param name="memoryKeys">The memory record keys just embedded.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    public async Task MarkMemoryEmbeddedAsync(
        string repoId, IReadOnlyList<string> memoryKeys, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(memoryKeys);

        if (memoryKeys.Count == 0)
        {
            return;
        }

        var keys = new HashSet<string>(memoryKeys.Count, StringComparer.Ordinal);
        foreach (var memoryKey in memoryKeys)
        {
            cancellationToken.ThrowIfCancellationRequested();
            keys.Add(RepoContextKeys.VectorMembership(repoId, MemoryKeyMarkerPrefix + memoryKey));
        }

        await EnableMembershipManyAsync(keys, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops a memory entry's embedded-key marker. Paired with
    /// <see cref="RetireAsync(string, string, CancellationToken)"/> so a retired
    /// entry leaves no marker to sweep on the next pass.
    /// </summary>
    /// <param name="repoId">The repository identity.</param>
    /// <param name="memoryKey">The memory record key whose embedding was retired.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    public Task UnmarkMemoryEmbeddedAsync(
        string repoId, string memoryKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(memoryKey);

        return GuardMembershipAsync(async () =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var key = RepoContextKeys.VectorMembership(repoId, MemoryKeyMarkerPrefix + memoryKey);

            // Disable rather than delete so the removal carries causal history and
            // converges add-wins against a concurrent enable on another cluster,
            // exactly as source-id membership removal does.
            await tree.OrFlag(key).DisableAsync(cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    /// <summary>
    /// Loads every memory key currently recorded as embedded, as a <b>resumable</b>
    /// walk of the marker range. Subtracting the live memory keys from a
    /// <see cref="RepoContextMemoryKeyMarkers.Complete"/> set yields exactly the
    /// orphaned embeddings - entries that expired by their own time-to-live, which
    /// no code path observes.
    /// <para>
    /// The walk never throws on a page fault. A page read that fails - which on a
    /// large, leaf-fragmented membership tree means the shard's page-fill ceiling
    /// fired - banks the keys already read and the continuation token to resume
    /// from, and returns the partial set with <c>Complete: false</c> and the fault
    /// that stopped it. The next call resumes where this one stopped instead of
    /// paying for those pages again, so the scan makes monotonic progress and
    /// completes within a bounded number of passes. Before this, a scan that could
    /// not be walked inside one ceiling restarted from the beginning every pass and
    /// therefore never finished at all, which is what left the orphan sweep
    /// permanently un-run in issue #2071.
    /// </para>
    /// <para>
    /// Cancellation is <b>not</b> a page fault: an
    /// <see cref="OperationCanceledException"/> propagates, because a cancelled
    /// pass must not be recorded as a degraded one.
    /// </para>
    /// </summary>
    /// <param name="repoId">The repository identity.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>
    /// The recorded memory keys observed so far and whether the walk reached the
    /// end of the range; the keys are empty when none are recorded.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public async Task<RepoContextMemoryKeyMarkers> LoadEmbeddedMemoryKeysAsync(
        string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);

        var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);

        // Scan ONLY the marker's own key range, not the whole membership prefix.
        // The collection component is percent-encoded but only '%' and '/' are
        // escaped, so the literal marker survives at the head of the encoded key
        // and bounds the range exactly. This matters enormously: the membership
        // tree carries one record per embedded source, which on a real repository
        // is tens of thousands of files and symbols, while the memory markers
        // number in the hundreds. Walking the whole prefix here would add a
        // full-tree scan to EVERY reconcile pass - over the very tree whose
        // cold-start replay is already the bottleneck - to find a small subset.
        var prefix = MemoryKeysScanPrefix(repoId);

        // Resume the walk in progress, if any, rather than restarting it.
        var resumed = _memoryKeyScans.TryGetValue(repoId, out var cursor) ? cursor : null;
        var keys = resumed is null
            ? new HashSet<string>(StringComparer.Ordinal)
            : new HashSet<string>(resumed.Keys, StringComparer.Ordinal);
        var token = resumed?.ContinuationToken;

        // How many calls this particular walk of the range has taken, counting this
        // one. It is reported so a caller can log "the range was exhausted after N
        // pass(es)", which is the signal that distinguishes a scan that is
        // converging from one that is simply never reached.
        var passes = (resumed?.Passes ?? 0) + 1;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            RepoContextSnapshotPage page;
            try
            {
                // Guarded like every other read on this tree, so a terminal
                // stale-projection fault still triggers the bounded re-derivation
                // before it is degraded into an incomplete scan.
                var pageToken = token;
                page = await GuardMembershipAsync(
                        () => RepoContextPortability.EnumerateAsync(
                            tree, prefix, pageToken, MemoryKeyMarkerPageSize, vectorExport: null, cancellationToken),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _memoryKeyScans[repoId] = new MemoryKeyMarkerCursor(keys, token, passes);
                _markerScanReporter?.Record(RepoContextMemoryMarkerScanOutcome.Banked);
                return new RepoContextMemoryKeyMarkers(keys, Complete: false, Passes: passes, Fault: ex);
            }

            foreach (var record in page.Records)
            {
                if (record.Value is null)
                {
                    continue;
                }

                // A disabled flag is a removal that still carries causal history, so
                // only an enabled one counts as a live embedding.
                if (!JsonLatticeSerializer<OrFlag>.Default.Deserialize(record.Value).IsEnabled
                    || !TryReadSourceId(record.Key, out var collection)
                    || !collection.StartsWith(MemoryKeyMarkerPrefix, StringComparison.Ordinal))
                {
                    continue;
                }

                keys.Add(collection[MemoryKeyMarkerPrefix.Length..]);
            }

            if (!page.HasMore)
            {
                // The range is walked. Drop the cursor so the next call starts a
                // fresh full walk and observes markers added or disabled since.
                _memoryKeyScans.TryRemove(repoId, out _);

                // Split on whether banked progress was consumed. Folding the two
                // together would leave the resumable cursor unobservable exactly
                // when it is working: "completed" would mean both "never needed to
                // bank" and "banked and recovered", which answer opposite questions
                // about whether the mechanism is live.
                _markerScanReporter?.Record(
                    passes > 1
                        ? RepoContextMemoryMarkerScanOutcome.Resumed
                        : RepoContextMemoryMarkerScanOutcome.Complete);
                return new RepoContextMemoryKeyMarkers(keys, Complete: true, Passes: passes, Fault: null);
            }

            token = page.ContinuationToken;
        }
    }

    /// <summary>
    /// The banked progress of an embedded-memory-key marker scan that has not yet
    /// reached the end of its range: the keys already read, and the continuation
    /// token the next pass resumes from.
    /// </summary>
    /// <param name="Keys">The marker keys observed by the pages already walked.</param>
    /// <param name="ContinuationToken">The token to resume the walk from, or <see langword="null"/> to start at the range head.</param>
    /// <param name="Passes">How many calls this walk of the range has already taken.</param>
    private sealed record MemoryKeyMarkerCursor(IReadOnlySet<string> Keys, string? ContinuationToken, int Passes);

    private async Task RemoveMemberAsync(string repoId, string sourceId, CancellationToken cancellationToken)
    {
        // Digest FIRST, membership second (issue #2486) - the mirror image of the add
        // ordering, and for the same reason: an interleaving or a crash between the
        // two must leave the digest a subset of membership, never a superset.
        if (_coverageDigest is not null)
        {
            await _coverageDigest.RecordUncoveredAsync(
                repoId, [sourceId], contentlessSourceIds: null, cancellationToken).ConfigureAwait(false);
        }

        await GuardMembershipAsync(async () =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var key = RepoContextKeys.VectorMembership(repoId, sourceId);

            // Disable rather than delete so the removal carries causal history and
            // converges add-wins against a concurrent enable on another cluster.
            await tree.OrFlag(key).DisableAsync(cancellationToken).ConfigureAwait(false);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Records a "considered, no passages" marker for each contentless source in a
    /// batch - one enable-wins flag per source at the reserved
    /// <see cref="ContentlessMarkerPrefix"/> collection, so it shares the membership
    /// tree's convergence and durability without being counted as an embedded
    /// vector. A marked file is treated as covered by the gap sweep and by
    /// unchanged-file selection, which is what stops an empty or whitespace-only file
    /// from being re-scanned and re-read on every reconcile. Re-marking an already
    /// marked source is idempotent.
    /// </summary>
    /// <param name="repoId">The repository the sources belong to. Must not be <see langword="null"/>.</param>
    /// <param name="sourceKeys">The canonical record keys of the files found contentless. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="sourceKeys"/> is null.</exception>
    public async Task MarkContentlessAsync(
        string repoId, IReadOnlyList<string> sourceKeys, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(sourceKeys);

        if (sourceKeys.Count == 0)
        {
            return;
        }

        var keys = new HashSet<string>(sourceKeys.Count, StringComparer.Ordinal);
        foreach (var sourceKey in sourceKeys)
        {
            cancellationToken.ThrowIfCancellationRequested();
            keys.Add(RepoContextKeys.VectorMembership(
                repoId, ContentlessMarkerPrefix + VectorCodec.SourceId(sourceKey)));
        }

        await EnableMembershipManyAsync(keys, cancellationToken).ConfigureAwait(false);

        // Membership first, digest second - see AddMembersAsync for the ordering
        // invariant. A contentless marker is coverage exactly as an embedding is, so
        // the digest carries it in its own run rather than conflating the two: the
        // ingest path still has to tell an embedded file from a marked-empty one.
        if (_coverageDigest is not null)
        {
            await _coverageDigest.RecordCoveredAsync(
                repoId,
                embeddedSourceIds: null,
                sourceKeys.Select(VectorCodec.SourceId),
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Clears the "considered, no passages" marker for a single source identifier -
    /// used when a previously contentless file gains embeddable content (so it stops
    /// being covered by the marker and its real embedding takes over) and when a
    /// contentless file is pruned. Disabling an absent marker is a harmless no-op.
    /// </summary>
    /// <param name="repoId">The repository the source belongs to. Must not be <see langword="null"/>.</param>
    /// <param name="sourceId">The 16-character source identifier whose marker to clear. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="sourceId"/> is null.</exception>
    public async Task UnmarkContentlessAsync(
        string repoId, string sourceId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(sourceId);

        // Digest first, membership second - see RemoveMemberAsync for the ordering.
        if (_coverageDigest is not null)
        {
            await _coverageDigest.RecordUncoveredAsync(
                repoId, embeddedSourceIds: null, [sourceId], cancellationToken).ConfigureAwait(false);
        }

        await GuardMembershipAsync(() =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var key = RepoContextKeys.VectorMembership(repoId, ContentlessMarkerPrefix + sourceId);
            return tree.OrFlag(key).DisableAsync(cancellationToken);
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Point-probes the membership coverage of a <b>bounded candidate set</b> of
    /// source keys, returning only the coverage of those candidates rather than
    /// scanning the whole membership tree. Each candidate key is reduced to its
    /// <see cref="VectorCodec.SourceId(string)"/> and looked up directly with a
    /// batched <see cref="ILattice.GetManyAsync(System.Collections.Generic.List{string}, CancellationToken)"/>,
    /// so the read never gathers a sorted range and its cost is a function of the
    /// candidate count, not the tree size. Membership is an enable-wins
    /// <see cref="OrFlag"/>, so a point read is strictly at least as current as a
    /// whole-set scan; a candidate absent from the probe simply re-embeds
    /// idempotently. Both the embedded flag and the contentless marker are probed
    /// for each candidate, mirroring <see cref="LoadCoverageAsync"/>.
    /// </summary>
    /// <param name="repoId">The repository whose coverage to probe. Must not be <see langword="null"/>.</param>
    /// <param name="candidateSourceKeys">The bounded set of canonical record keys to probe coverage for. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the probe.</param>
    /// <returns>The embedded and contentless-marker source identifiers, restricted to the probed candidates.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="candidateSourceKeys"/> is null.</exception>
    public Task<RepoContextEmbeddingCoverage> ProbeCoverageAsync(
        string repoId, IReadOnlyList<string> candidateSourceKeys, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(candidateSourceKeys);
        return ProbeMembershipAsync(repoId, candidateSourceKeys, includeContentless: true, cancellationToken);
    }

    /// <summary>
    /// Point-probes the live <b>embedded</b> source identifiers of a bounded
    /// candidate set, so the symbol-ingest path can decide re-embedding per page
    /// without scanning the whole membership tree. Only the plain embedded flag is
    /// probed - contentless markers live under a different key and are naturally
    /// excluded - mirroring <see cref="LoadEmbeddedMembersAsync"/> on the candidate
    /// subset. See <see cref="ProbeCoverageAsync"/> for the bounding rationale.
    /// </summary>
    /// <param name="repoId">The repository whose embedded members to probe. Must not be <see langword="null"/>.</param>
    /// <param name="candidateSourceKeys">The bounded set of canonical record keys to probe. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the probe.</param>
    /// <returns>The live embedded source identifiers restricted to the probed candidates, with the gate-prune count that qualifies their absence.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="candidateSourceKeys"/> is null.</exception>
    public async Task<RepoContextProbedSourceIds> ProbeEmbeddedMembersAsync(
        string repoId, IReadOnlyList<string> candidateSourceKeys, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(candidateSourceKeys);
        var coverage = await ProbeMembershipAsync(
            repoId, candidateSourceKeys, includeContentless: false, cancellationToken).ConfigureAwait(false);
        return new RepoContextProbedSourceIds(coverage.Embedded, coverage.PrunedByAccessGate);
    }

    /// <summary>
    /// Point-probes the <b>covered</b> source identifiers of a bounded candidate set
    /// - real embedded sources unioned with contentless markers - so the always-on
    /// gap sweep can classify exactly the files on the page it is walking without
    /// scanning the whole membership tree. See <see cref="ProbeCoverageAsync"/> for
    /// the bounding rationale and <see cref="LoadCoveredSourceIdsAsync"/> for the
    /// whole-set equivalent.
    /// </summary>
    /// <param name="repoId">The repository whose covered set to probe. Must not be <see langword="null"/>.</param>
    /// <param name="candidateSourceKeys">The bounded set of canonical record keys to probe. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the probe.</param>
    /// <returns>The union of embedded and contentless-marker source identifiers restricted to the probed candidates, with the gate-prune count that qualifies their absence.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> or <paramref name="candidateSourceKeys"/> is null.</exception>
    public async Task<RepoContextProbedSourceIds> ProbeCoveredSourceIdsAsync(
        string repoId, IReadOnlyList<string> candidateSourceKeys, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        ArgumentNullException.ThrowIfNull(candidateSourceKeys);
        var coverage = await ProbeMembershipAsync(
            repoId, candidateSourceKeys, includeContentless: true, cancellationToken).ConfigureAwait(false);
        if (coverage.Contentless.Count == 0)
        {
            return new RepoContextProbedSourceIds(coverage.Embedded, coverage.PrunedByAccessGate);
        }

        var covered = new HashSet<string>(coverage.Embedded, StringComparer.Ordinal);
        covered.UnionWith(coverage.Contentless);
        return new RepoContextProbedSourceIds(covered, coverage.PrunedByAccessGate);
    }

    /// <summary>
    /// Shared bounded point-probe: reduces the candidate keys to distinct source
    /// identifiers, batches them through <see cref="ILattice.GetManyWithGateAccountingAsync(System.Collections.Generic.List{string}, CancellationToken)"/>
    /// in <see cref="MembershipProbeBatchSize"/>-sized chunks, and decodes each
    /// returned row exactly as a whole-set scan would. The gate-accounting read seam
    /// is used rather than the plain multi-get so a key the store's access gate
    /// pruned is distinguishable from one that was never written (issue #2277).
    /// </summary>
    private Task<RepoContextEmbeddingCoverage> ProbeMembershipAsync(
        string repoId,
        IReadOnlyList<string> candidateSourceKeys,
        bool includeContentless,
        CancellationToken cancellationToken)
        => GuardMembershipAsync(async () =>
        {
            var embedded = new HashSet<string>(StringComparer.Ordinal);
            var contentless = new HashSet<string>(StringComparer.Ordinal);
            if (candidateSourceKeys.Count == 0)
            {
                // A probe with no candidates still EXECUTED, and returning from here
                // without a word is what made that execution byte-identical in the
                // log to a probe that never ran (issue #2679). This is the reachable
                // zero: both symbol-arm callers build their page keys by filtering
                // out null-valued records with no empty guard, so a page whose rows
                // all read null arrives here. Route it through the same reporting
                // seam as every other execution, so the zero lands as a value rather
                // than as an absence.
                ReportProbeAccounting(repoId, new MembershipProbeAccounting());
                return new RepoContextEmbeddingCoverage(embedded, contentless);
            }

            var sourceIds = new HashSet<string>(StringComparer.Ordinal);
            foreach (var key in candidateSourceKeys)
            {
                sourceIds.Add(VectorCodec.SourceId(key));
            }

            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var accounting = new MembershipProbeAccounting();
            var batch = new List<string>(MembershipProbeBatchSize);
            foreach (var sourceId in sourceIds)
            {
                cancellationToken.ThrowIfCancellationRequested();
                batch.Add(RepoContextKeys.VectorMembership(repoId, sourceId));
                if (includeContentless)
                {
                    batch.Add(RepoContextKeys.VectorMembership(repoId, ContentlessMarkerPrefix + sourceId));
                }

                if (batch.Count >= MembershipProbeBatchSize)
                {
                    await ProbeBatchAsync(tree, batch, embedded, contentless, accounting, cancellationToken).ConfigureAwait(false);
                    batch.Clear();
                }
            }

            if (batch.Count > 0)
            {
                await ProbeBatchAsync(tree, batch, embedded, contentless, accounting, cancellationToken).ConfigureAwait(false);
            }

            ReportProbeAccounting(repoId, accounting);
            return new RepoContextEmbeddingCoverage(embedded, contentless)
            {
                PrunedByAccessGate = accounting.Pruned,
            };
        }, cancellationToken);

    /// <summary>
    /// Emits the probe's per-key accounting (issue #2287).
    /// <para>
    /// At debug level on <b>every</b> execution, because the gain this item was opened
    /// for is that a gap count now arrives with its denominator and its breakdown
    /// instead of on its own. At warning level only when the probe saw something with
    /// no benign reading - see <see cref="MembershipProbeAccounting.IsAnomalous"/>,
    /// which deliberately excludes the not-returned count.
    /// </para>
    /// <para>
    /// "Every execution" includes the one that asked for nothing, which is the repair
    /// made for issue #2679. A zero-request probe reports a short line of its own
    /// rather than returning silently: silence there is not a smaller version of the
    /// ordinary reading, it is the same bytes an operator sees when the probe never
    /// ran at all, so the state they most want to confirm - it ran and the membership
    /// was clean - is the one the log could not evidence.
    /// </para>
    /// </summary>
    private void ReportProbeAccounting(string repoId, MembershipProbeAccounting accounting)
    {
        if (accounting.Requested == 0 && !accounting.IsAnomalous)
        {
            // Deliberately NOT a silent return (issue #2679). A probe that ran and
            // asked for nothing made a real finding - there was nothing on this page
            // to ask about - and suppressing it collapsed three distinct states onto
            // one empty log: the probe ran and found a clean membership, the probe
            // ran and requested zero keys, and the probe never executed. An operator
            // enabling debug on this category to investigate vector-writer
            // dispositions would read the first from evidence that equally supports
            // the third, and the first reads as a pass.
            //
            // The line deliberately keeps the shared "Repo-context membership probe"
            // prefix and a literal requested=0, so it joins the population an
            // operator already greps for and is positively identifiable AS a zero
            // rather than merely being some line.
            //
            // Conditioned on IsAnomalous so the warning arm below cannot be bypassed.
            // A zero-request accounting cannot presently be anomalous - nothing was
            // probed, so nothing can have been pruned, unparseable, or unrequested -
            // which means this conjunct is, today, unreachable as false.
            //
            // That is deliberate, and the symmetry is worth naming before someone
            // else notices it: this change deletes an unreachable guard and adds an
            // unreachable conjunct in the same breath. The difference is DIRECTION.
            // The guard that was removed SUPPRESSED AN OBSERVATION, so being
            // unreachable it hid a state an operator needed to see. This one only
            // PRESERVES AN ALARM PATH, so if it ever begins to matter it can only
            // make the system louder. A dead branch that can only ever add signal is
            // not the defect class issue #2679 is about, so do not cite #2679 to
            // delete it - that would use the issue's own reasoning to undo the
            // issue's own fix.
            //
            // No test covers this conjunct and none can: an anomalous zero-request
            // accounting is not constructible through any path that reaches this
            // method. A coverage audit must therefore record it as UNVERIFIED, not
            // as checked and clean. Telling those two apart is the whole subject of
            // this issue, and it would be poor form to ship a predicate that blurs
            // them without saying so here.
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                _logger.LogDebug(
                    "Repo-context membership probe for '{RepoId}': requested=0. The probe ran and had no "
                    + "candidate keys, so it asked the store for nothing: this is neither a clean membership "
                    + "nor a gap, and no disposition should be read from it. It is reported rather than "
                    + "skipped because a silent zero is byte-identical in the log to a probe that never "
                    + "executed, and those two call for opposite actions.",
                    repoId);
            }

            return;
        }

        const string Template =
            "Repo-context membership probe for '{RepoId}': "
            + "requested={Requested} returned={Returned} accounted={Accounted} "
            + "embedded={Embedded} contentless={Contentless} memoryMarker={MemoryMarker} "
            + "disabled={Disabled} unparseable={Unparseable} notReturned={NotReturned} "
            + "pruned={Pruned} unrequested={Unrequested}. "
            + "A not-returned key is one the store did not answer with: it was either never "
            + "written - a genuinely unembedded source, the normal and expected state of any "
            + "corpus with a real gap - or it was removed from the read by the store's access "
            + "gate before fan-out, and those two are byte-identical in the read's output; "
            + "pruned is that second population counted by the gate itself, so genuinely "
            + "absent = notReturned - pruned, and a non-zero pruned count (possible only on a "
            + "gated deployment) means this probe is INCOMPLETE rather than negative and its "
            + "absences must not be classified as missing embeddings; "
            + "an unparseable key was written by this writer and cannot be read back; "
            + "an unrequested row is one the store returned that this probe never asked for.";

        if (accounting.IsAnomalous)
        {
            _logger.LogWarning(
                Template,
                repoId,
                accounting.Requested,
                accounting.Returned,
                accounting.Accounted,
                accounting.Embedded,
                accounting.Contentless,
                accounting.MemoryMarker,
                accounting.Disabled,
                accounting.Unparseable,
                accounting.NotReturned,
                accounting.Pruned,
                accounting.Unrequested);
            return;
        }

        if (!_logger.IsEnabled(LogLevel.Debug))
        {
            return;
        }

        _logger.LogDebug(
            Template,
            repoId,
            accounting.Requested,
            accounting.Returned,
            accounting.Accounted,
            accounting.Embedded,
            accounting.Contentless,
            accounting.MemoryMarker,
            accounting.Disabled,
            accounting.Unparseable,
            accounting.NotReturned,
            accounting.Pruned,
            accounting.Unrequested);
    }

    private static async Task ProbeBatchAsync(
        ILattice tree,
        List<string> keys,
        HashSet<string> embedded,
        HashSet<string> contentless,
        MembershipProbeAccounting accounting,
        CancellationToken cancellationToken)
    {
        accounting.Requested += keys.Count;
        var gated = await tree.GetManyWithGateAccountingAsync(keys, cancellationToken).ConfigureAwait(false);
        var found = gated.Values;

        // The distinction this item was opened on, obtained from the only layer that
        // has it (issue #2277). A key the read-path access gate pruned is absent from
        // `found` for a reason that has nothing to do with whether it was embedded,
        // and it is byte-identical there to a key that was never written - so no
        // comparison of `found` against `keys` in this method could ever separate the
        // two. The grain reports the COUNT (never the identities, which would name
        // the keys the caller was refused and make this probe an authorization
        // oracle), which is exactly enough: genuinely absent = NotReturned - Pruned.
        accounting.Pruned += gated.PrunedByAccessGate;
        var requested = new HashSet<string>(keys, StringComparer.Ordinal);
        var seen = new HashSet<string>(keys.Count, StringComparer.Ordinal);
        var returned = 0;
        foreach (var (key, value) in found)
        {
            returned++;
            seen.Add(key);

            // A contract assertion against the STORE, and the only way the category
            // partition can fail to add up. It is not a check on this method's own
            // arithmetic: the categories below are exhaustive over returned rows and
            // NotReturned is the exact complement over requested keys, so
            // (Accounted - Requested) is identically the number of rows returned that
            // nobody asked for. It is counted directly rather than inferred from that
            // subtraction for the same reason issue #2287 counted NotReturned per key
            // instead of as (requested - returned): an observable number survives a
            // later edit to the categories, an arithmetic identity silently does not.
            //
            // Unreachable through today's ILattice.GetManyAsync, whose read-path key
            // filter can only REMOVE keys, so the returned set is a subset of the
            // requested one. That makes this a cross-component contract assertion
            // rather than dead code, and an unrequested row is not benign: it would be
            // folded into the embedded set below and mark a source covered that this
            // probe never asked about.
            //
            // This arm counts and FALLS THROUGH, deliberately: the row is still
            // classified by the checks below, which is what makes an unparseable row
            // necessarily an unrequested one too (a requested key always parses back,
            // its collection being a fixed-width hex source id). Do not add a
            // `continue` here as a tidy-up. It would decouple the two counts, and the
            // anomaly test's disjunction on Unparseable - documented in
            // RepoContextVectorWriterMembershipProbeAccountingTests as redundant
            // BECAUSE of this fall-through - would silently become load-bearing again.
            if (!requested.Contains(key))
            {
                accounting.Unrequested++;
            }

            // Split what used to be one short-circuited condition into its two
            // arms. The CLASSIFICATION is unchanged - a disabled flag and an
            // unparseable key are both still skipped, and the deserialize still
            // runs before the key parse - but the two are no longer indistinguishable
            // in the accounting, which is the whole point of issue #2287: a key the
            // writer wrote and cannot now read back is a defect, while a disabled
            // flag is an ordinary negative, and the old shared `continue` reported
            // them identically (as nothing at all).
            if (!JsonLatticeSerializer<OrFlag>.Default.Deserialize(value).IsEnabled)
            {
                accounting.Disabled++;
                continue;
            }

            if (!TryReadSourceId(key, out var collection))
            {
                accounting.Unparseable++;
                continue;
            }

            if (collection.StartsWith(ContentlessMarkerPrefix, StringComparison.Ordinal))
            {
                accounting.Contentless++;
                contentless.Add(collection[ContentlessMarkerPrefix.Length..]);
            }
            else if (!collection.StartsWith(MemoryKeyMarkerPrefix, StringComparison.Ordinal))
            {
                // A memory-key marker shares this tree but is keyed by a record key,
                // not a source id, so it must never be folded into the embedded set.
                accounting.Embedded++;
                embedded.Add(collection);
            }
            else
            {
                accounting.MemoryMarker++;
            }
        }

        accounting.Returned += returned;

        // The silent drop this item was opened on. A key the store does not return is
        // never touched by the loop above, so it leaves no trace at all and the caller
        // reads it as "not covered" - indistinguishable from a source that genuinely
        // has no presence flag. That is the difference between ABSENCE and
        // UNAVAILABILITY, and the two are not equally benign: an absent flag is the
        // ordinary finding a gap probe exists to make, while an unavailable one
        // re-selects an already-embedded source for embedding again.
        //
        // Counted per requested key rather than as (requested - returned), so a row
        // the store returns that was never asked for cannot offset, and thereby hide,
        // a key that was asked for and did not come back.
        foreach (var key in keys)
        {
            if (!seen.Contains(key))
            {
                accounting.NotReturned++;
            }
        }
    }

    /// <summary>
    /// Per-probe tally of what became of every key a membership probe requested
    /// (issue #2287).
    /// <para>
    /// Diagnostic only: it classifies nothing and changes no outcome. It exists
    /// because <see cref="ProbeBatchAsync"/> had three paths that dropped a key with
    /// no trace - a key the store did not return at all, a returned key whose flag
    /// was disabled, and a returned key whose shape would not parse - and all three
    /// presented downstream as the same observation, "this source is not covered".
    /// Issue #2208 established that the perpetually re-selected gap set is a
    /// READ-path instability rather than a write-path one, so the question of which
    /// of those three a probe actually saw is the question.
    /// </para>
    /// <para>
    /// The invariant is that the categories partition the request exactly:
    /// <see cref="Accounted"/> equals <see cref="Requested"/>. A SHORTFALL is not
    /// possible by construction here, which is the point - it makes
    /// <see cref="NotReturned"/> an observable number rather than an inference. An
    /// EXCESS is possible, and is the single way the invariant can break: it means
    /// the store returned a row that was never requested. That is a property of the
    /// collaborator rather than of this class, so it is counted directly as
    /// <see cref="Unrequested"/> rather than left to be inferred from the subtraction.
    /// </para>
    /// </summary>
    private sealed class MembershipProbeAccounting
    {
        /// <summary>Keys asked for across every batch of this probe.</summary>
        public int Requested { get; set; }

        /// <summary>Rows the store actually returned.</summary>
        public int Returned { get; set; }

        /// <summary>Returned rows folded into the embedded set.</summary>
        public int Embedded { get; set; }

        /// <summary>Returned rows recognised as contentless markers.</summary>
        public int Contentless { get; set; }

        /// <summary>Returned rows that are memory-key markers, deliberately not folded into the embedded set.</summary>
        public int MemoryMarker { get; set; }

        /// <summary>Returned rows whose presence flag was disabled. An ordinary negative.</summary>
        public int Disabled { get; set; }

        /// <summary>
        /// Returned rows whose key would not parse back into a source id. This one has
        /// no benign reading: the writer wrote the key and cannot now read it back.
        /// </summary>
        public int Unparseable { get; set; }

        /// <summary>
        /// Keys the store did not return. Read as "no presence flag exists" by every
        /// caller, which is correct only if the read was complete - see
        /// <see cref="Pruned"/> for the population that makes it incomplete.
        /// </summary>
        public int NotReturned { get; set; }

        /// <summary>
        /// Keys the store's read-path access gate removed before fan-out, so the read
        /// never looked for them (issue #2277).
        /// <para>
        /// An overlay counter like <see cref="Unrequested"/> and deliberately NOT one
        /// of the partition categories: a pruned key is a requested key the store did
        /// not answer with, so it is already counted in <see cref="NotReturned"/> and
        /// folding it into <see cref="Accounted"/> would break the identity. It is a
        /// SUBSET of <see cref="NotReturned"/>, which is what makes the subtraction
        /// meaningful: genuinely absent = <see cref="NotReturned"/> - <see cref="Pruned"/>.
        /// </para>
        /// <para>
        /// The count is reported and the identities are not, and that asymmetry is the
        /// design rather than an economy. Naming the pruned keys would tell a caller
        /// exactly which keys it was refused, which is precisely the fact the gate
        /// exists to withhold, and would turn every coverage probe into an
        /// authorization oracle - a strictly worse defect than the one this counter
        /// fixes. The count is enough: no consumer needs to know WHICH key was hidden,
        /// only that this probe's silence is not evidence of absence.
        /// </para>
        /// </summary>
        public int Pruned { get; set; }

        /// <summary>
        /// Rows the store returned whose key was not in the requested batch.
        /// <para>
        /// An overlay counter, deliberately NOT one of the partition categories: an
        /// unrequested row is also classified into exactly one category above, so
        /// folding this into <see cref="Accounted"/> would break the identity it
        /// exists to make observable. It is exactly the excess,
        /// <see cref="Accounted"/> minus <see cref="Requested"/>.
        /// </para>
        /// </summary>
        public int Unrequested { get; set; }

        /// <summary>The sum of the categories, which must equal <see cref="Requested"/>.</summary>
        public int Accounted
            => Embedded + Contentless + MemoryMarker + Disabled + Unparseable + NotReturned;

        /// <summary>
        /// Whether this probe saw something that has no benign reading: a key the
        /// writer wrote and cannot read back (<see cref="Unparseable"/>), or a row the
        /// store returned that was never asked for (<see cref="Unrequested"/>).
        /// <para>
        /// Both arms are cross-component contract assertions, and neither is reachable
        /// through a correctly behaving store. That is the intended state rather than
        /// evidence the test is vacuous. The second arm previously read
        /// <c>Accounted != Requested</c>, which tests the identical condition but
        /// states it as an arithmetic identity over this class's own fields, so it
        /// scanned as a self-check that could not fail and invited deletion on that
        /// reading. Naming the number it was actually looking for keeps the assertion
        /// and removes the misreading; see <see cref="Unrequested"/> for why the two
        /// are equivalent.
        /// </para>
        /// <para>
        /// <see cref="NotReturned"/> is deliberately NOT part of this test. A source
        /// with no presence flag is exactly a source that has not been embedded, which
        /// is the ordinary case a gap probe exists to find, so a not-returned key is
        /// expected on nearly every probe and warning on it would emit noise on every
        /// page of every pass - and a warning that fires always is a warning that gets
        /// muted, taking the real signal with it. The count is still reported at debug
        /// level on every probe, because the diagnostic gain of issue #2287 is the
        /// DENOMINATOR and the breakdown, not an alarm.
        /// </para>
        /// <para>
        /// <see cref="Pruned"/> IS part of this test, and the contrast with
        /// <see cref="NotReturned"/> is the point rather than an inconsistency. The
        /// argument for excluding not-returned is that it is the ordinary healthy
        /// case, so warning on it fires always and gets muted. Pruned has no healthy
        /// case at all: the ingestor probes its own membership keys, so a gate that
        /// hides them from it is a misconfiguration in every deployment, gated or
        /// not, and one that silently stops the back-fill from ever healing the
        /// repository. It will repeat on every pass for as long as that
        /// misconfiguration stands, which is the intended behaviour for a condition
        /// that is never benign and never self-corrects.
        /// </para>
        /// </summary>
        public bool IsAnomalous => Unparseable > 0 || Unrequested > 0 || Pruned > 0;
    }

    /// <summary>
    /// Enumerates a repository's membership rows in bounded pages, so a whole-set
    /// read never holds a single unbounded sorted-range scan open long enough to
    /// approach the response deadline. Each page reads at most
    /// <see cref="RepoContextPortability.DefaultPageSize"/> live rows and reopens
    /// from a continuation token, yielding only non-null values.
    /// </summary>
    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> EnumerateMembershipPagedAsync(
        ILattice tree,
        string prefix,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string? token = null;
        do
        {
            var page = await RepoContextPortability
                .EnumerateAsync(tree, prefix, token, RepoContextPortability.DefaultPageSize, vectorExport: null, cancellationToken)
                .ConfigureAwait(false);
            foreach (var record in page.Records)
            {
                if (record.Value is not null)
                {
                    yield return new KeyValuePair<string, byte[]>(record.Key, record.Value);
                }
            }

            token = page.HasMore ? page.ContinuationToken : null;
        }
        while (token is not null);
    }

    /// <summary>
    /// Loads the repository's coverage digest, building it from a one-time whole-set
    /// membership scan when it does not exist yet (issue #2486).
    /// <para>
    /// This is the seam every gap-detection caller goes through, and the bootstrap is
    /// the reason it exists. On a deployment whose membership predates the digest, a
    /// naive read of an absent digest would report every source uncovered and
    /// re-embed the entire repository - the exact whole-repository pass this item was
    /// opened to remove. So an unbuilt digest is seeded once from the authoritative
    /// membership scan, and every pass after that reads
    /// <see cref="RepoContextCoveragePage.PageCount"/> rows regardless of corpus size.
    /// </para>
    /// <para>
    /// A bootstrap failure is not fatal and is not retried here: the digest stays
    /// unbuilt, the caller falls back to the membership probe it used before, and the
    /// next pass tries again.
    /// </para>
    /// </summary>
    /// <param name="repoId">The repository whose digest to load. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the load.</param>
    /// <returns>The built digest, or <see cref="RepoContextCoverageDigest.Unbuilt"/> when no digest is available.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public async Task<RepoContextCoverageDigest> LoadCoverageDigestAsync(
        string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);

        if (_coverageDigest is null)
        {
            return RepoContextCoverageDigest.Unbuilt;
        }

        var digest = await _coverageDigest.LoadAsync(repoId, cancellationToken).ConfigureAwait(false);
        if (digest.IsBuilt)
        {
            return digest;
        }

        try
        {
            var coverage = await LoadCoverageAsync(repoId, cancellationToken).ConfigureAwait(false);
            if (!await _coverageDigest.RebuildAsync(repoId, coverage, cancellationToken).ConfigureAwait(false))
            {
                // The seed read was gate-pruned, so the digest was deliberately left
                // unbuilt. Return that directly rather than re-loading: the re-load
                // would return the same unbuilt digest after a second full page sweep.
                return RepoContextCoverageDigest.Unbuilt;
            }

            return await _coverageDigest.LoadAsync(repoId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(
                ex,
                "Repo {RepoId}: could not seed the vector-coverage digest from membership; this pass falls " +
                "back to the per-source membership probe and the next pass retries.",
                repoId);
            return RepoContextCoverageDigest.Unbuilt;
        }
    }

    /// <summary>
    /// Re-derives the repository's coverage digest from an authoritative whole-set
    /// membership scan, whatever its current state. This is the periodic exhaustive
    /// audit that bounds digest drift: it is the only remaining O(sources) read on
    /// the coverage path, which is why it runs on a long cadence while detection runs
    /// every pass.
    /// </summary>
    /// <param name="repoId">The repository to audit. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the audit.</param>
    /// <returns>
    /// <see langword="true"/> when the digest was re-derived. <see langword="false"/>
    /// when there is no digest configured, or when the authoritative scan came back
    /// gate-pruned and was refused - the audit is the repair path, so mirroring a
    /// pruned read here would not merely fail to fix a corrupt digest, it would
    /// re-corrupt a healthy one while reporting success.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public async Task<bool> AuditCoverageDigestAsync(string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);

        if (_coverageDigest is null)
        {
            return false;
        }

        var coverage = await LoadCoverageAsync(repoId, cancellationToken).ConfigureAwait(false);
        return await _coverageDigest.RebuildAsync(repoId, coverage, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Loads the repository's membership coverage in a single scan, separating the
    /// two kinds of enabled flag the tree holds: real embedded sources (a landed
    /// vector) and contentless markers (a file considered and found to have no
    /// embeddable passage). Both sets carry plain 16-character source identifiers -
    /// the marker's <see cref="ContentlessMarkerPrefix"/> is stripped - so a caller
    /// probes either set with the same identifier produced by
    /// <see cref="VectorCodec.SourceId(string)"/>. A file is "covered" (not a gap)
    /// when it is in either set; see <see cref="RepoContextEmbeddingCoverage.IsCovered"/>.
    /// Returns empty sets when the repository has embedded and considered nothing yet.
    /// </summary>
    /// <param name="repoId">The repository whose coverage to load. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The embedded and contentless-marker source-identifier sets.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public Task<RepoContextEmbeddingCoverage> LoadCoverageAsync(
        string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);

        return GuardMembershipAsync(async () =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var prefix = RepoContextKeys.VectorMembershipsPrefix(repoId);
            var endExclusive = RepoContextPortability.PrefixUpperBound(prefix);
            var embedded = new HashSet<string>(StringComparer.Ordinal);
            var contentless = new HashSet<string>(StringComparer.Ordinal);
            if (endExclusive is null)
            {
                return new RepoContextEmbeddingCoverage(embedded, contentless);
            }

            await foreach (var entry in EnumerateMembershipPagedAsync(tree, prefix, cancellationToken)
                .ConfigureAwait(false))
            {
                if (!JsonLatticeSerializer<OrFlag>.Default.Deserialize(entry.Value).IsEnabled
                    || !TryReadSourceId(entry.Key, out var collection))
                {
                    continue;
                }

                if (collection.StartsWith(ContentlessMarkerPrefix, StringComparison.Ordinal))
                {
                    contentless.Add(collection[ContentlessMarkerPrefix.Length..]);
                }
                else if (!collection.StartsWith(MemoryKeyMarkerPrefix, StringComparison.Ordinal))
                {
                    // A memory-key marker shares this tree but is keyed by a record
                    // key, not a source id, so it is never an embedded member.
                    embedded.Add(collection);
                }
            }

            return new RepoContextEmbeddingCoverage(embedded, contentless)
            {
                // Ask the gate what it withheld, and do it UNCONDITIONALLY rather than
                // only when the scan came back empty. The documented guidance on
                // GetRangeReadGateCoverageAsync is to consult it only on an empty read,
                // and that guidance is right for the hot scan path it was written for -
                // an extra grain call per empty read is a real tax there.
                //
                // This is not that path. It is the O(sources) whole-set read that seeds
                // and audits the DURABLE coverage digest, so one round trip is rounding
                // error against a scan that already walks every source. And the
                // only-when-empty rule is blind to the more dangerous case: a PARTIAL
                // prune leaves a non-empty result, so it would be skipped, yet it is
                // strictly worse than a total one. A total prune at least yields an
                // empty set, which is an anomaly something might notice; a partial
                // prune yields a populated, plausible, slightly-wrong coverage that
                // looks exactly like a healthy one. Marked built, that becomes a
                // durable lie about precisely the sources the gate hid.
                RangeGateCoverage = await tree
                    .GetRangeReadGateCoverageAsync(prefix, endExclusive, cancellationToken)
                    .ConfigureAwait(false),
            };
        }, cancellationToken);
    }

    /// <summary>
    /// Loads the repository's covered source identifiers - real embedded sources
    /// unioned with contentless markers - so the always-on gap sweep probes one set
    /// and treats a considered-but-contentless file as covered rather than a missing
    /// embedding. Returns an empty set when nothing is embedded or considered yet.
    /// </summary>
    /// <param name="repoId">The repository whose covered set to load. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The union of embedded and contentless-marker source identifiers.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public async Task<IReadOnlySet<string>> LoadCoveredSourceIdsAsync(
        string repoId, CancellationToken cancellationToken)
    {
        var coverage = await LoadCoverageAsync(repoId, cancellationToken).ConfigureAwait(false);
        if (coverage.Contentless.Count == 0)
        {
            return coverage.Embedded;
        }

        var covered = new HashSet<string>(coverage.Embedded, StringComparer.Ordinal);
        covered.UnionWith(coverage.Contentless);
        return covered;
    }

    /// <summary>
    /// Loads the repository's live embedded source identifiers into a set so
    /// a caller can probe presence with <see cref="System.Collections.Generic.IReadOnlySet{T}.Contains(T)"/>.
    /// Presence is an enable-wins flag, so the read decodes each row and keeps only the
    /// enabled ones (a disabled flag still occupies a key until the compactor reclaims
    /// it). The membership tree carries only 16-character source identifiers, never the
    /// embeddings themselves. Contentless "considered, no passages" markers (see
    /// <see cref="ContentlessMarkerPrefix"/>) share the tree but are excluded here, so
    /// this returns only sources that carry a real landed vector. Returns an empty set
    /// when the repository has embedded nothing yet.
    /// </summary>
    /// <param name="repoId">The repository whose embedded source identifiers to load. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The set of live embedded source identifiers.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public Task<IReadOnlySet<string>> LoadEmbeddedMembersAsync(string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);

        return GuardMembershipAsync<IReadOnlySet<string>>(async () =>
        {
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var prefix = RepoContextKeys.VectorMembershipsPrefix(repoId);
            var endExclusive = RepoContextPortability.PrefixUpperBound(prefix);
            var members = new HashSet<string>(StringComparer.Ordinal);
            if (endExclusive is null)
            {
                return members;
            }

            await foreach (var entry in EnumerateMembershipPagedAsync(tree, prefix, cancellationToken)
                .ConfigureAwait(false))
            {
                if (JsonLatticeSerializer<OrFlag>.Default.Deserialize(entry.Value).IsEnabled
                    && TryReadSourceId(entry.Key, out var sourceId)
                    && !sourceId.StartsWith(ContentlessMarkerPrefix, StringComparison.Ordinal)
                    && !sourceId.StartsWith(MemoryKeyMarkerPrefix, StringComparison.Ordinal))
                {
                    members.Add(sourceId);
                }
            }

            return members;
        }, cancellationToken);
    }

    /// <summary>
    /// Serves the live embedded-source count for <paramref name="repoId"/> - the number
    /// of enabled membership flags that carry a real vector - <b>without blocking on a
    /// membership scan</b>. Returns the last completed count, marked
    /// <see cref="RepoContextEmbeddedCount.Pending"/> when it is carried over from an
    /// earlier membership generation, and starts at most one background refresh per
    /// repository. When no scan has completed yet the count is reported as not-yet-known
    /// (<see langword="null"/>) rather than forcing a synchronous whole-tree walk.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is the read <c>repocontext_list_repos</c> makes, once per repository, and it
    /// used to be an O(tree) scan whenever the memo missed. The memo is keyed by the
    /// vector cache generation and <b>any</b> membership write advances that generation,
    /// so during an active back-fill - exactly when an operator calls <c>list_repos</c>
    /// to watch progress - it never hit and every call re-walked every membership entry
    /// on the largest tree in the store, timing the tool out and head-of-line-blocking
    /// the shard it walked (issue 1992).
    /// </para>
    /// <para>
    /// The contract that replaces "a stale count is never served" is: a count is served
    /// immediately, and its currency is stated rather than assumed. An exact count is
    /// still available on demand through <see cref="ScanEmbeddedAsync"/>, which is what
    /// the background refresh runs and what a caller that genuinely needs exactness
    /// should call knowing what it costs.
    /// </para>
    /// </remarks>
    /// <param name="repoId">The repository whose embedded source count to read. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels before the memo is consulted.</param>
    /// <returns>The served count and whether a refresh is outstanding.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public Task<RepoContextEmbeddedCount> CountEmbeddedAsync(string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);
        cancellationToken.ThrowIfCancellationRequested();

        // The existing Task result carries the larger timestamped struct (112 B on
        // x64). ServeEmbeddedCount is the allocation-free seam the health tool uses.
        return Task.FromResult(ServeEmbeddedCount(repoId, refreshIfPending: true));
    }

    /// <summary>
    /// The single freshness policy behind every surface that reports the embedded-source
    /// count - <c>repocontext_list_repos</c> and <c>repocontext_health {repoId}</c>
    /// (issue #6871). The memo is compared with the membership generation once, the
    /// served value states its own currency, and when it is pending at most one
    /// background refresh is started. The value is read BEFORE the refresh is
    /// scheduled, so a refresh that happens to finish in between cannot make the answer
    /// depend on scheduling luck. Two surfaces asked at the same moment therefore give
    /// the same count, flag, and timestamp, and neither leaves a stale count pending
    /// forever because only the other one schedules refreshes.
    /// </summary>
    /// <param name="repoId">The repository whose count to serve.</param>
    /// <param name="refreshIfPending">
    /// Whether to start a background refresh when the served value is pending. A caller
    /// that cannot vouch the repository exists (an arbitrary id supplied to a diagnostic)
    /// passes <see langword="false"/> so an unknown id never allocates a memo or a scan.
    /// </param>
    /// <returns>The served count and whether a refresh is outstanding.</returns>
    internal RepoContextEmbeddedCount ServeEmbeddedCount(string repoId, bool refreshIfPending)
    {
        var served = ReadEmbeddedCount(repoId);
        if (served.Pending && refreshIfPending)
        {
            StartEmbeddedCountRefresh(repoId);
        }

        return served;
    }

    /// <summary>Reads the existing count memo without starting a membership scan.</summary>
    internal RepoContextEmbeddedCount ReadEmbeddedCount(string repoId)
    {
        // Read the generation BEFORE deciding, exactly as the candidate cache does, so
        // a membership write that landed since the memo was stamped is observed as a
        // miss rather than served as exact. The read does not create a cache entry; the
        // refresh scan creates one when it captures its own generation.
        var generation = _cache.ReadGeneration(repoId);
        return _countMemo.TryGetValue(repoId, out var memo)
            ? new RepoContextEmbeddedCount { Count = memo.Count, Pending = memo.Generation != generation, AsOf = memo.AsOf }
            : RepoContextEmbeddedCount.PendingRefresh(null);
    }

    /// <summary>
    /// Starts a background refresh of the memoised embedded-source count for
    /// <paramref name="repoId"/>, unless one is already in flight.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Single-flight by construction: a completion task is reserved in
    /// <see cref="_countRefreshes"/> with <c>TryAdd</c> before work is scheduled, so a
    /// burst of <c>list_repos</c> calls during a back-fill produces one scan, not one
    /// per call. The entry is cleared once the refresh settles, so the next generation
    /// miss after it completes starts a fresh one.
    /// </para>
    /// <para>
    /// The refresh runs on <see cref="CancellationToken.None"/> deliberately. The token
    /// a caller supplies here is an MCP request token that is cancelled the moment the
    /// response is written - which is before the scan could possibly finish - so
    /// threading it through would cancel every refresh immediately and the count would
    /// never advance past "not yet known". The work it guards is bounded (a finite tree,
    /// walked a work-bounded page at a time) and single-flight, so it cannot accumulate.
    /// </para>
    /// <para>
    /// The diagnostic scan is best-effort: a failed scan leaves the previous memo in
    /// place, and a later generation miss can retry it. The reservation is released
    /// regardless of how the scheduled task ends, before its waiters are resumed.
    /// </para>
    /// </remarks>
    /// <param name="repoId">The repository to refresh.</param>
    private void StartEmbeddedCountRefresh(string repoId)
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ownership = new KeyValuePair<string, Task>(repoId, completion.Task);
        if (!_countRefreshes.TryAdd(repoId, completion.Task))
        {
            return;
        }

        Task refresh;
        try
        {
            refresh = _scheduleCountRefresh(() => RefreshEmbeddedCountAsync(repoId));
        }
        catch (Exception ex)
        {
            _countRefreshes.TryRemove(ownership);
            completion.TrySetException(ex);
            throw;
        }

        // The scheduled work has finished before this continuation runs. Remove only
        // its reservation before releasing waiters, so awaiting it includes cleanup.
        _ = refresh.ContinueWith(completed =>
        {
            _countRefreshes.TryRemove(ownership);
            if (completed.IsFaulted)
            {
                completion.TrySetException(completed.Exception!.InnerExceptions);
            }
            else if (completed.IsCanceled)
            {
                completion.TrySetCanceled();
            }
            else
            {
                completion.TrySetResult();
            }
        }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    /// <summary>
    /// Runs one out-of-band embedded-count scan, absorbing any fault.
    /// </summary>
    /// <param name="repoId">The repository to re-count.</param>
    private async Task RefreshEmbeddedCountAsync(string repoId)
    {
        try
        {
            await ScanEmbeddedAsync(repoId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Retain the last completed diagnostic snapshot; a later generation miss retries.
        }
    }

    /// <summary>
    /// The out-of-band embedded-count refresh currently running for
    /// <paramref name="repoId"/>, or <see langword="null"/> when none is. Exposed for
    /// tests, which need to observe the single-flight guard and await a refresh instead
    /// of racing it.
    /// </summary>
    /// <param name="repoId">The repository to inspect.</param>
    /// <returns>The in-flight refresh, or <see langword="null"/>.</returns>
    internal Task? PendingEmbeddedCountRefresh(string repoId)
        => _countRefreshes.TryGetValue(repoId, out var refresh) ? refresh : null;

    /// <summary>
    /// Counts the live embedded sources for <paramref name="repoId"/> by walking the
    /// membership tree, and memoises the result against the membership generation the
    /// walk ran at - the number of enabled membership flags that carry a real vector. A
    /// disabled flag still occupies a key until the compactor reclaims it, so the count
    /// decodes each row rather than counting keys, and it excludes contentless
    /// "considered, no passages" markers (see <see cref="ContentlessMarkerPrefix"/>) so
    /// <c>embeddedVectorCount</c> stays an honest count of sources that actually have a
    /// landed embedding. Returns zero when nothing is embedded.
    /// </summary>
    /// <remarks>
    /// This is an O(tree) walk over the largest tree in the store. It is the background
    /// refresh <see cref="CountEmbeddedAsync"/> schedules; call it directly only when
    /// exactness is worth that cost, and never on a request path with a deadline.
    /// </remarks>
    /// <param name="repoId">The repository whose embedded source count to scan. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the scan.</param>
    /// <returns>The number of live embedded sources.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repoId"/> is null.</exception>
    public Task<long> ScanEmbeddedAsync(string repoId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(repoId);

        return GuardMembershipAsync(async () =>
        {
            // Capture the generation BEFORE the scan, exactly as the candidate cache
            // does, so a membership write that lands mid-scan supersedes this result
            // instead of memoising a count it never reflected.
            var generation = _cache.CaptureGeneration(repoId);
            var scanSequence = Interlocked.Increment(ref _countScanSequence);
            var asOf = DateTimeOffset.UtcNow;

            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.VectorMembership);
            var prefix = RepoContextKeys.VectorMembershipsPrefix(repoId);
            var endExclusive = RepoContextPortability.PrefixUpperBound(prefix);
            if (endExclusive is null)
            {
                return 0L;
            }

            var enabled = 0L;
            await foreach (var entry in EnumerateMembershipPagedAsync(tree, prefix, cancellationToken)
                .ConfigureAwait(false))
            {
                if (JsonLatticeSerializer<OrFlag>.Default.Deserialize(entry.Value).IsEnabled
                    && TryReadSourceId(entry.Key, out var sourceId)
                    && !sourceId.StartsWith(ContentlessMarkerPrefix, StringComparison.Ordinal)
                    && !sourceId.StartsWith(MemoryKeyMarkerPrefix, StringComparison.Ordinal))
                {
                    enabled++;
                }
            }

            // Stamped with the generation this scan ran against, so a write that landed
            // mid-scan leaves the memo addressed to a generation no later reader will
            // capture: the next read misses, serves this count as PENDING rather than
            // exact, and schedules a refresh. Staleness is therefore represented in the
            // answer instead of being silently served as exact (issue 1992).
            // An explicit scan can overtake an out-of-band refresh. Never let the
            // late older walk roll back a newer generation or its served timestamp;
            // scan order, not the adjustable UTC clock, breaks same-generation ties.
            var candidate = new EmbeddedCountMemo(generation, enabled, asOf, scanSequence);
            _countMemo.AddOrUpdate(repoId, candidate, (_, current) =>
                candidate.Generation > current.Generation
                || (candidate.Generation == current.Generation && candidate.ScanSequence > current.ScanSequence)
                    ? candidate
                    : current);
            return enabled;
        }, cancellationToken);
    }

    /// <summary>
    /// A memoized embedded-source count and the cache generation it was computed at.
    /// </summary>
    /// <param name="Generation">The <see cref="RepoContextVectorCache"/> generation the count was scanned at.</param>
    /// <param name="Count">The counted live embedded sources.</param>
    /// <param name="AsOf">The UTC start of the completed scan.</param>
    /// <param name="ScanSequence">The monotonic scan order used to reject late older walks.</param>
    private readonly record struct EmbeddedCountMemo(
        long Generation, long Count, DateTimeOffset AsOf, long ScanSequence);

    /// <summary>
    /// The dot-authoring replica identity for a membership flag enable. When the host
    /// runs a replicated cluster this is the seam's <see cref="ILatticeReplicationContext.LocalReplicaId"/>
    /// (a distinct id per cluster, so concurrent enables carry distinct dots and merge
    /// add-wins); on a single-cluster host, where the seam reports no id, it falls back
    /// to a fixed local author. Because merge is a union of dots, the author can change
    /// over a repository's lifetime (single-cluster local id, then a real cluster id
    /// once replication is enabled) with no migration and no format change.
    /// </summary>
    private string ReplicaId()
    {
        var replicaId = _replication.LocalReplicaId;
        return string.IsNullOrEmpty(replicaId) ? LocalReplicaFallback : replicaId;
    }

    private static bool TryReadSourceId(string membershipKey, out string sourceId)
    {
        if (RepoContextKeys.TryParse(membershipKey, out var parsed)
            && parsed.Kind == RepoContextRecordKind.VectorMembership
            && parsed.Collection is { Length: > 0 } collection)
        {
            sourceId = collection;
            return true;
        }

        sourceId = string.Empty;
        return false;
    }
}
