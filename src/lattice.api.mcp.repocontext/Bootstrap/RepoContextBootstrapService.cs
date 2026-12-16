using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging;
using Orleans.Serialization;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// The coordinator behind the <c>repocontext_bootstrap</c> tool: it walks a
/// repository, reconciles the scan against the structural records already stored
/// for that repository, and applies exactly the difference - creating new file
/// nodes, updating changed ones, and pruning nodes whose files are gone - using
/// the core atomic batch write primitive.
/// <para>
/// <b>Idempotent and resumable.</b> Every file node stores a content digest, so a
/// re-run over an unchanged tree computes an empty plan and writes nothing; a
/// changed tree writes only the changed files; and a crashed run resumes cleanly
/// because the next attempt sees the already-persisted files as unchanged and
/// skips them. Writes are committed in bounded chunks via
/// <see cref="ILattice.SetManyAtomicAsync(List{KeyValuePair{string, byte[]}}, IReadOnlyList{string}, string, CancellationToken)"/>,
/// each keyed by a deterministic operation id derived from the chunk's exact keys
/// and content, so re-submitting an identical chunk safely re-attaches to the
/// original all-or-nothing saga instead of duplicating work.
/// </para>
/// <para>
/// <b>Vectorisation boundary.</b> Structural ingestion is the whole deliverable
/// here. Changed files are offered to the injected
/// <see cref="IRepoContextVectorIngestor"/> seam, whose shipped binding is a
/// no-op: the vector record shape and the vector write / retrieval path are owned
/// by separate work, so bootstrap does not persist vectors and does not race that
/// surface.
/// </para>
/// </summary>
internal sealed class RepoContextBootstrapService : IDisposable
{
    private const int WriteChunkSize = 256;

    /// <summary>
    /// The instrument name for the per-arm pass-fault counter. Tagged by the arm
    /// that faulted and the fault kind, so an operator watching a repository that
    /// never completes a pass can read WHICH stage is aborting it without
    /// correlating log lines by timestamp.
    /// </summary>
    private const string PassArmFaultInstrumentName = "repocontext.bootstrap.pass_arm_faults";

    /// <summary>
    /// The instrument name for the mid-phase indexing-cancellation counter. Tagged
    /// by the phase the run was executing when it was cancelled.
    /// </summary>
    private const string PhaseCancelledInstrumentName = "repocontext.bootstrap.phase_cancelled";

    /// <summary>
    /// The instrument name for the monotonic total of work discarded by mid-phase
    /// cancellations, in milliseconds of elapsed run time, tagged by phase. A
    /// counter rather than a histogram deliberately: the operative question the
    /// epic's definition of done asks is "how much work has this deployment thrown
    /// away", which is a running total, and a counter is the only shape of the two
    /// that can be zero-primed without fabricating a sample that never happened.
    /// </summary>
    private const string PhaseCancelledDiscardedInstrumentName =
        "repocontext.bootstrap.phase_cancelled.discarded_time";

    /// <summary>
    /// The phases a run can be cancelled in, and therefore the phases whose
    /// cancellation series are zero-primed at construction. <see cref="RepoIndexPhase.Pending"/>
    /// and <see cref="RepoIndexPhase.Done"/> are excluded because no work is in
    /// flight in either, and <see cref="RepoIndexPhase.Resetting"/> because a reset
    /// is not driven through this service's phase variable.
    /// </summary>
    private static readonly RepoIndexPhase[] CancellablePhases =
    [
        RepoIndexPhase.Walking,
        RepoIndexPhase.Reconciling,
        RepoIndexPhase.Applying,
        RepoIndexPhase.Vectorising,
    ];

    /// <summary>
    /// How many additional files must embed between vectorising heartbeat log
    /// lines. The vectorising pass reports progress per embedding batch; throttling
    /// the log to one line per this many freshly embedded files keeps a large
    /// re-embed observable in the log without emitting a line per batch.
    /// </summary>
    private const int VectorisingHeartbeatInterval = 100;

    /// <summary>
    /// The longest a vectorising pass may go without emitting a heartbeat log line,
    /// regardless of how few files have embedded since the last one.
    /// <para>
    /// <see cref="VectorisingHeartbeatInterval"/> alone throttles by COUNT, so the
    /// wall-clock period between lines is a function of throughput - and it varies
    /// inversely with it. Measured on a real deployment embedding at 7.58
    /// files/minute, one line per 100 files is one line every 13 minutes 12
    /// seconds, so a healthy pass emitted nothing at all for a quarter of an hour
    /// at a stretch. That is the wrong way round: a count-throttled channel goes
    /// quietest exactly when the system is slowest, which is precisely when an
    /// operator needs to tell "slow but alive" from "hung". A time floor makes the
    /// silence bounded, so an absence of lines for longer than this is evidence of
    /// a stall rather than an artefact of the throttle.
    /// </para>
    /// </summary>
    private static readonly TimeSpan VectorisingHeartbeatMaxSilence = TimeSpan.FromMinutes(2);

    /// <summary>
    /// How often the concurrent walk-progress pump samples and reports the running
    /// hashed-file count while the (synchronous) walk is in flight. Short enough to
    /// feel live, long enough that a fast walk emits only a handful of reports.
    /// </summary>
    private static readonly TimeSpan WalkProgressInterval = TimeSpan.FromMilliseconds(500);

    private readonly IGrainFactory _grainFactory;
    private readonly Serializer<FileNode> _fileNodeSerializer;
    private readonly Serializer<RepoNode> _repoNodeSerializer;
    private readonly IRepoContextVectorIngestor _vectorIngestor;
    private readonly RepoContextSymbolReconciler _symbolReconciler;
    private readonly RepoContextContentReconciler _contentReconciler;
    private readonly ISymbolExtractor _symbolExtractor;
    private readonly RepoContextWorkspaceGuard _workspaceGuard;
    private readonly TimeProvider _timeProvider;
    private readonly RepoContextIndexingOptions _options;
    private readonly ILogger<RepoContextBootstrapService> _logger;
    private readonly IRepoContextSourceScanner? _sourceScanner;

    /// <summary>
    /// Publishes why each pass reached its embedding-coverage verdict, so a pass
    /// that stands the gap scan down because it could not measure coverage stays
    /// distinguishable from one that stands it down because the corpus is covered
    /// (issue #3340). Optional: an unregistered reporter leaves the verdict
    /// unpublished rather than failing the pass.
    /// </summary>
    private readonly RepoContextCoverageVerdictReporter? _coverageVerdictReporter;

    // The meter is declared above every instrument it owns, and each instrument is
    // constructed from THIS field, so re-ordering the two throws loudly at type
    // initialisation rather than publishing an instrument whose meter is still null
    // (which would silently fail to enable, and surface as a phantom "expected 1,
    // but was 0" in an unrelated fixture). Enforced by MeterFieldDeclarationOrderTests.
    private readonly Meter _meter;
    private readonly Counter<long> _passArmFaults;
    private readonly Counter<long> _phaseCancellations;
    private readonly Counter<long> _phaseCancelledDiscardedMs;

    /// <summary>
    /// The per-repository cross-walk pruning cache, keyed by repository id. Each entry
    /// holds the directory-modification-time snapshot the previous walk observed and the
    /// wall-clock tick of the last full (unpruned) sweep. It lives only in this singleton's
    /// memory, so a process restart starts every repository cold - the first post-restart
    /// walk is a full one, which is correct by construction.
    /// </summary>
    private readonly ConcurrentDictionary<string, PruneCacheEntry> _pruneCache = new(StringComparer.Ordinal);

    /// <summary>
    /// Repositories already told, once each, that their full sweeps are paced by pass
    /// count rather than by the wall clock the operator configured (issue #2048). Logging
    /// it every pass would drown the useful signal, and the condition is a standing
    /// property of the deployment rather than an event.
    /// </summary>
    private readonly ConcurrentDictionary<string, byte> _fullWalkPacingReported = new(StringComparer.Ordinal);

    /// <summary>
    /// Creates the bootstrap coordinator.
    /// </summary>
    /// <param name="grainFactory">The grain factory used to reach the structural
    /// Lattice tree. Must not be <see langword="null"/>.</param>
    /// <param name="fileNodeSerializer">The Orleans serializer for
    /// <see cref="FileNode"/>. Must not be <see langword="null"/>.</param>
    /// <param name="repoNodeSerializer">The Orleans serializer for
    /// <see cref="RepoNode"/>. Must not be <see langword="null"/>.</param>
    /// <param name="vectorIngestor">The vectorisation seam (a no-op by default).
    /// Must not be <see langword="null"/>.</param>
    /// <param name="symbolReconciler">The per-symbol structural reconciler that
    /// extracts and prunes symbol records for changed and removed files. Must not be
    /// <see langword="null"/>.</param>
    /// <param name="contentReconciler">The per-file content-projection reconciler that
    /// projects and prunes searchable body text for changed and removed files, so the
    /// keyword search path can rank over file content. Must not be
    /// <see langword="null"/>.</param>
    /// <param name="symbolExtractor">The language-dispatching symbol extractor, used
    /// to decide which content-unchanged files are symbol back-fill candidates. Must
    /// not be <see langword="null"/>.</param>
    /// <param name="workspaceGuard">The fail-closed workspace boundary that every
    /// ingestion path is resolved and bounds-checked through. Must not be
    /// <see langword="null"/>.</param>
    /// <param name="timeProvider">The clock used to schedule the periodic full sweep
    /// that backstops directory-modification-time pruning. Must not be
    /// <see langword="null"/>.</param>
    /// <param name="options">The background-indexing cadence knobs, whose
    /// <see cref="RepoContextIndexingOptions.FullWalkInterval"/> bounds how stale an
    /// in-place content edit can be before a full sweep catches it. Must not be
    /// <see langword="null"/>.</param>
    /// <param name="logger">The logger. Must not be <see langword="null"/>.</param>
    /// <param name="sourceScanner">An optional source strategy that supplies the
    /// run's scan set instead of the filesystem walk. A git-ref-sourced run uses it
    /// to enumerate the resolved commit's tree, which makes the reconcile's
    /// add / modify / delete changeset exact rather than inferred from absence on
    /// disk. <see langword="null"/> (the default) means every run walks the tree,
    /// which is the mounted-workspace behaviour.</param>
    /// <param name="coverageVerdictReporter">An optional reporter that publishes why
    /// each pass reached the embedding-coverage verdict it did.
    /// <see langword="null"/> (the default) leaves the verdict unpublished; the host
    /// registers one so that a pass standing down because it could not measure stays
    /// distinguishable from one standing down because the corpus is covered
    /// (issue #3340).</param>
    public RepoContextBootstrapService(
        IGrainFactory grainFactory,
        Serializer<FileNode> fileNodeSerializer,
        Serializer<RepoNode> repoNodeSerializer,
        IRepoContextVectorIngestor vectorIngestor,
        RepoContextSymbolReconciler symbolReconciler,
        RepoContextContentReconciler contentReconciler,
        ISymbolExtractor symbolExtractor,
        RepoContextWorkspaceGuard workspaceGuard,
        TimeProvider timeProvider,
        RepoContextIndexingOptions options,
        ILogger<RepoContextBootstrapService> logger,
        IRepoContextSourceScanner? sourceScanner = null,
        RepoContextCoverageVerdictReporter? coverageVerdictReporter = null)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(fileNodeSerializer);
        ArgumentNullException.ThrowIfNull(repoNodeSerializer);
        ArgumentNullException.ThrowIfNull(vectorIngestor);
        ArgumentNullException.ThrowIfNull(symbolReconciler);
        ArgumentNullException.ThrowIfNull(contentReconciler);
        ArgumentNullException.ThrowIfNull(symbolExtractor);
        ArgumentNullException.ThrowIfNull(workspaceGuard);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _grainFactory = grainFactory;
        _fileNodeSerializer = fileNodeSerializer;
        _repoNodeSerializer = repoNodeSerializer;
        _vectorIngestor = vectorIngestor;
        _symbolReconciler = symbolReconciler;
        _contentReconciler = contentReconciler;
        _symbolExtractor = symbolExtractor;
        _workspaceGuard = workspaceGuard;
        _timeProvider = timeProvider;
        _options = options;
        _logger = logger;
        _sourceScanner = sourceScanner;
        _coverageVerdictReporter = coverageVerdictReporter;

        // Publish under the same meter name as the rest of the repocontext surface so
        // a single scraper subscription covers it.
        _meter = new Meter(RepoContextUsageRecorder.MeterName);
        _passArmFaults = _meter.CreateCounter<long>(
            PassArmFaultInstrumentName,
            unit: "{fault}",
            description: "Indexing-pass arm faults, tagged by the arm that faulted and the fault kind.");
        _phaseCancellations = _meter.CreateCounter<long>(
            PhaseCancelledInstrumentName,
            unit: "{cancellation}",
            description: "Indexing runs cancelled mid-phase, tagged by the phase that was executing. Zero-primed for every cancellable phase, so zero is a reading rather than an absence.");
        _phaseCancelledDiscardedMs = _meter.CreateCounter<long>(
            PhaseCancelledDiscardedInstrumentName,
            unit: "ms",
            description: "Running total of run time discarded by mid-phase indexing cancellations, tagged by the phase that was executing. Zero-primed for every cancellable phase.");

        // Zero-prime both cancellation series. A Counter exports nothing until its
        // first Add, so an instrument touched only when a run is cancelled reports
        // the healthy state - no work discarded - as silence, which is exactly the
        // reading an operator cannot distinguish from a missing instrument. The
        // phase set is fixed and small, so priming every member at construction
        // gives the whole instrument a true zero from process start (issue #2705).
        foreach (var phase in CancellablePhases)
        {
            var phaseTag = new KeyValuePair<string, object?>("phase", phase.ToString());
            _phaseCancellations.Add(0, phaseTag, LatticeTenantLabel.Platform);
            _phaseCancelledDiscardedMs.Add(0, phaseTag, LatticeTenantLabel.Platform);
        }
    }

    /// <summary>Disposes the meter this service publishes its instruments on.</summary>
    public void Dispose() => _meter.Dispose();

    /// <summary>
    /// Records that one arm of an indexing pass faulted: a counter tagged by the arm
    /// and the fault kind, plus - when the fault is a stalled range-scan page - the
    /// stall's own typed diagnostic context as structured log fields.
    /// <para>
    /// The stall already increments a lattice-layer counter at its throw site, tagged
    /// by tree and shard. What that cannot say is WHICH consumer the abort cost, so a
    /// repository that never completes a pass leaves an operator correlating log lines
    /// by timestamp to find the stage that aborted it. This names the arm directly.
    /// </para>
    /// </summary>
    private void RecordArmFault(string repoId, string arm, Exception ex)
    {
        // The stall arrives either directly or wrapped by the grain call boundary, so
        // both are unwrapped before classifying; anything else is tagged by its type
        // name, which is bounded by the exception types the arms can raise.
        var stall = ex as ScanPageStalledException ?? ex.InnerException as ScanPageStalledException;
        var kind = stall is not null ? "scan-page-stalled" : ex.GetType().Name;

        _passArmFaults.Add(
            1,
            new KeyValuePair<string, object?>("arm", arm),
            new KeyValuePair<string, object?>("kind", kind),
            // An indexing pass is a host-process background loop, not tenant traffic:
            // the repocontext trees are process-wide and shared across every indexed
            // repository, so an arm fault is a property of this host rather than of any
            // tenant. The same reason _annSweeps carries the sentinel. It is uniformly
            // Platform - the stall names a tree, but the counter also fires for faults
            // that name none, and an instrument may not mix a derived tenant with the
            // sentinel.
            LatticeTenantLabel.Platform);

        // Deliberately NOT tagged by repository. Every instrument on this meter is
        // documented as carrying only low-cardinality tags and "never a repository
        // id", and a repository count is unbounded in principle because repositories
        // are registered at runtime. Tagging by repo would also contradict the
        // host-process reasoning above that puts this instrument on the platform
        // sentinel. The identity is not lost: the warning below carries RepoId, which
        // is where an unbounded identifier belongs.

        if (stall is not null)
        {
            _logger.LogWarning(
                "Repo {RepoId}: the {Arm} arm was aborted by a stalled range-scan page on tree {TreeId} "
                + "shard {ShardIndex} during {Operation} (phase {Phase}, {LeavesVisited} leaf/leaves visited).",
                repoId, arm, stall.TreeId, stall.ShardIndex, stall.Operation, stall.Phase, stall.LeavesVisited);
        }
    }

    /// <summary>
    /// Runs one idempotent ingestion pass and returns a summary of what changed.
    /// </summary>
    /// <param name="request">The ingestion inputs. Must not be <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the run.</param>
    /// <returns>A summary of files scanned, added, updated, removed, and unchanged.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is null.</exception>
    /// <exception cref="ArgumentException">The request omits a repository root or id.</exception>
    public Task<RepoContextBootstrapResult> RunAsync(
        RepoContextBootstrapRequest request,
        CancellationToken cancellationToken = default)
        => RunAsync(request, progress: null, cancellationToken);

    /// <summary>
    /// Runs one idempotent ingestion pass, reporting incremental progress through
    /// the supplied sink, and returns a summary of what changed.
    /// </summary>
    /// <param name="request">The ingestion inputs. Must not be <see langword="null"/>.</param>
    /// <param name="progress">An optional sink that receives phase and counter
    /// deltas as the run proceeds; <see langword="null"/> reports nothing.</param>
    /// <param name="cancellationToken">Cancels the run.</param>
    /// <returns>A summary of files scanned, added, updated, removed, and unchanged.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is null.</exception>
    /// <exception cref="ArgumentException">The request omits a repository root or id.</exception>
    public async Task<RepoContextBootstrapResult> RunAsync(
        RepoContextBootstrapRequest request,
        IRepoIndexProgressSink? progress,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (string.IsNullOrWhiteSpace(request.RepoRoot))
        {
            throw new ArgumentException("The repository root must be provided.", nameof(request));
        }

        if (string.IsNullOrWhiteSpace(request.RepoId))
        {
            throw new ArgumentException("The repository id must be provided.", nameof(request));
        }

        var stopwatch = Stopwatch.StartNew();

        // Memory-only mode: nothing is derived from source, so the pass neither
        // resolves nor walks a root. Branching before the workspace resolve also keeps
        // a git-sourced repository's staging root, which is never fetched in this
        // mode, from being treated as a path that must exist.
        if (!_options.SourceIndexing)
        {
            return await RunMemoryOnlyPassAsync(request.RepoId, progress, stopwatch, cancellationToken)
                .ConfigureAwait(false);
        }

        var repoRoot = _workspaceGuard.Resolve(request.RepoRoot);
        var repoId = request.RepoId;
        var phase = RepoIndexPhase.Walking;

        try
        {
            // Read the facts already stored for this repository's files before the
            // walk, so the walk can apply its stat fast-path: an unchanged file
            // (matching size, older modification time than its ingest anchor) is
            // skipped without a read. The digest projection of the same map drives
            // the reconciliation diff.
            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.Structural);
            var storedMeta = await ReadStoredMetaAsync(tree, repoId, cancellationToken)
                .ConfigureAwait(false);

            await ReportAsync(progress, new RepoIndexProgressUpdate { Phase = RepoIndexPhase.Walking }, cancellationToken)
                .ConfigureAwait(false);

            // Build the cross-walk pruning context for this run. Pruning is opt-in
            // per request: only the continuous background reconcile enables it, so
            // an explicit onboarding or re-bootstrap always forces a full, exact
            // walk. When pruning is allowed and a prior directory-modification-time
            // snapshot exists (and a full sweep is not due), the walk skips the
            // per-file stat of unchanged directories. Even then a full sweep is
            // forced when the repository is cold (no snapshot) or the full-walk
            // deadline has arrived, so an in-place content edit - which does not bump
            // a directory's modification time and is invisible to pruning - is still
            // caught within that bound.
            //
            // The deadline is counted in PASSES, not wall clock (issue #2048). The
            // reconcile is single-flight, so the real spacing between two walks is the
            // larger of the configured spacing and the previous pass's duration. On a
            // repository whose pass outruns the configured spacing - the ordinary case
            // once it is large enough to want pruning at all - a wall-clock deadline is
            // therefore already past on arrival at every single pass, so every pass
            // forced a full sweep and the prune snapshot was written each run and read
            // for nothing. Counting passes makes RepoContextIndexingOptions.PruningCanEngage
            // genuinely sufficient rather than merely necessary: the deadline no longer
            // depends on how long a pass takes.
            var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
            _pruneCache.TryGetValue(repoId, out var priorPrune);
            var lastFullSweepTicks = priorPrune?.LastFullSweepTicks ?? 0;
            var passesSinceFullSweep = priorPrune?.PassesSinceFullSweep ?? 0;
            var forceFull = !request.AllowPrune
                || priorPrune?.DirectoryMtimes is not { Count: > 0 }
                || passesSinceFullSweep + 1 >= _options.PassesPerFullWalk;
            var pruning = new RepoWalkPruning
            {
                PreviousDirectoryMtimes = priorPrune?.DirectoryMtimes,
                PreviousWalkStartTicks = priorPrune?.WalkStartTicks ?? 0,
                ForceFull = forceFull,
            };

            // The embedding-gap scan cadence (issue #2049). Re-probing the whole
            // content-unchanged set costs two membership reads per indexed source, so
            // on a converged repository it dominates the pass while finding nothing.
            // Scan when the run is an explicit onboarding, when the caller knows a
            // vector is missing, while the repository has not yet been observed
            // converged, or when the periodic cadence is due. A converged repository
            // still heals promptly: the self-index grain's out-of-band paged sweep
            // sets ForceEmbeddingGapScan the moment it finds a real gap.
            //
            // CoverageUnmeasurable suppresses the "not yet converged" re-arm, and only
            // that one (issue #3340). A pass that could not measure coverage has not
            // observed a gap, so escalating to every-pass scanning buys no detection -
            // and on a saturated store it is actively harmful, because the escalated
            // whole-corpus sweep is the load that refuses the next probe, which keeps
            // the verdict unmeasurable, which holds the escalation on. The periodic
            // cadence still comes due, so an unmeasurable repository is re-checked on
            // schedule rather than abandoned; a MEASURED gap still re-arms every pass.
            var coverageConverged = priorPrune?.CoverageConverged ?? false;
            var coverageUnmeasurable = priorPrune?.CoverageUnmeasurable ?? false;
            var passesSinceGapScan = priorPrune?.PassesSinceGapScan ?? 0;
            var gapScanDue = !request.AllowPrune
                || request.ForceEmbeddingGapScan
                || (!coverageConverged && !coverageUnmeasurable)
                || passesSinceGapScan + 1 >= _options.PassesPerEmbeddingGapScan;

            // The walk is synchronous, so a run with a progress sink drives a
            // concurrent pump that samples the running processed-file count and
            // reports it. The walker only writes the latest count (a single lock-free
            // volatile write per processed file); the pump owns every grain report,
            // so FilesScanned climbs during the walk instead of staying frozen at
            // zero, and reports never reorder or pile up.
            IReadOnlyList<RepoFileEntry> scanned;
            var commitScan = _sourceScanner?.TryScan(request, cancellationToken);
            if (commitScan is not null)
            {
                // A git-ref-sourced run: the scan set is the resolved commit's tree,
                // read from the object database. Nothing is stat-ed, nothing is
                // pruned, and "stored but not scanned" means "deleted in this commit"
                // rather than "missing from the mount right now", which is what makes
                // the delta exact and the removal non-destructive.
                scanned = commitScan;
                await ReportAsync(
                    progress,
                    new RepoIndexProgressUpdate { Phase = RepoIndexPhase.Walking, FilesScanned = scanned.Count },
                    cancellationToken).ConfigureAwait(false);
            }
            else if (progress is null)
            {
                scanned = RepoTreeWalker.Walk(
                    repoRoot, request.IncludeGlobs, request.ExcludeGlobs,
                    request.RespectGitignore, request.ExcludeBinary, onProgress: null, cancellationToken,
                    knownFiles: storedMeta, pruning: pruning);
            }
            else
            {
                var hashedSoFar = 0;
                using var walkComplete = new CancellationTokenSource();
                var walkPump = PumpWalkProgressAsync(
                    progress, () => Volatile.Read(ref hashedSoFar), walkComplete.Token, cancellationToken);
                try
                {
                    scanned = RepoTreeWalker.Walk(
                        repoRoot, request.IncludeGlobs, request.ExcludeGlobs,
                        request.RespectGitignore, request.ExcludeBinary,
                        done => Volatile.Write(ref hashedSoFar, done), cancellationToken,
                        knownFiles: storedMeta, pruning: pruning);
                }
                finally
                {
                    walkComplete.Cancel();
                    await walkPump.ConfigureAwait(false);
                }
            }

            // Store the snapshot this walk observed for the next run. The walk records a
            // modification time for every directory it visits, pruned or not, so the
            // snapshot is always complete and self-heals as the tree changes. Advance the
            // last-full-sweep marker, and reset the pass counter, only when this run
            // actually forced a full sweep.
            var updatedSnapshot = new PruneCacheEntry(
                pruning.CurrentDirectoryMtimes,
                forceFull ? nowTicks : lastFullSweepTicks,
                forceFull ? 0 : passesSinceFullSweep + 1,
                gapScanDue ? 0 : passesSinceGapScan + 1,
                coverageConverged,
                coverageUnmeasurable,
                pruning.WalkStartTicks);

            // A full sweep whose wall clock overran the operator's configured interval
            // is the observable symptom of issue #2048: passes are slower than the
            // spacing the interval was written against, so the wall-clock reading of
            // FullWalkInterval cannot be honoured and the pass count is what holds the
            // bound. Say so once per repository rather than silently diverging from
            // what the configuration reads like.
            if (forceFull
                && _options.PruningCanEngage
                && lastFullSweepTicks > 0
                && nowTicks - lastFullSweepTicks > _options.FullWalkInterval.Ticks
                && _fullWalkPacingReported.TryAdd(repoId, 0))
            {
                _logger.LogInformation(
                    "Repo {RepoId}: full sweeps are paced by pass count, not wall clock - {Passes} pass(es) took "
                    + "{Elapsed} ms against a configured full-walk interval of {Configured} ms. Pruning still "
                    + "engages on the intervening passes; widen LATTICE_RECONCILE_INTERVAL_SECONDS or "
                    + "LATTICE_FULL_WALK_INTERVAL_SECONDS if the wall-clock bound matters more than the pass count.",
                    repoId,
                    passesSinceFullSweep + 1,
                    (nowTicks - lastFullSweepTicks) / TimeSpan.TicksPerMillisecond,
                    (long)_options.FullWalkInterval.TotalMilliseconds);
            }

            _logger.LogInformation(
                "Repo {RepoId}: scan complete - {Scanned} files in {Elapsed} ms ({Mode}; pruned {PrunedDirs} dir(s), {PrunedFiles} file(s)).",
                repoId, scanned.Count, stopwatch.ElapsedMilliseconds,
                commitScan is not null
                    ? "commit " + request.CommitSha
                    : forceFull ? "full sweep" : "pruned",
                pruning.PrunedDirectoryCount, pruning.PrunedFileCount);

            phase = RepoIndexPhase.Reconciling;
            await ReportAsync(
                progress,
                new RepoIndexProgressUpdate { Phase = RepoIndexPhase.Reconciling, FilesScanned = scanned.Count },
                cancellationToken).ConfigureAwait(false);

            var storedDigests = ProjectDigests(storedMeta);
            var plan = RepoContextBootstrapPlan.Compute(storedDigests, scanned);

            // Metadata-changed files are content-unchanged (only their ingest anchor
            // is refreshed), so callers see them within the unchanged tally, and they
            // join the unchanged set offered to the ingestor for embedding-gap
            // back-fill - never re-embedded, but eligible to fill a missing vector.
            var unchangedCount = plan.Unchanged.Count + plan.MetadataChanged.Count;
            var unchangedForBackfill = new List<RepoFileEntry>(unchangedCount);
            unchangedForBackfill.AddRange(plan.Unchanged);
            unchangedForBackfill.AddRange(plan.MetadataChanged);

            var symbolsCaptured = 0;
            IReadOnlyCollection<string> changedSymbolKeys = Array.Empty<string>();
            IReadOnlyCollection<string> prunedSymbolKeys = Array.Empty<string>();

            // The symbol back-fill self-heal: content-unchanged, supported-language
            // files whose node was never symbol-processed (it predates symbol
            // extraction, or a prior run stopped before the symbol phase). Extracting
            // them keeps a repository indexed before this feature converge on a
            // complete symbol projection without re-embedding or otherwise touching
            // the files that already have one. It is drawn from the pure-unchanged set
            // only (not the anchor-refreshed metadata-changed set), so a back-filled
            // node is written exactly once - by the back-fill loop - and never also by
            // the metadata-changed loop.
            var symbolBackfill = SelectSymbolBackfill(plan.Unchanged, storedMeta);

            // The content back-fill self-heal: content-unchanged text files whose node
            // was never content-processed (it predates the content projection, or a
            // prior run stopped before the content phase). Projecting them lets a
            // repository indexed before this feature converge on a complete content
            // projection without re-reading the files that already have one. Like the
            // symbol back-fill it is drawn from the pure-unchanged set only, and it is a
            // different file set (content covers every text file; symbols only supported
            // languages), so the two lists are unified before the file nodes are written
            // to guarantee each node is rewritten exactly once.
            var contentBackfill = SelectContentBackfill(plan.Unchanged, storedMeta);

            // The cross-reference back-fill self-heal: content-unchanged,
            // symbol-processed files whose node was never cross-referenced (it predates
            // the reverse cross-reference index). Their symbol records already carry
            // the outbound references, but because their content never changes the
            // incremental delta never fires, so their reverse edges are never built -
            // leaving inbound-dependent and test lookups permanently empty for a
            // pre-existing index. Force-seeding the reverse edges from the stored
            // records converges the index without re-parsing the files, and it is drawn
            // from the pure-unchanged set only so a back-filled node is written exactly
            // once. It is unified with the other back-fills so a file selected by more
            // than one has its node rewritten a single time with every marker resolved.
            var xrefBackfill = SelectXrefBackfill(plan.Unchanged, storedMeta);
            var backfill = UnifyBackfill(symbolBackfill, contentBackfill, xrefBackfill);

            // Always log the reconcile plan, including a fully converged no-op pass.
            // Gating this line on "did anything change" is what made a converged pass
            // (0 added / 0 updated / 0 removed, legitimately nothing to do) and a pass
            // that never measured (a skipped arm) indistinguishable in the log
            // (#2088): a reader polling for a "0 added, 0 updated, 0 removed" line to
            // confirm convergence was waiting for a line that by construction never
            // appeared. On a diagnostic path, "measured nothing" must be positively
            // reported rather than inferred from silence. Counting the chunks is a pure
            // tally, so it is safe to compute on a no-op pass; the apply work below
            // stays gated so a no-op still commits nothing.
            var chunksTotal = ComputeChunkCount(plan, backfill.Count);
            _logger.LogInformation(
                "Repo {RepoId}: plan - {Added} added, {Updated} updated, {MetadataChanged} anchor-refreshed, {Removed} removed, {Unchanged} unchanged, {SymbolBackfill} symbol back-fill, {ContentBackfill} content back-fill, {XrefBackfill} xref back-fill; {Chunks} chunk(s) to commit.",
                repoId, plan.Added.Count, plan.Updated.Count, plan.MetadataChanged.Count, plan.RemovedPaths.Count, plan.Unchanged.Count, symbolBackfill.Count, contentBackfill.Count, xrefBackfill.Count, chunksTotal);

            // Hoisted above the apply block so the retirement arm can join the same
            // collect-and-rethrow tolerance the embedding arms below already use. The
            // pass is still reported as failed and re-driven; what changes is that a
            // fault in ONE arm no longer costs every other arm its pass (#2395).
            Exception? armFailure = null;

            // The removals this pass will actually act on. A retirement failure empties
            // this WHOLESALE - see the guard below - so the removal set is either
            // applied in full or deferred in full, and never in part.
            var removalsThisPass = plan.RemovedPaths;

            if (!plan.IsNoOp || backfill.Count > 0)
            {
                phase = RepoIndexPhase.Applying;
                await ReportAsync(
                    progress,
                    new RepoIndexProgressUpdate
                    {
                        Phase = RepoIndexPhase.Applying,
                        FilesAdded = plan.Added.Count,
                        FilesUpdated = plan.Updated.Count,
                        FilesRemoved = plan.RemovedPaths.Count,
                        FilesUnchanged = unchangedCount,
                        ChunksTotal = chunksTotal,
                        ChunksCommitted = 0,
                    },
                    cancellationToken).ConfigureAwait(false);

                // Retire a removed file's vector before deleting its structural
                // record. Retiring first means a crash between the two steps leaves
                // the structural record in place, so the next run re-drives the
                // same removal (idempotently) rather than orphaning a vector - which
                // keeps the membership set an honest tally of live embeddings.
                //
                // (#2395) A fault here - characteristically a ScanPageStalledException
                // from the vector-metadata range scan the retirement reads - used to
                // abort the WHOLE pass before a single structural record was written,
                // so a repository re-scanned every file and banked nothing, forever.
                // The fault is now collected and rethrown at the end of the pass with
                // the other arms: adds, updates and back-fills still commit, the run is
                // still reported failed, and the removals are deferred to the next pass.
                //
                // The deferral is ALL-OR-NOTHING and that is the load-bearing property.
                // On failure the removal set is emptied wholesale and NOTHING partial is
                // banked, consumed, or read as a skip signal, so no downstream decision
                // is ever made on partial information. That is exactly the distinction
                // from a tolerance model that banks a truncated read and treats it as an
                // observation: an incomplete read that is indistinguishable from a
                // genuine absence is how coverage fails to converge (#2287). Deferring
                // wholesale cannot produce that shape, because it asserts nothing.
                //
                // It is safe to defer because RemovedPaths is recomputed from scratch on
                // every pass (stored digests diffed against the fresh scan), so a skipped
                // removal is re-derived next pass rather than lost - the same
                // idempotent re-drive the ordering comment above already relies on for a
                // crash between the two steps. Deferring leaves the tree holding the
                // not-yet-pruned nodes while the repo marker's LiveFileCount counts only
                // the scanned set, so that count under-reports the stored node population
                // by exactly the deferred removals, for exactly one pass, and self-heals.
                try
                {
                    await _vectorIngestor.RetireAsync(repoId, plan.RemovedPaths, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    armFailure = ex;
                    removalsThisPass = [];
                    RecordArmFault(repoId, "retire", ex);
                    _logger.LogWarning(
                        ex,
                        "Repo {RepoId}: retiring {Removed} removed file(s)' vectors did not complete this "
                        + "pass; deferring ALL {Removed} removal(s) wholesale (nothing is pruned on a partial "
                        + "view) and continuing with the rest of the pass. The removals are re-derived and "
                        + "re-driven on the next reconcile.",
                        repoId, plan.RemovedPaths.Count, plan.RemovedPaths.Count);
                }

                // Reconcile the per-symbol structural records BEFORE the file nodes
                // are rewritten. Ordering symbols first makes the pass resumable: a
                // crash between the symbol write and the file-node write leaves the
                // file node with its old digest (and no processed marker), so the next
                // run re-detects the file as changed - or as an un-processed back-fill
                // candidate - and re-drives the idempotent symbol upsert. The declared
                // set the reconcile computes is stamped onto each rewritten file node
                // so a later incremental pass knows which symbols a changed or removed
                // file used to declare.
                var symbolResult = await _symbolReconciler.ReconcileAsync(
                    repoId, repoRoot, plan.Added, plan.Updated, removalsThisPass, symbolBackfill, storedMeta, cancellationToken)
                    .ConfigureAwait(false);
                symbolsCaptured = symbolResult.SymbolsCaptured;
                changedSymbolKeys = symbolResult.ChangedSymbolKeys;
                prunedSymbolKeys = symbolResult.PrunedSymbolKeys;

                // Force-seed the reverse cross-reference edges for the back-fill files
                // whose symbol records were populated before the reverse index existed.
                // It runs after the symbol reconcile so any records that pass upserted
                // are already in place, and before the file nodes are rewritten so a
                // crash between the seed and the node write leaves the file without its
                // cross-referenced marker and the next run re-selects it (the seed is
                // idempotent, so re-driving it is safe). Freshly symbol-processed files
                // (added, updated, or symbol back-fill) already have their reverse edges
                // built by the incremental delta above, so only the xref-only back-fill
                // set is seeded here.
                var crossSeededPaths = await _symbolReconciler.SeedCrossReferencesAsync(
                    repoId, xrefBackfill, storedMeta, cancellationToken)
                    .ConfigureAwait(false);

                // Reconcile the per-file content projection in the same pass, before the
                // file nodes are rewritten. It is decoupled from embeddings on purpose -
                // its whole point is to give the keyword/degraded search path file
                // content to rank over - and resumable for the same reason as symbols: a
                // node written without the content marker is re-selected by the content
                // back-fill next pass.
                var contentResult = await _contentReconciler.ReconcileAsync(
                    repoId, repoRoot, plan.Added, plan.Updated, removalsThisPass, contentBackfill, cancellationToken)
                    .ConfigureAwait(false);
                await ReportAsync(
                    progress,
                    new RepoIndexProgressUpdate { FilesContentProjected = contentResult.ContentCaptured },
                    cancellationToken).ConfigureAwait(false);

                var declaredEncoded = BuildDeclaredEncoded(
                    symbolResult.DeclaredByPath, plan.MetadataChanged, backfill, storedMeta);

                // Exactly the files each reconcile processed (supported and readable)
                // are stamped with the matching processed marker, so a file it could not
                // read is not marked and is retried on the next pass.
                var symbolProcessedPaths = new HashSet<string>(symbolResult.DeclaredByPath.Keys, StringComparer.Ordinal);
                var contentProcessedPaths = contentResult.ProcessedPaths;

                // The files whose reverse edges are live after this pass: those the
                // xref back-fill force-seeded, plus every file the symbol reconcile
                // freshly processed (its edges were built by the incremental delta), so
                // both sets stamp the cross-referenced marker and neither is re-selected.
                var crossReferencedPaths = new HashSet<string>(crossSeededPaths, StringComparer.Ordinal);
                crossReferencedPaths.UnionWith(symbolProcessedPaths);

                await ApplyPlanAsync(
                    tree, repoId, plan, removalsThisPass, backfill, declaredEncoded, symbolProcessedPaths, contentProcessedPaths, crossReferencedPaths, contentResult.TokenCountsByPath, storedMeta, request.CommitSha, progress, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                // A no-op plan is still a completed verification: the walk scanned
                // the tree and the reconcile found every file current. That is
                // exactly what lastIngested records, so the marker advances on every
                // such pass, not only on a pass that changed something (#3145) -
                // otherwise a converged repository reads as progressively staler the
                // longer it stays correct. A git-ref-sourced generation also stamps
                // its commit here, so the anchor names the revision actually served;
                // a mounted-workspace run still writes no commit (see BuildRepoNode).
                await StampNoOpRepoNodeAsync(
                    tree, repoId, plan.LiveFileCount, request.CommitSha, cancellationToken)
                    .ConfigureAwait(false);

                await ReportAsync(
                    progress,
                    new RepoIndexProgressUpdate { FilesUnchanged = unchangedCount },
                    cancellationToken).ConfigureAwait(false);
            }

            // Vectorising always runs, even when the structural plan is a no-op. An
            // earlier run may have committed a file's structural record but been
            // interrupted before its embedding landed, so the file now looks
            // unchanged yet has no vector. Offering the unchanged set lets the
            // ingestor back-fill exactly those gaps while re-embedding nothing that
            // already has a live vector.
            phase = RepoIndexPhase.Vectorising;
            var changed = new List<RepoFileEntry>(plan.Added.Count + plan.Updated.Count);
            changed.AddRange(plan.Added);
            changed.AddRange(plan.Updated);

            // Offer the unchanged set only when a gap scan is due. When it is not, the
            // changed files still embed - they are re-embedded whatever their coverage
            // says - and the whole-corpus coverage probe is simply not paid for.
            var unchangedOffered = gapScanDue
                ? unchangedForBackfill
                : (IReadOnlyList<RepoFileEntry>)Array.Empty<RepoFileEntry>();
            await ReportAsync(progress, new RepoIndexProgressUpdate { Phase = RepoIndexPhase.Vectorising }, cancellationToken)
                .ConfigureAwait(false);
            if (gapScanDue)
            {
                _logger.LogInformation(
                    "Repo {RepoId}: vectorising {Changed} changed file(s); scanning {Unchanged} unchanged for embedding gaps.",
                    repoId, changed.Count, unchangedForBackfill.Count);
            }
            else
            {
                // Name which of the two back-off conditions held. The gate skips when
                // coverage was last observed complete OR when the last scan could not
                // measure it at all, and those mean opposite things: a single message
                // claiming completeness for both read an unmeasured backlog of gaps as
                // convergence in a deployed log (issue #3483).
                _logger.LogInformation(
                    "Repo {RepoId}: vectorising {Changed} changed file(s); skipping the embedding-gap scan over "
                    + "{Unchanged} unchanged file(s) - {Reason}, and the next scheduled scan is {Remaining} "
                    + "pass(es) away.",
                    repoId,
                    changed.Count,
                    unchangedForBackfill.Count,
                    coverageUnmeasurable
                        ? "the last gap scan could NOT measure coverage, so completeness has not been observed "
                          + "and the scan is backed off to its periodic cadence"
                        : "coverage was last observed complete",
                    Math.Max(0, _options.PassesPerEmbeddingGapScan - (passesSinceGapScan + 1)));
            }

            // The memory arm's fault is held aside rather than banked into armFailure
            // straight away. The gap-scan block below classifies coverage from the
            // failures banked so far, and a memory fault says nothing about whether
            // the file corpus is embedded (issue #3340); it joins armFailure once that
            // classification has been made.
            Exception? memoryArmFailure = null;

            // Embed the durable agent-memory entries as their own passages, so a
            // natural-language search ranks captured decisions, gotchas and
            // conventions alongside code instead of silently omitting them
            // (issue #1878). Like the other arms, this runs even when the structural
            // plan was a no-op, and back-fills any entry lacking a live
            // embedding - which is what converts a store captured entirely
            // before memory embedding existed, with no re-walk.
            //
            // ORDER: memory runs FIRST, ahead of the file and symbol arms. It is the
            // smallest arm (hundreds to low thousands of entries against tens of
            // thousands of files and symbols) and the highest-value per vector, so
            // on a fresh onboard or after reset_index it becomes searchable within
            // the first pass instead of waiting out the whole file and symbol
            // back-fill. Running first also puts its marker scan ahead of the file
            // and symbol gap sweeps, which load the same membership tree and are
            // the writes that time out under pressure.
            //
            // Memory is written through the tools rather than the walk, so the
            // ingestor gets no per-pass changed set. The change signal instead
            // comes from the write side: RepoContextStore retires an entry's
            // vector on every remember, update, and forget (both the hard delete
            // and the lapse), so a revised entry looks un-embedded and this
            // back-fill re-embeds it from its current text on the next reconcile.
            // That needs no digest and no dirty-set.
            //
            // Expired memory entries vanish without going through the store's explicit
            // forget path, so retirement happens in the memory-ingest orphan sweep below:
            // that pass already holds both the recorded embedded keys and the live keys,
            // so it can retire (recorded - live) without a full metadata scan. Before that
            // sweep lands, the semantic path still drops a hit that no longer hydrates via
            // its !entry.Exists guard, so the temporary cost is an inflated membership tally
            // and an occasional wasted ranking slot, never a dead key returned to a caller.
            // touches only what changed. Left for a deliberate sweep rather than
            // paid on every reconcile.
            try
            {
                var memoryEmbedded = await _vectorIngestor.IngestMemoryAsync(
                    repoId, Array.Empty<string>(), Array.Empty<string>(), cancellationToken)
                    .ConfigureAwait(false);
                if (memoryEmbedded > 0)
                {
                    _logger.LogInformation(
                        "Repo {RepoId}: embedded {Entries} memory passage(s).", repoId, memoryEmbedded);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                memoryArmFailure = ex;
                RecordArmFault(repoId, "ingest-memory", ex);
                _logger.LogWarning(
                    ex,
                    "Repo {RepoId}: memory vectorisation did not complete this pass; continuing with the "
                    + "remaining embedding arms and retrying it on the next reconcile.",
                    repoId);
            }

            var lastVectorisingHeartbeat = 0;

            // Elapsed time reported by the heartbeat below is measured from the
            // VECTORISING PHASE, not from the start of the job.
            //
            // It previously read the job-wide stopwatch, which starts before the
            // walk. The line's two fields are the only numbers the authoritative
            // progress channel offers, so a reader divides them to get a rate - and
            // that division silently included the scan and apply phases in the
            // denominator. Measured on a real deployment the line read "203 file(s)
            // embedded after 2758624 ms", giving 4.42 files/min against an actual
            // embedding rate of 7.58 files/min: a 42% understatement, produced by a
            // denominator defect sitting inside the very line whose purpose is to
            // report the rate. Timing the phase makes the two fields divide to the
            // quantity a reader is already assuming they divide to, which is a
            // better fix than adding a second number and hoping the reader picks
            // the right pair.
            // Timed off the injected TimeProvider rather than a Stopwatch: the
            // silence floor below is a two-minute behaviour, and a test that had to
            // wait out two real minutes to observe it would not be written.
            var vectorisingStartedAt = _timeProvider.GetTimestamp();
            var lastVectorisingHeartbeatAt = TimeSpan.Zero;

            // Failures are collected rather than swallowed. The first is rethrown
            // once every arm has had its turn, so the run is still reported as
            // failed and retried - it just no longer costs the other arms their
            // pass. Silently reporting success here would be the exact
            // partial-view defect this sweep exists to remove.
            // (armFailure is declared above the apply block so the retirement arm
            // shares this same collect-and-rethrow discipline - see #2395.)

            var embedded = 0;
            var fileIngest = RepoFileVectorIngestOutcome.None;
            try
            {
                fileIngest = await _vectorIngestor.IngestAsync(
                    repoId,
                    repoRoot,
                    changed,
                    unchangedOffered,
                    (count, ct) =>
                    {
                        // Fire on EITHER threshold: enough new files, or enough
                        // elapsed time. The count arm keeps a fast pass from
                        // emitting a line per batch; the time arm keeps a slow pass
                        // from emitting nothing at all.
                        var elapsed = _timeProvider.GetElapsedTime(vectorisingStartedAt);
                        if (count - lastVectorisingHeartbeat >= VectorisingHeartbeatInterval
                            || elapsed - lastVectorisingHeartbeatAt >= VectorisingHeartbeatMaxSilence)
                        {
                            lastVectorisingHeartbeat = count;
                            lastVectorisingHeartbeatAt = elapsed;
                            _logger.LogInformation(
                                "Repo {RepoId}: vectorising progress - {Embedded} file(s) embedded after "
                                + "{Elapsed} ms in the vectorising phase.",
                                repoId, count, (long)elapsed.TotalMilliseconds);
                        }

                        var delta = Math.Max(0, count - embedded);
                        embedded = Math.Max(embedded, count);
                        return ReportAsync(
                            progress, new RepoIndexProgressUpdate
                            {
                                FilesEmbedded = embedded,
                                FilesEmbeddedDelta = delta,
                            }, ct);
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                armFailure ??= ex;
                RecordArmFault(repoId, "ingest-files", ex);
                _logger.LogWarning(
                    ex,
                    "Repo {RepoId}: file vectorisation did not complete this pass; continuing with the "
                    + "remaining embedding arms and retrying it on the next reconcile.",
                    repoId);
            }

            var finalEmbeddedDelta = Math.Max(0, fileIngest.FilesEmbedded - embedded);
            embedded = Math.Max(embedded, fileIngest.FilesEmbedded);

            // Convergence is only ever asserted from a pass that actually looked, and -
            // since issue #3340 - only ever withdrawn by a pass that actually looked.
            // The three non-converged reasons are not interchangeable:
            //
            //   arm_failure        an ingestion arm threw, so this pass's coverage facts
            //                      are inadmissible whatever they said. Clears
            //                      convergence and re-arms the scan, as before.
            //   gap_found          coverage was measured and a real gap was seen. Clears
            //                      convergence and holds the scan armed on every pass -
            //                      the escalation doing the job it exists for.
            //   probe_unmeasurable coverage could not be measured: the membership probe
            //                      failed or was gate-pruned, embed work deferred under
            //                      saturation, or the gap scan stood itself down. This is
            //                      an UNKNOWN, not a gap. It carries the standing verdict
            //                      forward - asserting neither convergence nor its
            //                      absence - and lets the periodic cadence resume.
            //
            // Collapsing the last two was the amplifier in issue #3340: a refused probe
            // escalated the scan to every pass, the escalated whole-corpus sweep was
            // itself the load that refused the next probe, and the loop wrote a full
            // re-walk into the WAL on every pass while embedding almost nothing. The
            // cure is not a longer timeout or a retry - both deepen the queue that caused
            // the refusal - it is to stop spending an unknown as a finding.
            if (gapScanDue)
            {
                // This site decides the CARRIED STATE and the cadence log line. It no
                // longer charges the coverage_verdict instrument - that charge moved
                // below the last arm, because this site sits ABOVE the symbol and
                // memory fault sites and so could never see them (issue #3354).
                //
                // Classified here from the arm failures banked SO FAR, and that is
                // deliberate rather than an oversight repeated: the file arm is the one
                // that measures embedding coverage, and it - with the retirement arm
                // above it - has already had its turn by this line. A symbol-arm fault
                // below, or a memory-arm fault above (held aside in memoryArmFailure
                // until after this block), says nothing about whether the file corpus
                // is embedded, so spending it as a withdrawal of a measurement the file
                // arm genuinely made would re-arm the every-pass sweep on exactly the
                // saturated store issue #3340 stood it down for.
                var measurement = RepoContextCoverageVerdictReporter.Classify(armFailure is not null, fileIngest);

                var converged = measurement == RepoContextCoverageVerdict.Converged;
                var unmeasurable = measurement == RepoContextCoverageVerdict.ProbeUnmeasurable;
                updatedSnapshot = unmeasurable
                    ? updatedSnapshot with { CoverageUnmeasurable = true }
                    : updatedSnapshot with { CoverageConverged = converged, CoverageUnmeasurable = false };

                // Report the verdict on EVERY pass that measured it, not only when it
                // changes. Gating it on the transition is the same defect the plan line
                // above already had fixed for it (#2088), reappearing one branch later:
                // a verdict that never latches produces no line at all, so a repository
                // that converged on its first pass and one permanently stuck at
                // incomplete are both silent, and "no log" has to be argued about
                // rather than read. The line is emitted only when the scan actually
                // ran, so a converged repository still logs at its slower cadence
                // rather than on every pass.
                if (unmeasurable)
                {
                    _logger.LogInformation(
                        "Repo {RepoId}: embedding coverage could not be measured this pass ({Transition}); the "
                        + "standing verdict is carried forward and the gap scan falls back to every {Passes} "
                        + "pass(es) rather than escalating on an unmeasured result.",
                        repoId,
                        coverageUnmeasurable ? "unchanged since the previous scan" : "changed this scan",
                        _options.PassesPerEmbeddingGapScan);
                }
                else
                {
                    _logger.LogInformation(
                        converged
                            ? "Repo {RepoId}: embedding coverage is complete ({Transition}); the gap scan runs every "
                              + "{Passes} pass(es) unless a gap is detected out of band."
                            : "Repo {RepoId}: embedding coverage is incomplete ({Transition}); the gap scan runs on "
                              + "every pass until it is clean (cadence would otherwise be {Passes} pass(es)).",
                        repoId,
                        converged == coverageConverged && !coverageUnmeasurable
                            ? "unchanged since the previous scan"
                            : "changed this scan",
                        _options.PassesPerEmbeddingGapScan);
                }
            }

            // The coverage classification above has been made, so the memory arm's
            // fault can now join the pass's outcome: it still fails the run and is
            // still seen by the coverage_verdict charge below the last arm (#3354).
            armFailure ??= memoryArmFailure;

            await ReportAsync(progress, new RepoIndexProgressUpdate
                {
                    FilesEmbedded = embedded,
                    FilesEmbeddedDelta = finalEmbeddedDelta,
                }, cancellationToken)
                .ConfigureAwait(false);

            // Embed the per-symbol records as their own passages. This runs even when
            // the structural plan was a no-op: a symbol upserted or pruned this pass is
            // refreshed or retired, and any symbol still lacking a live embedding - a
            // repository captured before symbol embedding existed - is back-filled, so
            // symbol-level recall converges without a re-walk.
            // Each embedding arm is attempted independently. A transient failure
            // in one - characteristically a response timeout while the vector
            // trees are still replaying - must not veto the others, because every
            // arm is idempotent and back-fills whatever it missed on the next
            // pass. Before this, a symbol-arm timeout aborted the whole run, and
            // on a large repository that happened on EVERY pass: measured on a
            // real deployment, 65 runs started, 65 failed, 0 completed, so the
            // memory arm below never executed once and the feature could not
            // converge in production at all.
            try
            {
                // The symbol arm reports progress for the same reason the file arm
                // does, and its silence was the more damaging of the two. This arm
                // runs even when the structural plan is a no-op, so on a
                // steady-state repository whose file coverage is already complete
                // it is the ONLY arm doing substantial work - and it did that work
                // without a single progress report. The job's updatedAt therefore
                // froze at the file arm's final report and stayed frozen for as
                // long as symbols took to back-fill (95 minutes, on the deployment
                // that surfaced this), while filesEmbedded sat legitimately at 0.
                // Read together those two say "dead", and the documented
                // diagnostic rule turns "stalled updatedAt" into "give up and
                // re-onboard" - a destructive action prescribed against a
                // perfectly healthy index converging at hundreds of vectors a
                // minute.
                //
                // Reported into its own counter rather than folded into
                // FilesEmbedded: symbols are not files, and a count that silently
                // changed units mid-phase would trade one wrong number for
                // another.
                var lastSymbolHeartbeat = 0;
                var lastSymbolHeartbeatAt = TimeSpan.Zero;
                var symbolStartedAt = _timeProvider.GetTimestamp();

                var symbolsEmbedded = await _vectorIngestor.IngestSymbolsAsync(
                    repoId,
                    changedSymbolKeys,
                    prunedSymbolKeys,
                    cancellationToken,
                    (count, ct) =>
                    {
                        var elapsed = _timeProvider.GetElapsedTime(symbolStartedAt);
                        if (count - lastSymbolHeartbeat >= VectorisingHeartbeatInterval
                            || elapsed - lastSymbolHeartbeatAt >= VectorisingHeartbeatMaxSilence)
                        {
                            lastSymbolHeartbeat = count;
                            lastSymbolHeartbeatAt = elapsed;
                            _logger.LogInformation(
                                "Repo {RepoId}: symbol vectorising progress - {Embedded} symbol passage(s) "
                                + "embedded after {Elapsed} ms in the symbol arm.",
                                repoId, count, (long)elapsed.TotalMilliseconds);
                        }

                        return ReportAsync(
                            progress, new RepoIndexProgressUpdate { SymbolsEmbedded = count }, ct);
                    })
                    .ConfigureAwait(false);

                // Report the final tally even when the arm embedded nothing, so the
                // counter reads as a measured zero rather than as an arm that never
                // ran - the same reasoning as the unconditional log line below.
                await ReportAsync(
                    progress, new RepoIndexProgressUpdate { SymbolsEmbedded = symbolsEmbedded }, cancellationToken)
                    .ConfigureAwait(false);

                // Log the symbol-embedding tally unconditionally, including the zero
                // case. Suppressing zero (#2088) made "this pass embedded no symbol
                // passages because the set was already converged" indistinguishable
                // from "the symbol arm never ran": on a healthy steady-state
                // repository the tally is legitimately 0 on almost every pass, so the
                // suppressed line was exactly the evidence an operator needed to
                // confirm the arm executed and found nothing to do.
                _logger.LogInformation(
                    "Repo {RepoId}: embedded {Symbols} symbol passage(s).", repoId, symbolsEmbedded);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                armFailure ??= ex;
                RecordArmFault(repoId, "ingest-symbols", ex);
                _logger.LogWarning(
                    ex,
                    "Repo {RepoId}: symbol vectorisation did not complete this pass; it will be retried on "
                    + "the next reconcile.",
                    repoId);
            }

            // Every arm has had its turn, so this is the first line at which the pass's
            // outcome is fully known - and therefore the only line at which it can be
            // honestly classified. The charge used to be made in the gap-scan block
            // above, which sits ABOVE the symbol and memory fault sites, so a pass whose
            // symbol arm threw was charged `converged` or `probe_unmeasurable`: the one
            // instrument that exists to say "an arm failed, this measurement is not
            // admissible" could not see the two arms that fail most often, and the
            // #3340 stand-down looked healthy while it was standing down on a failed
            // probe (issue #3354).
            //
            // Charged only on a pass that actually ran the gap scan, preserving the
            // established "a verdict is published only by a pass that looked" contract,
            // and charged exactly once per pass - the block above deliberately no longer
            // records, so the two sites cannot both spend.
            if (gapScanDue)
            {
                _coverageVerdictReporter?.Record(
                    RepoContextCoverageVerdictReporter.Classify(armFailure is not null, fileIngest));
            }

            // If any arm failed, surface the first failure so the run is reported as
            // failed and re-driven; the arms that did succeed keep their work either way.
            if (armFailure is not null)
            {
                // The coverage slice is banked even though the pass failed, because it
                // is the measurement of a DIFFERENT arm that did complete. Discarding it
                // wholesale - the behaviour before #3354 - meant a repository whose
                // symbol arm faults on every pass could never bank the verdict the file
                // arm measured on any pass, so the gap scan re-armed forever on exactly
                // the saturated store the #3340 stand-down was built for. Only the
                // coverage slice moves; see PublishCoverageSlice for why the pruning
                // baseline stays withheld.
                PublishCoverageSlice(repoId, updatedSnapshot);
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(armFailure).Throw();
            }

            // The run reconciled and applied cleanly, so publish the walk's directory
            // snapshot as the pruning baseline for the next run. Deferring the publish to
            // the success path means a run that fails during apply leaves the previous
            // baseline intact, so the next run does not wrongly prune a directory whose
            // changes were never committed. Only the BASELINE is withheld on the failure
            // path - the coverage slice is banked by PublishCoverageSlice above, because
            // it is a measurement a different arm completed rather than a promise this
            // pass applied everything it saw.
            _pruneCache[repoId] = updatedSnapshot;

            _logger.LogInformation(
                "Bootstrap of repository {RepoId} scanned {Scanned} files: {Added} added, {Updated} updated, {Removed} removed, {Unchanged} unchanged in {Elapsed} ms.",
                repoId,
                scanned.Count,
                plan.Added.Count,
                plan.Updated.Count,
                plan.RemovedPaths.Count,
                unchangedCount,
                stopwatch.ElapsedMilliseconds);

            return new RepoContextBootstrapResult
            {
                RepoId = repoId,
                FilesScanned = scanned.Count,
                FilesAdded = plan.Added.Count,
                FilesUpdated = plan.Updated.Count,
                FilesRemoved = plan.RemovedPaths.Count,
                FilesUnchanged = unchangedCount,
                SymbolsCaptured = symbolsCaptured,
                ElapsedMilliseconds = stopwatch.ElapsedMilliseconds,
            };
        }
        catch (OperationCanceledException)
        {
            stopwatch.Stop();

            // The elapsed time is the work this run is throwing away: durable
            // structural writes already committed survive, but everything the
            // cancelled phase had accumulated and not yet banked is lost, and a
            // re-run pays for it again. That quantity was computed here and then
            // dropped into a log line, so the only evidence a deployment had
            // discarded half an hour of vectorising was a line someone happened to
            // read (issue #2705). Recording it before the rethrow makes the
            // epic's "converges without discarding work" criterion answerable from
            // telemetry alone.
            RecordPhaseCancellation(phase, stopwatch.ElapsedMilliseconds);

            _logger.LogInformation(
                "Repo {RepoId}: indexing cancelled during the {Phase} phase after {Elapsed} ms; durable structural writes already committed are preserved and a re-run resumes from the first uncommitted chunk.",
                repoId, phase, stopwatch.ElapsedMilliseconds);
            throw;
        }
    }

    /// <summary>
    /// The pass a memory-only host (<see cref="RepoContextIndexingOptions.SourceIndexing"/>
    /// off) runs instead of a full ingestion: it stamps the repository marker so the
    /// repository stays listed, then runs only the agent-memory embedding arm. No file
    /// is walked, read, reconciled, or embedded, and no symbol is extracted or
    /// embedded. Records an earlier source-indexing run left behind are neither read
    /// nor pruned; <c>repocontext_reset_index</c> is what drops them.
    /// </summary>
    private async Task<RepoContextBootstrapResult> RunMemoryOnlyPassAsync(
        string repoId,
        IRepoIndexProgressSink? progress,
        Stopwatch stopwatch,
        CancellationToken cancellationToken)
    {
        try
        {
            await ReportAsync(
                progress, new RepoIndexProgressUpdate { Phase = RepoIndexPhase.Vectorising }, cancellationToken)
                .ConfigureAwait(false);

            var tree = _grainFactory.GetGrain<ILattice>(RepoContextTrees.Structural);
            await StampNoOpRepoNodeAsync(tree, repoId, liveFileCount: 0, commitSha: null, cancellationToken)
                .ConfigureAwait(false);

            int memoryEmbedded;
            try
            {
                memoryEmbedded = await _vectorIngestor.IngestMemoryAsync(
                    repoId, Array.Empty<string>(), Array.Empty<string>(), cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                RecordArmFault(repoId, "ingest-memory", ex);
                throw;
            }

            _logger.LogInformation(
                "Repo {RepoId}: memory-only pass ({Key}=off) embedded {Entries} memory passage(s) in {Elapsed} ms; "
                + "file and symbol indexing are disabled.",
                repoId, RepoContextIndexingOptions.SourceIndexingKey, memoryEmbedded, stopwatch.ElapsedMilliseconds);

            return new RepoContextBootstrapResult
            {
                RepoId = repoId,
                FilesScanned = 0,
                FilesAdded = 0,
                FilesUpdated = 0,
                FilesRemoved = 0,
                FilesUnchanged = 0,
                SymbolsCaptured = 0,
                ElapsedMilliseconds = stopwatch.ElapsedMilliseconds,
            };
        }
        catch (OperationCanceledException)
        {
            stopwatch.Stop();
            RecordPhaseCancellation(RepoIndexPhase.Vectorising, stopwatch.ElapsedMilliseconds);
            throw;
        }
    }

    /// <summary>
    /// Records one mid-phase indexing cancellation: the count, and the elapsed run
    /// time it discarded. Both are tagged by phase only, matching
    /// <see cref="RecordArmFault"/> - the repository id rides on the accompanying
    /// log line, at a cardinality logs can afford and a metric backend cannot.
    /// </summary>
    /// <param name="phase">The phase the run was executing when it was cancelled.</param>
    /// <param name="discardedMilliseconds">Elapsed run time discarded by the
    /// cancellation. Clamped at zero so a pathological clock cannot walk a
    /// monotonic counter backwards, which would be rejected by the exporter.</param>
    private void RecordPhaseCancellation(RepoIndexPhase phase, long discardedMilliseconds)
    {
        // An indexing pass is a host-process background loop over process-wide
        // repocontext trees shared by every registered repository, so a cancelled
        // run is a property of this host rather than of any tenant's traffic - the
        // same reasoning that puts _passArmFaults and _annSweeps on the sentinel.
        var phaseTag = new KeyValuePair<string, object?>("phase", phase.ToString());
        _phaseCancellations.Add(1, phaseTag, LatticeTenantLabel.Platform);
        _phaseCancelledDiscardedMs.Add(Math.Max(0, discardedMilliseconds), phaseTag, LatticeTenantLabel.Platform);
    }

    /// <summary>
    /// One repository's cross-walk pruning baseline: the directory-modification-time
    /// snapshot the last successful walk observed, the wall-clock tick of the last full
    /// (unpruned) sweep, and the pass counters that pace the periodic full sweep and the
    /// periodic embedding-gap scan.
    /// </summary>
    /// <param name="DirectoryMtimes">The repository-relative directory to modification-time
    /// snapshot from the last successful walk.</param>
    /// <param name="LastFullSweepTicks">The UTC tick at which the last full sweep ran. Kept
    /// for diagnostics only: the deadline itself is counted in passes, because pass
    /// duration - not the configured interval - sets the real spacing between two walks
    /// (issue #2048).</param>
    /// <param name="PassesSinceFullSweep">How many consented passes have completed since
    /// the last full sweep. The next pass forces a full sweep once this reaches
    /// <see cref="RepoContextIndexingOptions.PassesPerFullWalk"/> minus one.</param>
    /// <param name="PassesSinceGapScan">How many consented passes have completed since the
    /// last whole-repository embedding-gap scan, pacing it against
    /// <see cref="RepoContextIndexingOptions.PassesPerEmbeddingGapScan"/>.</param>
    /// <param name="CoverageConverged">Whether the last gap scan that actually ran proved
    /// every content-unchanged file has a live vector. While false the scan runs on every
    /// pass, so a repository still filling in its embeddings is never throttled - unless
    /// <paramref name="CoverageUnmeasurable"/> is also set, in which case the false is an
    /// unknown rather than a finding and the scan falls back to its periodic cadence.</param>
    /// <param name="CoverageUnmeasurable">Whether the last gap scan that actually ran was
    /// unable to measure coverage at all - a failed or gate-pruned membership probe, embed
    /// work deferred under saturation, or a skipped gap scan. Set alongside an unchanged
    /// <paramref name="CoverageConverged"/>, because an unmeasured pass may neither assert
    /// nor withdraw convergence. It exists to stop an unknown being spent as a gap: an
    /// unmeasurable pass backs the scan off to the periodic cadence instead of escalating
    /// it to every pass, whose whole-corpus sweep is the load that prevents the next
    /// measurement (issue #3340).</param>
    /// <param name="WalkStartTicks">The wall-clock UTC tick at which the walk that observed
    /// <paramref name="DirectoryMtimes"/> began. It belongs to that snapshot and travels
    /// with it: the next walk prunes only directories whose unchanged modification time is
    /// safely older than this tick (issue #5268, see
    /// <see cref="RepoWalkPruning.PreviousWalkStartTicks"/>). <c>0</c> prunes nothing.</param>
    private sealed record PruneCacheEntry(
        IReadOnlyDictionary<string, long> DirectoryMtimes,
        long LastFullSweepTicks,
        int PassesSinceFullSweep,
        int PassesSinceGapScan,
        bool CoverageConverged,
        bool CoverageUnmeasurable = false,
        long WalkStartTicks = 0);

    /// <summary>
    /// Banks the coverage slice of a faulting pass's snapshot - the embedding-coverage
    /// verdict and the gap-scan pacing counter - while leaving the pruning baseline
    /// exactly as the last cleanly-applied pass left it.
    /// </summary>
    /// <remarks>
    /// The split exists because the two halves of <see cref="PruneCacheEntry"/> are
    /// earned by different arms. The pruning baseline
    /// (<c>DirectoryMtimes</c>, <c>WalkStartTicks</c>, <c>LastFullSweepTicks</c>, <c>PassesSinceFullSweep</c>)
    /// is a promise that everything the walk saw was applied, so a pass that threw may
    /// never advance it - publishing it would let the next run skip a directory whose
    /// changes were never committed. The coverage slice is a measurement the file
    /// embedding arm already completed, and a fault in a LATER arm cannot retract it.
    /// Discarding the whole entry on any fault (the behaviour before issue #3354) threw
    /// the second away to protect the first.
    /// <para>
    /// <c>PassesSinceGapScan</c> travels with the slice deliberately: without it a
    /// repository that faults every pass never advances the pacing counter, so the
    /// periodic re-scan a converged or unmeasurable verdict backs off to would never
    /// come due and the back-off would latch.
    /// </para>
    /// <para>
    /// When no prior entry exists the empty directory map reproduces the exact
    /// no-entry defaults, so the next pass still forces a full sweep.
    /// </para>
    /// </remarks>
    /// <param name="repoId">The repository whose coverage slice to bank.</param>
    /// <param name="measured">This pass's snapshot, whose coverage slice is published.</param>
    private void PublishCoverageSlice(string repoId, PruneCacheEntry measured) =>
        _pruneCache.AddOrUpdate(
            repoId,
            static (_, slice) => new PruneCacheEntry(
                System.Collections.ObjectModel.ReadOnlyDictionary<string, long>.Empty,
                0,
                0,
                slice.PassesSinceGapScan,
                slice.CoverageConverged,
                slice.CoverageUnmeasurable),
            static (_, existing, slice) => existing with
            {
                PassesSinceGapScan = slice.PassesSinceGapScan,
                CoverageConverged = slice.CoverageConverged,
                CoverageUnmeasurable = slice.CoverageUnmeasurable,
            },
            measured);

    /// <summary>
    /// Selects the symbol back-fill candidates from the content-unchanged set: files
    /// whose language a symbol extractor supports but whose stored node was never
    /// stamped as symbol-processed. These are files indexed before symbol extraction
    /// existed (or a file a prior run stopped short of processing), so extracting
    /// them lets a pre-existing index converge on a complete symbol projection
    /// without re-reading the files that already have one. Drawing only from the
    /// pure-unchanged set (not the anchor-refreshed metadata-changed set) guarantees
    /// a back-filled node is written exactly once per pass.
    /// </summary>
    /// <param name="unchanged">The content-unchanged files from the plan.</param>
    /// <param name="storedMeta">The stored per-file metadata, consulted for the
    /// symbol-processed marker.</param>
    /// <returns>The unchanged files eligible for symbol back-fill.</returns>
    private List<RepoFileEntry> SelectSymbolBackfill(
        IReadOnlyList<RepoFileEntry> unchanged, IReadOnlyDictionary<string, StoredFileMeta> storedMeta)
    {
        var backfill = new List<RepoFileEntry>();
        foreach (var entry in unchanged)
        {
            if (_symbolExtractor.Supports(entry.Language) && !StoredProcessed(storedMeta, entry.RelativePath))
            {
                backfill.Add(entry);
            }
        }

        return backfill;
    }

    /// <summary>
    /// Selects the content back-fill candidates from the content-unchanged set: text
    /// files whose stored node was never stamped as content-processed, plus files
    /// projected before the token-count register existed (their stored token count is
    /// negative). These are files indexed before the content projection - or the token
    /// count - existed (or a file a prior run stopped short of processing), so
    /// projecting them lets a pre-existing index converge on a complete content
    /// projection and complete token counts without re-reading the files that already
    /// have both. Every walked file is a text file (the walk excludes binary), so -
    /// unlike the symbol back-fill - there is no language filter. Drawing only from the
    /// pure-unchanged set guarantees a back-filled node is written exactly once per
    /// pass.
    /// </summary>
    /// <param name="unchanged">The content-unchanged files from the plan.</param>
    /// <param name="storedMeta">The stored per-file metadata, consulted for the
    /// content-processed marker and the stored token count.</param>
    /// <returns>The unchanged files eligible for content back-fill.</returns>
    private static List<RepoFileEntry> SelectContentBackfill(
        IReadOnlyList<RepoFileEntry> unchanged, IReadOnlyDictionary<string, StoredFileMeta> storedMeta)
    {
        var backfill = new List<RepoFileEntry>();
        foreach (var entry in unchanged)
        {
            // Select a file whose content was never projected, and also one that was
            // projected before the token-count register existed (its stored count is
            // negative): re-reading it now computes and stamps the missing count, so a
            // pre-existing index converges on complete token counts. A file already
            // carrying both markers is skipped, so the migration re-reads each file at
            // most once.
            if (!StoredContentProcessed(storedMeta, entry.RelativePath)
                || StoredTokenCount(storedMeta, entry.RelativePath) is null)
            {
                backfill.Add(entry);
            }
        }

        return backfill;
    }

    /// <summary>
    /// Selects the cross-reference back-fill candidates from the content-unchanged set:
    /// supported-language files whose stored node was stamped symbol-processed but never
    /// cross-referenced. These are files indexed before the reverse cross-reference
    /// index existed - their symbol records already carry the outbound references, but
    /// because their content never changes the incremental delta never rebuilds the
    /// reverse edges, so the reverse index stays empty for them. Force-seeding those
    /// edges from the stored records lets a pre-existing index converge on a complete
    /// reverse projection without re-parsing the files. The language filter mirrors the
    /// symbol back-fill (only supported files ever declare symbols), and drawing only
    /// from the pure-unchanged set guarantees a back-filled node is written exactly once
    /// per pass.
    /// </summary>
    /// <param name="unchanged">The content-unchanged files from the plan.</param>
    /// <param name="storedMeta">The stored per-file metadata, consulted for the
    /// symbol-processed and cross-referenced markers.</param>
    /// <returns>The unchanged files eligible for cross-reference back-fill.</returns>
    private List<RepoFileEntry> SelectXrefBackfill(
        IReadOnlyList<RepoFileEntry> unchanged, IReadOnlyDictionary<string, StoredFileMeta> storedMeta)
    {
        var backfill = new List<RepoFileEntry>();
        foreach (var entry in unchanged)
        {
            // A file must be symbol-processed (so its records and stored references
            // exist) yet not cross-referenced (so its reverse edges were never built)
            // to be a seed candidate. A file still awaiting symbol back-fill is covered
            // by the symbol path, which builds its reverse edges through the delta, so
            // it is intentionally excluded here.
            if (_symbolExtractor.Supports(entry.Language)
                && StoredProcessed(storedMeta, entry.RelativePath)
                && !StoredCrossReferenced(storedMeta, entry.RelativePath))
            {
                backfill.Add(entry);
            }
        }

        return backfill;
    }

    /// <summary>
    /// Unifies the symbol, content, and cross-reference back-fill lists into a single
    /// distinct set of files (by repository-relative path), so a file selected by more
    /// than one back-fill has its node rewritten exactly once with every marker
    /// resolved. Order is preserved from the symbol list first, then the content-only
    /// additions, then the cross-reference-only additions.
    /// </summary>
    /// <param name="symbolBackfill">The symbol back-fill candidates.</param>
    /// <param name="contentBackfill">The content back-fill candidates.</param>
    /// <param name="xrefBackfill">The cross-reference back-fill candidates.</param>
    /// <returns>The distinct union of the three lists.</returns>
    private static List<RepoFileEntry> UnifyBackfill(
        IReadOnlyList<RepoFileEntry> symbolBackfill,
        IReadOnlyList<RepoFileEntry> contentBackfill,
        IReadOnlyList<RepoFileEntry> xrefBackfill)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var unified = new List<RepoFileEntry>(
            symbolBackfill.Count + contentBackfill.Count + xrefBackfill.Count);
        foreach (var entry in symbolBackfill)
        {
            if (seen.Add(entry.RelativePath))
            {
                unified.Add(entry);
            }
        }

        foreach (var entry in contentBackfill)
        {
            if (seen.Add(entry.RelativePath))
            {
                unified.Add(entry);
            }
        }

        foreach (var entry in xrefBackfill)
        {
            if (seen.Add(entry.RelativePath))
            {
                unified.Add(entry);
            }
        }

        return unified;
    }
    /// <summary>
    /// Computes the number of durable write chunks a reconciliation pass takes
    /// for a plan: one per <see cref="WriteChunkSize"/> upserts, where the upserts
    /// are the repository root marker plus every added, updated, and
    /// anchor-refreshed file, plus every back-fill file whose node is being
    /// rewritten. Deletes ride with the first chunk (the marker guarantees at least
    /// one), so they add no chunk of their own.
    /// </summary>
    /// <param name="plan">The reconciliation plan.</param>
    /// <param name="backfillCount">The number of back-fill files whose nodes
    /// are being rewritten in this pass.</param>
    /// <returns>The total chunk count.</returns>
    private static int ComputeChunkCount(RepoContextBootstrapPlan plan, int backfillCount)
    {
        var upsertCount = 1 + plan.Added.Count + plan.Updated.Count + plan.MetadataChanged.Count + backfillCount;
        return (upsertCount + WriteChunkSize - 1) / WriteChunkSize;
    }

    private static ValueTask ReportAsync(
        IRepoIndexProgressSink? sink, RepoIndexProgressUpdate update, CancellationToken cancellationToken)
        => sink is null ? ValueTask.CompletedTask : sink.ReportAsync(update, cancellationToken);

    /// <summary>
    /// Samples <paramref name="currentCount"/> on a fixed cadence while the walk is
    /// in flight and reports each changed value as a <c>FilesScanned</c> delta, then
    /// emits one final authoritative report once <paramref name="walkComplete"/> is
    /// signalled. Running the reporting on this single pump (rather than from inside
    /// the walker's parallel loop) keeps every grain report ordered and coalesced,
    /// so a fast walk emits only a handful of reports and the count never goes
    /// backwards.
    /// </summary>
    private static async Task PumpWalkProgressAsync(
        IRepoIndexProgressSink progress,
        Func<int> currentCount,
        CancellationToken walkComplete,
        CancellationToken cancellationToken)
    {
        var lastReported = -1;
        try
        {
            while (!walkComplete.IsCancellationRequested)
            {
                await Task.Delay(WalkProgressInterval, walkComplete).ConfigureAwait(false);
                var current = currentCount();
                if (current != lastReported)
                {
                    lastReported = current;
                    await progress.ReportAsync(
                        new RepoIndexProgressUpdate { FilesScanned = current }, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (walkComplete.IsCancellationRequested)
        {
            // The walk finished and signalled completion; fall through to the final
            // report below rather than surfacing the sampling delay's cancellation.
        }

        var final = currentCount();
        if (final != lastReported)
        {
            try
            {
                await progress.ReportAsync(
                    new RepoIndexProgressUpdate { FilesScanned = final }, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // The run itself was cancelled (host shutdown or removal); the walk's
                // partial count is not worth reporting as the run is unwinding.
            }
        }
    }

    /// <summary>
    /// Projects the digest-only view the reconciliation diff needs from the fuller
    /// stored-meta map the walk consumes, so a single structural read serves both.
    /// </summary>
    private static Dictionary<string, string> ProjectDigests(
        IReadOnlyDictionary<string, StoredFileMeta> storedMeta)
    {
        var digests = new Dictionary<string, string>(storedMeta.Count, StringComparer.Ordinal);
        foreach (var (path, meta) in storedMeta)
        {
            digests[path] = meta.Digest;
        }

        return digests;
    }

    /// <summary>
    /// Reads the reconcile-relevant facts already stored for each of the
    /// repository's files - digest, language, size, and the ingest hybrid-logical
    /// clock's wall component (the fast-path anchor, recovered from the digest
    /// register's order key) - keyed by repository-relative path. A single structural
    /// range scan feeds both the walk's stat fast-path and the reconciliation diff.
    /// </summary>
    private async Task<Dictionary<string, StoredFileMeta>> ReadStoredMetaAsync(
        ILattice tree,
        string repoId,
        CancellationToken cancellationToken)
    {
        var prefix = RepoContextKeys.FilesPrefix(repoId);
        var endExclusive = RepoContextPortability.PrefixUpperBound(prefix);
        var meta = new Dictionary<string, StoredFileMeta>(StringComparer.Ordinal);

        // Resilient streaming scan: ScanEntriesAsync reopens a fresh cursor over
        // the still-live range on a transient EnumerationAbortedException (silo
        // failover, cold start, idle expiry, scale-down) and resumes without gaps
        // or duplicates, so the reconcile diff reads the full stored-meta range
        // rather than aborting part-way and mistaking un-read files for deletions.
        await foreach (var entry in tree
            .ScanEntriesAsync(prefix, endExclusive, cancellationToken: cancellationToken)
            .ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!RepoContextKeys.TryParse(entry.Key, out var parsed)
                || parsed.Kind != RepoContextRecordKind.File
                || parsed.Path is not { } path)
            {
                continue;
            }

            var node = _fileNodeSerializer.DeserializeRequired(entry.Value);
            var digest = RepoContextValues.ReadString(node.Digest);
            if (digest is not null)
            {
                meta[path] = new StoredFileMeta(
                    digest,
                    RepoContextValues.ReadString(node.Language) ?? string.Empty,
                    RepoContextValues.ReadInt64(node.SizeBytes) ?? -1,
                    RepoContextValues.ReadHlcWallTicks(node.Digest) ?? 0,
                    DeclaredSymbolNames.Decode(RepoContextValues.ReadString(node.DeclaredSymbols)),
                    RepoContextValues.ReadString(node.SymbolsProcessed) is not null,
                    RepoContextValues.ReadString(node.ContentProcessed) is not null,
                    RepoContextValues.ReadInt64(node.TokenCount) ?? -1,
                    RepoContextValues.ReadString(node.CrossReferenced) is not null);
            }
        }

        return meta;
    }

    private async Task ApplyPlanAsync(
        ILattice tree,
        string repoId,
        RepoContextBootstrapPlan plan,
        IReadOnlyList<string> removalsThisPass,
        IReadOnlyList<RepoFileEntry> backfill,
        IReadOnlyDictionary<string, string> declaredEncoded,
        IReadOnlySet<string> symbolProcessedPaths,
        IReadOnlySet<string> contentProcessedPaths,
        IReadOnlySet<string> crossReferencedPaths,
        IReadOnlyDictionary<string, int> tokenCountsByPath,
        IReadOnlyDictionary<string, StoredFileMeta> storedMeta,
        string? commitSha,
        IRepoIndexProgressSink? progress,
        CancellationToken cancellationToken)
    {
        var ingestToken = DateTimeOffset.UtcNow.ToString("O");
        var clock = HybridLogicalClock.Tick(HybridLogicalClock.Zero);

        var upserts = new List<KeyValuePair<string, byte[]>>(
            plan.Added.Count + plan.Updated.Count + plan.MetadataChanged.Count + backfill.Count + 1);

        // Refresh the repository root marker in the same pass that mutates its
        // files. The live file count is the full scanned set, so list_repos can
        // report it without a per-call subtree scan.
        clock = HybridLogicalClock.Tick(clock);
        upserts.Add(new KeyValuePair<string, byte[]>(
            RepoContextKeys.Repo(repoId), BuildRepoNode(repoId, plan.LiveFileCount, ingestToken, commitSha, clock)));

        foreach (var entry in plan.Added)
        {
            clock = HybridLogicalClock.Tick(clock);
            upserts.Add(new KeyValuePair<string, byte[]>(
                RepoContextKeys.File(repoId, entry.RelativePath),
                BuildFileNode(repoId, entry, DeclaredFor(declaredEncoded, entry),
                    symbolProcessedPaths.Contains(entry.RelativePath),
                    contentProcessedPaths.Contains(entry.RelativePath),
                    ResolveTokenCount(entry.RelativePath, contentProcessedPaths.Contains(entry.RelativePath), tokenCountsByPath, storedMeta),
                    crossReferencedPaths.Contains(entry.RelativePath),
                    ingestToken, clock)));
        }

        foreach (var entry in plan.Updated)
        {
            clock = HybridLogicalClock.Tick(clock);
            upserts.Add(new KeyValuePair<string, byte[]>(
                RepoContextKeys.File(repoId, entry.RelativePath),
                BuildFileNode(repoId, entry, DeclaredFor(declaredEncoded, entry),
                    symbolProcessedPaths.Contains(entry.RelativePath),
                    contentProcessedPaths.Contains(entry.RelativePath),
                    ResolveTokenCount(entry.RelativePath, contentProcessedPaths.Contains(entry.RelativePath), tokenCountsByPath, storedMeta),
                    crossReferencedPaths.Contains(entry.RelativePath),
                    ingestToken, clock)));
        }

        // Metadata-changed files are content-identical, so rewriting their node with
        // a fresh clock advances the ingest anchor (the register order key) without
        // changing any value - the fast-path skips them on the next reconcile. Neither
        // reconcile re-processed them, so their prior symbol- and content-processed
        // markers are carried forward from the stored node rather than recomputed.
        foreach (var entry in plan.MetadataChanged)
        {
            clock = HybridLogicalClock.Tick(clock);
            upserts.Add(new KeyValuePair<string, byte[]>(
                RepoContextKeys.File(repoId, entry.RelativePath),
                BuildFileNode(repoId, entry, DeclaredFor(declaredEncoded, entry),
                    StoredProcessed(storedMeta, entry.RelativePath),
                    StoredContentProcessed(storedMeta, entry.RelativePath),
                    ResolveTokenCount(entry.RelativePath, false, tokenCountsByPath, storedMeta),
                    StoredCrossReferenced(storedMeta, entry.RelativePath),
                    ingestToken, clock)));
        }

        // Back-fill files are content-unchanged, so rewriting their node stamps
        // whichever processed markers this pass earned (freshly, from the symbol or
        // content reconcile) or carries forward from the stored node, without
        // otherwise altering the file. A node is written only when at least one
        // reconcile actually processed the file this pass; a file neither reconcile
        // could read is left untouched and retried on the next pass.
        foreach (var entry in backfill)
        {
            var path = entry.RelativePath;
            var symbolNow = symbolProcessedPaths.Contains(path);
            var contentNow = contentProcessedPaths.Contains(path);
            var crossNow = crossReferencedPaths.Contains(path);
            if (!symbolNow && !contentNow && !crossNow)
            {
                continue;
            }

            clock = HybridLogicalClock.Tick(clock);
            upserts.Add(new KeyValuePair<string, byte[]>(
                RepoContextKeys.File(repoId, path),
                BuildFileNode(repoId, entry, DeclaredFor(declaredEncoded, entry),
                    symbolNow || StoredProcessed(storedMeta, path),
                    contentNow || StoredContentProcessed(storedMeta, path),
                    ResolveTokenCount(path, contentNow, tokenCountsByPath, storedMeta),
                    crossNow || StoredCrossReferenced(storedMeta, path),
                    ingestToken, clock)));
        }

        // The removals to actually commit, which is plan.RemovedPaths on a healthy
        // pass and EMPTY when the retirement arm faulted (#2395). Never a subset: a
        // partially-retired set is deferred whole, so a structural record is deleted
        // only when its vector was provably retired first.
        var deletes = new List<string>(removalsThisPass.Count);
        foreach (var path in removalsThisPass)
        {
            deletes.Add(RepoContextKeys.File(repoId, path));
        }

        // Commit in bounded chunks; each chunk is an all-or-nothing atomic batch
        // keyed by a deterministic operation id so an interrupted run's retry
        // re-attaches to the original saga rather than duplicating writes. Deletes
        // ride with the first chunk so a pure prune still commits atomically.
        var chunkIndex = 0;
        var remainingDeletes = deletes;
        for (var offset = 0; offset < upserts.Count; offset += WriteChunkSize)
        {
            var chunk = upserts.GetRange(offset, Math.Min(WriteChunkSize, upserts.Count - offset));
            var chunkDeletes = remainingDeletes;
            remainingDeletes = [];

            var operationId = BuildOperationId(repoId, chunkIndex, chunk, chunkDeletes);
            await tree.SetManyAtomicAsync(chunk, chunkDeletes, operationId, cancellationToken)
                .ConfigureAwait(false);
            chunkIndex++;
            await ReportAsync(
                progress, new RepoIndexProgressUpdate { ChunksCommitted = chunkIndex }, cancellationToken)
                .ConfigureAwait(false);
        }

        if (remainingDeletes.Count != 0)
        {
            var operationId = BuildOperationId(repoId, chunkIndex, [], remainingDeletes);
            await tree.SetManyAtomicAsync([], remainingDeletes, operationId, cancellationToken)
                .ConfigureAwait(false);
            chunkIndex++;
            await ReportAsync(
                progress, new RepoIndexProgressUpdate { ChunksCommitted = chunkIndex }, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private byte[] BuildFileNode(
        string repoId, RepoFileEntry entry, string? declaredEncoded, bool symbolsProcessed, bool contentProcessed, long? tokenCount, bool crossReferenced, string ingestToken, HybridLogicalClock clock)
    {
        var node = new FileNode
        {
            RepoId = repoId,
            Path = entry.RelativePath,
            Digest = RepoContextValues.Lww(entry.Digest, clock),
            Language = RepoContextValues.Lww(entry.Language, clock),
            SizeBytes = RepoContextValues.Lww(entry.SizeBytes, clock),
            LastIngested = RepoContextValues.Lww(ingestToken, clock),
        };
        if (!string.IsNullOrEmpty(declaredEncoded))
        {
            node = node with { DeclaredSymbols = RepoContextValues.Lww(declaredEncoded, clock) };
        }

        // Stamp the presence marker that records the file was run through symbol
        // extraction, distinct from the declared set (which is empty for a supported
        // file that happens to declare no symbols). Its presence is what keeps the
        // back-fill scan from re-selecting an already-processed file.
        if (symbolsProcessed)
        {
            node = node with { SymbolsProcessed = RepoContextValues.Lww("1", clock) };
        }

        // Stamp the content-processed presence marker, which keeps the content
        // back-fill scan from re-selecting a file whose body text was already
        // projected into the content tree.
        if (contentProcessed)
        {
            node = node with { ContentProcessed = RepoContextValues.Lww("1", clock) };
        }

        // Stamp the per-file token count - either freshly computed this pass or carried
        // forward from the stored node - so a full-node rewrite never drops it. A null
        // count (a brand-new file the reconcile could not read, or a legacy node with
        // none stored) leaves the register empty for the back-fill to fill later.
        if (tokenCount is { } tokens)
        {
            node = node with { TokenCount = RepoContextValues.Lww(tokens, clock) };
        }

        // Stamp the cross-referenced presence marker, which keeps the cross-reference
        // back-fill scan from re-selecting a file whose declared symbols' reverse edges
        // were already projected into the cross-reference index.
        if (crossReferenced)
        {
            node = node with { CrossReferenced = RepoContextValues.Lww("1", clock) };
        }

        return _fileNodeSerializer.SerializeToArray(node);
    }

    /// <summary>
    /// Whether the stored node for <paramref name="path"/> already carries the
    /// symbol-processed marker, used to carry that marker forward when an
    /// anchor-refreshed or content-only back-filled file's node is rewritten without
    /// symbol re-extraction.
    /// </summary>
    private static bool StoredProcessed(IReadOnlyDictionary<string, StoredFileMeta> storedMeta, string path) =>
        storedMeta.TryGetValue(path, out var meta) && meta.SymbolsProcessed;

    /// <summary>
    /// Whether the stored node for <paramref name="path"/> already carries the
    /// content-processed marker, used to carry that marker forward when an
    /// anchor-refreshed or symbol-only back-filled file's node is rewritten without
    /// content re-projection.
    /// </summary>
    private static bool StoredContentProcessed(IReadOnlyDictionary<string, StoredFileMeta> storedMeta, string path) =>
        storedMeta.TryGetValue(path, out var meta) && meta.ContentProcessed;

    /// <summary>
    /// Whether the stored node for <paramref name="path"/> already carries the
    /// cross-referenced marker, used both to keep the cross-reference back-fill from
    /// re-selecting an already-seeded file and to carry that marker forward when an
    /// anchor-refreshed or other back-filled file's node is rewritten without
    /// re-seeding its reverse edges.
    /// </summary>
    private static bool StoredCrossReferenced(IReadOnlyDictionary<string, StoredFileMeta> storedMeta, string path) =>
        storedMeta.TryGetValue(path, out var meta) && meta.CrossReferenced;

    /// <summary>
    /// The token count stored for <paramref name="path"/>'s node, or
    /// <see langword="null"/> when none was recorded (a node written before the
    /// token-count register existed, whose stored count is negative). Used both to
    /// re-select such a node for the content back-fill and to carry its count forward
    /// when a node is rewritten without re-reading the file.
    /// </summary>
    private static long? StoredTokenCount(IReadOnlyDictionary<string, StoredFileMeta> storedMeta, string path) =>
        storedMeta.TryGetValue(path, out var meta) && meta.TokenCount >= 0 ? meta.TokenCount : null;

    /// <summary>
    /// Resolves the token count to stamp on a rewritten file node: the count freshly
    /// computed by the content reconcile this pass when the file was content-processed,
    /// otherwise the count carried forward from the stored node (which is
    /// <see langword="null"/> for a legacy or brand-new node with none stored, leaving
    /// the register empty for a later back-fill).
    /// </summary>
    /// <param name="path">The repository-relative file path.</param>
    /// <param name="contentProcessedThisPass">Whether the content reconcile projected
    /// this file this pass (so a fresh count exists for it).</param>
    /// <param name="freshCounts">The per-path token counts computed this pass.</param>
    /// <param name="storedMeta">The stored per-file metadata, consulted for a
    /// carry-forward count.</param>
    private static long? ResolveTokenCount(
        string path,
        bool contentProcessedThisPass,
        IReadOnlyDictionary<string, int> freshCounts,
        IReadOnlyDictionary<string, StoredFileMeta> storedMeta) =>
        contentProcessedThisPass && freshCounts.TryGetValue(path, out var fresh)
            ? fresh
            : StoredTokenCount(storedMeta, path);

    /// <summary>
    /// Resolves the encoded declared-symbol string a file node should carry, or
    /// <see langword="null"/> when the file declares no symbols (or none were
    /// computed for it this pass).
    /// </summary>
    private static string? DeclaredFor(IReadOnlyDictionary<string, string> declaredEncoded, RepoFileEntry entry) =>
        declaredEncoded.TryGetValue(entry.RelativePath, out var encoded) ? encoded : null;

    /// <summary>
    /// Builds the per-file encoded declared-symbol projection to stamp onto the
    /// rewritten file nodes: the freshly extracted set for every added and updated
    /// file, plus the carried-forward stored set for each content-unchanged file
    /// whose node is rewritten but which the symbol reconcile did not re-extract - the
    /// anchor-refreshed metadata-changed files and the back-fill files (a content-only
    /// back-fill file has no fresh symbol extraction, so its prior declared set must
    /// be preserved rather than blanked by the full-node overwrite).
    /// </summary>
    private static Dictionary<string, string> BuildDeclaredEncoded(
        IReadOnlyDictionary<string, IReadOnlyList<string>> declaredByPath,
        IReadOnlyList<RepoFileEntry> metadataChanged,
        IReadOnlyList<RepoFileEntry> backfill,
        IReadOnlyDictionary<string, StoredFileMeta> storedMeta)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (path, names) in declaredByPath)
        {
            map[path] = DeclaredSymbolNames.Encode(names);
        }

        CarryForwardStoredDeclared(map, metadataChanged, storedMeta);
        CarryForwardStoredDeclared(map, backfill, storedMeta);
        return map;
    }

    /// <summary>
    /// Carries forward the stored declared-symbol set for each file in
    /// <paramref name="entries"/> that this pass did not freshly extract, so a
    /// full-node overwrite of a file whose symbols were not re-read preserves its
    /// prior declared set instead of blanking it.
    /// </summary>
    private static void CarryForwardStoredDeclared(
        Dictionary<string, string> map,
        IReadOnlyList<RepoFileEntry> entries,
        IReadOnlyDictionary<string, StoredFileMeta> storedMeta)
    {
        foreach (var entry in entries)
        {
            if (map.ContainsKey(entry.RelativePath))
            {
                continue;
            }

            if (storedMeta.TryGetValue(entry.RelativePath, out var meta) && meta.DeclaredSymbols.Count != 0)
            {
                map[entry.RelativePath] = DeclaredSymbolNames.Encode(meta.DeclaredSymbols);
            }
        }
    }

    private byte[] BuildRepoNode(
        string repoId, int liveFileCount, string ingestToken, string? commitSha, HybridLogicalClock clock)
        => _repoNodeSerializer.SerializeToArray(CreateRepoNode(repoId, liveFileCount, ingestToken, commitSha, clock));

    private static RepoNode CreateRepoNode(
        string repoId, int liveFileCount, string ingestToken, string? commitSha, HybridLogicalClock clock)
        => new()
        {
            RepoId = repoId,
            LastIngested = RepoContextValues.Lww(ingestToken, clock),
            FileCount = RepoContextValues.Lww(liveFileCount, clock),

            // Left unset for a mounted-workspace run: a mount has no verifiable
            // revision, and writing a placeholder would make the anchor a lie.
            IndexedCommit = string.IsNullOrWhiteSpace(commitSha)
                ? new BoundedRegister()
                : RepoContextValues.Lww(commitSha, clock),
        };

    /// <summary>
    /// Re-stamps the repository marker after a pass whose plan was a no-op, so a
    /// completed verification advances <see cref="RepoNode.LastIngested"/> (#3145).
    /// Only the index-derived registers are replaced; the authored metadata a caller
    /// may have patched onto the marker (display name, default branch, tags) is
    /// carried across, because this write happens on every converged pass and a
    /// wholesale overwrite would erase that metadata every reconcile interval.
    /// </summary>
    private async Task StampNoOpRepoNodeAsync(
        ILattice tree, string repoId, int liveFileCount, string? commitSha, CancellationToken cancellationToken)
    {
        var key = RepoContextKeys.Repo(repoId);
        var fresh = CreateRepoNode(
            repoId,
            liveFileCount,
            _timeProvider.GetUtcNow().ToString("O"),
            commitSha,
            HybridLogicalClock.Tick(HybridLogicalClock.Zero));

        var storedBytes = await tree.GetAsync(key, cancellationToken).ConfigureAwait(false);
        var stored = storedBytes is null ? null : TryDeserializeRepoNode(repoId, storedBytes);
        var node = stored is null
            ? fresh
            : stored with
            {
                RepoId = repoId,
                LastIngested = fresh.LastIngested,
                FileCount = fresh.FileCount,
                IndexedCommit = fresh.IndexedCommit,
            };

        await tree.SetAsync(key, _repoNodeSerializer.SerializeToArray(node), cancellationToken)
            .ConfigureAwait(false);
    }

    private RepoNode? TryDeserializeRepoNode(string repoId, byte[] bytes)
    {
        try
        {
            return _repoNodeSerializer.Deserialize(bytes);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // An undecodable marker carries no authored metadata that can be
            // preserved, so it is replaced with a fresh one - the same outcome a
            // changing pass already produces - rather than failing every pass.
            _logger.LogWarning(
                ex,
                "Repo {RepoId}: the stored repository marker could not be decoded; replacing it with a fresh marker.",
                repoId);
            return null;
        }
    }

    /// <summary>
    /// Derives a deterministic, filesystem-safe operation id from a chunk's exact
    /// keys and content, so an identical retry re-attaches to the original atomic
    /// saga while any genuine content change starts a fresh one.
    /// </summary>
    private static string BuildOperationId(
        string repoId,
        int chunkIndex,
        IReadOnlyList<KeyValuePair<string, byte[]>> upserts,
        IReadOnlyList<string> deletes) =>
        RepoContextOperationId.Build("rcb-", operationScope: null, repoId, chunkIndex, upserts, deletes);

}
