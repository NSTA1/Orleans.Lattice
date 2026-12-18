using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Api.Mcp.Apps;
using Orleans.Lattice.Apps;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// The repository-context tool-module opt-in for the <c>Orleans.Lattice.Api.Mcp</c>
/// binding. Adds the MCP tool group that serves an AI agent a durable,
/// conflict-free store of structural facts, notes, and working memory about a
/// codebase.
/// </summary>
/// <remarks>
/// <para>Registered as a companion to <c>AddLatticeMcp</c>:</para>
/// <code>
/// builder.Services.AddLatticeMcp(o => o.RequireAuthorization = true);
/// builder.Services.AddRepoContextTools();
/// // ...
/// app.MapLatticeMcp();
/// </code>
/// <para>
/// The permission-aware discovery core advertises the module's tools only to a
/// caller granted the repository-context group (the same data read-or-write mask
/// that makes the data group usable), and the fail-closed authorization gate
/// enforces the verdict at both advertisement and invocation - this module adds
/// no authorization path of its own. The host must also have called
/// <c>AddLatticeMcp</c> for the tools to be reachable.
/// </para>
/// </remarks>
public static class LatticeMcpRepoContextServiceCollectionExtensions
{
    /// <summary>
    /// Opts the repository-context surface into the MCP binding: registers the
    /// repository-context tool group so its tools are advertised to a caller
    /// holding a data read-or-write grant, along with the bootstrap coordinator,
    /// the retrieval services (the semantic index - approximate by default, with the
    /// exact kNN scan as its fallback and as the opt-in exact mode - and the search
    /// orchestrator), and the embed-and-store bootstrap vectorisation seam.
    /// Idempotent for the tool group:
    /// calling it more than once registers exactly one tool group. The host must
    /// also have called <c>AddLatticeMcp</c> for the tools to be reachable.
    /// </summary>
    /// <param name="services">The host's service collection.</param>
    /// <param name="enableWrites">
    /// Whether the mutating repository-context tools (repository onboarding/removal,
    /// memory capture and maintenance, claim management, and workspace-mode index
    /// reset) are contributed.
    /// Defaults to <see langword="false"/> so a data-permitted caller is offered the
    /// read-only surface only until the host explicitly opts writes in.
    /// </param>
    /// <param name="workspaceMode">
    /// Whether the dynamic multi-repository workspace surface is contributed. When
    /// <see langword="false"/> (the default) the mutating onboarding tool is the
    /// single-repository <c>repocontext_bootstrap</c>. When <see langword="true"/>
    /// the read-only <c>repocontext_list_repos</c> is added and, with writes enabled,
    /// <c>repocontext_bootstrap</c> is replaced by the workspace-scoped
    /// <c>repocontext_add_repo</c>, <c>repocontext_remove_repo</c> and
    /// <c>repocontext_reset_index</c>.
    /// </param>
    /// <param name="workspaceRoot">
    /// The read-only workspace root that repositories onboarded from the wire must
    /// resolve under. When supplied, a fail-closed path guard rejects any
    /// <c>repocontext_add_repo</c> or <c>repocontext_bootstrap</c> path that
    /// escapes the root (via <c>..</c> or a symbolic link). When
    /// <see langword="null"/> or empty, a disabled guard is registered that
    /// normalises but does not bound a path. If a path guard was already registered
    /// before this call, it is kept in place of the one this root would build; the
    /// root still decides whether the path-taking tools are advertised.
    /// <para>
    /// <b>Required by every path-taking tool.</b> A disabled guard admits every
    /// path, so no tool whose path comes from the wire is contributed unless a
    /// non-empty root is supplied here: neither onboarding tool
    /// (<c>repocontext_add_repo</c> or <c>repocontext_bootstrap</c>, which also
    /// need writes enabled) nor the read-only <c>repocontext_changed</c> drift
    /// report. Supplying a root is what advertises them, and the onboarding tools
    /// still refuse at invocation unless the effective guard is enforcing. Supply a
    /// root whenever onboarding is wanted. Without one, the write opt-in still
    /// contributes the capture and maintenance tools (<c>repocontext_remember</c>
    /// and friends), which take no path.
    /// </para>
    /// </param>
    /// <param name="registerAsApp">
    /// Whether the repository-context surface is <b>additionally</b> registered as the
    /// installable app <c>repo-context</c>. Defaults to <see langword="false"/>, in which
    /// case nothing beyond the long-standing registration happens: the
    /// <c>repocontext_*</c> tool group, its advertised tools and the
    /// <c>lattice_capabilities</c> report are unchanged. When <see langword="true"/> the
    /// app's embedded manifest is registered with the in-image app source (making the app
    /// installable, not installed), the installable-app MCP tool surface is added, and the
    /// group's always-on read-only tools are contributed to it under the app-local names the
    /// manifest declares, so an installed and enabled app advertises them as
    /// <c>repo-context_{tool}</c> alongside - never instead of - the group tools. The
    /// manifest adopts the package's existing trees, so activation requires operator-approved
    /// ceiling exception scopes for them. The host remains responsible for the app registry
    /// (<c>AddLatticeApps</c>) and for an MCP authorizer that admits the namespaced names.
    /// </param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddRepoContextTools(
        this IServiceCollection services,
        bool enableWrites = false,
        bool workspaceMode = false,
        string? workspaceRoot = null,
        bool registerAsApp = false)
    {
        ArgumentNullException.ThrowIfNull(services);

        // Resolve the git-source configuration once, before the workspace guard is
        // built: a git-sourced repository's staging work tree lives outside the
        // mounted workspace, so the guard must admit the staging root for the
        // reconcile path (repocontext_changed) to reach a staged tree at all. The
        // registry is empty unless the operator opted the feature in, in which case
        // nothing below changes behaviour and the mount remains the only source.
        var gitRegistry = RepoContextGitSourceRegistry.FromEnvironment();

        // Register the workspace guard. A supplied root produces a fail-closed
        // guard that rejects any add-repo path escaping it; an absent root produces
        // a disabled guard that permits any path (the single-repository default).
        // TryAdd means a host (or test harness) that registered its own guard
        // first wins, so the boundary can always be overridden for testing.
        var roots = new List<string>(2);
        if (!string.IsNullOrWhiteSpace(workspaceRoot))
        {
            roots.Add(workspaceRoot);

            // Only widen the boundary when it is actually a boundary: with no
            // workspace root the guard is disabled and permits any path anyway, so
            // adding the staging root there would be dead security configuration.
            if (!gitRegistry.IsEmpty)
            {
                roots.Add(gitRegistry.StagingRoot);
            }
        }

        // Advertisement must match enforcement: neither onboarding tool can honour
        // the workspace boundary its own description promises without a configured
        // root, and both take their path from the wire, so without one neither is
        // offered. The handler re-checks the *effective* DI-resolved guard at
        // invocation, which is what covers a host that registered its own
        // non-enforcing guard here despite passing a root.
        var toolGroup = new RepoContextToolGroup(enableWrites, workspaceMode, workspaceGuarded: roots.Count != 0);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ILatticeApiMcpToolGroup>(toolGroup));

        if (registerAsApp)
        {
            AddRepoContextApp(services, toolGroup);
        }

        services.TryAddSingleton(new RepoContextWorkspaceGuard(roots.ToArray()));

        // The source-strategy seam. The mounted workspace walk is the default and is
        // always registered; the git source is inert unless the operator configured
        // at least one repository, and is gated to the Hub role by the gate itself.
        services.TryAddSingleton(gitRegistry);
        services.TryAddSingleton<IRepoContextGitCredentialProvider>(
            _ => RepoContextEnvironmentGitCredentialProvider.FromEnvironment(gitRegistry));
        services.TryAddSingleton<IRepoContextGitFetcher, LibGit2SharpRepoContextGitFetcher>();
        services.TryAddSingleton<MountedWorkspaceSource>();
        services.TryAddSingleton<GitRemoteSource>();
        services.TryAddSingleton<RepoContextIndexSourceGate>();
        services.TryAddSingleton<IRepoContextSourceScanner, RepoContextCommitSourceScanner>();

        if (!gitRegistry.IsEmpty)
        {
            // A git source is declared in configuration, not registered by a tool
            // call, so something has to arm its refresh loop. Registered only when
            // the feature is on, so a default deployment gains no background service.
            services.AddHostedService<RepoContextGitSourceArmingService>();
        }

        // Wire the bootstrap-time vectorisation seam to the real embed-and-store
        // ingestor (replacing the deferred no-op): a bootstrap run now embeds the
        // files it added or updated and lands their vectors on the reserved vector
        // trees, so the search tool can find them. The ingestor resolves an
        // IEmbeddingProvider only if the host bound one; absent (or unavailable) it
        // fails closed and search degrades to keyword recall.
        services.TryAddSingleton(sp => new RepoContextIndexingPacer(
            sp.GetRequiredService<RepoContextIndexingOptions>(),
            sp.GetService<TimeProvider>() ?? TimeProvider.System,
            sp.GetRequiredService<ILogger<RepoContextIndexingPacer>>(),
            sp.GetService<IWalSaturationSignal>()));
        services.TryAddSingleton<IRepoContextVectorIngestor>(sp =>
            new EmbeddingRepoContextVectorIngestor(
                sp.GetRequiredService<RepoContextVectorWriter>(),
                sp.GetRequiredService<IGrainFactory>(),
                sp.GetRequiredService<Orleans.Serialization.Serializer>(),
                sp.GetRequiredService<ILogger<EmbeddingRepoContextVectorIngestor>>(),
                sp.GetService<IEmbeddingProvider>(),
                sp.GetRequiredService<RepoContextCoverageProbeReporter>(),
                sp.GetRequiredService<RepoContextSymbolWalkReporter>(),
                sp.GetRequiredService<RepoContextIndexingPacer>(),
                sp.GetService<IWalSaturationSignal>(),
                sp.GetService<TimeProvider>() ?? TimeProvider.System,
                sp.GetRequiredService<RepoContextIndexingOptions>().FullWalkInterval));
        services.TryAddSingleton<RepoContextVectorCache>();
        services.TryAddSingleton(sp => new RepoContextVectorPlaneReDeriver(
            sp.GetRequiredService<IGrainFactory>(),
            sp.GetRequiredService<ILogger<RepoContextVectorPlaneReDeriver>>(),
            sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<RepoContextCoverageDigestStore>();

        // Registered explicitly, and it must be: the writer takes this as an OPTIONAL
        // constructor parameter, and the container supplies the default for a
        // parameter it cannot resolve rather than failing. So an unregistered
        // reporter is not a startup error - it is a null, and the instrument then
        // never exists on any host while every test that passes one keeps passing.
        services.TryAddSingleton<RepoContextMemoryMarkerScanReporter>();

        // Same rule again, and for the same reason as its sibling above: the ingestor
        // takes this as an OPTIONAL parameter, so leaving it unregistered would not
        // fail startup - it would leave the ingestor holding a null and the whole
        // instrument absent from every scrape, which reads as "the symbol walk never
        // ran" rather than "the reporter was never wired" (issue #2953).
        services.TryAddSingleton<RepoContextSymbolWalkReporter>();

        // Same rule, and it is load-bearing for two consumers rather than one: the
        // ingestor and the gap scanner both take this as an OPTIONAL parameter, so an
        // unregistered reporter leaves BOTH holding a null and the whole instrument
        // absent from the scrape - which the instrument itself would then be read as
        // reporting "no coverage resolution was ever reached".
        services.TryAddSingleton<RepoContextCoverageProbeReporter>();

        // And once more for the bootstrap pass's coverage VERDICT, which is a
        // different question from the probe outcomes above: the probe counter says
        // whether each arm could resolve coverage, this one says what the pass then
        // concluded about the repository and therefore what cadence the next pass
        // runs at. The bootstrap service takes it as an OPTIONAL parameter, so an
        // unregistered reporter would not fail startup - it would silently drop the
        // one series that distinguishes "the gap scan stood down because the corpus
        // is covered" from "because the pass could not measure it" (issue #3340).
        services.TryAddSingleton<RepoContextCoverageVerdictReporter>();
        services.TryAddSingleton<RepoContextVectorWriter>();
        services.TryAddSingleton<RepoContextEmbeddingGapScanner>();

        // The retrieval plane. The approximate index is the default: it is persisted,
        // so a restart reloads it instead of re-scanning every stored vector, and its
        // query cost is sub-linear in the corpus rather than proportional to it. The
        // brute-force exact scan stays registered either way - it answers while an
        // index is still building, unless a gather over that repository has already
        // stalled, in which case the breaker below withholds it and the response
        // reports keyword.exact_fallback_suppressed rather than implying a scan that
        // is not running (issue #2720) - and it remains the correctness oracle the
        // recall measurements are taken against. A host selects between them with
        // RepoContextIndexingOptions.SemanticRetrieval; whichever answers, the
        // response says which guarantee it carries through its retrieval path.
        services.TryAddSingleton<ExactKnnSemanticIndex>();
        services.TryAddSingleton<RepoContextExactScanBudget>();

        // Constructed rather than resolved by convention because the breaker's
        // half-open probe is timed, and the container's constructor selection does
        // not fill optional parameters - a plain type registration would leave the
        // breaker on the system clock, which is precisely the dependency that made
        // the recovery path untestable before issue #2362.
        services.TryAddSingleton(
            sp => new RepoContextExactScanBreaker(sp.GetRequiredService<TimeProvider>()));

        // Both guards above suppress work, and neither could be verified from a
        // deployed container before this: the budget logged only when it skipped,
        // and the breaker's repeat-skip logged at debug, so an unreached guard and
        // a guard that declined every query produced the same silence (issue
        // #2253). The reporter counts what each one actually did and paces one
        // information-level summary per repository.
        services.TryAddSingleton(
            sp => new RepoContextRetrievalGuardReporter(sp.GetRequiredService<TimeProvider>()));

        // The retrieval latency reporter (issue #2624). Every retrieval tool takes it
        // as a required dependency rather than an optional one, so a host that answers
        // queries without measuring them is not constructible - an unmeasured box
        // cannot masquerade as an idle one.
        services.TryAddSingleton<RepoContextRetrievalLatencyReporter>();

        // Resolved from the environment rather than constructed bare (issue #3284).
        // A TryAddSingleton<RepoContextAnnOptions>() binds the parameterless
        // constructor, which made every value a compile-time constant no operator
        // could move - so the open-slice budget that wedged the plane could only be
        // changed by redeploying the library.
        services.TryAddSingleton(RepoContextAnnOptions.FromEnvironment());
        services.TryAddSingleton<IRepoContextAnnBackingFactory, LatticeRepoContextAnnBackingFactory>();
        services.TryAddSingleton<RepoContextAnnIndexRegistry>();
        services.TryAddSingleton<IRepoContextAnnIndex>(
            sp => sp.GetRequiredService<RepoContextAnnIndexRegistry>());

        // A denied RANGE read returns a clean, successful, EMPTY result rather than
        // throwing, so an approximate-index build whose corpus was refused reached
        // Ready holding nothing and banked a converged empty index - durably
        // indistinguishable from a repository that genuinely had nothing to index.
        // Two full deployment gates on the repocontext-reliability line ended at an
        // empty corpus with no series anywhere able to say whether authorization
        // caused it. The probe classifies the emptiness against the gate and the
        // reporter turns the answer into a metric, because prose that contradicts a
        // metric loses whenever only one of the two is being watched. Both are
        // singletons: the reporter owns a Meter, so a per-activation instance would
        // leak one per repository. See issue #2426.
        services.TryAddSingleton<IRepoContextCorpusGateProbe, LatticeRepoContextCorpusGateProbe>();
        services.TryAddSingleton<RepoContextAnnBuildCorpusReporter>();

        // The corpus reporter above fires only when a build reaches Ready, as the
        // partitioning and sweep reporters fire only at their own terminal moments,
        // so between an armed sweep and a Ready build the plane emitted no series at
        // all. A build consuming nothing and a build that never ran were therefore
        // the same observation - every arm primed to zero - which is precisely the
        // reading the acceptance rig produced and could not interpret. This reporter
        // counts every completed build step, so the total separates them. Singleton
        // for the same reason as the corpus reporter: it owns a Meter, and a
        // per-activation instance would leak one per repository. See issue #2651.
        services.TryAddSingleton<RepoContextAnnBuildSliceReporter>();

        // The build scheduler and its startup sweep. The index build is what makes
        // queries fast, so arming it from a query made the acceleration reachable
        // only from the thing it accelerates: nothing resumed it after a process
        // death, and an idle repository never built at all. The sweep arms a durable
        // reminder-anchored coordinator per (repository, embedding space) with no
        // traffic whatsoever, and the coordinator survives a restart. TryAdd means a
        // host or test harness can substitute the scheduler.
        services.TryAddSingleton(sp => new RepoContextAnnIndexScheduler(
            sp.GetRequiredService<IGrainFactory>(),
            sp.GetRequiredService<RepoContextIndexingOptions>(),
            sp.GetRequiredService<ILogger<RepoContextAnnIndexScheduler>>(),
            sp.GetService<IEmbeddingProvider>()));
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, RepoContextAnnIndexSweepService>());

        // Surface the derived indexing cadence once at startup. The wall-clock knobs
        // are converted to pass counts against the reconcile spacing, so they are a
        // matched set and raising the reconcile interval silently re-denominates the
        // other two - which can switch directory-mtime pruning off with no error and
        // nothing in the log. See issue #2075.
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, RepoContextIndexingCadenceReporter>());

        // Surface what the box is actually about, once the host is up: the canonicalised
        // workspace roots and every registered repository's indexed root. A repository id
        // defaults to the final segment of the path it was registered from, so it LOOKS
        // like it names the tree while guaranteeing nothing, and a stack composed from a
        // git worktree can index that worktree under the base repository's id with every
        // health signal green. See issue #2617. Registered unconditionally: it reads and
        // logs, catches its own failures, and never affects startup.
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, RepoContextIndexedRootReporter>());

        services.TryAddSingleton<IRepoContextSemanticIndex>(sp =>
        {
            var exact = sp.GetRequiredService<ExactKnnSemanticIndex>();
            return sp.GetRequiredService<RepoContextIndexingOptions>().SemanticRetrieval
                == RepoContextSemanticRetrievalMode.Exact
                ? exact
                : new AnnRepoContextSemanticIndex(
                    sp.GetRequiredService<IRepoContextAnnIndex>(),
                    exact,
                    sp.GetRequiredService<RepoContextExactScanBudget>(),
                    sp.GetRequiredService<RepoContextExactScanBreaker>(),
                    sp.GetRequiredService<RepoContextRetrievalGuardReporter>(),
                    sp.GetRequiredService<ILogger<AnnRepoContextSemanticIndex>>(),
                    sp.GetRequiredService<RepoContextRetrievalReadinessState>());
        });

        // The shared vector-plane readiness signal. It is fed at the single seam every
        // query funnels through (the search service, once per call) and read by the
        // host's readiness probe, so a box that cannot serve semantic retrieval stops
        // reporting itself fully ready. TryAdd means a host or test harness can
        // substitute one with a different fault hold-down.
        services.TryAddSingleton(sp =>
            new RepoContextRetrievalReadinessState(sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<RepoContextSearchService>(sp =>
            new RepoContextSearchService(
                sp.GetRequiredService<IGrainFactory>(),
                sp.GetRequiredService<Orleans.Serialization.Serializer>(),
                sp.GetRequiredService<IRepoContextSemanticIndex>(),
                sp.GetRequiredService<RepoContextStore>(),
                sp.GetRequiredService<TimeProvider>(),
                sp.GetRequiredService<ILogger<RepoContextSearchService>>(),
                sp.GetRequiredService<RepoContextRetrievalLatencyReporter>(),
                sp.GetService<IEmbeddingProvider>(),
                sp.GetRequiredService<RepoContextRetrievalReadinessState>()));

        // The warmup driver behind the host's vector-plane readiness probe: it drives a
        // real semantic query so readiness reports demonstrated capability instead of
        // waiting for traffic an orchestrator will not route to a not-ready box. TryAdd
        // means a host or test harness can substitute it.
        services.TryAddSingleton<IRepoContextRetrievalWarmup, RepoContextRetrievalWarmup>();

        services.TryAddSingleton<RepoContextBootstrapService>();
        services.TryAddSingleton(TimeProvider.System);

        // The read-only structural-graph adapter behind the outline / changed / related
        // tools. It is a pure projection over the file, symbol, content, and reverse
        // cross-reference records the reconcilers maintain, and reaches the workspace
        // (for changed) only through the fail-closed RepoContextWorkspaceGuard. TryAdd
        // means a host or test harness can substitute it.
        services.TryAddSingleton<RepoContextGraphService>();

        // The per-session reuse-bookkeeping store behind repocontext_context's reuse
        // economics. It persists, per (repoId, sessionId), exactly what a prior bundle
        // call delivered so a later call never re-charges for it. TryAdd means a host or
        // test harness can substitute it.
        services.TryAddSingleton<RepoContextSessionStore>();

        // The usage-accounting recorder behind repocontext_stats. It records, per answered
        // context call, the exact response tokens spent and a conservative estimate of the
        // whole-file reads replaced, keeps a bounded in-memory window for the read-only stats
        // tool, and emits the same figures as telemetry counters. TryAdd means a host or test
        // harness can substitute it (for example with an in-memory capturing double).
        services.TryAddSingleton<IRepoContextUsageRecorder>(
            sp => new RepoContextUsageRecorder(sp.GetRequiredService<TimeProvider>()));

        // The read-only budgeted context-bundle adapter behind repocontext_context. It
        // composes the search and graph services with the shared token counter to pack a
        // ranked, explained bundle under a hard token ceiling. TryAdd means a host or
        // test harness can substitute it.
        services.TryAddSingleton<RepoContextBundleService>();

        // The symbol-structural reconcile seam: a language-dispatching extractor
        // (only C#/Roslyn is registered today; other languages fall through to no
        // output) and the reconciler that upserts and prunes per-symbol records as
        // files change. TryAdd means a host or test harness can substitute either.
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ILanguageSymbolExtractor, CSharpSymbolExtractor>());
        services.TryAddSingleton<ISymbolExtractor, SymbolExtractorDispatcher>();
        services.TryAddSingleton<RepoContextSymbolReconciler>();

        // The content-projection reconcile seam: projects each text file's bounded
        // body text into the dedicated content tree during the structural reconcile
        // (decoupled from embeddings) so the keyword/degraded search path can rank
        // over file content. TryAdd means a host or test harness can substitute it.
        services.TryAddSingleton<RepoContextContentReconciler>();
        services.TryAddSingleton(RepoContextIndexingOptions.FromEnvironment());

        // The stable replica identity authored onto every agent-memory CRDT write.
        // The base default is the single-cluster local id; the replication companion
        // (EnableRepoContextMultiCluster) registers a cluster-id identity so
        // cross-cluster concurrent memory writes mint distinct dots and both survive
        // the merge. TryAdd means the companion's registration wins when present.
        services.TryAddSingleton<IRepoContextReplicaIdentity, LocalRepoContextReplicaIdentity>();
        services.TryAddSingleton<RepoContextStore>();

        // The shared BPE token counter: constructs its tiktoken tokenizer once from the
        // configured tokenizer profile and is reused by the reconcile path (per-file
        // token counts) and the retrieval surface (token budgets). TryAdd means a host
        // or test harness that registers its own counter first wins.
        services.TryAddSingleton<IRepoContextTokenCounter>(sp =>
            new TiktokenRepoContextTokenCounter(sp.GetRequiredService<RepoContextIndexingOptions>()));

        // The background indexing runner runs each onboarding pass off the request
        // thread, bound to the host lifetime, so a client disconnect never aborts an
        // index. The reminder-anchored job grain is auto-discovered by Orleans from
        // this library assembly; it requires the host to have configured a reminder
        // service (the container host does).
        services.TryAddSingleton<IRepoIndexRunner, RepoIndexRunner>();

        // The ingest instrument family (issue #3151), which the runner accounts every
        // pass against so a stalled ingest is distinguishable from a finished one on
        // /metrics alone. Resolved by the runner's optional constructor parameter.
        services.TryAddSingleton(
            sp => new RepoContextIngestReporter(sp.GetRequiredService<TimeProvider>()));

        // The index reset runs its sweep the same way: off the request thread, bound
        // to the host lifetime, so a caller that drops its connection mid-reset
        // abandons only its wait and the reset still reports its completion through
        // index_status (#2642). It runs under the calling principal, not the run
        // authority below.
        services.TryAddSingleton<RepoIndexResetLauncher>();

        // Resolve the credential every background indexing run assumes. The default
        // resolves none, so a run carries whatever ambient credential the enqueue
        // captured - correct for an in-process host with no access gate. A host that
        // enforces a fail-closed gate (the container) registers its own authority
        // BEFORE this call so its fixed local-agent credential wins, ensuring a
        // reminder-driven resume writes under the same subject as the original pass.
        services.TryAddSingleton<IRepoIndexRunAuthority, NullRepoIndexRunAuthority>();

        // Bind the per-repository TTL policy under the named-options convention
        // (IOptionsMonitor<RepoContextTtlOptions>.Get(repoId)) and validate every
        // instance at first resolve. The memory-writing tools consume these.
        services.AddOptions<RepoContextTtlOptions>();
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<RepoContextTtlOptions>, RepoContextTtlOptionsValidator>());

        // The durable-memory archive. Agent memory is the one plane of this store that
        // does not rebuild from anything, and it cannot be given its own volume (the
        // write-ahead log has one root per provider and every B+ tree grain persists
        // through one storage provider), so the only way to put it beyond the reach of
        // a volume wipe is to copy it out. Registered only when a directory is
        // configured, so a host that does not opt in gains no background work.
        var archiveOptions = RepoContextMemoryArchiveOptions.FromEnvironment();
        services.TryAddSingleton(archiveOptions);
        services.TryAddSingleton(sp => new RepoContextMemoryArchive(
            sp.GetRequiredService<RepoContextMemoryArchiveOptions>()));

        if (archiveOptions.IsEnabled)
        {
            services.TryAddSingleton<RepoContextMemoryRestoreReporter>();
            services.AddHostedService<RepoContextMemoryArchiveService>();
        }

        return services;
    }

    /// <summary>
    /// Registers the opt-in app path: the embedded manifest with the in-image app source,
    /// the installable-app MCP tool surface, and the provider that adapts the registered
    /// group's tools. Performed once however many times the opt-in is repeated, because a
    /// second in-image registration of the same slug would fail the app as a duplicate.
    /// </summary>
    /// <param name="services">The host's service collection.</param>
    /// <param name="candidate">The tool group built by this call, used only when no group was registered earlier.</param>
    private static void AddRepoContextApp(IServiceCollection services, RepoContextToolGroup candidate)
    {
        RepoContextToolGroup? registered = null;
        foreach (var descriptor in services)
        {
            if (descriptor.IsKeyedService)
            {
                continue;
            }

            if (descriptor.ServiceType == typeof(IAppMcpToolProvider)
                && descriptor.ImplementationInstance is RepoContextAppMcpToolProvider)
            {
                return;
            }

            if (registered is null
                && descriptor.ServiceType == typeof(ILatticeApiMcpToolGroup)
                && descriptor.ImplementationInstance is RepoContextToolGroup group)
            {
                registered = group;
            }
        }

        services.AddLatticeApp(
            RepoContextAppManifest.Slug,
            typeof(RepoContextAppManifest).Assembly,
            RepoContextAppManifest.ResourceName);
        services.AddAppMcpTools();
        services.AddSingleton<IAppMcpToolProvider>(new RepoContextAppMcpToolProvider(registered ?? candidate));
    }
}
