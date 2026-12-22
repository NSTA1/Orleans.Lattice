using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans.Hosting;
using Orleans.Lattice.Api.Auth;
using Orleans.Lattice.Api.Mcp;
using Orleans.Lattice.Api.Schema;
using Orleans.Lattice.Api.TreeAdmin;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Membership;
using Orleans.Lattice.Scaling;
using Orleans.Lattice.Schema;

namespace Orleans.Lattice.Api.Mcp.RepoContext.Host;

/// <summary>
/// Assembles the RepoContext MCP container host: a single ASP.NET Core web
/// application whose <b>only application listener is the MCP endpoint</b> (plus
/// HTTP health probes, the Prometheus scrape endpoint, and in the azure profile
/// the scaling scrape). It composes
/// the already-shipped seams - the core silo, the file/Azure WAL, the MCP binding
/// with the repository-context tool module, the embedding provider client, and the
/// membership/auth stack - behind an environment-selected durability profile with
/// on-host-mount persistence, per-tree compaction on the churn trees, distinct
/// liveness/readiness probes, and graceful shutdown that drains the WAL.
/// </summary>
/// <remarks>
/// No gRPC facade and no Explorer UI are referenced or mapped: the container
/// deliberately exposes MCP alone. The scaling signal and its scrape endpoint are
/// wired only in the azure profile.
/// </remarks>
public static class RepoContextHostBuilder
{
    /// <summary>The liveness probe path (process + silo alive).</summary>
    public const string LivenessPath = "/health/live";

    /// <summary>The readiness probe path (silo joined, replay done, stores reachable, MCP serving).</summary>
    public const string ReadinessPath = "/health/ready";

    /// <summary>
    /// The backup probe path: whether the durable agent-memory tree is actually
    /// being captured.
    /// </summary>
    /// <remarks>
    /// Served apart from liveness and readiness on purpose. A failing backup must not
    /// restart the container or pull it out of rotation - that would convert a
    /// durability fault into an availability outage - but it does have to be probeable
    /// by something other than a human reading logs, which is what issue #2640
    /// records was missing.
    /// </remarks>
    public const string BackupPath = "/health/backup";

    /// <summary>
    /// The grain-liveness probe path: whether the local silo's membership is active
    /// and the grain layer answers a trivial call. This is the endpoint the
    /// container's Docker healthcheck targets.
    /// </summary>
    /// <remarks>
    /// Served apart from <see cref="LivenessPath"/> because that probe is always
    /// green - it proves only that the process is up - and apart from
    /// <see cref="ReadinessPath"/> because readiness is a latched one-shot that never
    /// re-checks the silo once it has flipped. Neither can go red for a silo that
    /// reaches readiness and then dies while the process keeps listening, which is
    /// the outage recorded by issue #2666. This probe re-exercises the grain layer on
    /// every call, so it can. It is three-valued (healthy / starting / unhealthy);
    /// see <see cref="RepoContextSiloHealthCheck"/>.
    /// </remarks>
    public const string SiloPath = "/health/silo";

    /// <summary>
    /// The Prometheus scrape path. Serves every instrument published on a
    /// Lattice-owned meter in the process, in the standard text exposition format.
    /// </summary>
    /// <remarks>
    /// The image is distroless, so there is no shell to read a counter from inside
    /// the container; without this endpoint every instrument the host publishes is
    /// unreadable in the one deployment that needs it, which is what issue #2363
    /// records. The path is unauthenticated for the same reason the health probes
    /// are: it is reachable only on the container's own listener, and it carries
    /// aggregate counters rather than repository content.
    /// </remarks>
    public const string MetricsPath = "/metrics";

    /// <summary>The health-check tag identifying the liveness probe.</summary>
    public const string LivenessTag = "live";

    /// <summary>The health-check tag identifying the readiness probe.</summary>
    public const string ReadinessTag = "ready";

    /// <summary>The health-check tag identifying the backup probe.</summary>
    public const string BackupTag = "backup";

    /// <summary>The health-check tag identifying the grain-liveness (silo) probe.</summary>
    public const string SiloTag = "silo";

    /// <summary>
    /// The host's shutdown budget when the deployment declares no container grant:
    /// how long the generic host will wait for every hosted service - the silo, and
    /// with it the WAL commit-log drainer - to stop before it abandons the drain and
    /// exits.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This value is <b>only reachable if the container grants at least this long
    /// between SIGTERM and SIGKILL</b>. Docker's default <c>stop_grace_period</c> is
    /// 10 seconds, which is a ninth of it, so a deployment that leaves the default
    /// in place can never exercise this budget: every teardown is a crash teardown,
    /// the graceful deactivation path never completes, and the documented behaviour
    /// silently does not hold. That is the defect recorded as issue #2389.
    /// </para>
    /// <para>
    /// It is a <b>default</b> rather than the budget itself because the budget is
    /// derived from the grant the deployment declares - see
    /// <see cref="RepoContextShutdownBudget"/>, which also explains why raising a
    /// budget above its grant is strictly worse than leaving it alone. A deployment
    /// that declares nothing gets exactly this value, so nothing moves for a
    /// container that does not opt in.
    /// </para>
    /// <para>
    /// <b>The sample deployment declares more than this, and that is not a drift.</b>
    /// Since issue #3304 <c>samples/RepoContextContainer/docker-compose.yml</c>
    /// declares a 240s grant and so runs on a 180s budget, because its measured
    /// drains did not fit 90s. This default deliberately did not follow it: it
    /// applies to a deployment that declared nothing, which may be running under
    /// Docker's 10s default, and a budget above the real grant arms the overrun
    /// alarm for an instant the process never reaches - silencing the one line that
    /// reports a cut-short drain. The two numbers answer different questions and are
    /// free to differ.
    /// </para>
    /// </remarks>
    public static readonly TimeSpan ShutdownBudget = RepoContextShutdownBudget.DefaultShutdownBudget;

    /// <summary>
    /// Builds the fully-wired <see cref="WebApplication"/> from the ambient
    /// configuration (environment variables). Resolves and validates the durability
    /// profile (failing fast on a missing credential), applies the local schema and
    /// proves the data paths are writable, then wires the silo, MCP surface, health
    /// probes, and graceful shutdown.
    /// </summary>
    /// <param name="args">The process command-line arguments.</param>
    /// <returns>The built, ready-to-run web application.</returns>
    public static WebApplication Build(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);

        var builder = WebApplication.CreateBuilder(args);
        var config = RepoContextHostConfiguration.FromConfiguration(builder.Configuration);
        return Build(builder, config);
    }

    /// <summary>
    /// Wires an already-created <see cref="WebApplicationBuilder"/> for the supplied
    /// <paramref name="config"/>. Exposed so tests can drive the host with an
    /// explicit configuration and a test-server web host without mutating process
    /// environment variables.
    /// </summary>
    /// <param name="builder">The web application builder to wire.</param>
    /// <param name="config">The resolved, validated host configuration.</param>
    /// <returns>The built, ready-to-run web application.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> or <paramref name="config"/> is null.</exception>
    public static WebApplication Build(WebApplicationBuilder builder, RepoContextHostConfiguration config)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(config);

        // Every listener and meter constructed eagerly below is owned here, so a
        // build that throws part-way through, and a host that is built and disposed
        // without ever being started, both release them. Before this they were
        // released only at ApplicationStopped, so either path leaked a live
        // process-wide MeterListener (issue #3792). See
        // RepoContextHostOwnedDisposables.
        var owned = new RepoContextHostOwnedDisposables();
        try
        {
            return Compose(builder, config, owned);
        }
        catch
        {
            owned.Dispose();
            throw;
        }
    }

    private static WebApplication Compose(
        WebApplicationBuilder builder,
        RepoContextHostConfiguration config,
        RepoContextHostOwnedDisposables owned)
    {
        var sqliteAutoVacuum = PrepareDataPaths(config);
        var snapshotSweep = SweepSnapshotStorage(config);

        // Startup admission, sited here on purpose: immediately after the data paths
        // are prepared, because that is the first moment the recorded evidence is
        // reachable, and before any service is registered, so there is exactly one
        // place that decides whether this process accepts work at the ceiling it has
        // been given. Putting it any later would mean refusing after partially
        // building a host; putting it at the call sites that allocate would scatter
        // the decision across every one of them. See RepoContextMemoryAdmission for
        // why the refusal rests only on evidence this deployment recorded about
        // itself, and why it fails open everywhere else (issue #3255).
        var heapHistoryPath = RepoContextMemoryHistory.PathIn(config.DataRoot);

        // Operator-driven retirement of recorded exhaustion evidence (issue #6873),
        // applied before admission so a retired ceiling is never refused on. It is
        // honoured only on an exact match against the recorded ceiling; anything
        // else leaves the evidence, and therefore the refusal, exactly as it was.
        var heapRetirement = RepoContextMemoryAdmission.RetireEvidence(
            RepoContextMemoryHistory.Read(heapHistoryPath),
            Environment.GetEnvironmentVariable(RepoContextMemoryAdmission.RetireEvidenceKey));
        var lastMemory = heapRetirement.Effective;
        var admission = RepoContextMemoryAdmission.Evaluate(
            GC.GetGCMemoryInfo().TotalAvailableMemoryBytes,
            lastMemory,
            Environment.GetEnvironmentVariable(RepoContextMemoryAdmission.OverrideKey),
            heapHistoryPath);

        if (admission.Verdict == RepoContextMemoryVerdict.Refuse)
        {
            // Thrown rather than logged-and-continued, and thrown here rather than
            // reported through readiness: a container that answers 503 for ever is
            // the failure mode being removed, not a gentler version of it. The
            // message names both numbers - granted and recorded - because the
            // failure it replaces named neither. A declined retirement is appended,
            // because no logger exists yet and this is the only place it can be read.
            throw new InvalidOperationException(
                heapRetirement.Outcome == RepoContextMemoryRetirementOutcome.Declined
                    ? admission.Message + " " + heapRetirement.Message
                    : admission.Message);
        }

        // The container's single application listener: the MCP port, bound on all
        // interfaces so it is reachable on the container network.
        builder.WebHost.UseUrls($"http://0.0.0.0:{config.McpPort}");

        // The shutdown budget is derived from the grant the deployment declares, not
        // fixed independently of it: a budget above the container's stop_grace_period
        // is not merely unreachable, it silences the drain-abandoned alarm by arming
        // it for an instant the process never lives to reach. See
        // RepoContextShutdownBudget. The same resolved value feeds the host timeout
        // and the drain signal, so the alarm cannot report against a different
        // ceiling from the one actually enforced.
        var shutdown = RepoContextShutdownBudget.Resolve(builder.Configuration);

        builder.Services.Configure<HostOptions>(options =>
            options.ShutdownTimeout = shutdown.ShutdownBudget);

        builder.Services.AddSingleton(config);
        builder.Services.AddSingleton<RepoContextReadinessState>();

        // The seam the grain-liveness health check exercises: a trivial point-read of
        // the reserved policy tree, which can only complete when silo membership is
        // active and the grain layer answers. Registered as the production probe; the
        // tests substitute a fake to pin all four health states deterministically.
        builder.Services.AddSingleton<IRepoContextSiloProbe, RepoContextSiloProbe>();

        // The resident activation count, read from the gauge Orleans already
        // publishes rather than through a grain call. Both moments it is wanted are
        // the worst moments to make one: a periodic poll would put avoidable load on
        // the silo, and a call at the start of a drain would compete with the very
        // teardown it is measuring.
        var census = new RepoContextActivationCensus();
        owned.Add(census);
        builder.Services.AddSingleton(census);

        // The drain record is carried across the restart on the data mount, because
        // the measurement is taken at a point where the scrape endpoint is closing
        // and nothing is polling it. The next process is the only consumer that
        // reliably exists after a drain.
        var historyPath = RepoContextDrainHistory.PathIn(config.DataRoot);
        var lastDrain = RepoContextDrainHistory.Read(historyPath);

        builder.Services.AddSingleton(sp => new RepoContextDrainSignal(
            sp.GetRequiredService<ILogger<RepoContextDrainSignal>>(),
            shutdown.ShutdownBudget,
            // The production process-exit-code reporter, supplied explicitly because
            // the signal deliberately defaults to reporting nothing: this is the one
            // composition root where assigning the real Environment.ExitCode is
            // correct, and every test host that drives a deliberate overrun would be
            // poisoned by a default that did it everywhere (issue #2401).
            reportExitCode: RepoContextExitCode.SetProcessExitCode,
            residentActivations: census.TrySample,
            recordObservation: observation => RepoContextDrainHistory.TryWrite(historyPath, observation)));

        // The forecast: the budget this process derived, compared with the drain the
        // previous one measured, and then with the drain the live resident set
        // implies. It changes no budget - it cannot, since the budget is bounded from
        // outside by a grant this process cannot see - it removes the property that
        // made the mismatch a surprise, which is that it was only ever observable at
        // the moment it was too late to act on (issue #2598).
        builder.Services.AddSingleton(sp => new RepoContextDrainForecastService(
            sp.GetRequiredService<ILogger<RepoContextDrainForecastService>>(),
            shutdown,
            lastDrain,
            census.TrySample));
        builder.Services.AddHostedService(sp => sp.GetRequiredService<RepoContextDrainForecastService>());

        // Constructed here rather than resolved lazily on the first scrape: the
        // listener starts accumulating from this point, so an instrument that
        // records during startup (index replay, the ANN sweep) is already counted
        // when the first scrape arrives. A lazily-created collector would silently
        // report those as zero, which reads as a measured negative rather than as
        // the absence of measurement it actually is.
        var metricsCollector = new RepoContextMetricsCollector();
        owned.Add(metricsCollector);
        builder.Services.AddSingleton(metricsCollector);

        // Constructed eagerly, for the same reason and immediately after the
        // collector: an observable instrument that nobody resolves is never
        // published, so a lazily-registered singleton here would produce exactly the
        // failure this instrument exists to remove - a measurand that is present in
        // the source, absent from the exposition, and whose silence reads as zero
        // pause (issues #2605 and #2515). Registered after the collector so the
        // listener is already running when the instruments publish.
        var gcMeter = new RepoContextGarbageCollectionMeter();
        owned.Add(gcMeter);
        builder.Services.AddSingleton(gcMeter);

        // The ceiling the collector above is measured against. Constructed eagerly
        // for the same reason as its two neighbours. Without it the subscribed
        // runtime family reports what the process is USING and nothing reports what
        // it may use, so heap-ceiling adherence - the claimed effect of the heap
        // fixes in this epic - stays an inference drawn from outside the container
        // (issues #2543, #2765, #2767).
        var heapCeilingMeter = new RepoContextHeapCeilingMeter();
        owned.Add(heapCeilingMeter);
        builder.Services.AddSingleton(heapCeilingMeter);

        // SQLite grain-storage lock attribution (issue #2431) and the write admission
        // gate that bounds the convoy it attributes (issue #2419). Constructed eagerly
        // for the same reason as its neighbours: its failure counter is pre-minted at
        // zero and its gauges are observable, and none of that reaches the exposition
        // until the meter exists. Registered before UseOrleans so the storage decorator
        // the durability wiring installs records on this instance, and admits through
        // this gate, rather than creating its own on first use.
        var storageWriteGate = new RepoContextGrainStorageWriteGate(
            RepoContextGrainStorageWriteGate.DefaultPermits,
            RepoContextGrainStorageWriteGate.DefaultAcquireTimeout);
        owned.Add(storageWriteGate);
        builder.Services.AddSingleton(storageWriteGate);

        var storageLockMeter = new RepoContextGrainStorageLockMeter(convoy: null, writeGate: storageWriteGate);
        owned.Add(storageLockMeter);
        builder.Services.AddSingleton(storageLockMeter);

        // What that ceiling turned out to cost: the peak commitment reached and the
        // margin actually consumed, remembered at its worst rather than sampled at a
        // moment, and recorded on the data mount so the next process is sized from a
        // measurement instead of from constants fitted on another host (issue #3255,
        // item 3).
        //
        // The meter is constructed eagerly, like its three neighbours above, so its
        // observable instruments are published before the first scrape can arrive.
        // The watch it reads cannot be: it needs a logger, and no logger exists until
        // the container is built. So the meter reads through a reference that the
        // watch's own singleton factory fills in, and until then reports the zero its
        // instrument descriptions already document as "no sample taken yet". The
        // recorded exhaustion ceiling is read from the history directly, so the
        // number an operator needs in order to override a refusal is published even
        // if the watch never starts.
        RepoContextMemoryWatch? memoryWatch = null;
        var memoryWatchMeter = new RepoContextMemoryWatchMeter(
            () => memoryWatch?.Current ?? default,
            () => lastMemory?.ExhaustedAtLimitBytes);
        owned.Add(memoryWatchMeter);
        builder.Services.AddSingleton(memoryWatchMeter);

        builder.Services.AddSingleton(sp =>
        {
            var watch = new RepoContextMemoryWatch(
                sp.GetRequiredService<ILogger<RepoContextMemoryWatch>>(),
                admission,
                lastMemory,
                observation => RepoContextMemoryHistory.TryWrite(heapHistoryPath, observation),
                retirement: heapRetirement);
            memoryWatch = watch;
            return watch;
        });
        builder.Services.AddHostedService(sp => sp.GetRequiredService<RepoContextMemoryWatch>());

        var isAzure = config.Profile == DurabilityProfile.Azure;

        // Resolve the backup settings once, before the silo lambda, so an unusable
        // value fails the host at startup rather than at the first capture an hour
        // later. See RepoContextBackup for why capture refuses to run against the
        // default in-cluster sink.
        var backupSettings = RepoContextBackup.Resolve(builder.Configuration);

        builder.Host.UseOrleans(silo =>
        {
            silo.ConfigureDurability(config);

            // Opt the per-symbol structural tree in to self-describing schema-version
            // envelopes (Phase-1 stamping: one schema family, target version 1, no
            // upcasters yet). Registration is transparent to every other tree - the
            // envelope-stripping decoder passes an un-stamped value through verbatim
            // and the stamping interceptor is a no-op for an unversioned tree - so
            // only the symbol tree, opted in during warmup, ever carries an envelope.
            // The value it buys: a later change to the symbol record shape ships as a
            // new target version with an upcaster rather than a breaking reinterpret
            // of stored bytes. RepoContext reads and writes symbol values as opaque
            // whole values (client-side read-merge-write), so this is the simple
            // whole-value envelope case with no CRDT-delta upcasting involved.
            silo.AddLatticeSchemaVersioning();

            // Reap re-embed / prune tombstones on the churn trees in every profile.
            silo.ConfigureRepoContextCompaction();

            // Arm the advisory WAL byte-pressure policy on every repo-context tree.
            // The library leaves it off because it cannot know the volume the WAL
            // lives on; this container can. Without it every tree reported
            // wal_gc_backlog_bytes_unavailable{reason="policy_disabled"} and
            // reclaimed exactly zero bytes. See RepoContextWalRetention.
            silo.ConfigureRepoContextWalRetention(builder.Configuration);

            // Split the WAL materialiser pin state across buckets so an advancing
            // retention floor rewrites a fraction of the pin blob instead of all of
            // it. Global (not per-tree) by design - see RepoContextPinBucketing.
            silo.ConfigureRepoContextPinBucketing(builder.Configuration);

            // Bound how long one pin shard may shed steady-state pin reports
            // CONTINUOUSLY before one is forced through. The shed path is the only
            // one carrying an advancing CheckpointOffset, so an unbounded shed
            // freezes the WAL GC durable offset floor and retention grows without
            // bound (issue #3310, measured on this deployment's own vector-index
            // tree). Forcing cannot overstate durability - the leaf clamps the
            // reported offset to min(checkpoint, covered) before it is written - so
            // this bounds WHEN a true value is published, never WHAT is published,
            // and is not the issue #3300 failure in disguise. See
            // RepoContextPinShedCeiling.
            silo.ConfigureRepoContextPinShedCeiling(builder.Configuration);

            // Bound the per-shard fan-out of a batch write. The library ships this
            // unbounded so no existing caller regresses on upgrade (#3386), which is
            // right for a library and wrong here: this deployment issues wide batch
            // writes against demonstrably saturated trees, and an unbounded fan-out
            // turns that saturation into an indefinitely-held call rather than a
            // refusal the caller can see. The refusal rolls nothing back - a batch
            // write is not atomic across shards, so committed branches stay
            // committed and the durable outcome is identical; only WHEN the caller
            // learns changes. See RepoContextFanOutBudget.
            silo.ConfigureRepoContextFanOutBudget(builder.Configuration);

            // Let a constrained deployment pin the per-silo concurrent leaf WAL
            // replay ceiling instead of inheriting Environment.ProcessorCount,
            // which reports whatever DOTNET_PROCESSOR_COUNT says rather than the
            // container's CPU quota. Inert unless the variable is set - see
            // RepoContextReplayConcurrency.
            silo.ConfigureRepoContextReplayConcurrency(builder.Configuration);

            // Raise the named-lock lease ceiling above the library's five-minute
            // maximum. Backlog claims are held across a full build-and-test cycle,
            // which routinely exceeds it - see RepoContextClaimLeases.
            silo.ConfigureRepoContextClaimLeases(builder.Configuration);

            // Membership resolves the ambient credential into a subject; Auth
            // installs the default-deny gate with the bootstrap administrator that
            // seeds the local agent's grant.
            silo.AddLatticeMembership();
            silo.AddLatticeAuth(options =>
            {
                options.DefaultEffect = LatticeEffect.Deny;
                options.BootstrapAdministrators.Add(LocalTrustedAgent.BootstrapAdministrator);
            });
            silo.Services.AddSingleton<ILatticeCredentialAuthenticator, LocalTrustedAuthenticator>();
            silo.AddLatticeAuthApi();

            // The tree-administration control facade, which the MCP treeadmin tool
            // group adapts over. It is what makes the whole-tree operator verbs -
            // notably the orphaned-leaf audit, the named remedy for a tree whose WAL
            // trim floor is pinned by a descent-unreachable leaf - reachable on this
            // box at all: the container publishes only the MCP listener, so a verb
            // with no MCP tool has no invocation path here (issue 3287).
            //
            // The facade composes the schema control facade by delegation, which in
            // turn requires the schema enforcement layer, so all three are registered
            // in that order. Enforcement is inert on this box: it authors no policy,
            // and its write interceptor passes every value through verbatim for a
            // tree that has none, so no repo-context write path changes.
            silo.AddLatticeSchemaEnforcement();
            silo.AddLatticeSchemaApi();
            silo.AddLatticeTreeAdminApi();

            // Capture the durable agent-memory tree into an external blob sink so a
            // gesture that destroys the primary store does not destroy its only
            // copy. Registered after AddLattice (ConfigureDurability, above), which
            // AddLatticeBackup requires. Inert unless an external sink is
            // configured - see RepoContextBackup.
            silo.ConfigureRepoContextBackup(backupSettings);

            // Scaling signal is azure-only; never wired in the local topology.
            if (isAzure)
            {
                silo.AddLatticeScalingSignal();
            }
        });

        // Configure our log filters AFTER UseOrleans, deliberately. Filter rules
        // are evaluated by longest matching category prefix and, among equals, the
        // LAST rule registered wins - so a rule Orleans registers for one of its
        // own categories during UseOrleans silently overrides an identical rule we
        // added earlier. That is not hypothetical: with this call sited before
        // UseOrleans the Orleans.Runtime.CallbackData filter took effect while the
        // Orleans.Messaging one did not, which is a confusing half-working state to
        // debug. Registering last makes our intent win regardless of what the
        // framework configures for itself.
        ConfigureContainerLogging(builder.Logging);

        // The local-trusted credential bridge must be registered BEFORE AddLatticeMcp
        // so its TryAdd-registered HttpContext bridge is skipped and ours wins.
        builder.Services.AddSingleton<ILatticeApiMcpCredentialBridge, LocalTrustedCredentialBridge>();

        // The box is a single trusted local agent, so writes are enabled. Run the
        // streamable-HTTP transport STATELESS: this host exposes a fixed
        // repocontext_* tool set to one local agent (RequireAuthorization is off and
        // an AllowAll authorizer is wired below), so it needs none of the
        // permission-scoped per-session tool collections that stateful mode exists to
        // serve. Stateless makes every request self-contained, so restarting or
        // recreating the container no longer expires the client's in-memory session
        // and 404s every subsequent tool call until the client reconnects.
        builder.Services.AddLatticeMcp(options =>
        {
            options.RequireAuthorization = false;
            options.Stateless = true;

            // The listener binds every interface with authentication off, so a
            // browser page on a rebound hostname must not be able to drive the
            // write-enabled tools. Non-browser agents send no Origin and are
            // unaffected; a page served from the local machine stays allowed.
            options.RequireAllowedOrigin = true;
        });

        // Opt in past the default-deny coarse MCP gate. The container stamps every
        // request as the trusted local agent through LocalTrustedCredentialBridge,
        // and the per-tree access gate plus the seeded local-agent grant remain the
        // real, fail-closed enforcement seam - so the coarse transport gate adds no
        // value here and would otherwise hide the entire repocontext_* surface.
        builder.Services.AddSingleton<ILatticeApiMcpAuthorizer, AllowAllMcpAuthorizer>();

        // The background indexing runner must write as the trusted local agent for
        // BOTH a request-initiated pass and a reminder-driven resume. Register this
        // authority BEFORE AddRepoContextTools so its TryAdd-registered null default
        // is skipped and the runner stamps the local-agent credential on every run;
        // otherwise a resume after restart would write as anonymous and the
        // default-deny access gate would deny its structural writes.
        builder.Services.AddSingleton<IRepoIndexRunAuthority, LocalTrustedRunAuthority>();

        // Enforce the workspace boundary: repositories added at runtime through
        // repocontext_add_repo must resolve under the mounted read-only workspace
        // root. Passing the root turns on workspace mode, which swaps the
        // single-repo bootstrap tool for the dynamic add_repo/list_repos/remove_repo
        // surface and installs the fail-closed path guard.
        builder.Services.AddRepoContextTools(
            enableWrites: true,
            workspaceMode: true,
            workspaceRoot: config.WorkspaceRoot);

        // The tree-administration tool group, so the whole-tree operator verbs are
        // reachable over the container's single MCP listener. The tree-lifecycle
        // opt-in is ON and the schema-control opt-in is OFF, and both halves of
        // that are deliberate.
        //
        // Lifecycle ON: the local agent's seeded grant (RepoContextGrant.Operations)
        // now carries BOTH capabilities the orphaned-leaf REPAIR is gated on, so it
        // is advertised AND invocable rather than advertised and then refused. The
        // repair crosses two independent gates: the facade enforces TreeLifecycle in
        // TreeAdminAccessAuthorizer.AuthorizeTreeLifecycleAsync, and the call then
        // reaches LatticeGrain.DriveOrphanedLeafPassAsync, which enforces a second
        // whole-tree gate on Admin because the non-dry-run pass removes leaves. The
        // order matters and is the one #3289 set out: widen the grant first, then
        // set this flag. An orphan holds a WAL materialiser pin that never advances
        // and the trim floor is the minimum over all pins, so leaving the repair
        // unreachable leaves the WAL pinned open.
        //
        // Note what this flag actually buys: it contributes the mutating
        // tree-lifecycle verbs as a whole - create / delete / purge / restore /
        // reshard / resize / snapshot / WAL move / view and tag-index maintenance -
        // not the repair alone. That whole surface is accepted here because this is
        // a single-user local box with one trusted caller, and because the facade's
        // own fail-closed gate re-authorizes every verb per tree and ThrowIfReserved
        // still refuses the _lattice_ namespace. It would not be an acceptable trade
        // on a shared deployment.
        //
        // Schema control stays OFF: the seeded grant carries no SchemaAdmin, so
        // every tool that flag would contribute could only ever be refused, and
        // advertising a call that can only be denied is worse than not advertising
        // it.
        builder.Services.AddTreeAdminTools(enableLifecycle: true);

        // The default embedding provider points at the separate embedding companion
        // container, preserving the MCP-only single-listener surface.
        builder.Services.AddOnyxEmbeddingProvider(options =>
        {
            options.BaseAddress = config.EmbeddingEndpoint;
            options.ModelName = config.EmbeddingModel;
            options.Dimension = config.EmbeddingDimension;
        });

        // Warmup + graceful-drain coordinator (flips readiness).
        builder.Services.AddHostedService<RepoContextStartupService>();

        // State the configuration this process actually resolved, once, at startup. The
        // deployment's real settings arrive from the per-host .env and any machine-local
        // compose override, so reading the repository does not tell you what the container runs - and the only reason
        // that divergence was ever noticed is that one subsystem already reports its own
        // resolved cadence. This generalises that to every supplied variable plus the
        // runtime facts (ProcessorCount) that are not variables at all. Observability
        // only; it validates nothing. See issue #2294, and #2075 for the precedent.
        builder.Services.AddHostedService<RepoContextEffectiveConfigurationReporter>();

        // SQLite space reclaim: reports the startup auto_vacuum outcome and, in the
        // default incremental mode, returns freed pages to the filesystem in small
        // paced batches so deletes stop growing the file without a commit-time cost.
        if (sqliteAutoVacuum is not null)
        {
            builder.Services.AddSingleton(sqliteAutoVacuum);
            builder.Services.AddSingleton(snapshotSweep);
            builder.Services.AddHostedService<SqliteAutoVacuumService>();
        }

        // Vector-plane warmup driver: issues the first semantic query itself so the
        // retrieval readiness component reports demonstrated capability instead of
        // waiting for traffic an orchestrator will not route to a not-ready box.
        builder.Services.AddHostedService<RepoContextRetrievalWarmupService>();

        // Backup cadence for the durable agent-memory tree: one full baseline at
        // startup, then incrementals on the configured interval. The status is a
        // singleton whether or not backup is enabled, so the health surface can
        // always state positively what is (or is not) being captured rather than
        // saying nothing when nothing is wired.
        builder.Services.AddSingleton(backupSettings);
        var backupStatus = new RepoContextBackupStatus(backupSettings.Enabled, RepoContextHostTrees.Memory);
        builder.Services.AddSingleton(backupStatus);

        // Constructed eagerly, for the same reason as the GC meter above: an
        // observable instrument that nobody resolves is never published, so a lazily
        // registered singleton would leave these series absent from /metrics
        // entirely. The existing orleans_lattice_backup_* family does reach the
        // exposition, but it reports a zero-entry capture as success and cannot
        // distinguish "never succeeded" from "failing after an earlier success",
        // which is the gap issue #2640 records. Constructed unconditionally, and not
        // under the Enabled guard below, so the disabled deployment reports state 0
        // as a value rather than reporting nothing.
        var backupMeter = new RepoContextBackupMeter(backupStatus);
        owned.Add(backupMeter);
        builder.Services.AddSingleton(backupMeter);

        // The status is registered unconditionally and the service is not, and the
        // asymmetry is deliberate rather than an oversight. The status is what lets
        // the health surface say "backup is DISABLED" positively instead of falling
        // silent, so it must exist in exactly the deployment that has no backup. The
        // service depends on ILatticeBackupScheduler, which only exists once
        // AddLatticeBackup has run - and that only happens when an external sink is
        // configured. Registering the service unconditionally therefore fails the
        // whole host at startup ("Unable to resolve service for type
        // ILatticeBackupScheduler") in the DEFAULT configuration, where no sink is
        // set. That is the failure mode this guard exists to prevent, and it is
        // covered by RepoContextHostBuilderTests: a host that cannot boot without a
        // backup sink would make an optional durability feature mandatory.
        if (backupSettings.Enabled)
        {
            builder.Services.AddHostedService<RepoContextBackupService>();
        }

        var healthChecks = builder.Services.AddHealthChecks();
        healthChecks.AddCheck<RepoContextLivenessHealthCheck>(
            RepoContextLivenessHealthCheck.Name,
            tags: new[] { LivenessTag });
        healthChecks.AddCheck<RepoContextReadinessHealthCheck>(
            RepoContextReadinessHealthCheck.Name,
            tags: new[] { ReadinessTag });

        // The vector-plane component of readiness. Tagged 'ready' so /health/ready is
        // the conjunction of lifecycle phase and retrieval capability: a box that
        // cannot serve a semantic query does not report ready. Liveness is untagged by
        // it on purpose - a replaying box is alive and must not be restarted.
        healthChecks.AddCheck<RepoContextRetrievalReadinessHealthCheck>(
            RepoContextRetrievalReadinessHealthCheck.Name,
            tags: new[] { ReadinessTag });

        // The backup component, on its own tag. Registered unconditionally, exactly
        // as the status it reads is: the deployment with no sink is the one whose
        // probe most needs to answer, and a component that only exists when backup is
        // enabled would fall silent in the case where nothing is protected at all.
        // Deliberately carries neither LivenessTag nor ReadinessTag - see
        // RepoContextBackupHealthCheck for why a failing backup must not restart the
        // container or stop traffic to it.
        healthChecks.AddCheck<RepoContextBackupHealthCheck>(
            RepoContextBackupHealthCheck.Name,
            tags: new[] { BackupTag });

        // The grain-liveness check on its own tag. Deliberately carries neither
        // LivenessTag nor ReadinessTag: it must NOT restart a replaying box (that is
        // liveness) and it is not part of the readiness conjunction. It exists to be
        // the one probe that re-checks the silo on every call, so the container's
        // Docker healthcheck can go red for a silo that died after reaching
        // readiness - the outage of issue #2666. Registered through a factory rather
        // than AddCheck<T> so its drain-grace window tracks the SAME resolved
        // stop_grace_period grant the shutdown budget above is derived from: a drain
        // that outlives the grant can only be a hung self-initiated shutdown, and the
        // check reports it Unhealthy instead of green-forever. Passing the resolved
        // grant here (not the compile-time default) keeps the two visibly one value.
        healthChecks.Add(new HealthCheckRegistration(
            RepoContextSiloHealthCheck.Name,
            sp => new RepoContextSiloHealthCheck(
                sp.GetRequiredService<IRepoContextSiloProbe>(),
                sp.GetRequiredService<RepoContextReadinessState>(),
                shutdown.StopGracePeriod,
                TimeProvider.System),
            failureStatus: null,
            tags: new[] { SiloTag }));
        if (isAzure)
        {
            healthChecks.AddLatticeScalingHealthCheck(tags: new[] { ReadinessTag });
        }

        // The container's own health verdict, put onto the existing /metrics scrape.
        // See RepoContextHealthPublication for why detection was never the defect on
        // issue #2868 and the verdict reaching no consumer was.
        builder.Services.AddRepoContextHealthPublication();

        // A factory registration, not an instance one: see the resolution below.
        builder.Services.AddSingleton(_ => owned);

        var app = builder.Build();

        // Resolved at once so the container tracks the owner and disposes it with the
        // application. Registered through a factory because the container never
        // disposes an instance registration it did not create - which is exactly how
        // the listeners it owns used to outlive a host that was never started.
        _ = app.Services.GetRequiredService<RepoContextHostOwnedDisposables>();

        // The collector was built before any logger existed, so it could not be given
        // one then. Attached here, as early as the container allows: a ceiling it
        // reached in the meantime was captured with its timestamp at the instant it
        // happened and is written now, so the record still states when the exposition
        // stopped being complete rather than when logging became possible (issue #2519).
        metricsCollector.AttachLogger(app.Services.GetRequiredService<ILogger<RepoContextMetricsCollector>>());

        app.MapLatticeMcp();
        app.MapHealthChecks(LivenessPath, new HealthCheckOptions
        {
            Predicate = registration => registration.Tags.Contains(LivenessTag),
        });
        // The readiness endpoint. Mapped through a shared factory with a response
        // writer that names WHICH component of the readiness conjunction is not ready.
        // Before this the mapping carried a bare predicate, so the framework default
        // wrote the aggregate status word alone and every component description - each
        // one computed on every probe - was discarded at the HTTP boundary. A 503 then
        // could not distinguish a replaying lifecycle from a degraded vector plane.
        // The status-code mapping is left at the framework default deliberately: the
        // code is what an orchestrator routes on, and this adds detail without moving
        // the verdict. See RepoContextComponentHealthResponse (issue #2962).
        app.MapHealthChecks(ReadinessPath, RepoContextReadinessHealthEndpoint.CreateOptions(ReadinessTag));

        // The backup endpoint, mapped through the same shared writer for the same
        // reason (issue #2980). The backup check renders which tree is in scope, what
        // the sink holds, and the last failure text, and a bare predicate here threw
        // all of it away on every probe - measured off the wire as a 503 whose entire
        // body was the word "Unhealthy". This endpoint carries neither the liveness
        // nor the readiness tag, deliberately: a failing backup must not restart the
        // container or pull it from rotation, because that converts a durability
        // fault into an availability outage. Only the body changes here.
        app.MapHealthChecks(BackupPath, RepoContextBackupHealthEndpoint.CreateOptions(BackupTag));

        // The grain-liveness endpoint the container's --healthcheck self-probe hits.
        // Degraded (silo still starting) and Unhealthy both map to 503 so a plain
        // curl-style success check treats either as failure; the three-way verdict is
        // carried in the response BODY, which the self-probe classifies and echoes
        // into the Docker health log for an operator. The options are built by a
        // shared factory so this mapping and the tests that exercise it cannot drift.
        app.MapHealthChecks(SiloPath, RepoContextSiloHealthEndpoint.CreateOptions(SiloTag));

        // Stream the exposition straight to the response body rather than handing
        // Results.Text a materialised string (issue #3136). Render() ends in
        // StringBuilder.ToString(), which needs one contiguous ~8.3 MB allocation for
        // this container's 4.15 MB exposition; on a fragmented heap near its ceiling
        // that fails, and seventeen scrapes died there with OutOfMemoryException. The
        // metrics are exactly what an operator needs at that moment, so the scrape must
        // not be the thing that cannot allocate. WriteToAsync holds only a small
        // reusable buffer, so its cost does not scale with the exposition.
        app.MapGet(MetricsPath, async (
            RepoContextMetricsCollector collector, HttpContext context, CancellationToken cancellationToken) =>
        {
            context.Response.ContentType = RepoContextPrometheusExposition.ContentType;
            await collector.WriteToAsync(context.Response.Body, cancellationToken).ConfigureAwait(false);
        });

        // The derivation, stated once at startup. Without it the relationship between
        // the budget the host enforces and the grant it was derived from is only
        // recoverable by reading two files, one of which is not in the image. The
        // declared/defaulted distinction is carried because a stale declaration is
        // undetectable at run time, so a reader has to be able to see which of the
        // two the process believed.
        if (shutdown.GrantWasDeclared)
        {
            app.Logger.LogInformation(
                "RepoContext shutdown budget {ShutdownBudgetSeconds:F0}s, derived from the declared container "
                + "stop_grace_period of {StopGracePeriodSeconds:F0}s ({Key}). The remainder is reserve for the "
                + "host to unwind and report a cut-short drain before SIGKILL. This value is the deployment's "
                + "DECLARATION of the grant: if it disagrees with the container's real stop_grace_period the "
                + "budget is derived from a stale figure, and that cannot be detected from inside the process.",
                shutdown.ShutdownBudget.TotalSeconds,
                shutdown.StopGracePeriod.TotalSeconds,
                RepoContextShutdownBudget.StopGracePeriodKey);
        }
        else
        {
            app.Logger.LogInformation(
                "RepoContext shutdown budget {ShutdownBudgetSeconds:F0}s, derived from an assumed container "
                + "stop_grace_period of {StopGracePeriodSeconds:F0}s because {Key} is unset. Docker's own "
                + "default grace period is 10s, which would kill this drain long before the budget expires "
                + "and without emitting the drain-abandoned line; declare the grant beside stop_grace_period "
                + "so the budget is derived from what the deployment actually grants.",
                shutdown.ShutdownBudget.TotalSeconds,
                shutdown.StopGracePeriod.TotalSeconds,
                RepoContextShutdownBudget.StopGracePeriodKey);
        }

        // Dispose is idempotent, so registering it here is safe alongside the
        // disposal the host-owned set performs when the application is disposed.
        // Kept so a started host releases its listener at stop, not only at disposal.
        app.Lifetime.ApplicationStopped.Register(metricsCollector.Dispose);

        // Resolved eagerly, for the same reason the GC and backup meters are
        // constructed eagerly: an observable instrument that nobody resolves is never
        // published, so a lazily registered singleton would leave the health series
        // absent from /metrics - which is precisely the absence this meter exists to
        // remove. Resolving through the container rather than constructing here keeps
        // disposal with the provider that owns it.
        _ = app.Services.GetRequiredService<RepoContextHealthMeter>();

        // Disposed after the drain rather than during it: the drain signal samples
        // residency when an overrun latches, and a census torn down first would turn
        // the count of stranded activations into "unknown" in the one line that
        // needs it.
        app.Lifetime.ApplicationStopped.Register(
            app.Services.GetRequiredService<RepoContextActivationCensus>().Dispose);

        // The observable drain-complete signal. Registered here rather than as a
        // hosted service so its ApplicationStopped callback is not itself one of the
        // services being waited on: it must be able to report the duration of a stop
        // sequence it is not part of.
        app.Services
            .GetRequiredService<RepoContextDrainSignal>()
            .Bind(app.Lifetime);

        if (isAzure)
        {
            app.MapLatticeScalingSignal();
        }

        return app;
    }

    /// <summary>
    /// Quietens the framework and runtime log categories that would otherwise
    /// dominate the container's log stream, so the operator sees signal (indexing
    /// lifecycle, warnings, and errors) rather than a line per HTTP request, per
    /// outbound embedder call, or per slow grain turn. Our own
    /// <c>Orleans.Lattice.*</c> categories keep their default Information level, so
    /// the walk, plan, and vectorisation progress lines are untouched; the one
    /// exception is the WAL GC scheduler's per-sweep floor-holder classification,
    /// a diagnostic with its own child category.
    /// </summary>
    /// <param name="logging">The host's logging builder.</param>
    internal static void ConfigureContainerLogging(ILoggingBuilder logging)
    {
        // Timestamp every console line (UTC, millisecond precision) so each tool
        // call and each indexing-activity line carries a wall-clock reference in
        // `docker logs`. The Simple console formatter is registered through
        // TryAddEnumerable, so this configures the console provider the host
        // already adds rather than attaching a second, duplicate sink.
        logging.AddSimpleConsole(options =>
        {
            options.TimestampFormat = "yyyy-MM-ddTHH:mm:ss.fffZ ";
            options.UseUtcTimestamp = true;
        });

        // Orleans warns when a grain turn runs longer than its turn-length
        // threshold. Under CPU-bound embedding load the WAL commit turns routinely
        // cross one second; that is expected back-pressure here, not a fault, so it
        // is pure noise. Keep genuine scheduler errors.
        logging.AddFilter("Orleans.Runtime.Scheduler", LogLevel.Error);

        // ASP.NET Core logs "Request starting/finished" and "Executing endpoint"
        // for every call, including the frequent Docker health probes. Keep
        // warnings and above.
        logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);

        // The health-check middleware logs each probe evaluation; keep warnings+.
        logging.AddFilter("Microsoft.Extensions.Diagnostics.HealthChecks", LogLevel.Warning);

        // The MCP server logs a pair of lines per tool call, which the repeated
        // index-status poll turns into a wall of noise. Our handlers still log the
        // meaningful lifecycle lines under their own categories.
        logging.AddFilter("ModelContextProtocol", LogLevel.Warning);

        // IHttpClientFactory's default logging emits ~4 Information lines
        // ("Start/End processing HTTP request", "Sending HTTP request",
        // "Received HTTP response") for every outbound call. The only outbound
        // client here is the Onyx embedder client, which the near-continuous
        // reconcile drives on almost every tick, so this dominates the log stream
        // at the source (over and above the size cap). Keep warnings and above; a
        // failed embed still surfaces through our own provider category.
        logging.AddFilter("System.Net.Http.HttpClient", LogLevel.Warning);

        // Orleans warns per dropped message and per late callback. During the
        // cold-start replay window the vector trees are legitimately slower than
        // the 30s response deadline, so every probe against them expires and each
        // expiry logs twice - once as "Response did not arrive on time"
        // (CallbackData) and once as "Dropping expired message" (Messaging). On a
        // real volume that was 1,216 lines in fifteen minutes, 776 of them merely
        // dropped STATUS RESPONSES (diagnostic probes about an already-late call,
        // not lost work), which is enough to bury the handful of genuine faults
        // mixed in among them.
        //
        // This is self-clearing back-pressure, not a fault: the replay converges
        // and the callers retry. The condition stays observable through the
        // over-budget replay counter, through our own RepoIndexRunner category,
        // and through Error-level Orleans messaging problems, which these filters
        // keep. Raise them back to Warning when diagnosing a hang that does NOT
        // clear on its own.
        //
        // If you do raise them: those lines are a CENSORED channel, and the
        // "NonReentrancyQueueSize=" clause they carry must not be used to decide
        // whether anything is queueing. Orleans emits the line only for a request
        // already approaching the 30s deadline, and the clause describes that
        // request's own wait, so a grain type whose calls queue deeply but which
        // does not itself trip the timeout contributes NO rows at all. On gate
        // run 2 the grain type with the deepest queues in this container
        // contributed 0 of 154 samples, and two independent extractions from
        // those samples agreed exactly - and wrongly - that queueing was
        // refuted. Agreement between two extractions applying the same selection
        // predicate validates the arithmetic, not the sampling frame. For queue
        // depth, read the orleans.lattice.grain.call.outstanding_depth histogram
        // (enabled in DurabilitySelector via AddLatticeGrainCallObservation),
        // which records at dispatch on every call and needs no timeout to exist.
        logging.AddFilter("Orleans.Runtime.CallbackData", LogLevel.Error);
        logging.AddFilter("Orleans.Messaging", LogLevel.Error);

        // The runtime's companion to the above: while a request is outstanding past
        // its deadline, Orleans polls the target activation and logs the reply at
        // INFORMATION as "Received status update for pending request", one line per
        // poll carrying a full activation and task-scheduler dump. It is a
        // diagnostic about an already-reported slow call, so it adds no fact the
        // callback and messaging lines did not, and it ran to 502 lines in ten
        // minutes on a real cold start. Keep warnings and above.
        logging.AddFilter("Orleans.Runtime.InsideRuntimeClient", LogLevel.Warning);

        // Orleans 10 runs grain placement through a Polly resilience pipeline
        // ("Orleans.Placement"), and Polly.Extensions logs every successful run at
        // INFORMATION: an "Execution attempt" line (Handled=False, Attempt=0) and a
        // "Resilience pipeline executed" line for each grain-locator cache miss. On
        // the local container that was 1,682 placements in 30 minutes, about 80% of
        // all log lines, every one a first-try success. Polly reports a retried
        // attempt at Warning and an exhausted one at Error, so this keeps every real
        // placement retry and failure.
        logging.AddFilter("Polly", LogLevel.Warning);

        // The WAL GC scheduler writes one "classified floor-holding pin" line per
        // sampled floor holder (up to eight per tree) on every sweep of a tree whose
        // WAL floor is held - the normal state of a tree that is being written - so
        // on a healthy container it is a steady stream that names no fault. It has
        // its own child category for exactly this. The scheduler's other
        // Information lines (repair episodes, unblocked trees, retired orphan pins)
        // and every warning are untouched.
        logging.AddFilter("Orleans.Lattice.LatticeWalGcScheduler.FloorHolderClassification", LogLevel.Warning);

        // The dormant floor-holder repair arm writes one "driving N dormant
        // floor-holding pins" line per sweep and one "drove leaf ... graded it on
        // the offset axis" line per leaf, each carrying a long fixed explanation.
        // Repair episodes recur indefinitely on a healthy container, so on the
        // local container these were about 36% of all log text in a 30-minute
        // steady-state window. The episode
        // start and end lines, which stay on the scheduler's own category, report
        // the same work: when it began, how long it took and how many consumers
        // it drove.
        logging.AddFilter("Orleans.Lattice.LatticeWalGcScheduler.FloorHolderRepair", LogLevel.Warning);
    }

    /// <summary>
    /// Proves the durable data paths are on a writable host mount before the silo
    /// starts, and applies the SQLite schema when a SQLite-backed store is selected.
    /// Fails fast (throws) on a missing or unwritable data path.
    /// </summary>
    /// <param name="config">The resolved host configuration.</param>
    /// <exception cref="ArgumentNullException"><paramref name="config"/> is null.</exception>
    /// <exception cref="InvalidOperationException">A required data path is missing or unwritable.</exception>
    /// <returns>The SQLite <c>auto_vacuum</c> outcome, or <see langword="null"/> when no store uses SQLite.</returns>
    public static SqliteAutoVacuumOutcome? PrepareDataPaths(RepoContextHostConfiguration config)
    {
        ArgumentNullException.ThrowIfNull(config);

        if (config.UsesFileWal)
        {
            DataPathGuard.EnsureDirectoryWritable(config.WalDirectory, "WAL");
        }

        return config.UsesSqlite
            ? new SqliteSchemaInitializer(config.SqlitePath, autoVacuum: config.SqliteAutoVacuum).Initialize()
            : null;
    }

    /// <summary>
    /// Runs the opt-in sweep of stranded leaf snapshot storage
    /// (<see cref="RepoContextHostConfiguration.SqliteSnapshotSweep"/>) over the SQLite
    /// grain store, before the silo starts and so while nothing else has the database
    /// open. See <see cref="SqliteSnapshotOrphanSweep"/>.
    /// </summary>
    /// <param name="config">The resolved host configuration.</param>
    /// <exception cref="ArgumentNullException"><paramref name="config"/> is null.</exception>
    /// <returns>
    /// What the sweep found and removed; <see cref="SqliteSnapshotSweepOutcome.NotRun"/> when it is
    /// off or grain state is not stored in SQLite.
    /// </returns>
    public static SqliteSnapshotSweepOutcome SweepSnapshotStorage(RepoContextHostConfiguration config)
    {
        ArgumentNullException.ThrowIfNull(config);

        return config.GrainStorage == RelationalStore.Sqlite
            ? SqliteSnapshotOrphanSweep.Run(config.SqlitePath, config.SqliteSnapshotSweep)
            : SqliteSnapshotSweepOutcome.NotRun;
    }
}
