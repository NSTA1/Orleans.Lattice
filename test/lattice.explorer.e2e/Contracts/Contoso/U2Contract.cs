using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// A schema owner's week (U2, #5384), established as sam. Produces <c>factory-orders</c>
/// remediated (every negative total set to 0 by <see cref="ContosoSchema.NegativeTotalToZero"/>)
/// so a compliance scan finds nothing non-compliant, the policy revised to
/// <see cref="ContosoSchema.OrdersRevised"/> and the target advanced to version 2 (the stored
/// values are not migrated by this stand-in, see <see cref="EstablishAsync"/>); and the archive
/// with no policy and no versioning. C1 later restores the
/// orders from before the remediation.
/// </summary>
public sealed class U2Contract() : ChapterContract("U2")
{
    /// <summary>The compliance scan result key counting non-compliant values.</summary>
    public const string NonCompliantCount = "nonCompliantCount";

    private static readonly TimeSpan OperationPatience = TimeSpan.FromMinutes(6);

    /// <inheritdoc />
    public override async Task EstablishAsync(ChapterContext context)
    {
        var schema = ContractFacades.Of(context, Personas.Sam.Id).Schema;
        var orders = Names.Trees.FactoryOrders;

        if (!ContosoSchema.SameAs(await schema.GetPolicyAsync(orders), ContosoSchema.OrdersRevised))
        {
            var remediation = await StartRemediationAsync(
                schema, orders, ContosoSchema.NegativeTotalToZero, ContosoSchema.OrdersBaseline, "the negative-total remediation");
            await AwaitRemediationAsync(schema, remediation, "the negative-total remediation");
            await schema.SetPolicyAsync(orders, ContosoSchema.OrdersRevised);
        }

        if ((await schema.GetVersionConfigAsync(orders))?.TargetVersion != 2)
        {
            await schema.AdvanceTargetVersionAsync(orders, 2);
        }

        // The stored values are not migrated here: the one phase-1 consumer, U4, reads only the
        // target version and the policy. U2's own journey still migrates through the UI.

        // A clear under load can report DeadlineExceeded with its outcome unknown (#6562). Both
        // clears are idempotent, so each attempt confirms the state first and clears only what
        // is still set; a transient failure is retried within StartPatience.
        var archive = Names.Trees.FactoryOrdersArchive;
        await ContractWait.UntilAsync($"the policy clear of {archive}", async () =>
        {
            if (await schema.GetPolicyAsync(archive) is null) return true;
            await schema.ClearPolicyAsync(archive);
            return await schema.GetPolicyAsync(archive) is null;
        }, StartPatience);
        await ContractWait.UntilAsync($"the version-config clear of {archive}", async () =>
        {
            if (await schema.GetVersionConfigAsync(archive) is null) return true;
            await schema.ClearVersionConfigAsync(archive);
            return await schema.GetVersionConfigAsync(archive) is null;
        }, StartPatience);
    }

    /// <summary>
    /// How long a remediation may go without its phase or scanned count moving. The driver
    /// runs one slice at a time, each bounded under the 30 s grain call timeout, reports
    /// progress after every slice, and fails the run after five consecutive slice timeouts
    /// (<c>SchemaRemediationDriver.MaxConsecutiveSliceTimeouts</c>): three minutes without a
    /// change is a remediation that has stopped, not a slow one.
    /// </summary>
    private static readonly TimeSpan RemediationStall = TimeSpan.FromMinutes(3);

    /// <summary>
    /// How long a remediation's backlog (its phase total less its completed values) may go
    /// without reaching a new low. A build copies the source as it finds it, so live writes
    /// to keys past its cursor grow the total while it runs; a build that keeps advancing
    /// but never gains on them would pass the stall check for ever. Five minutes is several
    /// times the slice cadence, so a converging build sets a new low well inside it.
    /// </summary>
    private static readonly TimeSpan RemediationConvergence = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The hang guard on a remediation that keeps advancing and converging. It is not a
    /// length estimate: the stall and convergence checks decide whether a remediation is
    /// healthy, and this only stops one that would otherwise run into the leg's hang
    /// timeout. The slowest healthy remediation observed on the contract estate, C1's
    /// negative-total remediation of the restored orders (run 41771641475), needed about
    /// 600 s to reach cutover while chasing live line-feed writes; twenty minutes is twice
    /// that. A contract test may run for 50 minutes (the leg's hang budget,
    /// <c>HANGS["contract"]</c> in <c>explorer-journeys-plan.py</c>): C3's prerequisites
    /// up to C1's remediation took about 15 minutes there, so 15 + 20 + 10 (C1's
    /// re-migration ceiling, <see cref="MigrationBounds"/>) + about 4 (C3 itself) is 49,
    /// inside it.
    /// </summary>
    internal static readonly TimeSpan RemediationCeiling = TimeSpan.FromMinutes(20);

    /// <summary>
    /// Waits for a remediation to succeed while it advances and converges: it fails when
    /// the operation's phase and scanned count stop moving for <see cref="RemediationStall"/>,
    /// when its backlog sets no new low for <see cref="RemediationConvergence"/>, or at
    /// <see cref="RemediationCeiling"/>, naming the trajectory it observed.
    /// </summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="operationId">The remediation's operation id.</param>
    /// <param name="what">The remediation, for messages.</param>
    /// <param name="aliasWait">
    /// How to judge the remediation's wait for another operation's alias reservation on its
    /// tree; see <see cref="ContractWait.ExternalWait"/>. <see langword="null"/> when the
    /// stall check alone applies.
    /// </param>
    public static async Task AwaitRemediationAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        string operationId,
        string what,
        ContractWait.ExternalWait? aliasWait = null)
    {
        var last = new System.Runtime.CompilerServices.StrongBox<Orleans.Lattice.Api.Operations.LatticeOperationStatus?>();
        await ContractWait.SucceededWhileAdvancingAsync(
            what, () => schema.GetSchemaOperationStatusAsync(operationId), RemediationStall, RemediationCeiling,
            last, RemediationConvergence, aliasWait);
    }

    /// <summary>
    /// Starts a remediation and waits for it as <see cref="AwaitRemediationAsync"/> does, restarting
    /// it a bounded number of times when it ends Failed on consecutive slice timeouts under load
    /// (#6331), or on a WAL offset overlap in its build (#6342). A remediation is idempotent, so a
    /// restart only redoes work; remove each arm when its issue is fixed.
    /// </summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="start">Starts the remediation and returns its operation id.</param>
    /// <param name="what">The remediation, for messages.</param>
    /// <param name="aliasWait">See <see cref="AwaitRemediationAsync"/>.</param>
    public static async Task RemediateAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        Func<Task<string>> start,
        string what,
        ContractWait.ExternalWait? aliasWait = null)
    {
        for (var attempt = 1; ; attempt++)
        {
            var operationId = await start();
            try
            {
                await AwaitRemediationAsync(schema, operationId, what, aliasWait);
                return;
            }
            catch (InvalidOperationException ex) when (attempt < RemediationTimeoutAttempts && ex.Message.Contains(RemediationSliceTimeout, StringComparison.Ordinal))
            {
                NUnit.Framework.TestContext.Progress.WriteLine($"{what}: attempt {attempt} ended on consecutive slice timeouts (#6331); restarting.");
            }
            catch (InvalidOperationException ex) when (attempt < RemediationTimeoutAttempts && ex.Message.Contains(RemediationWalOverlap, StringComparison.Ordinal))
            {
                NUnit.Framework.TestContext.Progress.WriteLine($"{what}: attempt {attempt} ended on a WAL offset overlap in its build (#6342); restarting.");
            }
        }
    }

    /// <summary>How many times a remediation may be started when it ends on slice timeouts (#6331) or a WAL overlap (#6342).</summary>
    private const int RemediationTimeoutAttempts = 3;

    /// <summary>The failure text of a remediation that gave up on consecutive slice timeouts (#6331).</summary>
    private const string RemediationSliceTimeout = "remediation slice timed out";

    /// <summary>
    /// The failure text of a remediation whose build tripped the WAL provider's overlap guard (#6342).
    /// The restart builds a fresh target tree; remove when #6342 is fixed.
    /// </summary>
    private const string RemediationWalOverlap = "a WAL offset must not be written twice";

    /// <summary>
    /// How long a remediation may wait in <c>WaitingForAliasOperation</c> on one named holder of
    /// its tree's alias. After a coordinated restore the peer re-seeds the tree, and the
    /// re-seed's bootstrap copy reserves the alias for the whole copy: minutes on the contract
    /// estate (more than eight on main, run 41806502191). Ten minutes lets a slow copy finish,
    /// still leaves room under <see cref="RemediationCeiling"/>, and the timeout names the
    /// holder so a copy that never ends is told apart from a remediation that stopped.
    /// </summary>
    public static readonly TimeSpan AliasWaitCeiling = TimeSpan.FromMinutes(10);

    /// <summary>
    /// How long a named alias holder may go without progress before the wait fails as stuck
    /// behind it (#6593). A named holder pauses the waiting operation's own stall check, so
    /// without this a holder that retries a failing phase forever (C1's re-migration behind a
    /// resize whose Snapshot kept timing out, run 48499084037) is waited out to
    /// <see cref="AliasWaitCeiling"/> and past the leg's hang guard. Healthy bootstrap copies
    /// advance their phase, units, or applied entries within two or three minutes.
    /// </summary>
    public static readonly TimeSpan AliasHolderStall = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The alias wait for a remediation of <paramref name="treeId"/>: the holder the harness can
    /// name is the tree's resize or replication re-seed bootstrap copy, both of which run through
    /// the tree's resize grain and reserve its alias. The holder's name is stable, so a changing
    /// detail cannot restart <see cref="AliasWaitCeiling"/>; the resize's phase, units, and
    /// applied bootstrap entries are its progress, judged against <see cref="AliasHolderStall"/>.
    /// </summary>
    /// <param name="admin">The Tree Admin API.</param>
    /// <param name="treeId">The remediated tree.</param>
    public static ContractWait.ExternalWait AliasWaitOn(
        Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin, string treeId) =>
        AliasWait(
            async () => await admin.GetResizeStatusAsync(treeId) is { InProgress: true }
                ? $"the resize or re-seed bootstrap copy of {treeId}"
                : null,
            new ContractWait.HolderProgress(
                async () => await admin.GetResizeStatusAsync(treeId) is { InProgress: true } resize
                    ? $"{resize.Phase}:{resize.CompletedUnits}/{resize.TotalUnits?.ToString() ?? "?"}"
                        + (resize.BootstrapEntriesApplied is { } applied ? $":bootstrap={applied}" : string.Empty)
                        + (resize.UndoRequested ? ":undo" : string.Empty)
                    : null,
                AliasHolderStall));

    /// <summary>A wait in <c>WaitingForAliasOperation</c> on whichever holder <paramref name="holder"/> names, bounded by <see cref="AliasWaitCeiling"/>.</summary>
    /// <param name="holder">Names the alias's current holder, or returns <see langword="null"/> when none can be named.</param>
    /// <param name="progress">How to read the named holder's own progress, if the harness can.</param>
    internal static ContractWait.ExternalWait AliasWait(Func<Task<string?>> holder, ContractWait.HolderProgress? progress = null) =>
        new("WaitingForAliasOperation", AliasWaitCeiling, holder, progress);

    /// <summary>
    /// The bounds on a migration wait. Like a remediation's, they judge health by progress, not
    /// by length (#6433): a migration builds in slices that storage back-pressure can refuse and
    /// the driver retries with backoff, so under a contended estate its Build phase advances in
    /// bursts with gaps of a minute or more (C1's re-migration to version 2 in run 47668358626:
    /// 32/337 at 122 s, 96 at 197 s, 320 at 292 s, Cutover at 410 s) while it is healthy.
    /// <list type="bullet">
    /// <item><description>
    /// <c>Stall</c>, three minutes: no phase change and no completed unit for that long is a
    /// migration that has stopped; the longest healthy gap observed was under two minutes.
    /// </description></item>
    /// <item><description>
    /// <c>Convergence</c>, five minutes: the Build backlog must set a new low that often, so a
    /// build that advances without gaining on its total is not waited out to the ceiling.
    /// </description></item>
    /// <item><description>
    /// <c>Ceiling</c>, ten minutes: the hang guard, not a length estimate. The 8-minute ceiling it
    /// replaces cut the healthy run above in Cutover. Ten minutes is what the contract leg's
    /// budget leaves; see <see cref="RemediationCeiling"/>.
    /// </description></item>
    /// </list>
    /// </summary>
    internal static readonly (TimeSpan Stall, TimeSpan Convergence, TimeSpan Ceiling) MigrationBounds =
        (TimeSpan.FromMinutes(3), TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(10));

    /// <summary>
    /// How long a schema operation's start may keep failing transiently. Late in the story the
    /// estate is loaded enough that a start can outlast the grain call timeout and report
    /// <c>DeadlineExceeded</c> with its outcome unknown; every start here carries one
    /// caller-chosen operation id across its retries, so a retry either starts the operation or
    /// returns the one the timed-out attempt already started, never a second one.
    /// </summary>
    private static readonly TimeSpan StartPatience = TimeSpan.FromMinutes(5);

    /// <summary>A fresh operation id for one schema start and all of its retries.</summary>
    /// <param name="kind">The operation kind, for the id's prefix.</param>
    private static string NewOperationId(string kind) => $"contract-{kind}-{Guid.NewGuid():N}";

    /// <summary>Starts a remediation of <paramref name="treeId"/>, retrying a transient failure idempotently.</summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="treeId">The tree.</param>
    /// <param name="transform">The remediation transform.</param>
    /// <param name="targetPolicy">The policy the remediated values must satisfy.</param>
    /// <param name="what">The remediation, for messages.</param>
    /// <returns>The remediation's operation id.</returns>
    public static async Task<string> StartRemediationAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        string treeId,
        Orleans.Lattice.Schema.LatticeValueTransform transform,
        Orleans.Lattice.Schema.LatticeSchemaPolicy targetPolicy,
        string what)
    {
        var operationId = NewOperationId("remediation");
        var handle = await ContractWait.RetryingAsync(
            $"the start of {what}", () => schema.StartRemediationAsync(treeId, transform, targetPolicy, operationId), StartPatience);
        return handle.OperationId;
    }

    /// <summary>Starts a migration of <paramref name="treeId"/> and waits for it to succeed while it advances and converges.</summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="treeId">The tree.</param>
    /// <param name="what">The migration, for messages.</param>
    /// <param name="aliasWait">
    /// How to judge the migration's wait for another operation's alias reservation on its tree.
    /// A migration defers every phase, Build included, to <c>WaitingForAliasOperation</c> while a
    /// re-seed bootstrap copy holds the alias (#6536), and after a coordinated restore that copy
    /// runs for minutes, so without this the stall check fails a migration that is waiting on a
    /// named holder (#6541). <see langword="null"/> when the stall check alone applies.
    /// </param>
    public static async Task MigrateAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        string treeId,
        string what,
        ContractWait.ExternalWait? aliasWait = null)
    {
        var operationId = NewOperationId("migration");
        var migration = await ContractWait.RetryingAsync(
            $"the start of {what}", () => schema.StartMigrationAsync(treeId, operationId), StartPatience);
        await AwaitMigrationAsync(
            what, () => schema.GetSchemaOperationStatusAsync(migration.OperationId), aliasWait, MigrationBounds);
    }

    /// <summary>
    /// The bounds on the migration U2.6 starts from the Explorer in the storyline. It runs right
    /// after U2.3's remediation cut <c>factory-orders</c> over, while the views rebuild onto the
    /// new copy and the WAL drains, so its Build is refused and retried for minutes: in run
    /// 48573686144 it started at 15:40:51 and cut over at 15:52:27, 11.6 minutes later, past
    /// <see cref="MigrationBounds"/>' ceiling while it kept advancing. Stall and convergence keep
    /// their <see cref="MigrationBounds"/> values, so a migration that stops still fails fast;
    /// only the hang guard is wider.
    /// </summary>
    internal static readonly (TimeSpan Stall, TimeSpan Convergence, TimeSpan Ceiling) StoryMigrationBounds =
        (MigrationBounds.Stall, MigrationBounds.Convergence, TimeSpan.FromMinutes(16));

    /// <summary>How long the migration a person started may take to appear in the operation list.</summary>
    private static readonly TimeSpan StartedOperationPatience = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Waits for the migration of <paramref name="treeId"/> that a person started from the
    /// Explorer at or after <paramref name="startedAfter"/> to succeed while it advances and
    /// converges, under <see cref="StoryMigrationBounds"/>. The Explorer's status line says only
    /// that the operation is running, so the harness judges its health from the operation's
    /// phase and units over the Schema API instead of from how long the line reads the same.
    /// </summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="admin">The Tree Admin API, for the alias wait.</param>
    /// <param name="treeId">The migrated tree.</param>
    /// <param name="startedAfter">When the person pressed Start migration.</param>
    /// <param name="what">The migration, for messages.</param>
    public static async Task AwaitStartedMigrationAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin,
        string treeId,
        DateTimeOffset startedAfter,
        string what)
    {
        var operationId = await FindStartedOperationAsync(
            schema, Orleans.Lattice.Schema.SchemaOperationKinds.Migration, treeId, startedAfter, what);
        await AwaitMigrationAsync(
            what, () => schema.GetSchemaOperationStatusAsync(operationId), AliasWaitOn(admin, treeId), StoryMigrationBounds);
    }

    /// <summary>
    /// Waits for the remediation of <paramref name="treeId"/> that a person started from the
    /// Explorer at or after <paramref name="startedAfter"/> to succeed, as
    /// <see cref="AwaitRemediationAsync"/> judges it: by the operation's progress over the
    /// Schema API, not by how long the Explorer's status line reads "Running in the cluster."
    /// (#6628).
    /// </summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="admin">The Tree Admin API, for the alias wait.</param>
    /// <param name="treeId">The remediated tree.</param>
    /// <param name="startedAfter">When the person pressed Start remediation.</param>
    /// <param name="what">The remediation, for messages.</param>
    public static async Task AwaitStartedRemediationAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        Orleans.Lattice.Api.TreeAdmin.Grpc.LatticeTreeAdminApiGrpcClient admin,
        string treeId,
        DateTimeOffset startedAfter,
        string what)
    {
        var operationId = await FindStartedOperationAsync(
            schema, Orleans.Lattice.Schema.SchemaOperationKinds.Remediation, treeId, startedAfter, what);
        await AwaitRemediationAsync(schema, operationId, what, AliasWaitOn(admin, treeId));
    }

    /// <summary>
    /// Finds the newest schema operation of <paramref name="kind"/> on <paramref name="treeId"/>
    /// started at or after <paramref name="startedAfter"/> (less a minute of clock skew), waiting
    /// up to <see cref="StartedOperationPatience"/> for it to appear.
    /// </summary>
    /// <param name="schema">The Schema API.</param>
    /// <param name="kind">The operation kind, a <see cref="Orleans.Lattice.Schema.SchemaOperationKinds"/> value.</param>
    /// <param name="treeId">The operation's tree.</param>
    /// <param name="startedAfter">When the person started it.</param>
    /// <param name="what">The operation, for messages.</param>
    /// <returns>The operation's id.</returns>
    private static async Task<string> FindStartedOperationAsync(
        Orleans.Lattice.Api.Schema.Grpc.LatticeSchemaApiGrpcClient schema,
        string kind,
        string treeId,
        DateTimeOffset startedAfter,
        string what)
    {
        string? operationId = null;
        await ContractWait.UntilAsync($"{what} to appear among the schema operations", async () =>
        {
            Orleans.Lattice.Api.Operations.LatticeOperationPage page;
            try
            {
                page = await schema.ListSchemaOperationsAsync(new Orleans.Lattice.Api.Operations.LatticeOperationListRequest { PageSize = 50 });
            }
            catch (Exception ex) when (ex is Grpc.Core.RpcException or TimeoutException)
            {
                return false;
            }

            operationId = page.Operations
                .Where(operation =>
                    operation.Kind == kind
                    && operation.Scope.TreeIds.Contains(treeId)
                    && operation.StartedAtUtc >= startedAfter - TimeSpan.FromMinutes(1))
                .OrderByDescending(operation => operation.StartedAtUtc)
                .FirstOrDefault()?.OperationId;
            return operationId is not null;
        }, StartedOperationPatience);

        return operationId!;
    }

    /// <summary>Waits for a migration to succeed while it advances and converges, under <paramref name="bounds"/>.</summary>
    /// <param name="what">The migration, for messages.</param>
    /// <param name="status">Reads the migration's status.</param>
    /// <param name="aliasWait">See <see cref="MigrateAsync"/>.</param>
    /// <param name="bounds">The migration bounds; <see cref="MigrationBounds"/> outside self-tests.</param>
    internal static Task AwaitMigrationAsync(
        string what,
        Func<Task<Orleans.Lattice.Api.Operations.LatticeOperationStatus?>> status,
        ContractWait.ExternalWait? aliasWait,
        (TimeSpan Stall, TimeSpan Convergence, TimeSpan Ceiling) bounds) =>
        ContractWait.SucceededWhileAdvancingAsync(
            what, status, bounds.Stall, bounds.Ceiling, convergence: bounds.Convergence, externalWait: aliasWait);

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var schema = ContractFacades.Of(context).Schema;
        var orders = Names.Trees.FactoryOrders;

        RequireEqual((await schema.GetVersionConfigAsync(orders))?.TargetVersion, 2u, "factory-orders targets version 2");
        Require(ContosoSchema.SameAs(await schema.GetPolicyAsync(orders), ContosoSchema.OrdersRevised), "the revised policy: an optional currency and status as a pattern");
        Require(await schema.GetPolicyAsync(Names.Trees.FactoryOrdersArchive) is null, "the archive has no policy");
        Require(await schema.GetVersionConfigAsync(Names.Trees.FactoryOrdersArchive) is null, "the archive is unversioned");

        if (!context.IsProduced("C1"))
        {
            var scan = await schema.StartComplianceScanAsync(orders);
            Orleans.Lattice.Api.Operations.LatticeOperationStatus? scanned = null;
            await ContractWait.UntilAsync("the compliance scan", async () =>
            {
                scanned = await schema.GetComplianceScanStatusAsync(scan.OperationId);
                return scanned is { IsTerminal: true };
            }, OperationPatience);

            Require(scanned!.State == Orleans.Lattice.Api.Operations.LatticeOperationState.Succeeded, $"the compliance scan succeeded (it ended {scanned!.State} in phase '{scanned.Phase}': {scanned.FailureReason})");
            var nonCompliant = scanned.Result.GetValueOrDefault(NonCompliantCount);
            RequireEqual(nonCompliant, "0", "factory-orders is compliant at scan time" + (nonCompliant == "0" ? string.Empty : $" ({Breakdown(scanned.Result)})"));
        }
    }

    /// <summary>The non-compliant breakdown of a compliance scan's result, as reason: count pairs, for a failure message.</summary>
    /// <param name="result">The scan operation's result map.</param>
    private static string Breakdown(IReadOnlyDictionary<string, string> result)
    {
        var rows = new List<string>();
        for (var i = 0; result.TryGetValue($"rule.{i}.reason", out var reason); i++)
        {
            rows.Add($"{result.GetValueOrDefault($"rule.{i}.count")}x {reason}");
        }

        return rows.Count == 0 ? "no breakdown recorded" : string.Join("; ", rows);
    }
}
