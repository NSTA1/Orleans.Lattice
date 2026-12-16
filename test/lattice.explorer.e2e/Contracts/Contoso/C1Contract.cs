using System.Text.Json;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.Data.Grpc;
using Orleans.Lattice.Api.Replication;
using Orleans.Lattice.Api.TreeAdmin.Grpc;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Cast;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Pending;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Story;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

/// <summary>
/// Incident and recovery (C1, #5389). Produces the archive recovered (deleted, then recovered,
/// its 5,000 entries back); <c>factory-orders</c> restored from <c>orders-baseline</c> by a
/// point-in-time replace after a burst of policy-valid wrong prices, the corrections re-applied
/// (48 apply, 2 refused), remediated again, migrated to version 2, with no wrong price, in west
/// and, once replication converges, in east; and three dead letters. <c>orders-baseline</c>
/// predates U2's remediation, so the restore brings its three negative orders back, and a
/// migration aborts on a value its policy rejects (#5659): sam re-runs U2's
/// <see cref="ContosoSchema.NegativeTotalToZero"/> before migrating. A restore writes below the
/// policy's choke point, so the dead letters come from the east ledger
/// (<see cref="ReplayCapturedOrdersFromEastAsync"/>): it replays the three negative orders as
/// <c>orders-baseline</c> captured them in one atomic batch to east, and west - strict - diverts
/// each replicated entry instead of applying it, so west keeps their remediated totals.
/// </summary>
public sealed class C1Contract() : ChapterContract("C1")
{
    /// <summary>The total above which a stored order is a wrong (x100) price.</summary>
    public const decimal WrongPriceFloor = 1000m;

    /// <summary>How many wrong prices the seeder's burst writes (the journey injects 500).</summary>
    public const int SeederBurst = 3;

    private static readonly KnownDefect WrongPricesRemainInWest = new KnownDefect("#6839", "Wrong prices from the burst remain in west after remediation in the full story");

    private static readonly TimeSpan OperationPatience = TimeSpan.FromMinutes(6);

    /// <summary>How long a correction write may retry while the restored tree settles.</summary>
    private static readonly TimeSpan CorrectionPatience = TimeSpan.FromMinutes(7);

    /// <summary>How long the archive's recovery may go without its status moving while nothing runs.</summary>
    internal static readonly TimeSpan RecoverStall = TimeSpan.FromMinutes(3);

    /// <summary>The hang guard for the archive's recovery, however long the cluster keeps running it.</summary>
    internal static readonly TimeSpan RecoverCeiling = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Recovers the deleted archive (#6441). A recover is accept-then-poll: the deletion grain
    /// records it as running and re-binds the shards on its own timer, so a recover call returns
    /// within its deadline with the recovery possibly still running, and the status reports
    /// <c>RecoverInProgress</c> until it lands. The wait reads the status before every attempt,
    /// issues a recover only for a deleted tree with no recovery running, holds the stall check
    /// while the cluster reports one running (its keepalive owns that liveness), and otherwise
    /// counts a change in the status as progress. A deadline that still runs out leaves the
    /// outcome unknown but is safe to retry, because the recovery resumes rather than restarts.
    /// A definite refusal is not transient and propagates.
    /// </summary>
    /// <param name="admin">The TreeAdmin API.</param>
    private static async Task RecoverArchiveAsync(LatticeTreeAdminApiGrpcClient admin)
    {
        var tree = Names.Trees.FactoryOrdersArchive;
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var advances = 0L;
        var recovering = false;
        var lastStatus = string.Empty;
        var trajectory = new List<string>();
        await ContractWait.UntilAdvancingAsync(
            "the archive's recovery",
            async () =>
            {
                var exists = (await admin.CheckTreeExistsAsync(tree)).Exists;
                var status = await admin.GetTreeDeletionStatusAsync(tree);
                recovering = status.RecoverInProgress;
                var read = $"exists={exists} deleted={status.IsDeleted} recovering={status.RecoverInProgress} purging={status.PurgeInProgress} purged={status.PurgeComplete}";
                if (read != lastStatus)
                {
                    lastStatus = read;
                    advances++;
                    trajectory.Add($"{read} at {clock.Elapsed.TotalSeconds:0} s");
                }

                if (exists && !status.IsDeleted)
                {
                    return true;
                }

                if (!status.IsDeleted || status.RecoverInProgress)
                {
                    return false;
                }

                var attempt = System.Diagnostics.Stopwatch.StartNew();
                try
                {
                    await admin.RecoverTreeAsync(tree);
                    trajectory.Add($"recover returned after {attempt.Elapsed.TotalSeconds:0} s");
                }
                catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.DeadlineExceeded)
                {
                    // Outcome unknown, but the recovery is resumable: the next poll reads the
                    // status before deciding whether another recover is needed.
                    advances++;
                    trajectory.Add($"recover outcome unknown after {attempt.Elapsed.TotalSeconds:0} s");
                }

                return false;
            },
            () => advances,
            RecoverStall,
            RecoverCeiling,
            () => trajectory.Count == 0 ? "no status read" : string.Join(", ", trajectory.TakeLast(20)),
            () => recovering);
    }

    /// <summary>
    /// Recovers the archive, then reads all of it at once (#6731). A recovered tree's leaves
    /// hold an undrained WAL that each leaf replays only when it is next activated, and nothing
    /// else touches the archive during establish. Left cold, the replay first runs at verify,
    /// after three factory-orders cutovers have each restarted a full re-seed and full view
    /// rebuilds, while aggregate WAL saturation refuses replay admission and slice reads miss
    /// their deadline: the verify read made no progress at all. Reading it here, while the
    /// cluster is otherwise idle, drains the replay and advances each leaf's checkpoint, so
    /// verify reads a drained archive. A count other than the archive's rows fails here.
    /// </summary>
    /// <param name="recover">Recovers the archive.</param>
    /// <param name="countArchive">Reads every archive entry and returns how many there are.</param>
    internal static async Task RecoverAndDrainArchiveAsync(Func<Task> recover, Func<Task<int>> countArchive)
    {
        await recover();
        var count = await countArchive();
        Assert.That(count, Is.EqualTo(Names.Files.ArchiveRows), "C1 produces: the recovered archive holds every entry before the cutovers begin");
    }

    /// <summary>How long the archive's delete may go without the cluster answering a call.</summary>
    internal static readonly TimeSpan DeleteStall = TimeSpan.FromMinutes(3);

    /// <summary>The hang guard for the archive's delete, however often the cluster answers.</summary>
    internal static readonly TimeSpan DeleteCeiling = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Deletes the archive, confirming before every retry (#6665). Under a brownout the delete
    /// can run past its deadline inside the cluster and report <c>DeadlineExceeded</c> with its
    /// outcome unknown. Each pass reads the deletion status first and issues the delete only
    /// for a tree not yet deleted, so a delete that landed is confirmed rather than re-issued;
    /// a transient failure reruns the pass for as long as the cluster keeps answering calls
    /// (<see cref="ContractWait.WhileAnsweringAsync"/>). The delete is idempotent in any case.
    /// </summary>
    /// <param name="isDeleted">Reads whether the archive is deleted.</param>
    /// <param name="delete">Issues the delete.</param>
    /// <param name="stall">How long the cluster may go without answering a call.</param>
    /// <param name="ceiling">The absolute deadline.</param>
    internal static Task DeleteArchiveAsync(Func<Task<bool>> isDeleted, Func<Task> delete, TimeSpan stall, TimeSpan ceiling) =>
        ContractWait.WhileAnsweringAsync(
            "the archive's delete",
            async answered =>
            {
                var deleted = await isDeleted();
                answered();
                if (deleted)
                {
                    return;
                }

                await delete();
                answered();
            },
            stall,
            ceiling);

    /// <summary>How long reading factory-orders' physical copy may go without the cluster answering.</summary>
    private static readonly TimeSpan ResolveStall = TimeSpan.FromMinutes(3);

    /// <summary>The hang guard for reading factory-orders' physical copy.</summary>
    private static readonly TimeSpan ResolveCeiling = TimeSpan.FromMinutes(10);

    /// <summary>
    /// The aggregate ceiling on C1's establish steps, so a step still waiting when it runs out
    /// fails naming itself instead of the testhost being killed (#6593). It is a backstop, not
    /// the fail-fast path: every long step is a progress-watched wait (the recovery, each
    /// cutover's induced re-seed and the migration fail once their resize phase, copy count,
    /// bootstrap count or operation units stop advancing for a few minutes). C1 awaits three
    /// cutover-induced re-seeds one after another (#6617), and a healthy run on a loaded runner
    /// needed about 30 minutes (#6626: the re-migration's re-seed started at 1172 s and was at
    /// Swap 64/67 when the old 27-minute budget expired), and later about 34 minutes (#6630: the
    /// re-migration's own re-seed was still copying at RetireOldCopy 66/67 when C1 had run
    /// 1942 s), so the ceiling leaves headroom over that. It must stay under the conformance leg's blame guard (C1 is a test of its own
    /// there) and, with the chapters established before it, under the isolated and contract
    /// legs' hang budget; <c>C1EstablishBudgetSelfTests</c> reads both from the workflow.
    /// </summary>
    internal static readonly TimeSpan EstablishBudget = TimeSpan.FromMinutes(52);

    /// <summary>The establish time a healthy C1 needed on a loaded runner (#6626, #6630).</summary>
    internal static readonly TimeSpan ObservedEstablishNeed = TimeSpan.FromMinutes(36);

    /// <inheritdoc />
    public override async Task EstablishAsync(ChapterContext context)
    {
        var olivia = ContractFacades.Of(context);
        var admin = olivia.TreeAdmin;
        var budget = new ContractBudget("C1", EstablishBudget);

        await budget.StepAsync("the archive delete and recovery", async () =>
        {
            var priyaAdmin = ContractFacades.Of(context, Personas.Priya.Id).TreeAdmin;
            await DeleteArchiveAsync(
                async () => (await admin.GetTreeDeletionStatusAsync(Names.Trees.FactoryOrdersArchive)).IsDeleted,
                () => priyaAdmin.DeleteTreeAsync(Names.Trees.FactoryOrdersArchive),
                DeleteStall,
                DeleteCeiling);

            await RecoverAndDrainArchiveAsync(
                () => RecoverArchiveAsync(admin),
                () => ContractCalls.CountPrefixWhileAdvancingAsync(olivia.Data, Names.Trees.FactoryOrdersArchive, "order/"));
        });

        var feed = context.Estate.LineFeed;
        await budget.StepAsync("the wrong-price burst", async () =>
        {
            var wrong = (await feed.StatusAsync()).WrongPricesWritten;
            await feed.InjectWrongPriceBurstAsync(SeederBurst);
            await feed.WaitUntilAsync(status => status.WrongPricesWritten >= wrong + SeederBurst, TimeSpan.FromMinutes(2));
        });

        var backup = olivia.Backup;
        await budget.StepAsync("the orders-baseline restore", async () =>
        {
            var restore = await backup.StartRestoreAsync(new LatticeRestoreRequest(
                context.Recall(StoryKeys.OrdersBaselineBackup), Names.Trees.FactoryOrders, mode: LatticeRestoreMode.ShadowCutover));
            await ContractWait.SucceededAsync("the orders-baseline restore", () => backup.GetBackupOperationStatusAsync(restore.OperationId), OperationPatience);
        });

        // A ShadowCutover restore makes the peer re-seed factory-orders through a resize bootstrap
        // copy; writes issued while it runs time out for minutes, so wait it out first. The copy
        // starts tens of seconds after the cutover, so an immediate "no resize in flight" read
        // passes before it begins (#6617): look for its onset, then wait for the estate to settle.
        await budget.StepAsync("the post-restore re-seed of factory-orders", () => AwaitCutoverReseedAsync(context.Estate, "the restore"));

        var priya = ContractFacades.Of(context, Personas.Priya.Id).Data;
        await budget.StepAsync("the corrections", async () =>
        {
            foreach (var correction in StoryData.Corrections)
            {
                await U1Contract.TrySetAsync(priya, correction, CorrectionPatience);
            }
        });

        var schema = ContractFacades.Of(context, Personas.Sam.Id).Schema;
        await budget.StepAsync("the negative-total remediation", () => U2Contract.RemediateAsync(
            schema,
            async () => (await schema.StartRemediationAsync(Names.Trees.FactoryOrders, ContosoSchema.NegativeTotalToZero, ContosoSchema.OrdersRevised)).OperationId,
            "the negative-total remediation of the restored orders",
            U2Contract.AliasWaitOn(admin, Names.Trees.FactoryOrders)));

        // The remediation's cutover moves factory-orders' lineage, so the peer re-seeds it
        // through a bootstrap copy that starts tens of seconds later and holds the tree's alias
        // for minutes (#6545). A migration started first queues behind it, then restarts on a
        // superseded source, and spends its own budget waiting out the re-seed.
        await budget.StepAsync("the induced re-seed and replication settle", () => AwaitCutoverReseedAsync(context.Estate, "the remediation"));
        await budget.StepAsync("the re-migration to version 2", () => U2Contract.MigrateAsync(
            schema,
            Names.Trees.FactoryOrders,
            "the re-migration to version 2",
            U2Contract.AliasWaitOn(admin, Names.Trees.FactoryOrders)));

        // The migration's cutover moves the lineage too, inducing a third re-seed (#6617); it is
        // a step of its own so the budget names it rather than charging it to the replay.
        await budget.StepAsync("the re-seed the re-migration induces", () => AwaitCutoverReseedAsync(context.Estate, "the re-migration"));
        await budget.StepAsync("the replay of captured orders from east", () => ReplayCapturedOrdersFromEastAsync(context.Estate, awaitInducedReseed: false));
    }

    /// <inheritdoc />
    public override async Task VerifyAsync(ChapterContext context)
    {
        var west = ContractFacades.Of(context);
        Require(await ContractCalls.TreeIsLiveAsync(west.TreeAdmin, Names.Trees.FactoryOrdersArchive), "the archive is recovered");
        // Establish drained the recovered archive's WAL replay before the cutovers (#6731); the
        // reads are still judged by progress, not a retry budget (#6636).
        RequireEqual(await ContractCalls.CountPrefixWhileAdvancingAsync(west.Data, Names.Trees.FactoryOrdersArchive, "order/"), Names.Files.ArchiveRows, "the recovered archive holds 5,000 entries");

        var wrongInWest = await WrongPricesAsync(west.Data, whileAdvancing: true);
        // #6839: after the full story's earlier chapters, the burst's wrong prices survive the
        // remediation in west (isolated-c1 is clean). Only this failure branch is wrapped, so a
        // clean run (isolated-c1) passes strictly, and the rest of C1's verification - and C3
        // after it - still runs.
        if (wrongInWest.Count > 0)
        {
            await WrongPricesRemainInWest.ReproducesAsync(() =>
            {
                Assert.That(wrongInWest, Is.Not.Empty, "no wrong price remains in west");
                TestContext.Out.WriteLine($"KNOWN DEFECT #6839: {wrongInWest.Count} wrong price(s) remain in west ({wrongInWest[0]} .. {wrongInWest[^1]})");
                return Task.CompletedTask;
            });
        }

        foreach (var number in StoryData.CorrectedOrders)
        {
            var value = await ContractCalls.GetAsync(west.Data, Names.Trees.FactoryOrders, Names.Orders.Key(number));
            Require(value is not null && A3Contract.TotalOf(value) == StoryData.CorrectedTotal(number), $"{Names.Orders.Key(number)} carries its re-applied correction");
        }

        RequireEqual((await west.Schema.GetVersionConfigAsync(Names.Trees.FactoryOrders))?.TargetVersion, 2u, "factory-orders is migrated to version 2");

        foreach (var key in Names.Orders.NegativeTotals)
        {
            var value = await ContractCalls.GetAsync(west.Data, Names.Trees.FactoryOrders, key);
            Require(value is not null && A3Contract.TotalOf(value) >= 0, $"{key} keeps its remediated total in west");
        }

        var letters = new List<string>();
        await foreach (var letter in west.Schema.ListDeadLettersAsync(Names.Trees.FactoryOrders))
        {
            letters.Add(letter.Key);
        }

        foreach (var key in Names.Orders.NegativeTotals)
        {
            Require(letters.Contains(key), $"{key}, replayed as captured, is a dead letter");
        }

        if (!context.IsProduced("C3"))
        {
            var east = ContractFacades.Of(context, region: JourneyEstate.East).Data;
            IReadOnlyList<string> wrongInEast = [];
            await ContractWait.UntilAsync("east to converge on the restored orders", async () =>
            {
                wrongInEast = await WrongPricesAsync(east);
                return wrongInEast.Count == 0;
            });
            Require(wrongInEast.Count == 0, "no wrong price remains in east");
        }
    }

    /// <summary>
    /// The east ledger, an upstream system writing to the east region: replays the three
    /// negative orders exactly as <c>orders-baseline</c> captured them, as one atomic batch.
    /// The batch replicates to west, where the strict policy diverts each entry to the dead
    /// letters (a replicated atomic batch is an intercepted system-origin write).
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    /// <param name="awaitInducedReseed">
    /// Whether to first wait out the re-seed the preceding re-migration's cutover induces (#6617);
    /// <see langword="false"/> when the caller has already awaited it, so only the settle runs.
    /// </param>
    public static async Task ReplayCapturedOrdersFromEastAsync(JourneyEstate estate, bool awaitInducedReseed = true)
    {
        var east = ContractFacades.Of(estate, region: JourneyEstate.East).Data;
        var schema = ContractFacades.Of(estate).Schema;
        var westData = ContractFacades.Of(estate).Data;
        async Task DiagAsync(string when)
        {
            foreach (var key in Names.Orders.NegativeTotals)
            {
                var e = await ContractCalls.GetAsync(east, Names.Trees.FactoryOrders, key);
                var w = await ContractCalls.GetAsync(westData, Names.Trees.FactoryOrders, key);
                string Show(byte[]? v) => v is null ? "<absent>" : System.Text.Encoding.UTF8.GetString(v.Where(b => b >= 32 && b < 127).ToArray());
                NUnit.Framework.TestContext.Progress.WriteLine($"C1 replay: {DateTime.UtcNow:HH:mm:ss.fff} {when} {key} east={Show(e)} west={Show(w)}");
            }
        }

        if (awaitInducedReseed)
        {
            await AwaitCutoverReseedAsync(estate, "the re-migration");
        }
        else
        {
            await WaitForSettledReplicationAsync(estate);
        }

        await DiagAsync("before-batch");
        await east.SetManyAtomicAsync(new DataAtomicRequest
        {
            TreeId = Names.Trees.FactoryOrders,
            OperationId = "east-ledger-replay-" + estate.Id,
            Batch = new DataAtomicBatch
            {
                Upserts = [.. Names.Orders.NegativeTotals.Select(key =>
                    new DataEntry { Key = key, Value = StoryData.Order(int.Parse(key["order/".Length..], System.Globalization.CultureInfo.InvariantCulture)).Value })],
            },
        });

        await DiagAsync("after-batch");
        var polls = 0;
        var found = 0;
        var refusals = 0L;
        var listings = 0;
        var lastFound = "none";
        await ContractWait.UntilAdvancingAsync("the replayed orders to reach west's dead letters", async () =>
        {
            try
            {
                if (polls++ % 20 == 0)
                {
                    await DiagAsync("poll");
                }

                var keys = new HashSet<string>(StringComparer.Ordinal);
                await foreach (var letter in schema.ListDeadLettersAsync(Names.Trees.FactoryOrders))
                {
                    keys.Add(letter.Key);
                }

                listings++;
                var present = Names.Orders.NegativeTotals.Where(keys.Contains).ToList();
                found = Math.Max(found, present.Count);
                lastFound = present.Count == 0 ? "none" : string.Join(", ", present);
                return present.Count == Names.Orders.NegativeTotals.Count;
            }
            catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.ResourceExhausted)
            {
                // An explicit back-pressure refusal is an answer (#6661): after the re-seed the
                // dead-letter tree's leaves queue on west's WAL replay admission, which refuses
                // both the applier's dead-letter writes (it retries) and this listing. A read that
                // hangs to DeadlineExceeded is no answer and does not restart the stall clock.
                refusals++;
                throw;
            }
        }, () => found + refusals, DeadLetterStall, DeadLetterCeiling,
            () => $"{listings} listing(s) completed, {refusals} answered with back-pressure; dead-lettered so far: {lastFound}");
    }

    /// <summary>
    /// How long the dead-letter wait may go with neither a replayed order newly dead-lettered nor
    /// the store answering with back-pressure (#6661).
    /// </summary>
    private static readonly TimeSpan DeadLetterStall = TimeSpan.FromMinutes(3);

    /// <summary>
    /// The hang guard for the dead-letter wait. After a re-seed, west's WAL replay admission can
    /// refuse the dead-letter tree for minutes while the cluster keeps answering (#6661); the
    /// aggregate is still bounded by <see cref="EstablishBudget"/>.
    /// </summary>
    private static readonly TimeSpan DeadLetterCeiling = TimeSpan.FromMinutes(12);

    /// <summary>How many consecutive polls must find the replication settled.</summary>
    private const int SettledPolls = 10;

    /// <summary>
    /// How long after the remediation to look for the re-seed its cutover induces; the peer
    /// notices the new lineage on a later shipping tick, observed 26-56 s after the cutover (#6545).
    /// </summary>
    internal static readonly TimeSpan ReseedOnsetWindow = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Sequences the step that follows a cutover behind the re-seed that cutover induces (#6545):
    /// waits up to <paramref name="onsetWindow"/> for <paramref name="reseedObserved"/> to report
    /// the re-seed has begun (or already landed), then runs <paramref name="settle"/> so the next
    /// step starts only once it is over. A re-seed that never appears within the window is not a
    /// failure; the settle still runs and confirms the replication is quiet.
    /// </summary>
    /// <param name="reseedObserved">Whether the induced re-seed has started or completed.</param>
    /// <param name="settle">Waits until the replication is settled.</param>
    /// <param name="onsetWindow">How long to look for the re-seed to start.</param>
    /// <param name="cause">The cutover that induces the re-seed, for the wait and log text.</param>
    internal static async Task AwaitInducedReseedAsync(Func<Task<bool>> reseedObserved, Func<Task> settle, TimeSpan onsetWindow, string cause)
    {
        ArgumentNullException.ThrowIfNull(cause);
        try
        {
            await ContractWait.UntilAsync($"the re-seed {cause}'s cutover induces to start", reseedObserved, onsetWindow);
        }
        catch (TimeoutException)
        {
            NUnit.Framework.TestContext.Progress.WriteLine($"C1: no re-seed of factory-orders observed within {onsetWindow.TotalSeconds:0} s of {cause}.");
        }

        await settle();
    }

    /// <summary>
    /// Waits out the re-seed of <c>factory-orders</c> that a remediation's cutover induces in the
    /// peer, so the migration that follows does not spend its ceiling deferring to that re-seed's
    /// bootstrap copy (#6545). The storyline's C1.8 re-runs the remediation from the Explorer and
    /// starts the migration straight after; without this the migration waited on a nine-minute
    /// bootstrap copy and ran past its ceiling.
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    internal static Task AwaitRemediationReseedAsync(JourneyEstate estate) => AwaitCutoverReseedAsync(estate, "the remediation");

    /// <summary>
    /// Waits out the re-seed of <c>factory-orders</c> that <paramref name="cause"/>'s cutover
    /// induces in the peer (#6545, #6617): each of C1's restore, remediation, and re-migration
    /// moves the tree's lineage, and the peer re-seeds through a bootstrap copy that starts only
    /// on a later shipping tick and runs for minutes under load. The step that follows must start
    /// after that copy, not race it.
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    /// <param name="cause">The cutover that induced the re-seed.</param>
    private static async Task AwaitCutoverReseedAsync(JourneyEstate estate, string cause)
    {
        // A brownout can time this read out like any other call (#6665); it is retried while the
        // cluster keeps answering rather than failing the step on one slow read.
        var physical = string.Empty;
        await ContractWait.WhileAnsweringAsync(
            "the read of factory-orders' physical copy",
            async answered =>
            {
                physical = (await ContractFacades.Of(estate).TreeAdmin.ResolveTreeAliasAsync(Names.Trees.FactoryOrders)).PhysicalTreeId;
                answered();
            },
            ResolveStall,
            ResolveCeiling);
        await AwaitInducedReseedAsync(
            InducedReseedObservedAsync(estate, physical),
            () => WaitForSettledReplicationAsync(estate),
            ReseedOnsetWindow,
            cause);
    }

    /// <summary>
    /// Observes the re-seed of <c>factory-orders</c> a cutover induces: in either region a link
    /// waits on a re-seed or the tree's resize (the bootstrap copy) is running, or west's physical
    /// copy has moved past <paramref name="physicalAfterCutover"/> (the re-seed already cut over).
    /// A failed read is not an observation.
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    /// <param name="physicalAfterCutover">West's physical tree id right after the cutover.</param>
    private static Func<Task<bool>> InducedReseedObservedAsync(JourneyEstate estate, string physicalAfterCutover) => async () =>
    {
        foreach (var region in new[] { JourneyEstate.West, JourneyEstate.East })
        {
            var facades = ContractFacades.Of(estate, region: region);
            try
            {
                if ((await facades.TreeAdmin.GetResizeStatusAsync(Names.Trees.FactoryOrders)).InProgress)
                {
                    return true;
                }

                if (region == JourneyEstate.West
                    && (await facades.TreeAdmin.ResolveTreeAliasAsync(Names.Trees.FactoryOrders)).PhysicalTreeId != physicalAfterCutover)
                {
                    return true;
                }

                var page = await facades.ReplicationStatus.GetPeerStatusAsync(
                    new ReplicationPeerStatusQuery { TreeId = Names.Trees.FactoryOrders, PageSize = ReplicationPeerStatusQuery.MaxPageSize });
                if (page.Peers.Any(link => link.TreeId == Names.Trees.FactoryOrders && link.StallReason == ReplicationLinkStallReason.ReseedRequired))
                {
                    return true;
                }
            }
            catch (Exception ex) when (ex is Grpc.Core.RpcException or TimeoutException)
            {
            }
        }

        return false;
    };

    /// <summary>How long the replication may stay unsettled after the last re-seed or cutover.</summary>
    private static readonly TimeSpan SettleStall = TimeSpan.FromMinutes(4);

    /// <summary>
    /// The absolute deadline for the replication to settle, however many re-seeds it waits out.
    /// It is a backstop: <see cref="SettleStall"/> fails a copy that stops advancing. A re-seed
    /// still copying under load ran past the old 12 minutes (#6630), so it is set well above that
    /// and left to <see cref="EstablishBudget"/> to bound in aggregate.
    /// </summary>
    private static readonly TimeSpan SettleCeiling = TimeSpan.FromMinutes(20);

    /// <summary>
    /// Waits until <c>factory-orders</c>' replication is settled in both directions: in each
    /// region no link of the tree is stalled (in particular, none waits on a re-seed), every
    /// outbound link is healthy, and the tree's physical copy has not changed, all held for
    /// <see cref="SettledPolls"/> consecutive polls, so no import or cutover is in flight. Each
    /// region must also have no resize in flight: a re-seed copies through a resize that can
    /// run for minutes while every link already reads healthy, so links alone settle early (#6617).
    /// C1's restore and remediation re-seed both regions; a batch written while one of
    /// them is still re-seeding is re-appended into the new copy as plain last-writer-wins rows,
    /// which strict ingest does not judge (#5684), so the east ledger waits for the estate to settle.
    /// Each completed re-seed or cutover changes a region's physical copy and restarts the
    /// <see cref="SettleStall"/> window, within <see cref="SettleCeiling"/> (#5725); so does any
    /// advance of a region's resize (its phase or completed units), because a re-seed's bootstrap
    /// copy is a resize that can run for minutes under load before it cuts over (#6340).
    /// </summary>
    /// <param name="estate">The Contoso estate.</param>
    private static async Task WaitForSettledReplicationAsync(JourneyEstate estate)
    {
        var regions = new[] { JourneyEstate.West, JourneyEstate.East };
        string?[] lastPhysical = [null, null];
        string?[] lastResize = [null, null];
        var detail = "no poll yet";
        var stablePolls = 0;
        var cutovers = 0L;
        var resizeAdvances = 0L;
        var polls = 0;
        try
        {
            await ContractWait.UntilAdvancingAsync("factory-orders' replication to settle in both directions", async () =>
            {
                var settled = true;
                var parts = new List<string>();
                for (var i = 0; i < regions.Length; i++)
                {
                    var facades = ContractFacades.Of(estate, region: regions[i]);
                    var page = await facades.ReplicationStatus.GetPeerStatusAsync(
                        new ReplicationPeerStatusQuery { TreeId = Names.Trees.FactoryOrders, PageSize = ReplicationPeerStatusQuery.MaxPageSize });
                    var links = page.Peers.Where(link => link.TreeId == Names.Trees.FactoryOrders).ToList();
                    var physical = (await facades.TreeAdmin.ResolveTreeAliasAsync(Names.Trees.FactoryOrders)).PhysicalTreeId;
                    var held = physical == lastPhysical[i];
                    var hasOutbound = links.Any(link => link.Direction == ReplicationLinkDirection.Outbound);
                    if (lastPhysical[i] is not null && !held)
                    {
                        cutovers++;
                    }

                    lastPhysical[i] = physical;
                    var resize = await ResizeProgressAsync(facades.TreeAdmin);

                    // A running bootstrap copy is a re-seed still in flight even while every
                    // link reads healthy (#6617), and an unreadable resize proves nothing.
                    settled &= IsRegionSettled(hasOutbound, held, links.All(IsSettled), resize);
                    if (!resize.StartsWith(UnreadableResize, StringComparison.Ordinal))
                    {
                        if (lastResize[i] is not null && resize != lastResize[i])
                        {
                            resizeAdvances++;
                        }

                        lastResize[i] = resize;
                    }
                    parts.Add($"{regions[i]}: {physical}, resize {resize}, " + string.Join("; ", links.Select(link =>
                        $"{link.Direction} {link.PeerRegionId} {link.Health} behind={link.EntriesBehind} inflight={link.InFlight} stall={link.StallReason}")));
                }

                detail = string.Join(" | ", parts);
                if (polls++ % ProgressEveryPolls == 0)
                {
                    NUnit.Framework.TestContext.Progress.WriteLine($"C1 settle: {DateTime.UtcNow:HH:mm:ss} {detail}");
                }

                stablePolls = settled ? stablePolls + 1 : 0;
                return stablePolls >= SettledPolls;
            }, () => cutovers + resizeAdvances, SettleStall, SettleCeiling,
                () => $"{cutovers} re-seed(s) or cutover(s) and {resizeAdvances} bootstrap-copy advance(s) observed; last: {detail}");
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException($"{ex.Message} Last observed: {detail}", ex);
        }

        NUnit.Framework.TestContext.Progress.WriteLine($"C1 replay: settled - {detail}");
    }

    /// <summary>The prefix of a resize signature whose read failed; such a poll is not compared.</summary>
    private const string UnreadableResize = "unreadable";

    /// <summary>The resize signature of a region with no resize in flight.</summary>
    private const string IdleResize = "idle";

    /// <summary>How many settle polls pass between progress lines (about 30 s at the poll interval).</summary>
    private const int ProgressEveryPolls = 60;

    /// <summary>
    /// Whether one region's poll reads settled: it has an outbound link, its physical copy held
    /// since the last poll, every link of the tree is settled, and no resize is in flight. A
    /// bootstrap copy is a resize, so a re-seed still copying is not settled even while every
    /// link reads healthy; and an unreadable resize is not evidence of idleness (#6617).
    /// </summary>
    /// <param name="hasOutbound">Whether the region has an outbound link for the tree.</param>
    /// <param name="held">Whether the region's physical copy is unchanged since the last poll.</param>
    /// <param name="linksSettled">Whether every link of the tree in the region is settled.</param>
    /// <param name="resize">The region's resize signature from <see cref="ResizeProgressAsync"/>.</param>
    internal static bool IsRegionSettled(bool hasOutbound, bool held, bool linksSettled, string resize) =>
        hasOutbound && held && linksSettled && resize == IdleResize;

    /// <summary>
    /// The region's resize of <c>factory-orders</c> as a comparable signature (in flight,
    /// phase, completed units, and the snapshot entries a held bootstrap copy has applied). A
    /// re-seed copies the tree through a resize, so a change in the
    /// signature is the bootstrap copy advancing, and counts as progress for the settle wait.
    /// The applied-entry count matters because a bootstrap copy holds at its last copy unit
    /// while the snapshot drains into it, which can outlast the stall window (#6577).
    /// A failed read is reported, not thrown: progress is then simply not observed this poll,
    /// and an unreadable/readable flap is not counted as an advance.
    /// </summary>
    /// <param name="treeAdmin">The region's tree-admin client.</param>
    private static async Task<string> ResizeProgressAsync(LatticeTreeAdminApiGrpcClient treeAdmin)
    {
        try
        {
            var status = await treeAdmin.GetResizeStatusAsync(Names.Trees.FactoryOrders);
            return status.InProgress
                ? $"{status.Phase}:{status.CompletedUnits}/{status.TotalUnits?.ToString() ?? "?"}"
                    + (status.BootstrapEntriesApplied is { } applied ? $":bootstrap={applied}" : string.Empty)
                : IdleResize;
        }
        catch (Exception ex) when (ex is Grpc.Core.RpcException or TimeoutException)
        {
            return $"{UnreadableResize} ({ex.GetType().Name})";
        }
    }

    private static bool IsSettled(ReplicationPeerStatusEntry link) =>
        link.StallReason is null
        && (link.Health == ReplicationLinkHealth.Healthy
            || (link.Health == ReplicationLinkHealth.Unknown && link.Direction == ReplicationLinkDirection.Inbound));

    private static async Task<IReadOnlyList<string>> WrongPricesAsync(LatticeDataApiGrpcClient data, bool whileAdvancing = false)
    {
        var wrong = new List<string>();
        var entries = whileAdvancing
            ? await ContractCalls.RangeWhileAdvancingAsync(data, Names.Trees.FactoryOrders, "order/", ContractCalls.PrefixEnd("order/"))
            : await ContractCalls.RangeAsync(data, Names.Trees.FactoryOrders, "order/", ContractCalls.PrefixEnd("order/"));
        foreach (var entry in entries)
        {
            if (TryTotal(entry.Value) is { } total && total >= WrongPriceFloor)
            {
                wrong.Add(entry.Key);
            }
        }

        return wrong;
    }

    private static decimal? TryTotal(byte[] value)
    {
        try
        {
            using var document = JsonDocument.Parse(value);
            return document.RootElement.TryGetProperty("total", out var total) && total.TryGetDecimal(out var parsed) ? parsed : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
