using System.Runtime.CompilerServices;
using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// The progress-aware wait's contract (#5724, #5725): it returns once the condition holds, keeps
/// waiting past the stall window while the work advances, fails when the work stops advancing,
/// and fails at the ceiling however steadily the work advances, naming the progress reached.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ContractWaitSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    /// <summary>A condition that holds returns at once.</summary>
    [Test]
    public async Task A_condition_that_holds_returns()
    {
        await ContractWait.UntilAdvancingAsync("the self-test", () => Task.FromResult(true), () => 0, Stall, TimeSpan.FromMinutes(1), () => "none");
    }

    /// <summary>Work that advances on every poll outlasts the stall window until the condition holds.</summary>
    [Test]
    public async Task Advancing_work_outlasts_the_stall_window()
    {
        var progress = 0L;
        var clock = System.Diagnostics.Stopwatch.StartNew();

        await ContractWait.UntilAdvancingAsync(
            "the self-test",
            () => Task.FromResult(++progress > 0 && clock.Elapsed > Stall * 2),
            () => progress,
            Stall,
            TimeSpan.FromMinutes(1),
            () => progress.ToString(System.Globalization.CultureInfo.InvariantCulture));

        Assert.That(clock.Elapsed, Is.GreaterThan(Stall * 2));
    }

    /// <summary>Work that stops advancing fails after the stall window, naming its progress.</summary>
    [Test]
    public void Stalled_work_fails_and_names_its_progress()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.UntilAdvancingAsync(
            "the self-test", () => Task.FromResult(false), () => 7, Stall, TimeSpan.FromMinutes(1), () => "7 of 9"));

        Assert.That(ex!.Message, Does.Contain("made no progress").And.Contain("7 of 9"));
    }

    /// <summary>Work that keeps advancing still fails at the ceiling.</summary>
    [Test]
    public void Advancing_work_fails_at_the_ceiling()
    {
        var progress = 0L;

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.UntilAdvancingAsync(
            "the self-test", () => Task.FromResult(++progress < 0), () => progress, Stall, Stall, () => "advancing"));

        Assert.That(ex!.Message, Does.Contain("ceiling"));
    }

    /// <summary>An operation that keeps completing units outlasts the stall window and its success is returned.</summary>
    [Test]
    public async Task An_advancing_operation_outlasts_the_stall_window_and_succeeds()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var units = 0L;

        var done = await ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Status(clock.Elapsed > Stall * 2 ? LatticeOperationState.Succeeded : LatticeOperationState.Running, ++units)),
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(done.State, Is.EqualTo(LatticeOperationState.Succeeded));
    }

    /// <summary>An operation that stops advancing times out, naming its trajectory and leaving its last status readable.</summary>
    [Test]
    public void A_stalled_operation_times_out_with_its_last_status()
    {
        var last = new StrongBox<LatticeOperationStatus?>();

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Status(LatticeOperationState.Running, 3)),
            Stall,
            TimeSpan.FromMinutes(1),
            last));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.Message, Does.Contain("made no progress").And.Contain("Running/migrating 3"));
            Assert.That(last.Value!.IsTerminal, Is.False);
        });
    }

    /// <summary>An operation not terminal at the deadline times out naming the last status it read.</summary>
    [Test]
    public void A_fixed_deadline_wait_names_the_last_status_on_timeout()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Status(LatticeOperationState.Running, 5)),
            TimeSpan.FromSeconds(1)));

        Assert.That(ex!.Message, Does.Contain("Timed out").And.Contain("Last status: Running/migrating 5."));
    }

    /// <summary>An operation whose total grows while it gains on it converges, and its success is returned.</summary>
    [Test]
    public async Task An_operation_that_gains_on_a_growing_total_converges_and_succeeds()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var polls = 0L;

        var done = await ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () =>
            {
                polls++;
                var state = clock.Elapsed > Stall * 2 ? LatticeOperationState.Succeeded : LatticeOperationState.Running;
                return Task.FromResult<LatticeOperationStatus?>(Status(state, units: 2 * polls, total: 1_000 + polls));
            },
            Stall,
            TimeSpan.FromMinutes(1),
            convergence: TimeSpan.FromSeconds(1));

        Assert.That(done.State, Is.EqualTo(LatticeOperationState.Succeeded));
    }

    /// <summary>An operation whose total grows as fast as it advances never converges, and times out naming it.</summary>
    [Test]
    public void An_operation_that_advances_but_never_gains_on_its_total_fails_as_not_converging()
    {
        var polls = 0L;

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () =>
            {
                polls++;
                return Task.FromResult<LatticeOperationStatus?>(Status(LatticeOperationState.Running, units: polls, total: 100 + polls));
            },
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(1),
            convergence: TimeSpan.FromSeconds(1)));

        Assert.That(ex!.Message, Does.Contain("not converging").And.Contain("Running/migrating"));
    }

    /// <summary>
    /// A migration that builds in back-pressured bursts, each gap longer than a fixed deadline
    /// would allow but shorter than its stall window, still converges and succeeds (#6433).
    /// </summary>
    [Test]
    public async Task A_bursty_migration_whose_gaps_stay_under_the_stall_window_succeeds()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var burst = TimeSpan.FromSeconds(1.5);

        var done = await ContractWait.SucceededWhileAdvancingAsync(
            "the self-test migration",
            () =>
            {
                var bursts = (long)(clock.Elapsed / burst);
                var state = bursts >= 3 ? LatticeOperationState.Succeeded : LatticeOperationState.Running;
                return Task.FromResult<LatticeOperationStatus?>(Status(state, units: 32 * bursts, total: 96));
            },
            Stall,
            TimeSpan.FromMinutes(1),
            convergence: Stall);

        Assert.That(done.State, Is.EqualTo(LatticeOperationState.Succeeded));
    }

    /// <summary>
    /// The re-migration's bounds are a hang guard that fits the contract leg (#6433): its stall
    /// and convergence windows sit under its ceiling, and C3's chain of waits - about 15 minutes
    /// of prerequisites, the remediation ceiling, the re-migration ceiling and about 4 minutes of
    /// C3 itself - fits inside <c>HANGS["contract"]</c>, read from the planner.
    /// </summary>
    [Test]
    public void The_re_migration_bounds_fit_the_contract_legs_hang_budget()
    {
        var plan = File.ReadAllText(Path.Combine(Estate.JourneyPaths.RepositoryRoot, ".github", "workflows", "explorer-journeys-plan.py"));
        var match = System.Text.RegularExpressions.Regex.Match(plan, @"^HANGS = \{[^}]*""contract"":\s*(\d+)", System.Text.RegularExpressions.RegexOptions.Multiline);
        Assert.That(match.Success, Is.True, "HANGS[\"contract\"] was not found in explorer-journeys-plan.py.");
        var hang = TimeSpan.FromMinutes(int.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));
        var bounds = Contracts.Contoso.U2Contract.MigrationBounds;

        Assert.Multiple(() =>
        {
            Assert.That(bounds.Stall, Is.LessThan(bounds.Ceiling));
            Assert.That(bounds.Convergence, Is.LessThan(bounds.Ceiling));
            Assert.That(
                TimeSpan.FromMinutes(15) + Contracts.Contoso.U2Contract.RemediationCeiling + bounds.Ceiling + TimeSpan.FromMinutes(4),
                Is.LessThan(hang));
        });
    }

    private static LatticeOperationStatus Status(LatticeOperationState state, long units, long total) => Status(state, units) with { TotalUnits = total };

    /// <summary>
    /// A migration's progress in #6541: Build advances, then the migration defers to
    /// <c>WaitingForAliasOperation</c> behind a re-seed bootstrap copy past the stall window, and
    /// succeeds once the copy lets the alias go.
    /// </summary>
    private static Func<Task<LatticeOperationStatus?>> MigrationDeferredBehindBootstrapCopy()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        return () => Task.FromResult<LatticeOperationStatus?>(
            clock.Elapsed < Stall / 2 ? Status(LatticeOperationState.Running, 32, 384) with { Phase = "Build" }
            : clock.Elapsed < Stall * 3 ? Status(LatticeOperationState.Running, 0) with { Phase = "WaitingForAliasOperation" }
            : Status(LatticeOperationState.Succeeded, 384, 384));
    }

    private static (TimeSpan Stall, TimeSpan Convergence, TimeSpan Ceiling) MigrationTestBounds =>
        (Stall, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));

    /// <summary>
    /// A migration deferred behind a bootstrap copy that holds its tree's alias waits out the copy
    /// rather than failing on the stall check (#6541): the migration wait honours the alias wait.
    /// </summary>
    [Test]
    public async Task A_migration_waiting_on_a_named_alias_holder_does_not_stall()
    {
        await Contracts.Contoso.U2Contract.AwaitMigrationAsync(
            "the self-test migration",
            MigrationDeferredBehindBootstrapCopy(),
            Contracts.Contoso.U2Contract.AliasWait(() => Task.FromResult<string?>("the re-seed bootstrap copy of t")),
            MigrationTestBounds);
    }

    /// <summary>
    /// Without an alias wait the same migration fails on the stall check, as C1's re-migration did
    /// in #6541; this is why every migration on a re-seeded tree passes one.
    /// </summary>
    [Test]
    public void A_migration_without_an_alias_wait_stalls_behind_a_bootstrap_copy()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => Contracts.Contoso.U2Contract.AwaitMigrationAsync(
            "the self-test migration",
            MigrationDeferredBehindBootstrapCopy(),
            aliasWait: null,
            MigrationTestBounds));

        Assert.That(ex!.Message, Does.Contain("made no progress"));
    }

    private static ContractWait.ExternalWait Wait(TimeSpan ceiling, Func<string?> holder) =>
        new("waiting", ceiling, () => Task.FromResult(holder()));

    private static LatticeOperationStatus Waiting() => Status(LatticeOperationState.Running, 0) with { Phase = "waiting" };

    /// <summary>An operation waiting on a named holder outlasts the stall window, and succeeds once the holder lets go.</summary>
    [Test]
    public async Task A_wait_on_a_named_holder_does_not_stall()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();

        var done = await ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(clock.Elapsed > Stall * 3
                ? Status(LatticeOperationState.Succeeded, 1)
                : Waiting()),
            Stall,
            TimeSpan.FromMinutes(1),
            externalWait: Wait(TimeSpan.FromMinutes(1), () => "the resize of t"));

        Assert.That(done.State, Is.EqualTo(LatticeOperationState.Succeeded));
    }

    /// <summary>A wait on a named holder fails at the wait's own ceiling, naming the holder.</summary>
    [Test]
    public void A_wait_on_a_named_holder_fails_at_its_ceiling_naming_the_holder()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Waiting()),
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(1),
            externalWait: Wait(Stall, () => "the resize of t")));

        Assert.That(ex!.Message, Does.Contain("waited in waiting").And.Contain("the resize of t"));
    }

    /// <summary>A wait whose holder the harness cannot name is judged by the stall check as before.</summary>
    [Test]
    public void A_wait_on_an_unnamed_holder_still_stalls()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Waiting()),
            Stall,
            TimeSpan.FromMinutes(1),
            externalWait: Wait(TimeSpan.FromMinutes(1), () => null)));

        Assert.That(ex!.Message, Does.Contain("made no progress"));
    }

    /// <summary>A stall after a named wait ends names the holder the operation last waited on.</summary>
    [Test]
    public void A_stall_after_a_named_wait_names_the_last_holder()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(clock.Elapsed < Stall ? Waiting() : Status(LatticeOperationState.Running, 4)),
            Stall,
            TimeSpan.FromMinutes(1),
            externalWait: Wait(TimeSpan.FromMinutes(1), () => "the resize of t")));

        Assert.That(ex!.Message, Does.Contain("made no progress").And.Contain("last waiting holder: the resize of t"));
    }

    private static ContractWait.ExternalWait Wait(TimeSpan ceiling, Func<string?> holder, Func<string?> signature) =>
        new("waiting", ceiling, () => Task.FromResult(holder()), new ContractWait.HolderProgress(() => Task.FromResult(signature()), Stall));

    /// <summary>
    /// A named holder whose own progress does not move fails after the holder stall window,
    /// long before the alias ceiling (#6593: C1's re-migration waited on a resize whose Snapshot
    /// phase retried forever, until the leg's hang guard killed the testhost).
    /// </summary>
    [Test]
    public void A_wait_on_a_stuck_named_holder_fails_at_the_holder_stall_window()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Waiting()),
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(1),
            externalWait: Wait(TimeSpan.FromMinutes(1), () => "the resize of t", () => "Snapshot:3/8")));

        Assert.That(ex!.Message, Does.Contain("the resize of t").And.Contain("has not moved from Snapshot:3/8"));
        Assert.That(clock.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)));
    }

    /// <summary>A named holder whose progress keeps moving outlasts the holder stall window.</summary>
    [Test]
    public async Task A_wait_on_an_advancing_named_holder_does_not_stall()
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var applied = 0;

        var done = await ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(clock.Elapsed > Stall * 3
                ? Status(LatticeOperationState.Succeeded, 1)
                : Waiting()),
            Stall,
            TimeSpan.FromMinutes(1),
            externalWait: Wait(TimeSpan.FromMinutes(1), () => "the resize of t", () => $"Bootstrap:0/1:bootstrap={++applied}"));

        Assert.That(done.State, Is.EqualTo(LatticeOperationState.Succeeded));
    }

    /// <summary>An unreadable holder poll does not restart the alias ceiling (#6593).</summary>
    [Test]
    public void An_unreadable_holder_poll_does_not_restart_the_ceiling()
    {
        var polls = 0;
        var wait = new ContractWait.ExternalWait(
            "waiting",
            Stall,
            () => ++polls % 2 == 0
                ? throw new Grpc.Core.RpcException(new Grpc.Core.Status(Grpc.Core.StatusCode.Unavailable, "slow"))
                : Task.FromResult<string?>("the resize of t"));

        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractWait.SucceededWhileAdvancingAsync(
            "the self-test operation",
            () => Task.FromResult<LatticeOperationStatus?>(Waiting()),
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(1),
            externalWait: wait));

        Assert.That(ex!.Message, Does.Contain("waited in waiting").And.Contain("the resize of t"));
    }

    /// <summary>A budgeted step still running when the budget runs out fails naming that step (#6593).</summary>
    [Test]
    public async Task A_budget_overrun_names_the_step_it_was_waiting_on()
    {
        var budget = new ContractBudget("the self-test chapter", Stall);
        await budget.StepAsync("a quick step", () => Task.CompletedTask);

        var ex = Assert.ThrowsAsync<TimeoutException>(() => budget.StepAsync("the stuck step", () => Task.Delay(Timeout.Infinite)));

        Assert.That(ex!.Message, Does.Contain("the self-test chapter").And.Contain("still waiting on the stuck step"));
    }

    private static LatticeOperationStatus Status(LatticeOperationState state, long units) => new()
    {
        OperationId = "op",
        Kind = "self-test",
        Scope = new LatticeOperationScope { TenantId = "default" },
        State = state,
        Phase = "migrating",
        CompletedUnits = units,
    };
}
