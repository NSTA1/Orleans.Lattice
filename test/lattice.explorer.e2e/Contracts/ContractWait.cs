using System.Runtime.CompilerServices;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

/// <summary>
/// Bounded waits for the estate's asynchronous state: a background operation reaching a
/// terminal state, a projection catching up, a peer region converging. Every wait has a
/// deadline and names what it waited for, so a seeder never hangs and never passes silently.
/// </summary>
public static class ContractWait
{
    /// <summary>The default deadline for a wait.</summary>
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromMinutes(3);

    private static readonly TimeSpan Poll = TimeSpan.FromMilliseconds(500);

    /// <summary>Waits until <paramref name="condition"/> holds, retrying a transient gRPC failure as not yet.</summary>
    /// <param name="what">What is awaited, for the timeout's message.</param>
    /// <param name="condition">The condition.</param>
    /// <param name="timeout">The deadline; <see cref="DefaultTimeout"/> by default.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <exception cref="TimeoutException">The condition did not hold in time.</exception>
    public static async Task UntilAsync(string what, Func<Task<bool>> condition, TimeSpan? timeout = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var deadline = DateTime.UtcNow + (timeout ?? DefaultTimeout);
        Exception? last = null;
        while (true)
        {
            var attempt = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                if (await condition())
                {
                    return;
                }
            }
            catch (RpcException ex) when (IsTransient(ex.StatusCode))
            {
                last = ex;
                ContractRetries.Record(what, attempt.Elapsed, $"{ex.StatusCode}: {ex.Status.Detail}");
            }

            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException(
                    $"Timed out after {(timeout ?? DefaultTimeout).TotalSeconds:0} seconds waiting for {what}." +
                    (last is null ? string.Empty : $" Last transient failure: {last.Message}"));
            }

            await Task.Delay(Poll, cancellationToken);
        }
    }

    /// <summary>
    /// Waits until <paramref name="condition"/> holds on every running silo of
    /// <paramref name="region"/>, each asked directly rather than through the gateway. State
    /// that converges per silo - the authorization policy snapshot each silo rebuilds from the
    /// cluster's policy epoch - is settled only once every silo agrees: one agreeing answer
    /// through the gateway proves nothing about the silo the next call lands on.
    /// </summary>
    /// <param name="what">What is awaited, for the timeout's message.</param>
    /// <param name="estate">The estate.</param>
    /// <param name="user">The subject id each silo is asked as.</param>
    /// <param name="condition">The condition, asked of one silo through its invoker.</param>
    /// <param name="region">The region; <see cref="JourneyEstate.West"/> by default.</param>
    /// <param name="timeout">The deadline; <see cref="DefaultTimeout"/> by default.</param>
    /// <param name="tenant">The tenant each silo is asked under, as the user's console asserts it; none by default.</param>
    /// <exception cref="TimeoutException">Some silo did not agree in time; the message names those that had not.</exception>
    public static async Task UntilEverySiloAsync(
        string what,
        JourneyEstate estate,
        string user,
        Func<CallInvoker, Task<bool>> condition,
        string region = JourneyEstate.West,
        TimeSpan? timeout = null,
        string? tenant = null)
    {
        ArgumentNullException.ThrowIfNull(estate);
        ArgumentNullException.ThrowIfNull(condition);
        var pending = new List<int>();
        try
        {
            await UntilAsync(what + " on every silo", async () =>
            {
                var silos = estate.SiloInvokers(user, region, tenant);
                if (silos.Count == 0)
                {
                    throw new InvalidOperationException($"No silo of region '{region}' is running to ask about {what}.");
                }

                pending.Clear();
                foreach (var (silo, invoker) in silos)
                {
                    if (!await condition(invoker.Intercept(TransientReadRetryInterceptor.Instance)))
                    {
                        pending.Add(silo.Index);
                    }
                }

                return pending.Count == 0;
            }, timeout);
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException($"{ex.Message} Silos not yet agreeing: {string.Join(", ", pending)}.", ex);
        }
    }

    /// <summary>
    /// Waits until <paramref name="condition"/> holds while the awaited work keeps advancing: the
    /// wait fails when <paramref name="progress"/> has not changed for <paramref name="stall"/>,
    /// or when <paramref name="ceiling"/> has elapsed in all, so work whose length scales with its
    /// size is judged by whether it moves, never by one fixed deadline. A transient gRPC failure
    /// counts as not yet.
    /// </summary>
    /// <param name="what">What is awaited, for the timeout's message.</param>
    /// <param name="condition">The condition; it also refreshes what <paramref name="progress"/> reads.</param>
    /// <param name="progress">The work's progress as last observed; any change counts as an advance.</param>
    /// <param name="stall">How long the work may go without advancing.</param>
    /// <param name="ceiling">The absolute deadline, however steadily the work advances.</param>
    /// <param name="describe">The progress so far, for the timeout's message.</param>
    /// <param name="holding">
    /// Whether the work is waiting on other work it has named, read after each poll; while it
    /// is, the stall check does not run. <see langword="null"/> when the work never waits.
    /// </param>
    /// <exception cref="TimeoutException">The work stalled, or ran past the ceiling.</exception>
    public static async Task UntilAdvancingAsync(
        string what,
        Func<Task<bool>> condition,
        Func<long> progress,
        TimeSpan stall,
        TimeSpan ceiling,
        Func<string> describe,
        Func<bool>? holding = null)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(progress);
        ArgumentNullException.ThrowIfNull(describe);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var advancedAt = TimeSpan.Zero;
        var observed = progress();
        Exception? last = null;
        while (true)
        {
            var attempt = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                if (await condition())
                {
                    return;
                }
            }
            catch (RpcException ex) when (IsTransient(ex.StatusCode))
            {
                last = ex;
                ContractRetries.Record(what, attempt.Elapsed, $"{ex.StatusCode}: {ex.Status.Detail}");
            }

            var now = clock.Elapsed;
            if (progress() is var current && current != observed)
            {
                observed = current;
                advancedAt = now;
            }

            if (holding?.Invoke() == true)
            {
                advancedAt = now;
            }

            var failure = now - advancedAt > stall
                ? $"{what} made no progress for {stall.TotalSeconds:0} seconds"
                : now > ceiling
                    ? $"{what} was still advancing after the {ceiling.TotalSeconds:0}-second ceiling"
                    : null;
            if (failure is not null)
            {
                throw new TimeoutException(
                    $"Timed out after {now.TotalSeconds:0} seconds: {failure}. Progress: {describe()}." +
                    (last is null ? string.Empty : $" Last transient failure: {last.Message}"));
            }

            await Task.Delay(Poll);
        }
    }

    /// <summary>
    /// Retries a read that ends in a failure state until it succeeds, while the cluster keeps
    /// answering (#6638): after each failed <paramref name="attempt"/>, <paramref name="recover"/>
    /// returns the reader to where it can try again and reports whether the cluster answered it.
    /// The wait fails when nothing (neither an attempt nor a recovery) has been answered for
    /// <paramref name="stall"/>, or when <paramref name="ceiling"/> has elapsed in all. Every
    /// failed attempt is recorded in <see cref="ContractRetries"/>.
    /// </summary>
    /// <param name="what">What is read, for the timeout's message.</param>
    /// <param name="attempt">One attempt: <see langword="null"/> on success, else the failure as the reader states it.</param>
    /// <param name="recover">Readies the next attempt; whether the cluster answered it.</param>
    /// <param name="stall">How long the cluster may go without answering.</param>
    /// <param name="ceiling">The absolute deadline, however often the cluster answers.</param>
    /// <exception cref="TimeoutException">The cluster stopped answering, or the ceiling passed.</exception>
    public static Task UntilAnsweredAsync(
        string what,
        Func<Task<string?>> attempt,
        Func<Task<bool>> recover,
        TimeSpan stall,
        TimeSpan ceiling)
    {
        ArgumentNullException.ThrowIfNull(attempt);
        ArgumentNullException.ThrowIfNull(recover);
        long answered = 0;
        var attempts = 0;
        string? failure = null;
        return UntilAdvancingAsync(
            what,
            async () =>
            {
                attempts++;
                var timer = System.Diagnostics.Stopwatch.StartNew();
                failure = await attempt();
                if (failure is null)
                {
                    return true;
                }

                ContractRetries.Record(what, timer.Elapsed, failure);
                if (await recover())
                {
                    answered++;
                }

                return false;
            },
            () => answered,
            stall,
            ceiling,
            () => $"{attempts} attempts, {answered} recoveries answered; the last failure: {failure}");
    }

    /// <summary>
    /// Runs idempotent work that is a sequence of calls, again from its start on a transient
    /// failure, while the cluster keeps answering its calls (#6642): <paramref name="pass"/>
    /// re-reads state and makes the next call, reporting each call the cluster answered through
    /// the callback it is given, and returns once the work is done. A transient failure in a pass
    /// is recorded in <see cref="ContractRetries"/> and the pass is run again; a non-transient
    /// failure propagates at once. The work fails when no call has been answered for
    /// <paramref name="stall"/>, or when <paramref name="ceiling"/> has elapsed in all.
    /// </summary>
    /// <param name="what">The work, for the timeout's message.</param>
    /// <param name="pass">One pass over the work; it calls its argument after each answered call.</param>
    /// <param name="stall">How long the cluster may go without answering a call.</param>
    /// <param name="ceiling">The absolute deadline, however often the cluster answers.</param>
    /// <exception cref="TimeoutException">The cluster stopped answering, or the ceiling passed.</exception>
    public static Task WhileAnsweringAsync(
        string what,
        Func<Action, Task> pass,
        TimeSpan stall,
        TimeSpan ceiling)
    {
        ArgumentNullException.ThrowIfNull(pass);
        long answered = 0;
        var passes = 0;
        void Answered() => answered++;
        return UntilAdvancingAsync(
            what,
            async () =>
            {
                passes++;
                await pass(Answered);
                return true;
            },
            () => answered,
            stall,
            ceiling,
            () => $"{passes} passes, {answered} calls answered");
    }

    /// <summary>Polls a tracked operation until it is terminal, and requires it to have succeeded.</summary>
    /// <param name="what">The operation, for the failure message.</param>
    /// <param name="status">Reads the operation's status.</param>
    /// <param name="timeout">The deadline; <see cref="DefaultTimeout"/> by default.</param>
    /// <returns>The succeeded operation's status.</returns>
    /// <exception cref="InvalidOperationException">The operation failed or was cancelled.</exception>
    /// <exception cref="TimeoutException">
    /// The operation was not terminal in time; the message carries the last status read, so a
    /// stuck operation and a slow one can be told apart.
    /// </exception>
    public static async Task<LatticeOperationStatus> SucceededAsync(string what, Func<Task<LatticeOperationStatus?>> status, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(status);
        LatticeOperationStatus? last = null;
        try
        {
            await UntilAsync(what, async () =>
            {
                last = await status();
                return last is { IsTerminal: true };
            }, timeout);
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException($"{ex.Message} Last status: {DescribeStatus(last)}.", ex);
        }

        return last!.State == LatticeOperationState.Succeeded
            ? last
            : throw new InvalidOperationException($"{what} ended {last.State} in phase '{last.Phase}': {last.FailureReason}");
    }

    /// <summary>
    /// Polls a tracked operation until it is terminal while it keeps advancing, and requires it to
    /// have succeeded: the wait fails only when the operation's phase and completed units have not
    /// moved for <paramref name="stall"/>, when, given <paramref name="convergence"/>, its backlog
    /// has set no new low for that long, or when <paramref name="ceiling"/> has elapsed, and
    /// reports the trajectory it observed.
    /// </summary>
    /// <param name="what">The operation, for the failure message.</param>
    /// <param name="status">Reads the operation's status.</param>
    /// <param name="stall">How long the operation may go without advancing.</param>
    /// <param name="ceiling">The absolute deadline.</param>
    /// <param name="last">Receives the last status read, also when the wait times out.</param>
    /// <param name="convergence">
    /// How long the operation's backlog - its phase total less its completed units, while the
    /// phase reports a total - may go without reaching a new low within one phase; unbounded
    /// when <see langword="null"/>. An operation whose total grows as fast as it completes
    /// units keeps advancing but never finishes, and only this catches it.
    /// </param>
    /// <param name="externalWait">
    /// A phase in which the operation is waiting on other work rather than stalled; see
    /// <see cref="ExternalWait"/>. <see langword="null"/> when every phase is judged by the
    /// stall check alone.
    /// </param>
    /// <returns>The succeeded operation's status.</returns>
    /// <exception cref="InvalidOperationException">The operation failed or was cancelled.</exception>
    /// <exception cref="TimeoutException">The operation stalled, stopped converging, or ran past the ceiling.</exception>
    public static async Task<LatticeOperationStatus> SucceededWhileAdvancingAsync(
        string what,
        Func<Task<LatticeOperationStatus?>> status,
        TimeSpan stall,
        TimeSpan ceiling,
        StrongBox<LatticeOperationStatus?>? last = null,
        TimeSpan? convergence = null,
        ExternalWait? externalWait = null)
    {
        ArgumentNullException.ThrowIfNull(status);
        last ??= new StrongBox<LatticeOperationStatus?>();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var trajectory = new List<string>();
        (LatticeOperationState, string, int?, long)? seen = null;
        var advances = 0L;
        var backlog = new Convergence();
        var waiting = new ExternalWaitTracker(externalWait);
        await UntilAdvancingAsync(
            what,
            async () =>
            {
                var current = await status();
                last.Value = current;
                if (current is not null && (current.State, current.Phase, current.PhaseIndex, current.CompletedUnits) is var key && key != seen)
                {
                    seen = key;
                    advances++;
                    trajectory.Add($"{current.State}/{current.Phase} {current.CompletedUnits}{(current.TotalUnits is { } total ? $"/{total}" : string.Empty)} at {clock.Elapsed.TotalSeconds:0} s");
                }

                if (current is { IsTerminal: false } && convergence is { } window
                    && backlog.Observe(current, clock.Elapsed) is var sinceLow && sinceLow > window)
                {
                    throw new TimeoutException(
                        $"Timed out after {clock.Elapsed.TotalSeconds:0} seconds: {what} kept advancing, but its backlog set no new "
                        + $"low for {window.TotalSeconds:0} seconds, so it is not converging. Progress: {string.Join(", ", trajectory)}.");
                }

                await waiting.ObserveAsync(current, clock.Elapsed, what, trajectory);
                return current is { IsTerminal: true };
            },
            () => advances,
            stall,
            ceiling,
            () => (trajectory.Count == 0 ? "no status read" : string.Join(", ", trajectory)) + waiting.Describe(),
            () => waiting.Holding);

        var done = last.Value!;
        return done.State == LatticeOperationState.Succeeded
            ? done
            : throw new InvalidOperationException($"{what} ended {done.State} in phase '{done.Phase}': {done.FailureReason}");
    }

    /// <summary>
    /// A phase in which a tracked operation is waiting on other work - a schema remediation in
    /// <c>WaitingForAliasOperation</c> while another operation holds the tree's alias - rather
    /// than making no progress. While the operation is in <paramref name="Phase"/> and
    /// <paramref name="Holder"/> names the same holder as when the wait began, the stall check
    /// does not run; the wait has its own <paramref name="Ceiling"/> instead, and every timeout
    /// names the holder. A wait whose holder the harness cannot name is judged by the stall
    /// check as before.
    /// </summary>
    /// <param name="Phase">The operation's waiting phase.</param>
    /// <param name="Ceiling">How long one continuous wait in <paramref name="Phase"/> may last.</param>
    /// <param name="Holder">
    /// Names the work being waited on, or returns <see langword="null"/> when it cannot be
    /// identified; a transient gRPC failure counts as unidentified. The name is the holder's
    /// identity: a change in it starts a new wait, so it must not carry state that changes
    /// while the same holder runs.
    /// </param>
    /// <param name="Progress">
    /// The holder's own progress, when the harness can observe it (#6593). Naming a holder
    /// pauses the operation's stall check, so without this a holder that is itself stuck - a
    /// resize retrying a failing phase forever - is waited on until <paramref name="Ceiling"/>,
    /// and every restart of the wait restarts that clock. With it, a holder whose progress
    /// signature has not changed for <see cref="HolderProgress.Stall"/> fails the wait at once,
    /// naming the holder and the signature it is stuck at. <see langword="null"/> when the
    /// holder's progress cannot be observed.
    /// </param>
    public sealed record ExternalWait(string Phase, TimeSpan Ceiling, Func<Task<string?>> Holder, HolderProgress? Progress = null);

    /// <summary>The observable progress of an <see cref="ExternalWait"/>'s holder.</summary>
    /// <param name="Signature">
    /// The holder's progress as a comparable signature (its phase, completed units, and so on);
    /// any change counts as the holder advancing. <see langword="null"/> when it cannot be read
    /// this poll, which is neither an advance nor a regression.
    /// </param>
    /// <param name="Stall">How long the holder's signature may stay unchanged while the operation waits on it.</param>
    public sealed record HolderProgress(Func<Task<string?>> Signature, TimeSpan Stall);

    /// <summary>Tracks one continuous <see cref="ExternalWait"/> and its holder.</summary>
    private sealed class ExternalWaitTracker(ExternalWait? wait)
    {
        private TimeSpan? _since;
        private string? _holder;
        private string? _lastHolder;
        private string? _signature;
        private TimeSpan _signatureAt;

        /// <summary>Whether the stall check is paused: the operation waits on a holder the harness has named.</summary>
        public bool Holding { get; private set; }

        public async Task ObserveAsync(LatticeOperationStatus? status, TimeSpan now, string what, List<string> trajectory)
        {
            if (wait is null || status is not { IsTerminal: false } || status.Phase != wait.Phase)
            {
                _since = null;
                _holder = null;
                Holding = false;
                return;
            }

            string? holder;
            try
            {
                holder = await wait.Holder();
            }
            catch (RpcException ex) when (IsTransient(ex.StatusCode))
            {
                // An unreadable poll is not a change of holder: restarting the wait on it would
                // restart the ceiling every time the estate is slow to answer (#6593).
                holder = _since is null ? null : _holder;
            }

            _lastHolder = holder ?? _lastHolder;
            if (_since is null || holder != _holder)
            {
                // A new wait, or one now on a different (or no longer named) holder, starts over.
                _since = now;
                _holder = holder;
                _signature = null;
                _signatureAt = now;
            }

            Holding = holder is not null;
            if (now - _since > wait.Ceiling)
            {
                throw new TimeoutException(
                    $"Timed out after {now.TotalSeconds:0} seconds: {what} waited in {wait.Phase} for "
                    + $"{wait.Ceiling.TotalSeconds:0} seconds on {holder ?? "a holder the harness cannot name"}. "
                    + $"Progress: {string.Join(", ", trajectory)}.{DescribeSignature()}");
            }

            if (holder is not null && wait.Progress is { } progress)
            {
                string? signature;
                try
                {
                    signature = await progress.Signature();
                }
                catch (RpcException ex) when (IsTransient(ex.StatusCode))
                {
                    signature = null;
                }

                if (signature is not null && signature != _signature)
                {
                    _signature = signature;
                    _signatureAt = now;
                }

                if (now - _signatureAt > progress.Stall)
                {
                    throw new TimeoutException(
                        $"Timed out after {now.TotalSeconds:0} seconds: {what} waited in {wait.Phase} on {holder}, "
                        + $"whose progress has not moved from {_signature ?? "an unreadable state"} for "
                        + $"{(now - _signatureAt).TotalSeconds:0} seconds (stall window {progress.Stall.TotalSeconds:0} s), "
                        + $"so the holder itself is stuck. Progress: {string.Join(", ", trajectory)}.");
                }
            }
        }

        public string Describe() =>
            (_lastHolder is null ? string.Empty : $"; last {wait!.Phase} holder: {_lastHolder}") + DescribeSignature();

        private string DescribeSignature() => _signature is null ? string.Empty : $"; holder progress: {_signature}";
    }

    /// <summary>
    /// Tracks the lowest backlog (total less completed units) an operation has reported in its
    /// current phase, and when it was set; a new phase starts a new low.
    /// </summary>
    private sealed class Convergence
    {
        private (string Phase, int? Index)? _phase;
        private long _low;
        private TimeSpan _lowAt;

        /// <summary>
        /// Records <paramref name="status"/> observed at <paramref name="now"/>, and returns how
        /// long ago the phase's backlog last reached a new low; zero while the phase reports no
        /// total.
        /// </summary>
        public TimeSpan Observe(LatticeOperationStatus status, TimeSpan now)
        {
            if (status.TotalUnits is not { } total)
            {
                _phase = null;
                return TimeSpan.Zero;
            }

            var backlog = total - status.CompletedUnits;
            if (_phase != (status.Phase, status.PhaseIndex) || backlog < _low)
            {
                _phase = (status.Phase, status.PhaseIndex);
                _low = backlog;
                _lowAt = now;
            }

            return now - _lowAt;
        }
    }

    /// <summary>An operation status as state, phase and units, for a timeout's message.</summary>
    /// <param name="status">The status, or <see langword="null"/> when none was read.</param>
    /// <returns>The description.</returns>
    public static string DescribeStatus(LatticeOperationStatus? status) => status is null
        ? "none read"
        : $"{status.State}/{status.Phase} {status.CompletedUnits}{(status.TotalUnits is { } total ? $"/{total}" : string.Empty)}";

    /// <summary>Runs <paramref name="call"/>, retrying a transient gRPC failure until the deadline.</summary>
    /// <typeparam name="T">The call's result.</typeparam>
    /// <param name="what">The call, for the timeout's message.</param>
    /// <param name="call">The call.</param>
    /// <param name="timeout">The deadline; <see cref="DefaultTimeout"/> by default.</param>
    public static async Task<T> RetryingAsync<T>(string what, Func<Task<T>> call, TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(call);
        T result = default!;
        await UntilAsync(what, async () =>
        {
            result = await call();
            return true;
        }, timeout);
        return result;
    }

    /// <summary>How long a <see cref="ReadWhileAnsweringAsync{T}"/> read may go without the cluster answering it.</summary>
    public static readonly TimeSpan ReadStall = TimeSpan.FromMinutes(3);

    /// <summary>The absolute deadline of a <see cref="ReadWhileAnsweringAsync{T}"/> read, however often the cluster answers.</summary>
    public static readonly TimeSpan ReadCeiling = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Reads one idempotent value, again on a transient failure, while the cluster keeps answering
    /// the read (#6667). Under a brownout the backup store refuses reads with storage
    /// back-pressure (<c>ResourceExhausted</c>, "the backup store is busy") for longer than the
    /// read interceptor's fixed retry budget, although it answers every one. Such an answered
    /// refusal restarts the stall clock; a read cut off by a deadline, or one that never reaches
    /// the store (<c>Unavailable</c>), is retried but is no answer and leaves the stall clock
    /// where it was. A non-transient failure propagates at once. The read fails when it has not
    /// been answered for <paramref name="stall"/>, or when <paramref name="ceiling"/> has elapsed.
    /// </summary>
    /// <typeparam name="T">The value read.</typeparam>
    /// <param name="what">What is read, for retries and the timeout's message.</param>
    /// <param name="read">The read; it must be side-effect free.</param>
    /// <param name="stall">How long the read may go unanswered; <see cref="ReadStall"/> by default.</param>
    /// <param name="ceiling">The absolute deadline; <see cref="ReadCeiling"/> by default.</param>
    /// <returns>The value the read returned.</returns>
    /// <exception cref="TimeoutException">The read went unanswered for the stall window, or ran past the ceiling.</exception>
    public static async Task<T> ReadWhileAnsweringAsync<T>(string what, Func<Task<T>> read, TimeSpan? stall = null, TimeSpan? ceiling = null)
    {
        ArgumentNullException.ThrowIfNull(read);
        T result = default!;
        long refusals = 0;
        var attempts = 0;
        await UntilAdvancingAsync(
            what,
            async () =>
            {
                attempts++;
                try
                {
                    result = await read();
                    return true;
                }
                catch (RpcException ex) when (IsAnsweredRefusal(ex.StatusCode))
                {
                    refusals++;
                    throw;
                }
            },
            () => refusals,
            stall ?? ReadStall,
            ceiling ?? ReadCeiling,
            () => $"{attempts} attempts, {refusals} answered with a transient refusal");
        return result;
    }

    /// <summary>
    /// Whether a transient failure is the cluster's answer, a refusal it chose to make (storage
    /// back-pressure, an aborted conflict), rather than a call that never reached it or was cut
    /// off by a deadline.
    /// </summary>
    /// <param name="code">The status code.</param>
    public static bool IsAnsweredRefusal(StatusCode code) =>
        code is StatusCode.ResourceExhausted or StatusCode.Aborted;

    /// <summary>Whether a gRPC status is one a retry may clear: the estate settling, not a refusal.</summary>
    /// <param name="code">The status code.</param>
    public static bool IsTransient(StatusCode code) =>
        code is StatusCode.Unavailable or StatusCode.DeadlineExceeded or StatusCode.Internal or StatusCode.Aborted or StatusCode.ResourceExhausted;
}
