namespace Orleans.Lattice;

/// <summary>
/// The estate load-shedding state machine of one storage target (epic #6907,
/// item #6910). Pure: it takes the time as an argument, owns no timer, records
/// no metric and writes no log, and it is not thread-safe - the caller
/// serialises every call (the governor locks the instance) and acts on the
/// transitions it returns.
/// </summary>
/// <remarks>
/// <para>
/// <b>States.</b> <see cref="EstateLoadState.Normal"/> moves to
/// <see cref="EstateLoadState.Shedding"/> on any trip (fast in).
/// <see cref="EstateLoadState.Shedding"/> moves to
/// <see cref="EstateLoadState.Resuming"/> once the recovery window has passed
/// with no trip (slow out). <see cref="EstateLoadState.Resuming"/> moves back to
/// <see cref="EstateLoadState.Shedding"/> on any trip, and to
/// <see cref="EstateLoadState.Normal"/> after the paced release below.
/// </para>
/// <para>
/// <b>Paced release (issue #3402).</b> Resuming admits at most
/// <see cref="ReleaseBatch"/> items per release window of
/// <see cref="WindowLength"/>, starting at <see cref="InitialReleaseBatch"/>.
/// A window whose batch was exhausted - some caller was refused - doubles the
/// batch for the next; the first window in which every caller fit releases the
/// target to <see cref="EstateLoadState.Normal"/>. The release is
/// level-triggered: every window of the resuming state releases a batch,
/// whether or not anything changed, so the residue a metered window leaves is
/// drained by the windows after it rather than stranded. Doubling bounds the
/// resume to about log2 of the backlog in windows, so no caller is metered for
/// long, while the first batches - the ones that meet storage just after it
/// recovered - stay small.
/// </para>
/// <para>
/// <b>Overdue trickle.</b> Work deferred for the maximum deferral may run while
/// the target would otherwise defer it, holding the target's single trickle
/// token. The token goes to the oldest waiting contender: an overdue caller is
/// refused while an older one has asked within
/// <see cref="TrickleContenderTimeout"/>, so a contender that stops asking is
/// presumed gone and cannot hold the queue. A token held for longer than the
/// lease is reclaimed, so a holder that never returns it cannot stop overdue
/// work for good.
/// </para>
/// </remarks>
internal sealed class EstateLoadTargetMachine
{
    /// <summary>The length of one evaluation and release window.</summary>
    internal static readonly TimeSpan WindowLength = TimeSpan.FromSeconds(5);

    /// <summary>The batch of the first release window after recovery.</summary>
    internal const int InitialReleaseBatch = 4;

    /// <summary>The ceiling the release batch stops doubling at.</summary>
    internal const int MaxReleaseBatch = 1 << 20;

    /// <summary>
    /// How long an overdue contender keeps its place in the trickle queue
    /// without asking again.
    /// </summary>
    internal static readonly TimeSpan TrickleContenderTimeout = TimeSpan.FromMinutes(1);

    private readonly TimeSpan _recoveryWindow;
    private readonly TimeSpan _tokenLease;
    private readonly SortedSet<long> _contenderStamps = [];
    private readonly Dictionary<long, long> _contenderSeen = [];

    private int _state;
    private DateTimeOffset _episodeStart;
    private DateTimeOffset _lastTripAt;
    private DateTimeOffset _releaseWindowStart;
    private int _releaseBatch;
    private int _releasedInWindow;
    private int _refusedInWindow;
    private long _tokenTicket;
    private DateTimeOffset _tokenTakenAt;
    private int _deferred;
    private int _overdue;
    private int _resumed;

    /// <summary>Creates the machine of one target, in <see cref="EstateLoadState.Normal"/>.</summary>
    /// <param name="target">The storage target.</param>
    /// <param name="recoveryWindow">How long the target must stay clean before it resumes; must be positive.</param>
    /// <param name="tokenLease">How long a trickle token may be held before it is reclaimed; must be positive.</param>
    internal EstateLoadTargetMachine(StorageTargetKey target, TimeSpan recoveryWindow, TimeSpan tokenLease)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(recoveryWindow, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(tokenLease, TimeSpan.Zero);
        Target = target;
        _recoveryWindow = recoveryWindow;
        _tokenLease = tokenLease;
    }

    /// <summary>The storage target this machine judges.</summary>
    internal StorageTargetKey Target { get; }

    /// <summary>The current state. A volatile read, safe without the caller's lock.</summary>
    internal EstateLoadState State => (EstateLoadState)Volatile.Read(ref _state);

    /// <summary>The batch of the current release window; zero outside <see cref="EstateLoadState.Resuming"/>.</summary>
    internal int ReleaseBatch => _releaseBatch;

    /// <summary>Items released in the current release window.</summary>
    internal int ReleasedInWindow => _releasedInWindow;

    /// <summary>The ticket holding the trickle token, or zero when it is free.</summary>
    internal long TokenTicket => _tokenTicket;

    /// <summary>Overdue callers waiting for the trickle token.</summary>
    internal int ContenderCount => _contenderStamps.Count;

    /// <summary>
    /// Records a trip of <paramref name="cause"/> at <paramref name="now"/>.
    /// </summary>
    /// <returns>The move into <see cref="EstateLoadState.Shedding"/>, or <see langword="null"/> when already shedding.</returns>
    internal EstateLoadTransition? Trip(DateTimeOffset now, EstateLoadCause cause, string? evidence)
    {
        _lastTripAt = now;
        var from = State;
        switch (from)
        {
            case EstateLoadState.Normal:
                _episodeStart = now;
                _deferred = 0;
                _overdue = 0;
                _resumed = 0;
                break;
            case EstateLoadState.Resuming:
                ClearRelease();
                break;
            default:
                return null;
        }

        SetState(EstateLoadState.Shedding);
        return Transition(from, EstateLoadState.Shedding, cause, evidence, now);
    }

    /// <summary>
    /// Brings the machine up to <paramref name="now"/>: a shedding target that
    /// has been clean for the recovery window resumes, and a resuming target
    /// closes its release window when it has run its length.
    /// </summary>
    /// <returns>The transition taken, or <see langword="null"/>. At most one per call.</returns>
    internal EstateLoadTransition? Evaluate(DateTimeOffset now)
    {
        switch (State)
        {
            case EstateLoadState.Shedding when now - _lastTripAt >= _recoveryWindow:
                SetState(EstateLoadState.Resuming);
                _releaseBatch = InitialReleaseBatch;
                StartReleaseWindow(now);
                return Transition(EstateLoadState.Shedding, EstateLoadState.Resuming, EstateLoadCause.Recovered, null, now);

            case EstateLoadState.Resuming when now - _releaseWindowStart >= WindowLength:
                // A window none of whose callers was refused, or a further whole
                // window gone by unobserved (no caller asked, or it would have
                // closed this one), means demand now fits: release the target.
                if (_refusedInWindow == 0 || now - _releaseWindowStart >= WindowLength + WindowLength)
                {
                    var released = Transition(EstateLoadState.Resuming, EstateLoadState.Normal, EstateLoadCause.Released, null, now);
                    SetState(EstateLoadState.Normal);
                    ClearRelease();
                    _contenderStamps.Clear();
                    _contenderSeen.Clear();
                    return released;
                }

                _releaseBatch = Math.Min(MaxReleaseBatch, _releaseBatch * 2);
                StartReleaseWindow(now);
                return null;

            default:
                return null;
        }
    }

    /// <summary>
    /// Takes one slot of the current release window. Valid only in
    /// <see cref="EstateLoadState.Resuming"/>; a refusal counts as unmet demand,
    /// which keeps the target resuming and doubles the next batch.
    /// </summary>
    /// <param name="deferredWork">Whether the work being released was deferred before.</param>
    /// <returns>Whether a slot was taken.</returns>
    internal bool TryTakeReleaseSlot(bool deferredWork)
    {
        if (State != EstateLoadState.Resuming)
            throw new InvalidOperationException($"A release slot exists only while {EstateLoadState.Resuming}; the target is {State}.");

        if (_releasedInWindow < _releaseBatch)
        {
            _releasedInWindow++;
            if (deferredWork)
                _resumed++;
            return true;
        }

        _refusedInWindow++;
        return false;
    }

    /// <summary>
    /// Returns a slot taken by <see cref="TryTakeReleaseSlot"/> for work that
    /// another target then deferred. A no-op once the window it came from has
    /// closed.
    /// </summary>
    /// <param name="deferredWork">The value passed when the slot was taken.</param>
    internal void ReturnReleaseSlot(bool deferredWork)
    {
        if (State != EstateLoadState.Resuming || _releasedInWindow == 0)
            return;

        _releasedInWindow--;
        if (deferredWork && _resumed > 0)
            _resumed--;
    }

    /// <summary>
    /// Tries to take the trickle token for overdue work first deferred at
    /// <paramref name="deferredSince"/>. The token goes to the oldest waiting
    /// contender; a refused caller is queued as a contender.
    /// </summary>
    /// <param name="now">The current time.</param>
    /// <param name="deferredSince">When the caller's work was first deferred.</param>
    /// <param name="ticket">The caller's ticket; must be positive.</param>
    /// <param name="reclaimedTicket">
    /// The ticket whose token was reclaimed because it outlived the lease, or
    /// zero. The caller releases it everywhere else it is held.
    /// </param>
    /// <returns>Whether the token was taken.</returns>
    internal bool TryTakeTrickleToken(DateTimeOffset now, DateTimeOffset deferredSince, long ticket, out long reclaimedTicket)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ticket);
        reclaimedTicket = 0;
        if (_tokenTicket != 0 && now - _tokenTakenAt >= _tokenLease)
        {
            reclaimedTicket = _tokenTicket;
            _tokenTicket = 0;
        }

        var stamp = deferredSince.UtcTicks;
        PruneStaleContenders(now);
        if (_tokenTicket == 0 && (_contenderStamps.Count == 0 || _contenderStamps.Min >= stamp))
        {
            _tokenTicket = ticket;
            _tokenTakenAt = now;
            RemoveContender(stamp);
            _overdue++;
            return true;
        }

        _contenderStamps.Add(stamp);
        _contenderSeen[stamp] = now.UtcTicks;
        return false;
    }

    /// <summary>
    /// Returns the trickle token when <paramref name="ticket"/> holds it; a
    /// no-op otherwise.
    /// </summary>
    /// <param name="ticket">The ticket returning the token.</param>
    /// <param name="requeueAt">
    /// For a token taken and then rolled back because another target deferred
    /// the work, the caller's deferral stamp and the time, so it keeps its place
    /// at the head of the queue; <see langword="null"/> for an ordinary release.
    /// </param>
    /// <returns>Whether the token was returned.</returns>
    internal bool ReturnTrickleToken(long ticket, (DateTimeOffset DeferredSince, DateTimeOffset Now)? requeueAt = null)
    {
        if (ticket == 0 || _tokenTicket != ticket)
            return false;

        _tokenTicket = 0;
        if (requeueAt is { } requeue)
        {
            var stamp = requeue.DeferredSince.UtcTicks;
            _contenderStamps.Add(stamp);
            _contenderSeen[stamp] = requeue.Now.UtcTicks;
            if (_overdue > 0)
                _overdue--;
        }

        return true;
    }

    /// <summary>Counts one work item first deferred on this target during the episode.</summary>
    internal void NoteDeferred() => _deferred++;

    private void PruneStaleContenders(DateTimeOffset now)
    {
        var cutoff = (now - TrickleContenderTimeout).UtcTicks;
        while (_contenderStamps.Count > 0)
        {
            var head = _contenderStamps.Min;
            if (_contenderSeen.TryGetValue(head, out var seen) && seen >= cutoff)
                return;

            RemoveContender(head);
        }
    }

    private void RemoveContender(long stamp)
    {
        _contenderStamps.Remove(stamp);
        _contenderSeen.Remove(stamp);
    }

    private void StartReleaseWindow(DateTimeOffset now)
    {
        _releaseWindowStart = now;
        _releasedInWindow = 0;
        _refusedInWindow = 0;
    }

    private void ClearRelease()
    {
        _releaseBatch = 0;
        _releasedInWindow = 0;
        _refusedInWindow = 0;
    }

    private void SetState(EstateLoadState state) => Volatile.Write(ref _state, (int)state);

    private EstateLoadTransition Transition(
        EstateLoadState from, EstateLoadState to, EstateLoadCause cause, string? evidence, DateTimeOffset now)
        => new(Target, from, to, cause, evidence, now - _episodeStart, _deferred, _overdue, _resumed);
}
