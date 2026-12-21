namespace Orleans.Lattice;

/// <summary>
/// The result of <see cref="IEstateLoadGate.TryAdmit(EstateWorkKind, StorageTargetKey, Nullable{DateTimeOffset})"/>
/// (epic #6907, item #6910): the decision, the deferral stamp to carry, and -
/// for <see cref="EstateAdmissionDecision.Overdue"/> - the trickle tokens to
/// return.
/// </summary>
/// <remarks>
/// A value type, so admitting work allocates nothing. Disposing it returns any
/// trickle token it holds and is a no-op otherwise, so a consumer can wrap every
/// admitted run in <c>using</c> without inspecting the decision. Disposing it
/// more than once is harmless: the gate releases a ticket only while that ticket
/// still holds a token.
/// </remarks>
internal readonly struct EstateAdmission : IDisposable
{
    private readonly IEstateLoadGate? _owner;

    private EstateAdmission(
        EstateAdmissionDecision decision, DateTimeOffset? deferredSince, IEstateLoadGate? owner, long ticket)
    {
        Decision = decision;
        DeferredSince = deferredSince;
        _owner = owner;
        Ticket = ticket;
    }

    /// <summary>What the caller should do with the work.</summary>
    public EstateAdmissionDecision Decision { get; }

    /// <summary>
    /// When the work was first deferred, or <see langword="null"/> when it never
    /// was. On <see cref="EstateAdmissionDecision.Defer"/> this is always set:
    /// keep it and pass it back on the next attempt. On an admission it echoes
    /// the stamp the caller passed in.
    /// </summary>
    public DateTimeOffset? DeferredSince { get; }

    /// <summary>
    /// The trickle-token ticket an <see cref="EstateAdmissionDecision.Overdue"/>
    /// admission holds, or zero.
    /// </summary>
    public long Ticket { get; }

    /// <summary>Whether the caller may run the work now.</summary>
    public bool MayRun => Decision != EstateAdmissionDecision.Defer;

    /// <summary>An admission to run now.</summary>
    /// <param name="deferredSince">The stamp the caller passed in, echoed.</param>
    public static EstateAdmission Admit(DateTimeOffset? deferredSince = null)
        => new(EstateAdmissionDecision.Admit, deferredSince, owner: null, ticket: 0);

    /// <summary>A deferral, carrying the stamp the caller must pass back.</summary>
    /// <param name="deferredSince">When the work was first deferred.</param>
    public static EstateAdmission Defer(DateTimeOffset deferredSince)
        => new(EstateAdmissionDecision.Defer, deferredSince, owner: null, ticket: 0);

    /// <summary>
    /// An overdue admission holding trickle tokens under <paramref name="ticket"/>,
    /// returned to <paramref name="owner"/> on <see cref="Dispose"/>.
    /// </summary>
    /// <param name="deferredSince">When the work was first deferred.</param>
    /// <param name="owner">The gate that issued the tokens.</param>
    /// <param name="ticket">The ticket the tokens are held under; must be positive.</param>
    public static EstateAdmission Overdue(DateTimeOffset deferredSince, IEstateLoadGate owner, long ticket)
    {
        ArgumentNullException.ThrowIfNull(owner);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ticket);
        return new(EstateAdmissionDecision.Overdue, deferredSince, owner, ticket);
    }

    /// <summary>Returns any trickle token this admission holds.</summary>
    public void Dispose() => _owner?.ReleaseTrickleTokens(Ticket);
}
