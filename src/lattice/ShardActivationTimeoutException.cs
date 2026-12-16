using Orleans.Serialization.Cloning;

namespace Orleans.Lattice;

/// <summary>
/// Thrown by <c>ShardRootGrain</c> when its one-time activation-readiness
/// seed exceeds the per-tree
/// <see cref="Orleans.Lattice.LatticeOptions.ActivationReadyTimeout"/>
/// deadline (default 15 seconds). The seed runs the chain of cross-grain
/// awaits a brand-new or freshly-reactivated shard performs the first time
/// it prepares for an operation: the defensive state re-read, the
/// tree-registry registration, the deterministic root-leaf init pair, and
/// the initial shard-state write. During a startup reshard or membership
/// change Orleans can park one of those messages and the seed is abandoned
/// by the deadline; this exception surfaces that abandonment.
/// <para>
/// <b>The exception is retriable.</b> Every cross-grain step in the seed is
/// idempotent on retry: the registry registration by contract, the leaf-init
/// pair by its cycle-1 guard, the shard-state write by the
/// re-read-and-recheck at the top of the slow path. A caller that observes
/// this exception should re-invoke the same operation after a short backoff;
/// the next attempt runs against refreshed routing once the cold-start race
/// has settled. The public <see cref="ILattice"/> operators that drive the
/// seed transparently absorb a small bounded number of these and re-issue
/// against the same grain, so external callers normally do not see the
/// exception. It is exposed publicly as a typed surface for code that wants
/// to detect it explicitly (e.g. host-startup orchestrators that want to
/// stamp a custom log line, or test harnesses that want to assert on the
/// retry path).
/// </para>
/// <para>
/// The typed slots (<see cref="TreeId"/>, <see cref="ShardIndex"/>,
/// <see cref="TimeoutSeconds"/>) carry the per-occurrence attribution.
/// </para>
/// <para>
/// It derives from <see cref="System.TimeoutException"/> for backwards
/// compatibility. Unlike most of the domain-fault family, a bounded retry is
/// genuinely the right remediation here, and the internal retry loop that
/// catches this type by name performs exactly that; a broad
/// <c>catch (TimeoutException)</c> that retries is therefore not actively
/// harmful. It is nonetheless a domain condition rather than an ambient I/O
/// timeout, so this type implements <see cref="ILatticeDomainFault"/> to let a
/// handler that must distinguish the two decline it with
/// <c>catch (TimeoutException ex) when (ex is not ILatticeDomainFault)</c>.
/// Catching this type by name remains correct and is unaffected.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.ShardActivationTimeout)]
public sealed class ShardActivationTimeoutException : TimeoutException, ILatticeDomainFault
{
    /// <summary>
    /// Initialises a new instance with no diagnostic context. Provided to
    /// satisfy the framework's exception construction contract; production
    /// throw sites use the message + inner-exception overload.
    /// </summary>
    public ShardActivationTimeoutException() { }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic message.
    /// </summary>
    public ShardActivationTimeoutException(string message) : base(message) { }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic message and
    /// wrapped inner exception (typically the underlying
    /// <see cref="System.OperationCanceledException"/> raised when the
    /// deadline fired).
    /// </summary>
    public ShardActivationTimeoutException(string message, Exception innerException)
        : base(message, innerException) { }

    /// <summary>
    /// The tree whose shard-root seed was abandoned.
    /// </summary>
    [Id(0)] public string TreeId { get; set; } = string.Empty;

    /// <summary>
    /// The physical shard index whose seed was abandoned.
    /// </summary>
    [Id(1)] public int ShardIndex { get; set; }

    /// <summary>
    /// The per-attempt deadline that fired, expressed in seconds for
    /// wire-format stability across hosts whose <see cref="System.TimeSpan"/>
    /// serialisation might differ.
    /// </summary>
    [Id(2)] public double TimeoutSeconds { get; set; }
}

/// <summary>
/// Same-silo deep-copier for <see cref="ShardActivationTimeoutException"/>. Orleans deep-copies a grain result
/// across an in-process (co-located) boundary instead of serialising it, and the
/// generated copier for a <c>[GenerateSerializer]</c> exception deriving from a BCL
/// exception subclass requests a copier for that base type, which Orleans does not
/// provide - so a same-silo throw would fail with an opaque <c>KeyNotFoundException</c>
/// ("Could not find a base type copier for ...") and mask the real, actionable fault.
/// An exception is immutable once constructed, so returning the same instance is a
/// correct deep copy and keeps the typed exception intact (the cross-silo serialise
/// path is unaffected).
/// </summary>
[RegisterCopier]
internal sealed class ShardActivationTimeoutExceptionCopier : IDeepCopier<ShardActivationTimeoutException>
{
    /// <inheritdoc />
    public ShardActivationTimeoutException? DeepCopy(ShardActivationTimeoutException? input, CopyContext context) => input;
}
