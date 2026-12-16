using Orleans.Serialization.Cloning;

namespace Orleans.Lattice.Replication;

/// <summary>
/// Thrown by
/// <see cref="ILatticeReplicationConfigAuthority.EnableReplicationAsync"/> when
/// an enable request would change the merge mode of a tree that is already
/// enabled. A populated tree's merge mode is effectively immutable: it must
/// match the tree's CRDT semantics, and silently switching it risks
/// last-writer-wins data loss. The sanctioned way to change a mode is to
/// <see cref="ILatticeReplicationConfigAuthority.DisableReplicationAsync">disable</see>
/// the tree and then re-enable it under the new mode. Re-enable requests a
/// bootstrap only when the caller supplies a bootstrap source and the tree has data.
/// <para>
/// This is raised in two cases: the tree is enabled under an unambiguous mode
/// that differs from the requested one, or the tree's mode is currently
/// <see cref="LatticeReplicationConfigEntry.HasAmbiguousMode">ambiguous</see>
/// (concurrent clusters assigned divergent modes) and must be cleared by a
/// disable-then-re-enable before a new mode can be fixed. Re-enabling under the
/// <i>same</i> unambiguous mode is idempotent and does <b>not</b> throw.
/// </para>
/// <para>
/// It derives from <see cref="System.InvalidOperationException"/> for
/// backwards compatibility, but that inheritance is a hazard rather than a
/// convenience: a broad <c>catch (InvalidOperationException)</c> absorbs the
/// rejection and typically retries, which cannot succeed because the tree's
/// mode is not changed by re-issuing the same request - an ambiguous mode must
/// be cleared by a disable-then-re-enable first. This type therefore implements
/// <see cref="ILatticeDomainFault"/>, so a broad handler declines it with
/// <c>catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)</c>.
/// The typed slot lets the API facade surface the mode-change rejection
/// explicitly, and catching this type by name remains correct.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(ReplicationTypeAliases.LatticeReplicationModeChangeRejectedException)]
public sealed class LatticeReplicationModeChangeRejectedException : InvalidOperationException, ILatticeDomainFault
{
    /// <summary>
    /// The target tree id whose in-place mode change was rejected. Empty on the
    /// context-free constructors.
    /// </summary>
    [Id(0)]
    public string TreeId { get; }

    /// <summary>
    /// The wire merge mode the rejected enable requested.
    /// </summary>
    [Id(1)]
    public LatticeMergeMode RequestedMode { get; }

    /// <summary>
    /// The tree's current unambiguous merge mode, or the default value when the
    /// current mode is ambiguous (see <see cref="CurrentModeAmbiguous"/>).
    /// </summary>
    [Id(2)]
    public LatticeMergeMode CurrentMode { get; }

    /// <summary>
    /// <see langword="true"/> when the tree's current mode is ambiguous
    /// (more than one live value), so <see cref="CurrentMode"/> is not
    /// meaningful and the tree must be disabled then re-enabled to clear the
    /// ambiguity.
    /// </summary>
    [Id(3)]
    public bool CurrentModeAmbiguous { get; }

    /// <summary>
    /// Initialises a new instance with no diagnostic message and empty context.
    /// Provided to satisfy the framework's exception construction contract;
    /// production throw sites use the context-carrying overload.
    /// </summary>
    public LatticeReplicationModeChangeRejectedException()
    {
        TreeId = string.Empty;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic message and
    /// empty context.
    /// </summary>
    /// <param name="message">Diagnostic context describing the rejected mode change.</param>
    public LatticeReplicationModeChangeRejectedException(string message) : base(message)
    {
        TreeId = string.Empty;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic message and
    /// wrapped inner exception, and empty context.
    /// </summary>
    /// <param name="message">Diagnostic context describing the rejected mode change.</param>
    /// <param name="innerException">The underlying cause.</param>
    public LatticeReplicationModeChangeRejectedException(string message, Exception innerException)
        : base(message, innerException)
    {
        TreeId = string.Empty;
    }

    /// <summary>
    /// Initialises a new instance carrying the target tree id, the current mode
    /// (or ambiguity flag), and the requested mode. The primary production throw
    /// shape.
    /// </summary>
    /// <param name="message">Actionable context instructing the operator to disable then re-enable.</param>
    /// <param name="treeId">The target tree id whose in-place mode change was rejected.</param>
    /// <param name="requestedMode">The merge mode the rejected enable requested.</param>
    /// <param name="currentMode">The tree's current unambiguous mode, or the default value when ambiguous.</param>
    /// <param name="currentModeAmbiguous">Whether the current mode is ambiguous.</param>
    public LatticeReplicationModeChangeRejectedException(
        string message,
        string treeId,
        LatticeMergeMode requestedMode,
        LatticeMergeMode currentMode,
        bool currentModeAmbiguous) : base(message)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        TreeId = treeId;
        RequestedMode = requestedMode;
        CurrentMode = currentMode;
        CurrentModeAmbiguous = currentModeAmbiguous;
    }
}

/// <summary>
/// Same-silo deep-copier for <see cref="LatticeReplicationModeChangeRejectedException"/>. Orleans deep-copies a grain result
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
internal sealed class LatticeReplicationModeChangeRejectedExceptionCopier : IDeepCopier<LatticeReplicationModeChangeRejectedException>
{
    /// <inheritdoc />
    public LatticeReplicationModeChangeRejectedException? DeepCopy(LatticeReplicationModeChangeRejectedException? input, CopyContext context) => input;
}
