namespace Orleans.Lattice.Replication;

/// <summary>
/// Wire-shaped request DTO carrying the routing and identity arguments
/// for the cross-cluster saga control RPCs
/// (<c>Prepare</c>, <c>Commit</c>, <c>Abort</c>, <c>GetStatus</c>) the
/// <c>orleans.lattice.replication.LatticeSaga</c> service exposes. A
/// single request shape is reused across all four methods; the gRPC
/// method itself distinguishes the imperative operation, so no
/// discriminator field is carried on the DTO.
/// <para>
/// The DTO is independent of the gRPC binding so it can be reused by
/// any future transport that chooses to share the same wire shape.
/// Orleans serializer is the canonical encoder; the alias is stable
/// (<see cref="ReplicationTypeAliases.SagaControlRequest"/>).
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(ReplicationTypeAliases.SagaControlRequest)]
[Immutable]
public readonly record struct SagaControlRequest
{
    /// <summary>
    /// Stable identifier of the saga this control message targets. The
    /// participant keys its durable prepared/committed/aborted state by
    /// this id; must be non-empty.
    /// </summary>
    [Id(0)] public string SagaId { get; init; }

    /// <summary>
    /// Logical tree id the saga's mutation targets on the participant
    /// cluster. Must be non-empty.
    /// </summary>
    [Id(1)] public string TargetTree { get; init; }

    /// <summary>
    /// Identifier of the content manifest describing the mutation the
    /// saga proposes to apply. The participant uses it to correlate the
    /// prepared payload; may be empty for control messages that do not
    /// reference a manifest (for example a bare <c>GetStatus</c>).
    /// </summary>
    [Id(2)] public string ManifestId { get; init; }

    /// <summary>
    /// Stable cluster id of the coordinator that owns the saga. Carried
    /// so the participant can attribute the decision and so the
    /// transport-security peer-authorization gate can confirm the caller
    /// is a known peer before any participant state changes.
    /// </summary>
    [Id(3)] public string CoordinatorClusterId { get; init; }

    /// <summary>
    /// When set, identifies the captured backup <b>set</b> this saga restores as
    /// one atomic unit; the participant expands it into the set's member trees
    /// (via the backup set read seam) and fences, builds, commits, or aborts every
    /// hosted member tree as one group. <c>null</c> for an ordinary single-tree
    /// restore, where <see cref="TargetTree"/> and <see cref="ManifestId"/> alone
    /// describe the target. Additive and default-safe: a single-tree caller leaves
    /// it unset and the participant takes the unchanged single-tree path.
    /// </summary>
    [Id(4)] public string? SetId { get; init; }

    /// <summary>
    /// The cluster asking for the saga's decision on a <c>GetDecision</c> call
    /// (issue #4637): a prepared participant whose cutover-fence timer expired.
    /// Never an authorization input supplied by the caller: the receiving
    /// transport overwrites it with the authenticated, transport-stamped origin
    /// cluster before the request reaches the coordinator, which then checks it
    /// against the saga's own recorded participant set. Ignored by every other
    /// verb; <see langword="null"/> when unset.
    /// </summary>
    [Id(5)] public string? RequesterClusterId { get; init; }

    /// <summary>
    /// Identifies which run of the saga this control message belongs to. A saga id
    /// is derived deterministically from what it restores, so restoring the same
    /// backup again after a revert reuses the id: the coordinator retires its
    /// completed verdict and starts a new run, stamping a strictly later epoch. A
    /// participant that still holds the terminal state of an earlier run resets
    /// and prepares afresh only for a strictly newer epoch, rather than
    /// re-attaching to the old vote (issue #6383), and never applies a commit or
    /// abort carrying a different run's epoch. Zero means unknown (a sender that
    /// predates the field), which keeps the original idempotent re-attach.
    /// </summary>
    [Id(6)] public long RunEpoch { get; init; }
}
