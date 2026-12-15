namespace Orleans.Lattice.Apps;

/// <summary>
/// Why an <see cref="IAppActivationPipeline"/> run failed, or <see cref="None"/> when it
/// succeeded. Every failure is reported as a value, never as an exception into silo startup.
/// </summary>
[GenerateSerializer, Alias(AppActivationTypeAliases.AppActivationFailure)]
public enum AppActivationFailure
{
    /// <summary>The run succeeded.</summary>
    None = 0,

    /// <summary>The app has no registry record for the tenant.</summary>
    NotInstalled = 1,

    /// <summary>The app's registry state does not permit the requested operation.</summary>
    InvalidTransition = 2,

    /// <summary>The stored capability ceiling was not consented for the stored version.</summary>
    CeilingNotPinned = 3,

    /// <summary>
    /// Membership is not registered, so every caller is anonymous with no groups and every app
    /// rule would be unmatchable. The App to Auth to Membership chain is incomplete.
    /// </summary>
    MembershipNotRegistered = 4,

    /// <summary>The authorization policy store is not registered, so app rules cannot be persisted.</summary>
    AuthorizationNotRegistered = 5,

    /// <summary>The app source could not supply the app (not found, identity mismatch, or duplicate registration).</summary>
    SourceUnavailable = 6,

    /// <summary>The app source supplies a different version from the installed one.</summary>
    VersionMismatch = 7,

    /// <summary>The manifest failed to parse or validate.</summary>
    InvalidManifest = 8,

    /// <summary>A declared role requests operations or scopes beyond the consented capability ceiling.</summary>
    CeilingExceeded = 9,

    /// <summary>A stored role binding names a role the manifest does not declare.</summary>
    UnknownRoleBinding = 10,

    /// <summary>Creating, recovering, or soft-deleting one of the app's structural trees failed.</summary>
    TreeProvisioningFailed = 11,

    /// <summary>Writing or withdrawing the app's owned authorization rules failed.</summary>
    RulePersistenceFailed = 12,

    /// <summary>The registry record changed concurrently and the transition could not be applied.</summary>
    RegistryConflict = 13,

    /// <summary>An unexpected error occurred; the diagnostics carry its description.</summary>
    Faulted = 14,

    /// <summary>A declared replication mode differs from the previously enabled mode or is ambiguous.</summary>
    ReplicationModeChangeRejected = 15,

    /// <summary>Replication prerequisites, such as a configured cluster id, are not satisfied.</summary>
    ReplicationPreconditionFailed = 16,

    /// <summary>Reading or writing the runtime replication enrolment failed.</summary>
    ReplicationEnrolmentFailed = 17,

    /// <summary>
    /// Re-verifying the install's tree ownership claims found a tree it cannot own: another install
    /// owns it, it is a pre-existing unowned structural tree, a derived copy, or another tree's alias
    /// target. Nothing is provisioned and any rules left from an earlier activation are withdrawn.
    /// </summary>
    TreeOwnershipConflict = 18,

    /// <summary>
    /// The installed manifest requests app UI bridge grants beyond the ones the operator consented to, for
    /// example after an upgrade that adds a bridge operation. The app cannot activate until the bridge
    /// consent is updated, and any rules left from an earlier activation are withdrawn.
    /// </summary>
    BridgeConsentRequired = 19,

    /// <summary>
    /// A stored role binding names a group in the reserved tenant-group namespace (<c>t/...</c>) that is
    /// not a group of the installing tenant - another tenant's group, or an id that is not a well-formed
    /// tenant group id. Bindings may name only cluster groups or the installing tenant's own groups. The
    /// app cannot activate until the role is bound again, and any rules left from an earlier activation
    /// are withdrawn.
    /// </summary>
    AppRoleBindingTenantMismatch = 20,

    /// <summary>
    /// A step of the run was refused by storage back-pressure (a <see cref="LatticeSaturatedException"/>):
    /// the store shed the call on purpose, so the failure is transient rather than a fault of the app or
    /// its manifest. The run fails closed like any other failure, and running the operation again after a
    /// short backoff converges, because every activation step is idempotent.
    /// </summary>
    Saturated = 21,

    /// <summary>
    /// A step of the run timed out inside the cluster (a <see cref="TimeoutException"/>, typically an
    /// Orleans response timeout to a grain the step called), so its outcome is unknown rather than a
    /// fault of the app or its manifest. The run fails closed without withdrawing rules left from an
    /// earlier activation, and running the operation again converges, because every activation step is
    /// idempotent.
    /// </summary>
    TimedOut = 22,
}
