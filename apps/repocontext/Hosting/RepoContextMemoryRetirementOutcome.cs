namespace Orleans.Lattice.Api.Mcp.RepoContext.Host;

/// <summary>
/// What became of an operator's request to retire recorded heap-exhaustion evidence
/// through <see cref="RepoContextMemoryAdmission.RetireEvidenceKey"/>.
/// </summary>
public enum RepoContextMemoryRetirementOutcome
{
    /// <summary>No retirement was requested: the setting is unset or blank.</summary>
    NotRequested = 0,

    /// <summary>
    /// The setting named the recorded exhaustion ceiling exactly, and the evidence was
    /// retired. Admission no longer has a recorded exhaustion to refuse on.
    /// </summary>
    Retired = 1,

    /// <summary>
    /// A retirement was requested but not applied: the value did not name the recorded
    /// ceiling exactly, there was no evidence on record to retire, or the same token was
    /// already spent on an earlier retirement. The recorded evidence is kept unchanged.
    /// </summary>
    Declined = 2,
}
