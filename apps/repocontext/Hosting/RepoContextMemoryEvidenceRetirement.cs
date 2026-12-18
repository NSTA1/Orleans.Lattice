namespace Orleans.Lattice.Api.Mcp.RepoContext.Host;

/// <summary>
/// The result of applying <see cref="RepoContextMemoryAdmission.RetireEvidenceKey"/> to
/// the recorded heap history, before admission is evaluated (issue #6873).
/// </summary>
/// <param name="Outcome">Whether a retirement was requested and whether it was applied.</param>
/// <param name="Effective">
/// The record admission should evaluate against: the recorded observation unchanged
/// unless <paramref name="Outcome"/> is <see cref="RepoContextMemoryRetirementOutcome.Retired"/>,
/// in which case its exhaustion evidence is removed and the retired ceiling is marked.
/// </param>
/// <param name="RetiredBytes">
/// The recorded exhaustion ceiling that was retired, or <see langword="null"/> unless
/// <paramref name="Outcome"/> is <see cref="RepoContextMemoryRetirementOutcome.Retired"/>.
/// </param>
/// <param name="Message">
/// The operator-facing explanation of what was retired and why, or why nothing was;
/// <see langword="null"/> only when no retirement was requested.
/// </param>
public readonly record struct RepoContextMemoryEvidenceRetirement(
    RepoContextMemoryRetirementOutcome Outcome,
    RepoContextMemoryObservation? Effective,
    long? RetiredBytes,
    string? Message);
