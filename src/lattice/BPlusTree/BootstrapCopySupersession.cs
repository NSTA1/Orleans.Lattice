namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Classifies the refusal a held-for-bootstrap copy raises once another alias
/// change superseded it (issues #5569 and #6340). A superseded copy can never be
/// cut over, so the receiver must discard it; it must not block on that discard
/// in the turn that found it, or the turn outlives its call timeout before the
/// failure is recorded.
/// </summary>
internal static class BootstrapCopySupersession
{
    /// <summary>
    /// Sentence every supersession refusal ends with, so a caller can classify it
    /// without a dedicated exception type on the wire.
    /// </summary>
    internal const string RefusalMarker = "The bootstrap copy is superseded and must be discarded.";

    /// <summary>
    /// Whether <paramref name="exception"/> is a supersession refusal.
    /// </summary>
    internal static bool IsSupersededRefusal(Exception exception) =>
        exception is InvalidOperationException
        && exception.Message.EndsWith(RefusalMarker, StringComparison.Ordinal);
}
