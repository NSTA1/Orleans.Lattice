using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Shell;

/// <summary>
/// Waits for the connection indicator to read <c>Connected</c> (#6646). <c>Connecting</c> and
/// <c>Reconnecting</c> are transitional: the Explorer still has a probe of the state API in flight,
/// and under load that probe can take longer than any one fixed deadline. A terminal state
/// (<c>Sign-in required</c>, <c>Not configured</c>) fails at once.
/// </summary>
/// <remarks>
/// <c>Disconnected</c> is not terminal (#6657). The console draws it for a connection whose
/// transient failures outlasted its degrade window (<c>Faulted</c> after <c>Reconnecting</c>),
/// and its health monitor keeps probing that connection and returns it to <c>Connected</c> on
/// the next answered probe. A head opened while the cluster browns out reads it first and
/// recovers, so the wait goes on; one that never recovers fails at the stall window or the
/// ceiling, with the last reading.
/// </remarks>
/// <remarks>
/// The progress is the number of reads the page has answered: while the console keeps rendering
/// a transitional state the wait goes on, up to <see cref="Ceiling"/>; once the page stops
/// answering for <see cref="Stall"/> it fails.
/// </remarks>
internal static class ConnectionWait
{
    /// <summary>The state awaited.</summary>
    public const string Connected = "Connected";

    /// <summary>How long the page may go without answering a read of the indicator.</summary>
    public static readonly TimeSpan Stall = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The absolute bound on the wait. It is far inside every leg's per-test hang budget
    /// (20 minutes for story and harness legs, 95 for isolated and contract legs).
    /// </summary>
    public static readonly TimeSpan Ceiling = TimeSpan.FromMinutes(5);

    private static readonly string[] Terminal = ["Sign-in required", "Not configured"];

    // "Disconnected" is checked before "Connected" can match it as a substring.
    private static readonly string[] Transitional = ["Reconnecting", "Connecting", "Disconnected"];

    /// <summary>What an indicator reading means for the wait.</summary>
    public enum Reading
    {
        /// <summary>Nothing readable yet, or a word the wait does not know: keep waiting.</summary>
        Pending,

        /// <summary>A transitional or recoverable state (Connecting, Reconnecting, Disconnected): keep waiting.</summary>
        Transitional,

        /// <summary>Connected: the wait is over.</summary>
        Connected,

        /// <summary>A terminal state: fail at once.</summary>
        Terminal,
    }

    /// <summary>Classifies the indicator's text. Matching is ordinal, so <c>Disconnected</c> never reads as connected.</summary>
    /// <param name="text">The indicator's text, or <see langword="null"/>.</param>
    public static Reading Classify(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return Reading.Pending;
        }

        if (Terminal.Any(word => text.Contains(word, StringComparison.Ordinal)))
        {
            return Reading.Terminal;
        }

        if (Transitional.Any(word => text.Contains(word, StringComparison.Ordinal)))
        {
            return Reading.Transitional;
        }

        return text.Contains(Connected, StringComparison.Ordinal) ? Reading.Connected : Reading.Pending;
    }

    /// <summary>
    /// Reads the indicator until it reads <c>Connected</c>, failing at once on a terminal state,
    /// and otherwise when the page stops answering for <paramref name="stall"/> or after
    /// <paramref name="ceiling"/> in all.
    /// </summary>
    /// <param name="where">Where the indicator is read, for the failure's message.</param>
    /// <param name="read">One read of the indicator's text; <see langword="null"/> when the page did not answer it.</param>
    /// <param name="stall">How long the page may go without answering.</param>
    /// <param name="ceiling">The absolute bound on the wait.</param>
    /// <exception cref="InvalidOperationException">The indicator read a terminal state.</exception>
    /// <exception cref="TimeoutException">The page stopped answering, or the state did not settle by the ceiling.</exception>
    public static async Task UntilConnectedAsync(string where, Func<Task<string?>> read, TimeSpan stall, TimeSpan ceiling)
    {
        ArgumentNullException.ThrowIfNull(read);
        long answered = 0;
        string? last = null;
        await ContractWait.UntilAdvancingAsync(
            $"the connection indicator {where} reaching '{Connected}'",
            async () =>
            {
                var text = await read();
                if (text is null)
                {
                    return false;
                }

                answered++;
                last = text.Trim();
                return Classify(last) switch
                {
                    Reading.Connected => true,
                    Reading.Terminal => throw new InvalidOperationException(
                        $"The connection indicator {where} reads '{last}', a terminal state, while '{Connected}' was expected."),
                    _ => false,
                };
            },
            () => answered,
            stall,
            ceiling,
            () => $"{answered} reads answered, last reading '{last ?? "(none)"}'");
    }
}
