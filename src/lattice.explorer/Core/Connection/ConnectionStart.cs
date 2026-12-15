namespace Orleans.Lattice.Explorer.Core.Connection;

/// <summary>
/// Lets session initialisation start a connection without waiting for the
/// endpoint's first answer.
/// </summary>
/// <remarks>
/// <see cref="ILatticeStateConnection.ConfigureAsync"/> rebuilds the channel and
/// reports <see cref="LatticeConnectionState.Connecting"/> synchronously, then
/// probes the endpoint, which has no deadline of its own. Loading the stored
/// configuration and credential must not wait on that probe: a busy or
/// unresponsive cluster would hold the whole shell on its loading skeleton until
/// it answered (#6594). The outcome is reported through
/// <see cref="ILatticeStateConnection.Status"/>, which the chrome already shows,
/// and the connection's health monitor keeps probing a connecting endpoint.
/// </remarks>
internal static class ConnectionStart
{
    /// <summary>Lets <paramref name="probe"/> finish in the background, observing its outcome.</summary>
    /// <param name="probe">The connect task returned by <see cref="ILatticeStateConnection.ConfigureAsync"/>.</param>
    public static void Detach(Task probe)
    {
        ArgumentNullException.ThrowIfNull(probe);
        _ = ObserveAsync(probe);
    }

    private static async Task ObserveAsync(Task probe)
    {
        try
        {
            await probe.ConfigureAwait(false);
        }
        catch
        {
            // The probe reports a fault through the connection status; the only
            // exception it surfaces is a cancellation, which is benign here.
        }
    }
}
