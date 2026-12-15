namespace Orleans.Lattice.Explorer.EndToEnd.Hosts.Silo;

/// <summary>
/// A test-only hold on forced storage-usage measurements, armed through
/// <c>/e2e/storage-usage-hold</c> when the fault seams are on. While an arm is live, every
/// forced (<c>forceRefresh: true</c>) per-tree measurement this silo serves waits before it
/// reads a shard, so a re-measure is still walking when a journey presses Stop (A8). An arm
/// is bounded by <see cref="MaximumHold"/>, lapses at its deadline, and is withdrawn at once by
/// <see cref="Release"/>; a held measurement also ends at once when its call is cancelled.
/// </summary>
internal sealed class JourneyStorageUsageRefreshHold(TimeProvider clock)
{
    /// <summary>The longest hold an arm may ask for.</summary>
    public static readonly TimeSpan MaximumHold = TimeSpan.FromMinutes(3);

    private readonly object _gate = new();
    private DateTimeOffset _until;
    private CancellationTokenSource? _released;

    /// <summary>Arms the hold, ending <paramref name="hold"/> from now; replaces any earlier arm.</summary>
    /// <param name="hold">How long from now the hold lasts; at most <see cref="MaximumHold"/>.</param>
    /// <returns>When the hold ends.</returns>
    public DateTimeOffset Arm(TimeSpan hold)
    {
        if (hold <= TimeSpan.Zero || hold > MaximumHold)
        {
            throw new ArgumentOutOfRangeException(nameof(hold), hold, $"A hold lasts more than 0 and at most {MaximumHold.TotalSeconds:0} seconds.");
        }

        lock (_gate)
        {
            _released?.Cancel();
            _released = new CancellationTokenSource();
            _until = clock.GetUtcNow() + hold;
            return _until;
        }
    }

    /// <summary>Withdraws the hold, releasing every measurement it is holding.</summary>
    /// <returns>Whether a hold was armed.</returns>
    public bool Release()
    {
        lock (_gate)
        {
            if (_released is null)
            {
                return false;
            }

            _released.Cancel();
            _released = null;
            return true;
        }
    }

    /// <summary>Waits until the live arm's deadline or its release; returns at once when none is armed.</summary>
    /// <param name="cancellationToken">The measurement call's cancellation, which ends the hold by throwing.</param>
    public async Task HoldAsync(CancellationToken cancellationToken)
    {
        DateTimeOffset until;
        CancellationToken released;
        lock (_gate)
        {
            if (_released is null)
            {
                return;
            }

            until = _until;
            released = _released.Token;
        }

        var remaining = until - clock.GetUtcNow();
        if (remaining <= TimeSpan.Zero)
        {
            return;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, released);
        try
        {
            await Task.Delay(remaining, clock, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // Released: the measurement goes ahead.
        }
    }
}
