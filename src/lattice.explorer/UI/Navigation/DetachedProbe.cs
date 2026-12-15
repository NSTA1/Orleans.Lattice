namespace Orleans.Lattice.Explorer.UI.Navigation;

/// <summary>
/// One in-flight probe that outlives the directory's time-box: a check that stops
/// waiting leaves the probe running, and the next check for the same caller joins
/// it instead of starting it again.
/// </summary>
/// <typeparam name="T">
/// The probe's answer; <see langword="default"/> reads as "not answered".
/// </typeparam>
/// <remarks>
/// <para>
/// On a busy cluster a probe can take longer than the directory waits. Were it
/// cancelled with the check, every recheck and every navigation would restart it
/// from nothing and the area would never be answered (#6114, #6703). The probe
/// instead runs on its own token, bounded by <see cref="Lifetime"/> and cancelled
/// by <see cref="Reset"/>, and each waiter only stops waiting for it.
/// </para>
/// <para>
/// A completed probe's answer is handed to one waiter: when every waiter stopped
/// waiting before it finished, the next check for the same caller (within
/// <see cref="Lifetime"/>) receives it rather than starting over. Once a waiter has
/// received it the probe is never reused: its owner remembers the answer, and an
/// unanswered result must be asked again. A probe cancelled by <see cref="Reset"/>
/// or by its lifetime reads as unanswered.
/// </para>
/// </remarks>
internal class DetachedProbe<T> : IDisposable
{
    /// <summary>The longest a probe runs, or its unreceived answer is kept, once nobody may be left to join it.</summary>
    public static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(2);

    private readonly object _gate = new();
    private Task<T?>? _probe;
    private object? _key;
    private CancellationTokenSource? _cancellation;
    private long _startedAt;
    private bool _received;

    /// <summary>Joins the running probe for <paramref name="key"/>, or starts one.</summary>
    /// <param name="key">The caller the probe answers for; a probe for another caller is cancelled and replaced.</param>
    /// <param name="probe">Starts the probe on the token it is given.</param>
    /// <param name="cancellationToken">Stops this waiter waiting; the probe runs on.</param>
    /// <returns>The probe's answer; <see langword="default"/> when it was not answered.</returns>
    public Task<T?> JoinAsync(object key, Func<CancellationToken, Task<T?>> probe, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(probe);

        Task<T?> running;
        lock (_gate)
        {
            if (!JoinableLocked(key))
            {
                CancelLocked();
                var cancellation = new CancellationTokenSource(Lifetime);
                _cancellation = cancellation;
                _key = key;
                _received = false;
                _startedAt = Environment.TickCount64;
                _probe = RunAsync(probe, cancellation.Token);
            }

            running = _probe!;
        }

        return ReceiveAsync(running, cancellationToken);
    }

    /// <summary>Cancels the running probe, and drops any unreceived answer, so the next check starts afresh.</summary>
    public void Reset()
    {
        lock (_gate)
        {
            CancelLocked();
        }
    }

    /// <inheritdoc />
    public void Dispose() => Reset();

    private bool JoinableLocked(object key)
    {
        if (_probe is null || !Equals(_key, key))
        {
            return false;
        }

        if (!_probe.IsCompleted)
        {
            return true;
        }

        return !_received && Environment.TickCount64 - _startedAt < (long)Lifetime.TotalMilliseconds;
    }

    private async Task<T?> ReceiveAsync(Task<T?> running, CancellationToken cancellationToken)
    {
        T? answer;
        try
        {
            answer = await running.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch when (!cancellationToken.IsCancellationRequested)
        {
            // The probe itself faulted: that is its answer, received here.
            MarkReceived(running);
            throw;
        }

        MarkReceived(running);
        return answer;
    }

    private void MarkReceived(Task<T?> running)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_probe, running))
            {
                _received = true;
            }
        }
    }

    private static async Task<T?> RunAsync(Func<CancellationToken, Task<T?>> probe, CancellationToken cancellationToken)
    {
        // Yield first, so the probe never runs inline under the caller's lock.
        await Task.Yield();
        try
        {
            return await probe(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return default;
        }
    }

    private void CancelLocked()
    {
        if (_cancellation is { } cancellation)
        {
            // Not disposed: the probe may still be observing its token. The lifetime
            // timer releases the source once it fires.
            cancellation.Cancel();
        }

        _cancellation = null;
        _probe = null;
        _key = null;
        _received = false;
    }
}
