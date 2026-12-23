namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Spaces the workload's writes evenly, at no more than so many a second over all writers, until it
/// is lifted. Two builds can then be compared at the same write rate (#6949).
/// </summary>
internal sealed class OraclePace(double perSecond, TimeProvider time)
{
    private readonly Lock _gate = new();
    private readonly CancellationTokenSource _lifted = new();
    private DateTimeOffset _next = DateTimeOffset.MinValue;

    /// <summary>Lets every write through at once, from now on.</summary>
    public void Lift() => _lifted.Cancel();

    /// <summary>Waits for this write's turn.</summary>
    public async Task WaitAsync()
    {
        TimeSpan wait;
        lock (_gate)
        {
            var now = time.GetUtcNow();
            var turn = _next > now ? _next : now;
            _next = turn + TimeSpan.FromSeconds(1 / perSecond);
            wait = turn - now;
        }

        if (wait > TimeSpan.Zero && !_lifted.IsCancellationRequested)
        {
            await Task.Delay(wait, time, _lifted.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}
