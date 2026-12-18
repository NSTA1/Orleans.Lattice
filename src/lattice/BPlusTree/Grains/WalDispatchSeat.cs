using System.Diagnostics;
using System.Runtime.ExceptionServices;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// One batch dispatch's place on a <see cref="WalDispatchCarrier"/>: it waits for
/// the carrier's admission under the dispatch's own deadline, hands the dispatch's
/// grain calls to the carrier, and is finished exactly once when the dispatch is
/// over.
/// </summary>
/// <remarks>
/// <see cref="Settled"/> and <see cref="Finished"/> are read and written only under
/// the carrier's lock.
/// </remarks>
internal sealed class WalDispatchSeat : IWalBatchAppendInvoker
{
    private readonly WalDispatchCarrier _carrier;

    /// <summary>Creates a seat on <paramref name="carrier"/>, which the caller has already boarded.</summary>
    internal WalDispatchSeat(WalDispatchCarrier carrier) => _carrier = carrier;

    /// <summary>Whether this member has submitted its part, or finished without one.</summary>
    internal bool Settled { get; set; }

    /// <summary>Whether this member's dispatch is over.</summary>
    internal bool Finished { get; set; }

    /// <summary>
    /// Waits for the carrier to be admitted, under the same deadline and with the
    /// same failures as a dispatch waiting for a slot of its own
    /// (<see cref="WalCommitLogWriter.PartitionTracker.AcquireAsync"/>): a
    /// <see cref="TimeoutException"/> naming <see cref="LatticeOptions.WalAppendDispatchTimeout"/>
    /// at the deadline, after which the member is no longer aboard, or the
    /// carrier's drain failure.
    /// </summary>
    /// <param name="timeout">The admission deadline.</param>
    /// <param name="cancellationToken">The caller's cancellation.</param>
    /// <returns>The milliseconds spent waiting.</returns>
    internal async Task<double> WaitForAdmissionAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        var startTicks = Stopwatch.GetTimestamp();
        var admitted = _carrier.Admitted;
        try
        {
            if (timeout == Timeout.InfiniteTimeSpan)
            {
                await admitted.WaitAsync(cancellationToken);
            }
            else
            {
                await admitted.WaitAsync(timeout, cancellationToken);
            }
        }
        catch (TimeoutException) when (!admitted.IsFaulted)
        {
            _carrier.Leave(this);
            throw _carrier.Tracker.AdmissionTimeout(timeout);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested && !admitted.IsFaulted)
        {
            _carrier.Leave(this);
            throw;
        }

        return Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds;
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<long>> AppendBatchAsync(IWalShardGrain grain, IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken)
    {
        var outcome = _carrier.TrySubmit(this, grain, entries, stamp: null);
        return outcome is null ? grain.AppendBatchAsync(entries, cancellationToken) : OffsetsAsync(outcome);
    }

    /// <inheritdoc />
    public Task<WalStampedBatchResult> AppendBatchStampedAsync(IWalShardGrain grain, IReadOnlyList<WalRecord> entries, WalAppendStamp stamp, CancellationToken cancellationToken)
    {
        var outcome = _carrier.TrySubmit(this, grain, entries, stamp);
        return outcome is null ? grain.AppendBatchStampedAsync(entries, stamp, cancellationToken) : StampedAsync(outcome);
    }

    /// <summary>Ends this member's dispatch; idempotent.</summary>
    internal void Finish() => _carrier.Finish(this);

    private static async Task<IReadOnlyList<long>> OffsetsAsync(Task<WalMergedAppendOutcome> outcome)
    {
        var result = await outcome;
        if (result.Error is { } error)
        {
            ExceptionDispatchInfo.Throw(error);
        }

        return result.Offsets!;
    }

    private static async Task<WalStampedBatchResult> StampedAsync(Task<WalMergedAppendOutcome> outcome)
    {
        var result = await outcome;
        if (result.Error is { } error)
        {
            ExceptionDispatchInfo.Throw(error);
        }

        return result.Stamped!.Value;
    }
}
