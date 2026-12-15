using System.Collections.Concurrent;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-silo single-flight coalescer for the source-head barrier a first-page
/// history-view read drives on the view's maintainer (issue #6714). The barrier
/// (<see cref="IViewMaintainerGrain.WaitForSourceHeadAsync"/>) drains inside a
/// non-interleaved maintainer turn, so N concurrent readers each issuing their own
/// barrier queue behind one another and a lagging view costs the last of them up
/// to N times the barrier bound. Through this coalescer concurrent readers of the
/// same view on the same silo share barriers instead: at most one is in flight and
/// one is queued per view and admission class.
/// </summary>
/// <remarks>
/// <para>
/// <b>Read-your-writes.</b> The barrier samples the source heads when it starts, so
/// a reader may only share a barrier issued after it arrived. A barrier already in
/// flight when a reader arrives may have sampled the heads before that reader's own
/// writes, so the reader never joins it: it joins (or opens) the queued barrier,
/// which is issued only once the in-flight one completes and therefore after the
/// reader arrived. This is the same rule
/// <see cref="TxRegistryReadCoalescer"/> applies to its post-fan-out probes.
/// </para>
/// <para>
/// <b>Maintainer safety.</b> The maintainer is unchanged: every barrier is still an
/// ordinary non-interleaved call, so a drain never overlaps another turn. The
/// coalescer only reduces how many such calls are made.
/// </para>
/// <para>
/// <b>Bound and fallback.</b> The shared barrier ignores every reader's
/// cancellation and is bounded by the maintainer's own deadline. Each reader waits
/// for it at most its own catch-up timeout and abandons only its own wait, mapping
/// the elapse to the <see cref="TimeoutException"/> the uncoalesced path raises, so
/// the read still serves what the view holds.
/// </para>
/// <para>
/// <b>Ambient context.</b> A barrier runs on the thread pool with suppressed
/// execution context, so no reader's <c>RequestContext</c> flows into a call made on
/// behalf of another. That is the context the maintainer's own timer drain runs
/// with, so it confers nothing that drain lacks. The one ambient input the barrier
/// honours, the replay admission class, partitions the slots: a
/// <see cref="LatticeReplayAdmissionClass.Bulk"/> reader shares only Bulk barriers,
/// which are re-issued under a Bulk scope, so coalescing never raises a reader's
/// admission priority.
/// </para>
/// <para>
/// <b>Bounded state.</b> A view's slot is removed as soon as its last barrier
/// completes with nothing queued, so the maps hold only views with a barrier in
/// flight. Barriers are never cached: a faulted barrier is observed only by the
/// readers that shared it.
/// </para>
/// </remarks>
internal sealed class HistoryViewCatchUpCoalescer
{
    private readonly IGrainFactory _grainFactory;
    private readonly ConcurrentDictionary<string, Slot> _interactive = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Slot> _bulk = new(StringComparer.Ordinal);

    /// <summary>
    /// Creates the coalescer.
    /// </summary>
    /// <param name="grainFactory">The grain factory used to reach view maintainers.</param>
    public HistoryViewCatchUpCoalescer(IGrainFactory grainFactory)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        _grainFactory = grainFactory;
    }

    /// <summary>Number of views with a barrier in flight or queued. Exposed for tests.</summary>
    internal int ActiveViewCount => _interactive.Count + _bulk.Count;

    /// <summary>
    /// Waits for a source-head barrier on <paramref name="viewName"/>'s maintainer
    /// issued after this call began, for at most <paramref name="timeout"/>.
    /// </summary>
    /// <param name="viewName">The view whose maintainer runs the barrier.</param>
    /// <param name="timeout">This caller's wait bound and the barrier's own deadline.</param>
    /// <param name="cancellationToken">Abandons this caller's wait only.</param>
    /// <returns>A task that completes when a fresh barrier completes.</returns>
    /// <exception cref="TimeoutException">This caller's wait or the barrier itself elapsed.</exception>
    public Task WaitForSourceHeadAsync(string viewName, TimeSpan timeout, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(viewName);
        var bulk = LatticeReplayAdmissionContext.Current == LatticeReplayAdmissionClass.Bulk;
        var task = Join(bulk ? _bulk : _interactive, viewName, bulk, timeout);
        return task.WaitAsync(timeout, cancellationToken);
    }

    private Task Join(ConcurrentDictionary<string, Slot> slots, string viewName, bool bulk, TimeSpan timeout)
    {
        while (true)
        {
            var slot = slots.GetOrAdd(viewName, static (key, state) => new Slot(state.Owner, state.Slots, key, state.Bulk), (Owner: this, Slots: slots, Bulk: bulk));
            lock (slot)
            {
                // A slot removed from the map after we fetched it is retired;
                // retry against the live one.
                if (!slots.TryGetValue(viewName, out var live) || !ReferenceEquals(live, slot))
                {
                    continue;
                }

                if (slot.InFlight is null)
                {
                    // Nothing in flight: issue now. Every caller arriving from
                    // here on arrived after this issue, so it queues instead.
                    return slot.Start(timeout);
                }

                // The in-flight barrier may have sampled the source heads before
                // this caller arrived; share the queued one, issued after it.
                if (slot.Queued is null)
                {
                    slot.Queued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    slot.QueuedTimeout = timeout;
                }

                return slot.Queued.Task;
            }
        }
    }

    private Task Issue(string viewName, bool bulk, TimeSpan timeout)
    {
        using (ExecutionContext.SuppressFlow())
        {
            return Task.Run(() => RunBarrierAsync(viewName, bulk, timeout));
        }
    }

    private async Task RunBarrierAsync(string viewName, bool bulk, TimeSpan timeout)
    {
        using var scope = bulk ? LatticeReplayAdmissionContext.BeginBulkScope() : null;
        await _grainFactory.GetGrain<IViewMaintainerGrain>(viewName)
            .WaitForSourceHeadAsync(timeout, CancellationToken.None);
    }

    /// <summary>
    /// One view's barrier state for one admission class: at most one barrier in
    /// flight and one queued behind it. All fields are guarded by the slot's lock.
    /// </summary>
    private sealed class Slot(
        HistoryViewCatchUpCoalescer owner,
        ConcurrentDictionary<string, Slot> slots,
        string viewName,
        bool bulk)
    {
        public Task? InFlight;
        public TaskCompletionSource? Queued;
        public TimeSpan QueuedTimeout;

        public Task Start(TimeSpan timeout)
        {
            var round = owner.Issue(viewName, bulk, timeout);
            InFlight = round;
            round.ContinueWith(
                static (completed, state) => ((Slot)state!).OnRoundCompleted(completed),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            return round;
        }

        private void OnRoundCompleted(Task completed)
        {
            // Every sharer may have abandoned its wait; observe the fault so it
            // never surfaces as an unobserved task exception.
            _ = completed.Exception;

            lock (this)
            {
                InFlight = null;
                if (Queued is { } queued)
                {
                    var timeout = QueuedTimeout;
                    Queued = null;
                    var round = Start(timeout);
                    round.ContinueWith(
                        static (t, state) =>
                        {
                            var tcs = (TaskCompletionSource)state!;
                            if (t.IsFaulted)
                            {
                                tcs.TrySetException(t.Exception!.InnerExceptions);
                                _ = tcs.Task.Exception;
                            }
                            else if (t.IsCanceled)
                            {
                                tcs.TrySetCanceled();
                            }
                            else
                            {
                                tcs.TrySetResult();
                            }
                        },
                        queued,
                        CancellationToken.None,
                        TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default);
                    return;
                }

                slots.TryRemove(new KeyValuePair<string, Slot>(viewName, this));
            }
        }
    }
}
