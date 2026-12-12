using System.Collections.Concurrent;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Unit tests for <see cref="HistoryViewCatchUpCoalescer"/>, the per-silo
/// single-flight coalescer over the history view's source-head barrier (issue
/// #6714). The load-bearing rules pinned here: concurrent readers share barriers
/// rather than queueing one each on the non-interleaved maintainer, a reader never
/// shares a barrier issued before it arrived (read-your-writes), each reader keeps
/// its own bound and cancellation, and Bulk readers are never promoted.
/// </summary>
[TestFixture]
public sealed class HistoryViewCatchUpCoalescerTests
{
    private const string ViewName = "hist-view";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan BarrierTimeout = TimeSpan.FromSeconds(30);

    /// <summary>A maintainer whose barriers complete only when the test says so.</summary>
    private sealed class GatedMaintainer
    {
        private readonly ConcurrentQueue<(TaskCompletionSource Gate, LatticeReplayAdmissionClass Admission, CancellationToken Token)> _issued = new();
        private readonly SemaphoreSlim _started = new(0);
        private int _consumed;

        public GatedMaintainer()
        {
            Grain = Substitute.For<IViewMaintainerGrain>();
            Grain.WaitForSourceHeadAsync(Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _issued.Enqueue((gate, LatticeReplayAdmissionContext.Current, call.ArgAt<CancellationToken>(1)));
                    _started.Release();
                    return gate.Task;
                });
            Factory = Substitute.For<IGrainFactory>();
            Factory.GetGrain<IViewMaintainerGrain>(ViewName).Returns(Grain);
        }

        public IViewMaintainerGrain Grain { get; }

        public IGrainFactory Factory { get; }

        public int IssuedCount => _issued.Count;

        public async Task<(TaskCompletionSource Gate, LatticeReplayAdmissionClass Admission, CancellationToken Token)> NextIssuedAsync()
        {
            Assert.That(await _started.WaitAsync(Wait), Is.True, "Expected a barrier to be issued.");
            return _issued.ToArray()[_consumed++];
        }

        public async Task AssertNoFurtherIssueAsync()
        {
            Assert.That(await _started.WaitAsync(TimeSpan.FromMilliseconds(100)), Is.False, "No further barrier expected.");
        }
    }

    [Test]
    public void Constructor_rejects_a_null_grain_factory()
    {
        Assert.That(() => new HistoryViewCatchUpCoalescer(null!), Throws.ArgumentNullException);
    }

    [Test]
    public void WaitForSourceHeadAsync_rejects_a_null_view_name()
    {
        var coalescer = new HistoryViewCatchUpCoalescer(Substitute.For<IGrainFactory>());

        Assert.That(
            () => coalescer.WaitForSourceHeadAsync(null!, BarrierTimeout, CancellationToken.None),
            Throws.ArgumentNullException);
    }

    [Test]
    public async Task WaitForSourceHeadAsync_concurrent_readers_share_one_barrier_behind_the_one_in_flight()
    {
        var maintainer = new GatedMaintainer();
        var coalescer = new HistoryViewCatchUpCoalescer(maintainer.Factory);

        var first = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        var round1 = await maintainer.NextIssuedAsync();

        // Sixteen readers arrive while the first barrier is in flight: they may not
        // share it (it may have sampled the heads before their writes), so they all
        // share the single barrier queued behind it.
        var late = Enumerable.Range(0, 16)
            .Select(_ => coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None))
            .ToArray();
        await maintainer.AssertNoFurtherIssueAsync();
        Assert.That(late.Any(t => t.IsCompleted), Is.False, "late readers must not complete on the earlier barrier");

        round1.Gate.SetResult();
        await first.WaitAsync(Wait);
        var round2 = await maintainer.NextIssuedAsync();
        Assert.That(late.Any(t => t.IsCompleted), Is.False);

        round2.Gate.SetResult();
        await Task.WhenAll(late).WaitAsync(Wait);

        await maintainer.AssertNoFurtherIssueAsync();
        Assert.Multiple(() =>
        {
            Assert.That(maintainer.IssuedCount, Is.EqualTo(2), "17 readers cost two barriers, not 17");
            Assert.That(round1.Token, Is.EqualTo(CancellationToken.None));
            Assert.That(round2.Token, Is.EqualTo(CancellationToken.None));
            Assert.That(coalescer.ActiveViewCount, Is.Zero, "the slot is removed once idle");
        });
    }

    [Test]
    public async Task WaitForSourceHeadAsync_reader_arriving_after_completion_issues_a_fresh_barrier()
    {
        var maintainer = new GatedMaintainer();
        var coalescer = new HistoryViewCatchUpCoalescer(maintainer.Factory);

        var first = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        (await maintainer.NextIssuedAsync()).Gate.SetResult();
        await first.WaitAsync(Wait);

        var second = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        (await maintainer.NextIssuedAsync()).Gate.SetResult();
        await second.WaitAsync(Wait);

        Assert.That(maintainer.IssuedCount, Is.EqualTo(2));
    }

    [Test]
    public async Task WaitForSourceHeadAsync_reader_bound_elapses_without_abandoning_the_shared_barrier()
    {
        var maintainer = new GatedMaintainer();
        var coalescer = new HistoryViewCatchUpCoalescer(maintainer.Factory);

        var patient = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        var round = await maintainer.NextIssuedAsync();
        var hasty = coalescer.WaitForSourceHeadAsync(ViewName, TimeSpan.FromMilliseconds(50), CancellationToken.None);

        Assert.That(async () => await hasty.WaitAsync(Wait), Throws.InstanceOf<TimeoutException>());
        Assert.That(patient.IsCompleted, Is.False);

        round.Gate.SetResult();
        await patient.WaitAsync(Wait);

        // The hasty reader's queued barrier is still issued and drained, then the slot retires.
        (await maintainer.NextIssuedAsync()).Gate.SetResult();
        Assert.That(() => coalescer.ActiveViewCount, Is.Zero.After(5000, 10));
    }

    [Test]
    public async Task WaitForSourceHeadAsync_reader_cancellation_abandons_only_that_reader()
    {
        var maintainer = new GatedMaintainer();
        var coalescer = new HistoryViewCatchUpCoalescer(maintainer.Factory);
        using var cts = new CancellationTokenSource();

        var cancelled = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, cts.Token);
        var round = await maintainer.NextIssuedAsync();
        var other = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        cts.Cancel();

        Assert.That(async () => await cancelled.WaitAsync(Wait), Throws.InstanceOf<OperationCanceledException>());
        round.Gate.SetResult();
        (await maintainer.NextIssuedAsync()).Gate.SetResult();
        await other.WaitAsync(Wait);
    }

    [Test]
    public async Task WaitForSourceHeadAsync_barrier_fault_reaches_every_sharer()
    {
        var maintainer = new GatedMaintainer();
        var coalescer = new HistoryViewCatchUpCoalescer(maintainer.Factory);

        var first = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        (await maintainer.NextIssuedAsync()).Gate.SetException(new TimeoutException());
        Assert.That(async () => await first.WaitAsync(Wait), Throws.InstanceOf<TimeoutException>());

        var held = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        var round = await maintainer.NextIssuedAsync();
        var a = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        var b = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        round.Gate.SetResult();
        await held.WaitAsync(Wait);
        (await maintainer.NextIssuedAsync()).Gate.SetException(new InvalidOperationException("refused"));

        Assert.Multiple(() =>
        {
            Assert.That(async () => await a.WaitAsync(Wait), Throws.InstanceOf<InvalidOperationException>());
            Assert.That(async () => await b.WaitAsync(Wait), Throws.InstanceOf<InvalidOperationException>());
        });
        Assert.That(() => coalescer.ActiveViewCount, Is.Zero.After(5000, 10));
    }

    [Test]
    public async Task WaitForSourceHeadAsync_bulk_reader_never_shares_or_raises_to_an_interactive_barrier()
    {
        var maintainer = new GatedMaintainer();
        var coalescer = new HistoryViewCatchUpCoalescer(maintainer.Factory);

        var interactive = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        var interactiveRound = await maintainer.NextIssuedAsync();

        Task bulk;
        using (LatticeReplayAdmissionContext.BeginBulkScope())
        {
            bulk = coalescer.WaitForSourceHeadAsync(ViewName, BarrierTimeout, CancellationToken.None);
        }

        // The bulk reader has its own slot, so it issues at once rather than queueing.
        var bulkRound = await maintainer.NextIssuedAsync();

        Assert.Multiple(() =>
        {
            Assert.That(interactiveRound.Admission, Is.EqualTo(LatticeReplayAdmissionClass.Interactive));
            Assert.That(bulkRound.Admission, Is.EqualTo(LatticeReplayAdmissionClass.Bulk));
            Assert.That(coalescer.ActiveViewCount, Is.EqualTo(2));
        });

        interactiveRound.Gate.SetResult();
        bulkRound.Gate.SetResult();
        await Task.WhenAll(interactive, bulk).WaitAsync(Wait);
        Assert.That(() => coalescer.ActiveViewCount, Is.Zero.After(5000, 10));
    }
}
