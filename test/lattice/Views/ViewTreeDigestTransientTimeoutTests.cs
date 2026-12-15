using NSubstitute;
using Orleans.Lattice.Views;
using System.Runtime.CompilerServices;
using System.Text;

namespace Orleans.Lattice.Tests.Views;

/// <summary>
/// Regression tests for issue #6496: a single transient shard-root
/// <see cref="TimeoutException"/> during the reconcile digest scan must not fail
/// the reconcile. The digest reopens past the last folded key after a bounded
/// backoff, while domain-fault timeouts and cancellation still propagate.
/// </summary>
[TestFixture]
public class ViewTreeDigestTransientTimeoutTests
{
    private static readonly string[] Keys = ["a", "b", "c", "d", "e"];

    [Test]
    public async Task ComputeTreeDigestAsync_resumes_after_transient_timeout_with_identical_digest()
    {
        var expected = await ViewMaintainerGrain.ComputeTreeDigestAsync(
            TreeFailingOnce(() => new TimeoutException("Response did not arrive on time in 00:00:30"), failAfter: int.MaxValue, out _),
            isAggregation: false,
            NoDelay(new List<TimeSpan>()),
            CancellationToken.None);

        var delays = new List<TimeSpan>();
        var tree = TreeFailingOnce(() => new TimeoutException("Response did not arrive on time in 00:00:30"), failAfter: 2, out var starts);

        var digest = await ViewMaintainerGrain.ComputeTreeDigestAsync(tree, isAggregation: false, NoDelay(delays), CancellationToken.None);

        Assert.That(digest.EntryCount, Is.EqualTo(Keys.Length));
        Assert.That(digest.ContentEquals(expected), Is.True, "a resumed digest must equal the uninterrupted digest");
        Assert.That(delays, Has.Count.EqualTo(1));
        Assert.That(starts, Is.EqualTo(new string?[] { null, "b\0" }), "the reopen resumes just past the last folded key");
    }

    [Test]
    public void IsTransientDigestTimeout_classifies_only_plain_timeouts_as_transient()
    {
        Assert.Multiple(() =>
        {
            Assert.That(ViewMaintainerGrain.IsTransientDigestTimeout(new TimeoutException("plain")), Is.True);
            Assert.That(ViewMaintainerGrain.IsTransientDigestTimeout(new ScanPageStalledException("stalled")), Is.False,
                "a stalled page is a domain fault the resilient scan already budgets; the digest must not re-retry it");
            Assert.That(ViewMaintainerGrain.IsTransientDigestTimeout(new ShardActivationTimeoutException("activation")), Is.False);
            Assert.That(ViewMaintainerGrain.IsTransientDigestTimeout(new InvalidOperationException("other")), Is.False);
        });
    }

    [Test]
    public void ComputeTreeDigestAsync_does_not_retry_a_timeout_wrapping_a_shard_activation_timeout()
    {
        var delays = new List<TimeSpan>();
        var tree = TreeFailingOnce(
            () => new TimeoutException("outer", new ShardActivationTimeoutException("activation budget exhausted")),
            failAfter: 0,
            out _);

        Assert.ThrowsAsync<TimeoutException>(() =>
            ViewMaintainerGrain.ComputeTreeDigestAsync(tree, isAggregation: false, NoDelay(delays), CancellationToken.None));
        Assert.That(delays, Is.Empty);
    }

    [Test]
    public void ComputeTreeDigestAsync_propagates_timeout_once_the_reopen_budget_is_exhausted()
    {
        var delays = new List<TimeSpan>();
        var tree = Substitute.For<ILattice>();
        tree.EntriesAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>())
            .Returns(_ => Serve(null, failAfter: 0, () => new TimeoutException("timeout")));

        Assert.ThrowsAsync<TimeoutException>(() =>
            ViewMaintainerGrain.ComputeTreeDigestAsync(tree, isAggregation: false, NoDelay(delays), CancellationToken.None));
        Assert.That(delays, Has.Count.EqualTo(ViewMaintainerGrain.DigestReopenBackoff.Length));
    }

    [Test]
    public void ComputeTreeDigestAsync_does_not_retry_after_cancellation()
    {
        using var cts = new CancellationTokenSource();
        var delays = new List<TimeSpan>();
        var tree = Substitute.For<ILattice>();
        tree.EntriesAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>())
            .Returns(_ => Serve(null, failAfter: 1, () =>
            {
                cts.Cancel();
                return new TimeoutException("timeout");
            }));

        Assert.ThrowsAsync<TimeoutException>(() =>
            ViewMaintainerGrain.ComputeTreeDigestAsync(tree, isAggregation: false, NoDelay(delays), cts.Token));
        Assert.That(delays, Is.Empty);
    }

    private static Func<TimeSpan, CancellationToken, Task> NoDelay(List<TimeSpan> delays) =>
        (delay, _) =>
        {
            delays.Add(delay);
            return Task.CompletedTask;
        };

    private static ILattice TreeFailingOnce(Func<Exception> fault, int failAfter, out List<string?> starts)
    {
        var observed = new List<string?>();
        starts = observed;
        var calls = 0;
        var tree = Substitute.For<ILattice>();
        tree.EntriesAsync(Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var start = ci.ArgAt<string?>(0);
                observed.Add(start);
                return Serve(start, calls++ == 0 ? failAfter : int.MaxValue, fault);
            });
        return tree;
    }

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> Serve(
        string? start,
        int failAfter,
        Func<Exception> fault,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var yielded = 0;
        foreach (var key in Keys)
        {
            if (start is not null && string.CompareOrdinal(key, start) < 0)
            {
                continue;
            }

            await Task.Yield();
            if (yielded == failAfter)
            {
                throw fault();
            }

            yielded++;
            yield return new KeyValuePair<string, byte[]>(key, Encoding.UTF8.GetBytes("v-" + key));
        }
    }
}
