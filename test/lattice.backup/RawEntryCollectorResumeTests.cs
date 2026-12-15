using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Backup.Tests;

/// <summary>
/// Regression coverage for the resumable, retried snapshot drain in
/// <see cref="RawEntryCollector.StreamAsync"/> (issues #6352, #6357). A page read
/// that times out has typically already advanced the cursor grain, so the
/// collector must name the position it actually received on every read and a
/// retry must re-yield the lost page rather than skip it or fail the capture.
/// </summary>
[TestFixture]
public sealed class RawEntryCollectorResumeTests
{
    private static readonly TimeSpan[] NoBackoff = [TimeSpan.Zero, TimeSpan.Zero];

    private ServiceProvider _services = null!;
    private Orleans.Serialization.Serializer _serializer = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _serializer = _services.GetRequiredService<Orleans.Serialization.Serializer>();
    }

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    private static LwwEntry Entry(string key) => new()
    {
        Key = key,
        Timestamp = new HybridLogicalClock { WallClockTicks = 1L },
    };

    private static Task<LatticeCursorRawEntriesPage> Page(bool hasMore, string? continuationKey, params string[] keys)
        => Task.FromResult(new LatticeCursorRawEntriesPage
        {
            Entries = keys.Select(Entry).ToArray(),
            HasMore = hasMore,
            ContinuationKey = continuationKey,
        });

    private async Task<RawEntryCollector> DrainAsync(ILatticeCursorGrain cursor, IReadOnlyList<TimeSpan> backoff)
    {
        var collector = new RawEntryCollector(_serializer, BackupKeyMergeMode.LastWriterWins, retryBackoff: backoff);
        await foreach (var _ in collector.StreamAsync(cursor, 2, CancellationToken.None))
        {
        }

        return collector;
    }

    [Test]
    public async Task StreamAsync_retries_a_timed_out_page_from_the_last_received_key_without_skipping()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.NextRawEntriesAfterAsync(null, Arg.Any<int>())
            .Returns(_ => Page(hasMore: true, continuationKey: "b", "a", "b"));

        // The second page's response is lost: the grain advanced, the caller saw a timeout.
        cursor.NextRawEntriesAfterAsync("b", Arg.Any<int>())
            .Returns(
                _ => Task.FromException<LatticeCursorRawEntriesPage>(new TimeoutException("response timed out")),
                _ => Page(hasMore: false, continuationKey: "d", "c", "d"));

        var collector = await DrainAsync(cursor, NoBackoff);

        Assert.That(collector.KeyDescriptors.Select(d => d.Key), Is.EqualTo(new[] { "a", "b", "c", "d" }));
        await cursor.Received(2).NextRawEntriesAfterAsync("b", Arg.Any<int>());
    }

    [Test]
    public async Task StreamAsync_retries_a_scan_page_stall_on_the_first_page()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.NextRawEntriesAfterAsync(null, Arg.Any<int>())
            .Returns(
                _ => Task.FromException<LatticeCursorRawEntriesPage>(new ScanPageStalledException("page stalled")),
                _ => Page(hasMore: false, continuationKey: "a", "a"));

        var collector = await DrainAsync(cursor, NoBackoff);

        Assert.That(collector.KeyDescriptors.Select(d => d.Key), Is.EqualTo(new[] { "a" }));
        Assert.That(collector.ChunkCount, Is.EqualTo(1));
    }

    [Test]
    public async Task StreamAsync_advances_past_a_filter_emptied_page_using_its_continuation_key()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.NextRawEntriesAfterAsync(null, Arg.Any<int>())
            .Returns(_ => Page(hasMore: true, continuationKey: "m"));
        cursor.NextRawEntriesAfterAsync("m", Arg.Any<int>())
            .Returns(_ => Page(hasMore: false, continuationKey: "z", "z"));

        var collector = await DrainAsync(cursor, NoBackoff);

        Assert.That(collector.KeyDescriptors.Select(d => d.Key), Is.EqualTo(new[] { "z" }));
        await cursor.Received(1).NextRawEntriesAfterAsync("m", Arg.Any<int>());
    }

    [Test]
    public async Task StreamAsync_falls_back_to_the_last_entry_key_when_a_page_carries_no_continuation_key()
    {
        // A page served by a silo that predates the continuation key.
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.NextRawEntriesAfterAsync(null, Arg.Any<int>())
            .Returns(_ => Page(hasMore: true, continuationKey: null, "a", "b"));
        cursor.NextRawEntriesAfterAsync("b", Arg.Any<int>())
            .Returns(_ => Page(hasMore: false, continuationKey: null, "c"));

        var collector = await DrainAsync(cursor, NoBackoff);

        Assert.That(collector.KeyDescriptors.Select(d => d.Key), Is.EqualTo(new[] { "a", "b", "c" }));
    }

    [Test]
    public void StreamAsync_surfaces_a_timeout_that_outlasts_the_retry_budget()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.NextRawEntriesAfterAsync(Arg.Any<string?>(), Arg.Any<int>())
            .ThrowsAsync(new TimeoutException("response timed out"));

        Assert.ThrowsAsync<TimeoutException>(async () => await DrainAsync(cursor, NoBackoff));
        cursor.Received(NoBackoff.Length + 1).NextRawEntriesAfterAsync(Arg.Any<string?>(), Arg.Any<int>());
    }

    [Test]
    public void StreamAsync_does_not_retry_a_non_transient_fault()
    {
        var cursor = Substitute.For<ILatticeCursorGrain>();
        cursor.NextRawEntriesAfterAsync(Arg.Any<string?>(), Arg.Any<int>())
            .ThrowsAsync(new InvalidOperationException("not a snapshot cursor"));

        Assert.ThrowsAsync<InvalidOperationException>(async () => await DrainAsync(cursor, NoBackoff));
        cursor.Received(1).NextRawEntriesAfterAsync(Arg.Any<string?>(), Arg.Any<int>());
    }
}
