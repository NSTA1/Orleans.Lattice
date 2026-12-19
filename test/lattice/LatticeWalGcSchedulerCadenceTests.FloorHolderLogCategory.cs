using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests;

/// <summary>
/// The floor-holder classification line is logged under its own child category,
/// so a host can quieten that per-sweep diagnostic without losing the
/// scheduler's other Information lines.
/// </summary>
public sealed partial class LatticeWalGcSchedulerCadenceTests
{
    private const string FloorHolderClassificationPrefix = "WAL GC classified floor-holding pin";

    [Test]
    public async Task ExecuteAsync_logs_the_floor_holder_classification_under_its_own_child_category()
    {
        // The over-ceiling tree with an available floor: no floor-blocked report
        // names a blocker, which is the arm that writes this line.
        var time = new VirtualTimeProvider();
        var storage = new LeafStateBook();
        storage.PutLive(OrphanLeafGrainId(0), OrphanSweepTree);
        var pins = new FakePinStore();
        pins.Seed(OrphanSweepTree, OrphanConsumerId(0));

        // One sink behind both the scheduler's own logger and the factory, so a
        // line logged under the wrong category is recorded, not lost.
        var logs = new CategoryRecordingLoggerFactory();
        var scheduler = SchedulerOverCeiling(pins, storage, time, loggerFactory: logs);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        var classifications = logs.Entries
            .Where(e => e.Message.StartsWith(FloorHolderClassificationPrefix, StringComparison.Ordinal))
            .ToArray();
        var childCategoryMessages = logs.Entries
            .Where(e => e.Category == LatticeWalGcScheduler.FloorHolderClassificationLogCategory)
            .Select(e => e.Message)
            .ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(classifications, Is.Not.Empty,
                "precondition: the sweep must write a floor-holder classification, or this asserts nothing");
            Assert.That(classifications.Select(e => e.Category),
                Has.All.EqualTo(LatticeWalGcScheduler.FloorHolderClassificationLogCategory),
                "THE ASSERTION. A host quietens this line by its category; under the scheduler's own "
                + "category it could only be filtered together with every other scheduler line.");
            Assert.That(childCategoryMessages, Has.All.StartWith(FloorHolderClassificationPrefix),
                "only the classification line moves to the child category");
            Assert.That(logs.Entries.Select(e => e.Category),
                Does.Contain(typeof(LatticeWalGcScheduler).FullName),
                "precondition: the scheduler's other lines are recorded, under its own category");
            Assert.That(LatticeWalGcScheduler.FloorHolderClassificationLogCategory,
                Does.StartWith(typeof(LatticeWalGcScheduler).FullName + "."),
                "a child of the scheduler's category, so an existing filter on that category still covers it");
        });
    }

    private sealed record CategorizedLogEntry(string Category, LogLevel Level, string Message);

    /// <summary>An <see cref="ILoggerFactory"/> that records each entry with the category it was logged under.</summary>
    private sealed class CategoryRecordingLoggerFactory : ILoggerFactory
    {
        private readonly ConcurrentQueue<CategorizedLogEntry> _entries = new();

        public IReadOnlyList<CategorizedLogEntry> Entries => _entries.ToArray();

        public ILogger CreateLogger(string categoryName) => new CategoryLogger(categoryName, _entries);

        public void AddProvider(ILoggerProvider provider)
        {
            // No-op: this factory is the sink.
        }

        public void Dispose()
        {
        }

        private sealed class CategoryLogger(string category, ConcurrentQueue<CategorizedLogEntry> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
                => entries.Enqueue(new CategorizedLogEntry(category, logLevel, formatter(state, exception)));
        }
    }
}
