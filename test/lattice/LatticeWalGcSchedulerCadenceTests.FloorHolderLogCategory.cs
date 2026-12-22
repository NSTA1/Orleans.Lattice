using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests;

/// <summary>
/// The floor-holder classification line, and the per-sweep and per-leaf
/// progress lines of the floor-holder repair, are each logged under their own
/// child category, so a host can quieten those diagnostics without losing the
/// scheduler's other Information lines.
/// </summary>
public sealed partial class LatticeWalGcSchedulerCadenceTests
{
    private const string FloorHolderClassificationPrefix = "WAL GC classified floor-holding pin";
    private const string FloorHolderRepairDrivingPrefix = "WAL GC is driving ";
    private const string FloorHolderRepairDroveLeafMarker = "graded it on the offset axis";

    [Test]
    public async Task ExecuteAsync_logs_the_floor_holder_repair_progress_lines_under_their_own_child_category()
    {
        // A coverage-unknown holder sitting on its partition's offset floor: the
        // sweep admits it, writes the per-sweep "driving" line, and drives its
        // leaf, which writes the per-leaf offset-axis line.
        var storage = new LeafStateBook();
        storage.PutLive(LivenessLeafGrainId(0), OrphanSweepTree);
        var pins = new FakePinStore();
        pins.Seed(OrphanSweepTree, LivenessConsumerId(0), UsablePin, FloorOffset);

        var logs = new CategoryRecordingLoggerFactory();
        var time = new VirtualTimeProvider();
        var (scheduler, leaves) = SchedulerRepairing(pins, storage, time, loggerFactory: logs);
        await StartAndRunFirstPassAsync(scheduler, time);
        await AdvanceAtLeastAsync(time, PastMinBlockAge);
        await scheduler.StopAsync(CancellationToken.None);

        var driving = logs.Entries
            .Where(e => e.Message.StartsWith(FloorHolderRepairDrivingPrefix, StringComparison.Ordinal))
            .ToArray();
        var droveLeaf = logs.Entries
            .Where(e => e.Message.Contains(FloorHolderRepairDroveLeafMarker, StringComparison.Ordinal))
            .ToArray();
        var childCategoryMessages = logs.Entries
            .Where(e => e.Category == LatticeWalGcScheduler.FloorHolderRepairLogCategory)
            .Select(e => e.Message)
            .ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(leaves.Touched, Does.Contain(LivenessLeafGrainId(0)),
                "precondition: the floor-holding leaf must be driven, or this asserts nothing");
            Assert.That(driving, Is.Not.Empty, "precondition: the sweep must write the per-sweep driving line");
            Assert.That(droveLeaf, Is.Not.Empty, "precondition: the drive must write the per-leaf offset-axis line");
            Assert.That(driving.Concat(droveLeaf).Select(e => e.Category),
                Has.All.EqualTo(LatticeWalGcScheduler.FloorHolderRepairLogCategory),
                "THE ASSERTION. These lines recur on every repair sweep of a healthy tree; a host quietens "
                + "them by this category and keeps the scheduler's other lines.");
            Assert.That(childCategoryMessages,
                Has.All.Matches<string>(m => m.StartsWith(FloorHolderRepairDrivingPrefix, StringComparison.Ordinal)
                    || m.Contains(FloorHolderRepairDroveLeafMarker, StringComparison.Ordinal)),
                "only the per-sweep and per-leaf progress lines move to the child category");
            Assert.That(logs.Entries.Select(e => e.Category),
                Does.Contain(typeof(LatticeWalGcScheduler).FullName),
                "precondition: the scheduler's other lines are recorded, under its own category");
            Assert.That(LatticeWalGcScheduler.FloorHolderRepairLogCategory,
                Does.StartWith(typeof(LatticeWalGcScheduler).FullName + "."),
                "a child of the scheduler's category, so an existing filter on that category still covers it");
        });
    }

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
