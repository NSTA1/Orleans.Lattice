using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The lines that say from where a leaf read the log when it opened, and when an open leaf moves
/// past commits it has not read (issue #7004). They only describe: none of it may change, delay or
/// fail an opening, so nothing here awaits, calls a grain or resolves options.
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>What the attempt now opening the leaf has done so far; <see langword="null"/> outside one.</summary>
    private LeafOpeningReport? _openingReport;

    private int _openingAttemptCount;

    /// <summary>Writes a line if a host asks for <paramref name="level"/>. A log that fails is ignored.</summary>
    private void WriteOpeningLine(LogLevel level, Action<ILogger, LogLevel> write)
    {
        try
        {
            if (context.ActivationServices?.GetService<ILoggerFactory>()?.CreateLogger<LeafOpeningReport>() is { } logger
                && logger.IsEnabled(level))
                write(logger, level);
        }
        catch (Exception)
        {
            // The leaf opens, or moves on, whether or not anyone hears of it.
        }
    }

    /// <summary>
    /// Begins the report of an attempt with what the stored row says before a snapshot replaces it.
    /// It resolves no options: a leaf that has no tree yet would ask the registry, which may be
    /// creating that leaf for its own tree and wait for it.
    /// </summary>
    private void BeginOpeningReport()
    {
        _openingAttemptCount++;
        _openingReport = string.IsNullOrEmpty(state.State.TreeId)
            ? null
            : new LeafOpeningReport(_openingAttemptCount, SnapshotPersistedCheckpoints())
            {
                Restored = state.State.UnresolvedReplayWork?.Count ?? 0,
            };
    }

    private void NoteSnapshotInOpeningReport()
    {
        if (_openingReport is not { } report)
            return;

        for (var p = 0; p < ResolveCoveragePartitionCount(1); p++)
            report.NoteSnapshot(p, DurableSnapshotCoverageForPartition(p));
    }

    private void NoteStartInOpeningReport(int partition, int partitions, long start, long persisted)
    {
        if (_openingReport is not { } report)
            return;

        report.NoteStart(partition, start,
            start < 0 ? "start of the log"
            : BirthReadPosition(partition, partitions) == start && start != persisted ? "birth"
            : start > persisted || report.IsCut(partition, start) ? "cut"
            : report.IsSnapshot(partition, start) ? "snapshot"
            : start == persisted ? "checkpoint"
            : "rebuild");
    }

    /// <summary>
    /// Writes the one line that says how the leaf was opened. A lost record has to have been passed
    /// unread, held back, or applied by an attempt that was cut, so an opening with none of these
    /// is written at Debug (issue #7004).
    /// </summary>
    private void LogOpening(bool cold)
    {
        if (_openingReport is not { } report)
            return;

        _openingReport = null;
        var level = report.IsNotable ? LogLevel.Information : LogLevel.Debug;
        var left = (state.State.UnresolvedReplayWork?.Count ?? 0) - (_replayWorkAwaitingSnapshot?.Count ?? 0);
        WriteOpeningLine(level, (logger, at) => logger.Log(
            at,
            "Leaf {LeafId} of tree {TreeId} opened in attempt {Attempt} ({Temperature}). Held-back records: {Restored} from the row, {Applied} applied, {Left} left, {Pending} undecided batches. {Positions}.",
            context.GrainId,
            MetricTreeId,
            report.Attempt,
            cold ? "cold" : "warm",
            report.Restored,
            report.Applied,
            left,
            _pendingTx?.Count ?? 0,
            report.Describe(GetCurrentCheckpointForPartition, _options is { } options ? CommitPartition(options.WalPartitions) : null)));
    }

    /// <summary>
    /// Says when an open leaf moves past records of its commit partition it has not read. That is
    /// routine, and written at Debug, while it holds nothing back and has no undecided batch.
    /// </summary>
    private void LogCommitPartitionPassed(int partition, int partitions, long from, long to, bool live)
    {
        if (partition != CommitPartition(partitions) || to <= from)
            return;

        var heldBack = (state.State.UnresolvedReplayWork?.Count ?? 0) - (_replayWorkAwaitingSnapshot?.Count ?? 0);
        var pending = _pendingTx?.Count ?? 0;
        var level = heldBack > 0 || pending > 0 ? LogLevel.Information : LogLevel.Debug;
        WriteOpeningLine(level, (logger, at) => logger.Log(
            at,
            "Leaf {LeafId} of tree {TreeId} moves past the commits in p{Partition} from {From} to {To} by {Means}, with {HeldBack} held-back records and {Pending} undecided batches.",
            context.GrainId,
            MetricTreeId,
            partition,
            from,
            to,
            live ? "its own appends" : "a cut",
            heldBack,
            pending));
    }
}
