using System.Globalization;
using System.Text;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// What one attempt to open a leaf did with the log: where it started each partition and why,
/// what the log's consistent cut passed unread, and what became of the held-back records. Its name
/// is the log category of the lines written from it, so that a host can ask for these alone.
/// </summary>
/// <remarks>
/// It takes a partition when it first hears of it, and ignores a number that cannot be one. A
/// report has to be told everything: it may neither fail the opening it describes nor ask it to wait.
/// </remarks>
internal sealed class LeafOpeningReport
{
    /// <summary>Far above any log's partition count, so that a wrong number costs no memory.</summary>
    internal const int MaxPartitions = 4_096;

    private readonly List<Partition> _partitions;
    private int _cuts;
    private int _othersHeld;

    /// <param name="attempt">Which attempt of the activation this is, from 1.</param>
    /// <param name="row">The checkpoints of the stored row, before a snapshot replaces it.</param>
    internal LeafOpeningReport(int attempt, long[] row)
    {
        Attempt = attempt;
        _partitions = new List<Partition>(row.Length);
        for (var p = 0; p < row.Length; p++)
        {
            if (Of(p) is { } partition)
                partition.Row = row[p];
        }
    }

    internal int Attempt { get; }

    /// <summary>The held-back records and prepares in the row, with those the snapshot turns out to hold.</summary>
    internal int Restored { get; init; }

    /// <summary>The held-back records this attempt applied once it had read every partition.</summary>
    internal int Applied { get; set; }

    /// <summary>Whether something happened that a lost record would have to be explained by.</summary>
    internal bool IsNotable => Attempt > 1 || Restored > 0 || Applied > 0 || _cuts > 0;

    internal bool IsCut(int partition, long position) => Of(partition)?.CutTo == position;

    internal bool IsSnapshot(int partition, long position) => Of(partition)?.Snapshot == position;

    /// <summary>Notes what the loaded snapshot covers.</summary>
    internal void NoteSnapshot(int partition, long coverage)
    {
        if (Of(partition) is { } known)
            known.Snapshot = coverage;
    }

    /// <summary>Notes where the first reading of a partition starts. A second reading goes on from there and is not noted.</summary>
    internal void NoteStart(int partition, long start, string source)
    {
        if (Of(partition) is not { Source: null } known)
            return;

        known.Start = start;
        known.Source = source;
    }

    /// <summary>Notes that a cut passed the records above <paramref name="from"/> up to <paramref name="to"/> unread.</summary>
    internal void NoteCut(int partition, long from, long to)
    {
        if (Of(partition) is not { } known)
            return;

        _cuts++;
        known.CutFrom ??= from;
        known.CutTo = to;
    }

    /// <summary>Notes that a cut left the commit partition alone because another partition may hold an unread prepare.</summary>
    internal void NoteCommitPartitionLeft() => _othersHeld++;

    /// <summary>
    /// The attempt in one line. <paramref name="end"/> gives where a partition stands now, and
    /// <paramref name="commitPartition"/> which one holds the commits of the leaf's shard.
    /// Positions are the last offset read, so -1 is the start of the log.
    /// </summary>
    internal string Describe(Func<int, long> end, int? commitPartition)
    {
        var text = new StringBuilder();
        for (var p = 0; p < _partitions.Count; p++)
        {
            var known = _partitions[p];
            text.Append(p == 0 ? "p" : "; p").Append(p).Append(' ');
            if (known.Source is null)
                text.Append("not begun");
            else
                Append(string.Empty, known.Start).Append(" (").Append(known.Source).Append(')');
            Append(" to ", end(p));
            if (known.Row is { } row && row != known.Start)
                Append(", row ", row);
            if (known.Snapshot is { } snapshot && snapshot != known.Start)
                Append(", snapshot ", snapshot);
            if (known.CutTo is { } cutTo)
            {
                Append(", passed unread from ", known.CutFrom);
                Append(" to ", cutTo);
            }
        }

        if (commitPartition is { } commits)
        {
            Append(". Commits are in p", commits);
            if ((uint)commits < (uint)_partitions.Count && _partitions[commits].CutTo is not null)
                text.Append(", passed unread as nothing was held back and every other partition was passed or read to its bound");
        }

        if (_othersHeld > 0)
            text.Append(", first left out as another partition had unread records");
        return text.ToString();

        StringBuilder Append(string before, long? position) =>
            text.Append(before).Append(CultureInfo.InvariantCulture, $"{position}");
    }

    private Partition? Of(int partition)
    {
        if ((uint)partition >= MaxPartitions)
            return null;

        while (_partitions.Count <= partition)
            _partitions.Add(new Partition());
        return _partitions[partition];
    }

    private sealed class Partition
    {
        internal long? Row;
        internal long? Snapshot;
        internal long? Start;
        internal long? CutFrom;
        internal long? CutTo;
        internal string? Source;
    }
}
