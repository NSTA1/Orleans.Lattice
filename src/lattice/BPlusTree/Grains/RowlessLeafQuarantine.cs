using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Silo-local quarantine of leaves a background maintenance walk found rowless
/// (issue #6875): leaves that routing still names but whose state row is gone, so
/// every call to them throws <see cref="LeafStateRowLostException"/>.
/// <para>
/// <b>What it changes, and what it must not.</b> A rowless leaf fails every data
/// operation closed (issue #4654), and that is unchanged: nothing here is consulted
/// on a read or write path, and nothing here re-creates a row. What it changes is
/// background maintenance. Before it, the empty-leaf reclaim walk and the tombstone
/// compaction pass re-activated such a leaf on every pass, threw, logged, and
/// retried on the next pass forever, with no metric naming the condition. A
/// maintenance walk that meets one now records it here, counts it on
/// <see cref="LatticeMetrics.MaintenanceRowlessLeavesMet"/>, warns once, and skips
/// the leaf without calling it until its backoff elapses.
/// </para>
/// <para>
/// <b>Backoff.</b> The first meeting skips the leaf for
/// <see cref="InitialBackoff"/>; each later meeting (a re-probe after the window
/// that found it still rowless) doubles the window up to <see cref="MaxBackoff"/>.
/// The re-probe is what notices a restore that happened on another silo.
/// </para>
/// <para>
/// <b>Release.</b> An entry is removed the moment the leaf is seen healthy: a
/// maintenance probe that succeeds, or an activation of the leaf on this silo that
/// loads a state row (<see cref="ReleaseLeaf"/>).
/// </para>
/// <para>
/// <b>Silo-local by design.</b> The record is in memory and keyed by
/// <c>(physical tree id, leaf id)</c>. A silo restart, or a walk driven from another
/// silo, meets the leaf once more and quarantines it again there; that costs one
/// probe and one warning, which is the price of keeping the record off storage
/// that a corrupted tree may not be able to write.
/// </para>
/// </summary>
internal sealed class RowlessLeafQuarantine(TimeProvider? timeProvider = null)
{
    /// <summary>How long a leaf is skipped after it is first met rowless.</summary>
    internal static readonly TimeSpan InitialBackoff = TimeSpan.FromMinutes(30);

    /// <summary>The longest a leaf is skipped between re-probes.</summary>
    internal static readonly TimeSpan MaxBackoff = TimeSpan.FromHours(24);

    /// <summary>
    /// Entries across every instance in the process. It gates the leaf activation
    /// hook, so an activation pays one volatile read when nothing is quarantined.
    /// </summary>
    private static int s_liveEntries;

    /// <summary>Used where no silo container is available (direct grain construction in tests).</summary>
    private static readonly RowlessLeafQuarantine Fallback = new();

    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<(string TreeId, GrainId LeafId), Entry> _entries = new();

    private sealed record Entry(DateTimeOffset RetryAfter, TimeSpan Backoff);

    /// <summary>Whether any leaf is quarantined anywhere in this process.</summary>
    internal static bool AnyQuarantined => Volatile.Read(ref s_liveEntries) > 0;

    /// <summary>Resolves the silo's quarantine, or a process-wide fallback when there is none.</summary>
    internal static RowlessLeafQuarantine Resolve(IServiceProvider? services)
        => services?.GetService<RowlessLeafQuarantine>() ?? Fallback;

    /// <summary>
    /// Whether a maintenance walk should skip <paramref name="leafId"/> without
    /// calling it: the leaf was met rowless and its backoff has not elapsed.
    /// </summary>
    internal bool IsQuarantined(string treeId, GrainId leafId)
        => AnyQuarantined
            && _entries.TryGetValue((treeId, leafId), out var entry)
            && _time.GetUtcNow() < entry.RetryAfter;

    /// <summary>
    /// Records that a maintenance walk met <paramref name="leafId"/> rowless, counts
    /// it, and starts or extends its backoff. Returns <see langword="true"/> when the
    /// leaf was not already quarantined, so the caller warns once per leaf rather
    /// than once per pass.
    /// </summary>
    internal bool Quarantine(string treeId, string metricTreeId, int shardIndex, GrainId leafId)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(metricTreeId);

        RecordMet(metricTreeId, shardIndex, treeId);

        var key = (treeId, leafId);
        while (true)
        {
            var now = _time.GetUtcNow();
            if (_entries.TryGetValue(key, out var previous))
            {
                var backoff = previous.Backoff * 2 > MaxBackoff ? MaxBackoff : previous.Backoff * 2;
                if (_entries.TryUpdate(key, new Entry(now + backoff, backoff), previous))
                {
                    return false;
                }
            }
            else if (_entries.TryAdd(key, new Entry(now + InitialBackoff, InitialBackoff)))
            {
                Interlocked.Increment(ref s_liveEntries);
                return true;
            }
        }
    }

    /// <summary>
    /// Releases <paramref name="leafId"/> of <paramref name="treeId"/> after a
    /// maintenance probe found it healthy. Returns whether it was quarantined.
    /// </summary>
    internal bool Release(string treeId, GrainId leafId)
    {
        if (!AnyQuarantined || !_entries.TryRemove((treeId, leafId), out _))
        {
            return false;
        }

        Interlocked.Decrement(ref s_liveEntries);
        return true;
    }

    /// <summary>
    /// Releases every entry for <paramref name="leafId"/>, whatever tree it was
    /// recorded under: the leaf has just activated on this silo with a state row.
    /// </summary>
    internal void ReleaseLeaf(GrainId leafId)
    {
        if (!AnyQuarantined || _entries.IsEmpty)
        {
            return;
        }

        foreach (var key in _entries.Keys)
        {
            if (key.LeafId == leafId && _entries.TryRemove(key, out _))
            {
                Interlocked.Decrement(ref s_liveEntries);
            }
        }
    }

    /// <summary>
    /// The single write seam for <see cref="LatticeMetrics.MaintenanceRowlessLeavesMet"/>.
    /// The leaf id is deliberately not a tag: the series stays bounded by tree and
    /// shard however many leaves are lost, and the warning names the leaf.
    /// </summary>
    private static void RecordMet(string metricTreeId, int shardIndex, string physicalTreeId)
        => LatticeMetrics.MaintenanceRowlessLeavesMet.Add(
            1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, metricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagShard, shardIndex),
            LatticeTenantLabel.ForTree(physicalTreeId));
}
