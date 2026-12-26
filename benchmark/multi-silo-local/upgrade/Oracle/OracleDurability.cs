using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Finds live keys that storage alone could not bring back: those that are neither in their leaf's
/// snapshot nor in the WAL that has not been trimmed. Such a key still reads correctly until its
/// leaf is next rebuilt. A key named only by a prepared record counts as safe, though whether it
/// comes back depends on its batch.
/// </summary>
internal static class OracleDurability
{
    private const int PageEntries = 500;

    /// <summary>One line per leaf that holds such keys, naming the leaf, its snapshot and the first of the keys.</summary>
    public static async Task<(List<string> Faults, int Leaves)> AuditAsync(IGrainFactory grains, string tree)
    {
        ArgumentNullException.ThrowIfNull(grains);
        var routing = await grains.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true).ConfigureAwait(false);
        var faults = new List<string>();
        var leaves = 0;

        // The log first and the snapshots after it: a trim only follows a snapshot that covers
        // what it removes, so a key that is safe is seen in one of the two.
        var logged = await LoggedKeysAsync(grains, routing.PhysicalTreeId).ConfigureAwait(false);
        foreach (var shard in routing.Map.GetPhysicalShardIndices())
        {
            for (var next = await grains.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shard}").GetLeftmostLeafIdAsync().ConfigureAwait(false); next is { } id;)
            {
                leaves++;
                var leaf = grains.GetGrain<IBPlusLeafGrain>(id);
                var live = await leaf.GetKeysAsync().ConfigureAwait(false);

                var (snapshot, description) = await SnapshotKeysAsync(grains, id).ConfigureAwait(false);
                var lost = live.Where(key => !logged.Contains(key) && !snapshot.Contains(key)).ToList();
                if (lost.Count > 0)
                {
                    faults.Add($"{routing.PhysicalTreeId}/{shard} {id}: {lost.Count} of {live.Count} live keys, {description}: {string.Join(", ", lost.Take(4))}");
                }

                next = await leaf.GetNextSiblingAsync().ConfigureAwait(false);
            }
        }

        return (faults, leaves);
    }

    private static async Task<HashSet<string>> LoggedKeysAsync(IGrainFactory grains, string physicalTree)
    {
        var found = new HashSet<string>(StringComparer.Ordinal);
        for (var partition = 0; partition < LatticeOptions.DefaultWalPartitions; partition++)
        {
            await foreach (var entry in ReadLogAsync(grains.GetGrain<IWalShardGrain>($"{physicalTree}/{partition}")).ConfigureAwait(false))
            {
                found.Add(entry.Entry.Key);
            }
        }

        return found;
    }

    /// <summary>Everything one partition still stores, from its floor to its head when the read began.</summary>
    public static async IAsyncEnumerable<WalShardSequencedEntry> ReadLogAsync(IWalShardGrain wal)
    {
        ArgumentNullException.ThrowIfNull(wal);
        var head = await wal.GetNextSequenceAsync(CancellationToken.None).ConfigureAwait(false);
        for (var from = await wal.GetResumeFloorAsync(CancellationToken.None).ConfigureAwait(false); from < head;)
        {
            var page = await wal.ReadAsync(from, PageEntries, CancellationToken.None).ConfigureAwait(false);
            foreach (var entry in page.Entries)
            {
                yield return entry;
            }

            if (page.NextSequence <= from)
            {
                yield break;
            }

            from = page.NextSequence;
        }
    }

    private static async Task<(HashSet<string> Keys, string Description)> SnapshotKeysAsync(IGrainFactory grains, GrainId leaf)
    {
        var storage = grains.GetGrain<ILeafSnapshotStorageGrain>(leaf.GetGuidKey());
        if (await storage.LoadAsync(CancellationToken.None).ConfigureAwait(false) is not { } blob)
        {
            return ([], "no snapshot");
        }

        var keys = blob.Rows.Where(static r => !r.Value.IsTombstone).Select(static r => r.Key).ToHashSet(StringComparer.Ordinal);
        AddFrame(blob.EncodedRows);
        for (var segment = 0; segment < blob.SegmentCount; segment++)
        {
            AddFrame(await storage.LoadSegmentFrameAsync(segment, CancellationToken.None).ConfigureAwait(false));
        }

        return (keys, $"snapshot of {keys.Count} rows at {new DateTime(blob.CapturedAtTicks):HH:mm:ss.fff} covering [{string.Join(',', blob.SnapshotOffsetsByPartition ?? [])}]");

        void AddFrame(byte[]? frame)
        {
            if (frame is not null && LeafSnapshotCodec.TryReadHeader(frame, out var rows, out _))
            {
                for (var i = 0; i < rows; i++)
                {
                    if (LeafSnapshotCodec.TryReadRowAt(frame, i, out var row) && !row.Value.IsTombstone)
                    {
                        keys.Add(row.Key);
                    }
                }
            }
        }
    }
}
