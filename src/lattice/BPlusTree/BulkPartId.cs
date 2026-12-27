using System.IO.Hashing;
using System.Runtime.InteropServices;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The id under which a shard remembers its part of a bulk load or append. A shard skips a part it has completed, so the id
/// says which keys the part has: when keys have moved between two attempts of one operation, a shard gets other keys, and
/// must not take them for those it has stored (issue #7153).
/// </summary>
internal static class BulkPartId
{
    /// <summary>The same keys in the same order give the same id, whatever their values are.</summary>
    internal static string For(string operationId, int shardIndex, List<KeyValuePair<string, byte[]>> sortedEntries)
    {
        var hash = new XxHash128();
        foreach (var (key, _) in sortedEntries)
        {
            var length = key.Length;
            hash.Append(MemoryMarshal.AsBytes(new ReadOnlySpan<int>(in length)));
            hash.Append(MemoryMarshal.AsBytes(key.AsSpan()));
        }

        return $"{operationId}-{shardIndex}-{hash.GetCurrentHashAsUInt128():x32}";
    }
}
