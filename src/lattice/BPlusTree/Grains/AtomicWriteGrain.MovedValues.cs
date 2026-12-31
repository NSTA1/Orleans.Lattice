using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Committed values whose slot changed hands after the broadcast resolved the owners (issue #6991).
/// <para>
/// A shard that is sent values answers where the slots it does not keep went. A merge can finish
/// while a value is on its way: the retired shard then stores nothing, and the shard that took over
/// was told of the commit without the value. The broadcast sends the value there before it counts
/// the batch as delivered.
/// </para>
/// <para>
/// A value that the asked shard has a newer row for is not sent on. The move brings that row, and until then a
/// scan would show the batch's value (issue #7002). So a shard that is about to own a key is told of the commit only
/// when the others have answered. It must not be told before without the value: it could become the owner in between.
/// </para>
/// </summary>
internal sealed partial class AtomicWriteGrain
{
    /// <summary>How often values are sent on before the broadcast fails and the saga retries it.</summary>
    internal const int MaxMovedValueRounds = 5;

    /// <summary>
    /// Sends each value on to the shard its slot went to, until every shard that was sent values
    /// either keeps their slots or has passed them to one that also stored them.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// Slots were still changing hands after <see cref="MaxMovedValueRounds"/> rounds.
    /// </exception>
    private async Task SendMovedValuesAsync(string physicalTreeId, Guid transactionId, ValueDeliveries deliveries)
    {
        if (deliveries.MetOlderBuild)
            deliveries.SendWholeBatchTo(physicalTreeId, state.State.TouchedShards, state.State.Entries);

        for (var round = 0; deliveries.TakeUnsent() is { } unsent; round++)
        {
            if (round == MaxMovedValueRounds)
            {
                throw new InvalidOperationException(
                    $"Atomic write '{OperationKey}' on tree '{state.State.TreeId}' committed, but the shards of some of its keys kept changing while its values were delivered. Delivery is retried.");
            }

            var touched = new SortedSet<int>(state.State.TouchedShards);
            foreach (var (tree, shard) in unsent.Keys)
            {
                if (string.Equals(tree, physicalTreeId, StringComparison.Ordinal)) touched.Add(shard);
            }

            if (touched.Count != state.State.TouchedShards.Count)
            {
                state.State.TouchedShards = [.. touched];
                await WriteSagaStateAsync("broadcast-touched-late");
            }

            var sends = new List<Task<WalRecord?>>(unsent.Count);
            foreach (var ((tree, shard), values) in unsent)
            {
                sends.Add(MarkOneShardAsync(
                    tree, shard, transactionId, committed: true, values, deliveries.Map, deliveries));
            }

            await FlushPendingTerminalsAsync(await Task.WhenAll(sends));
        }
    }

    /// <summary>
    /// Sends <paramref name="values"/> with the commit and notes the answer. A shard of an older
    /// build does not know the question and is sent them as before.
    /// </summary>
    private static async Task<WalRecord?> SendValuesAsync(
        IShardRootGrain shard,
        string physicalTreeId,
        int shardIndex,
        Guid transactionId,
        IReadOnlyDictionary<string, byte[]> values,
        ValueDeliveries deliveries)
    {
        TxTerminalAnswer answer;
        try
        {
            answer = await shard.AppendTxTerminalAsync(transactionId, values, deliveries.Map.VirtualShardCount);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            deliveries.MetOlderBuild = true;
            answer = new TxTerminalAnswer
            {
                Terminal = await shard.AppendTxTerminalAsync(
                    transactionId, committed: true, values, CancellationToken.None, inlineWalAppend: false),
                IsStored = true,
            };
        }

        deliveries.Note(physicalTreeId, shardIndex, values, answer);
        return answer.Terminal;
    }

    /// <summary>
    /// The values that one broadcast has sent, and those that a shard's answer says belong
    /// elsewhere.
    /// </summary>
    /// <param name="map">The map the values' owners were resolved by.</param>
    private sealed class ValueDeliveries(ShardMap map)
    {
        private readonly List<(string Tree, int Shard, IReadOnlyDictionary<string, byte[]> Values)> _stored = [];
        private Dictionary<(string Tree, int Shard), Dictionary<string, byte[]>>? _moved;
        private HashSet<string>? _replaced;

        public ShardMap Map => map;

        /// <summary>
        /// Whether a shard turned out to run an older build after the owners were resolved. What it
        /// passes on is then unknown.
        /// </summary>
        public bool MetOlderBuild { get; set; }

        public void Note(string tree, int shard, IReadOnlyDictionary<string, byte[]> values, TxTerminalAnswer answer)
        {
            if (answer.IsStored) _stored.Add((tree, shard, values));
            if (answer.SlotTargets is not { } targets) return;
            if (answer.ReplacedKeys is { } replaced)
                (_replaced ??= new(StringComparer.Ordinal)).UnionWith(replaced);
            foreach (var (key, value) in values)
            {
                if (targets.TryGetValue(ShardMap.GetVirtualSlot(key, map.VirtualShardCount), out var target))
                    Add(tree, target, key, value);
            }
        }

        /// <summary>
        /// As the broadcast does when a shard cannot say what it passes on: every shard that owns
        /// none of the batch's keys gets the whole batch. Ownership is by the map, so it holds in
        /// each physical copy of the tree that the broadcast may have been led to.
        /// </summary>
        public void SendWholeBatchTo(string tree, IReadOnlyList<int> shards, IReadOnlyList<KeyValuePair<string, byte[]>> entries)
        {
            var owners = new HashSet<int>();
            foreach (var (key, _) in entries) owners.Add(map.Resolve(key));
            foreach (var shard in shards)
            {
                if (owners.Contains(shard)) continue;
                foreach (var (key, value) in entries) Add(tree, shard, key, value);
            }
        }

        /// <summary>
        /// The values to send next, by shard, or <see langword="null"/> when there are none. A shard
        /// that has stored a value is not sent it again: while a merge returns a slot, both shards
        /// name each other.
        /// </summary>
        public Dictionary<(string Tree, int Shard), Dictionary<string, byte[]>>? TakeUnsent()
        {
            if (_moved is not { } moved) return null;
            _moved = null;
            foreach (var (tree, shard, values) in _stored)
            {
                if (!moved.TryGetValue((tree, shard), out var unsent)) continue;
                foreach (var key in values.Keys) unsent.Remove(key);
                if (unsent.Count == 0) moved.Remove((tree, shard));
            }

            return moved.Count == 0 ? null : moved;
        }

        /// <summary>The keys that <see cref="WithoutReplaced"/> leaves out of <paramref name="values"/>, for the shard that gets the rest.</summary>
        public string[]? ReplacedOf(IReadOnlyDictionary<string, byte[]>? values) =>
            _replaced is { } replaced && values?.Keys.Where(replaced.Contains).ToArray() is { Length: > 0 } left ? left : null;

        /// <summary><paramref name="values"/> without those that a shard has reported a newer row for.</summary>
        public Dictionary<string, byte[]> WithoutReplaced(Dictionary<string, byte[]> values) =>
            _replaced is { } replaced && values.Keys.Any(replaced.Contains)
                ? new(values.Where(value => !replaced.Contains(value.Key)), StringComparer.Ordinal)
                : values;

        private void Add(string tree, int shard, string key, byte[] value)
        {
            if (_replaced?.Contains(key) == true) return;
            _moved ??= [];
            if (!_moved.TryGetValue((tree, shard), out var values))
                _moved[(tree, shard)] = values = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            values[key] = value;
        }
    }
}
