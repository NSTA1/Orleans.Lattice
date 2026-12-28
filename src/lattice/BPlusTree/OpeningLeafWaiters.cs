using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// How many calls of this silo wait in the router for a leaf that is opening, per tree. A waiting call keeps one of the
/// tree's <see cref="LatticeGrain.MaxLocalWorkers"/> router activations, so without a limit the callers of one closed
/// leaf could keep every other key of the tree from being read.
/// </summary>
internal sealed class OpeningLeafWaiters
{
    /// <summary>A quarter of the router activations.</summary>
    internal const int MaxPerTree = LatticeGrain.MaxLocalWorkers / 4;

    private readonly Dictionary<string, int> _waiting = new(StringComparer.Ordinal);

    /// <summary>How many calls wait for a leaf of <paramref name="treeId"/>.</summary>
    internal int WaitingFor(string treeId)
    {
        lock (_waiting)
            return _waiting.GetValueOrDefault(treeId);
    }

    /// <summary>Counts one more, unless the limit is reached.</summary>
    internal bool TryEnter(string treeId)
    {
        lock (_waiting)
        {
            var waiting = _waiting.GetValueOrDefault(treeId);
            if (waiting >= MaxPerTree)
                return false;
            _waiting[treeId] = waiting + 1;
            return true;
        }
    }

    /// <summary>Counts one less.</summary>
    internal void Leave(string treeId)
    {
        lock (_waiting)
        {
            if (_waiting[treeId] == 1)
                _waiting.Remove(treeId);
            else
                _waiting[treeId]--;
        }
    }
}