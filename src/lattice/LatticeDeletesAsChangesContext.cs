using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// A batch's coordinator asks the leaves to take its deletes as changes where the tree is replicated and holds a counter, set or map (<see cref="CrdtRemoval"/>, issue #7192), and says with it that it
/// asks for the change afterwards. A coordinator of v10.6.0 does not, and a leaf of v10.6.0 does not look at it: then the delete stays one.
/// </summary>
internal static class LatticeDeletesAsChangesContext
{
    public static bool IsAsked => RequestContext.Get(LatticeEventConstants.DeletesAsChangesRequestContextKey) is true;

    public static IDisposable Ask()
    {
        var before = IsAsked;
        RequestContext.Set(LatticeEventConstants.DeletesAsChangesRequestContextKey, true);
        return new Scope(before);
    }

    private sealed class Scope(bool before) : IDisposable
    {
        public void Dispose()
        {
            if (!before)
                RequestContext.Remove(LatticeEventConstants.DeletesAsChangesRequestContextKey);
        }
    }
}
