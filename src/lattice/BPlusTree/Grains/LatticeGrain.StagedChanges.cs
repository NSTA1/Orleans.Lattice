using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class LatticeGrain
{
    /// <summary>
    /// Whether a change from another region, of a batch that is committed already, can be added to what
    /// <paramref name="key"/> holds. In a tree that declares no kind of value that can be a plain one, or one of another
    /// kind, and the change is then the plain value it brings along (issue #7094).
    /// </summary>
    private async Task<bool> CanAddStagedChangeAsync(string key, LatticeMergeMode kind)
    {
        if (ResolveDeclaredReplicationMode() is { } declared && declared != LatticeMergeMode.LwwRegister)
            return true;

        var shape = (services.GetService<CrdtShapeRegistry>() ?? new CrdtShapeRegistry()).TryGet(TreeId, kind);
        if (shape is null)
            return false;

        byte[]? held;
        using (LatticeAccessGateContext.EnterSystemOrigin())
            held = await GetAsyncCore(key, CancellationToken.None);
        if (held is not { Length: > 0 })
            return true;

        try
        {
            var codec = services.GetService<ILatticeEnvelopeCodec>();
            shape.DeserializeState(codec?.IsActive(TreeId) == true ? codec.StripForFold(held) : held);
            return true;
        }
        catch (Exception)
        {
            // The shape's serializer can be the host's, so what it throws is not known here.
            return false;
        }
    }
}
