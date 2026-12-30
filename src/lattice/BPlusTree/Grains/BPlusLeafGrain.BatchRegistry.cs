namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The only place where a leaf reaches the registry of atomic batches. A batch is on record under the tree's own name,
/// which is not the leaf's tree id once the tree has been resized, restored or remediated: its leaves are those of a copy
/// then. The registry of the copy's id is empty, and answers that every batch is still open (issue #7168).
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The tree whose registry has this leaf's batches, or <see langword="null"/> while the leaf belongs to no tree. The leaf
    /// has read the name when it was opened or born. If it has not, it does so now, and a read of the name that fails
    /// counts as a registry that does not answer. A tree without a registry entry goes by its own id. That is no copy in
    /// use: resize, restore and remediation write a copy's entry, with the name, before its first leaf is born.
    /// </summary>
    private async ValueTask<string?> GetRegistryTreeIdAsync()
    {
        if (state.State.TreeId is not { Length: > 0 } treeId)
            return null;
        return TxRegistryRouting.OwnerOf(treeId, _metricTreeId ??= await optionsResolver.ResolveMetricTreeIdAsync(treeId));
    }

    /// <summary>The registry that has <paramref name="batch"/>, by the name <see cref="GetRegistryTreeIdAsync"/> or a caller gives.</summary>
    private ITxRegistryGrain RegistryOf(string registryTreeId, Guid batch) =>
        TxRegistryRouting.GetRegistry(grainFactory, registryTreeId, batch);

    /// <inheritdoc cref="TxRegistryFanOut.GetStatusManyAsync"/>
    private Task<Dictionary<Guid, TxStatus>> GetBatchStatusesAsync(string registryTreeId, List<Guid> batches) =>
        TxRegistryFanOut.GetStatusManyAsync(grainFactory, registryTreeId, batches);

    /// <inheritdoc cref="TxRegistryFanOut.GetRecordedStatusManyAsync"/>
    private Task<Dictionary<Guid, TxStatus>> GetRecordedBatchStatusesAsync(string registryTreeId, List<Guid> batches) =>
        TxRegistryFanOut.GetRecordedStatusManyAsync(grainFactory, registryTreeId, batches);

    /// <inheritdoc cref="TxRegistryFanOut.GetStatusManyForSettlementAsync"/>
    private Task<Dictionary<Guid, TxStatus>> GetBatchStatusesForSettlementAsync(string registryTreeId, List<Guid> batches) =>
        TxRegistryFanOut.GetStatusManyForSettlementAsync(grainFactory, registryTreeId, batches);

    /// <summary>What a capture's gate says about <paramref name="batches"/>. The capture has named the registry.</summary>
    private Task<Dictionary<Guid, TxStatus>> GetBatchStatusesAsync(SnapshotDecisionGate gate, List<Guid> batches) =>
        TxRegistryFanOut.GetCaptureGateStatusManyAsync(grainFactory, gate.RegistryTreeId, gate.Token, batches);
}
