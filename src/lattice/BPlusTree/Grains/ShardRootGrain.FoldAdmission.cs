using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The survivor's admission of a shard fold (issue #6987).
/// </summary>
/// <remarks>
/// <para>
/// A survivor that gave the folding slots away in an earlier split still has them sealed, and lifts
/// the seal only just before the shard map changes, because until then a scan would show its old
/// rows. The seal also refused the prepares that the donor forwards, so every atomic write to a
/// folding key failed while the fold ran. The survivor now takes them, for the one fold it has
/// admitted. Nothing else passes the seal, and scans and reads still do not show the slots.
/// </para>
/// <para>
/// <b>A prepare names its fold</b> (<see cref="LatticeFoldOperationContext"/>). One that is late can
/// arrive after its fold has ended and the slot has gone to a third shard. If it were taken then,
/// its atomic write would count as prepared here although the owner has never seen it. An
/// admission by itself does not exclude that, because the slot may be on its way back in another
/// fold. A prepare that names no fold, as a donor on an earlier version sends it, is refused as
/// on that version.
/// </para>
/// <para>
/// <b>A prepare carries its original stamp</b> (<see cref="LatticeOriginalPrepareStampContext"/>).
/// Its value is then stored as an import, also once it is committed. A row in a sealed slot without
/// that mark counts as the survivor's own from before the seal, and the fold's clean-up removes such
/// a row once it is older than an hour, or than the tombstone grace period if that is shorter
/// (<c>TreeShardConsolidationGrain.ReapCutoffTicks</c>). So it could remove the value of a batch that
/// was open for longer. A batch that replication applies has no original stamp, and its prepares are
/// refused as on an earlier version.
/// </para>
/// <para>
/// <b>A prepare can be admitted and stored after the admission has ended.</b> Two things catch it.
/// The end raises the routing generation, so the log refuses a prepare admitted before it. And
/// once a prepare is stored, <see cref="TryResolveSplitShadowTarget"/> asks again: it is kept here
/// only while the admission stands, and otherwise forwarded to the slot's owner.
/// </para>
/// </remarks>
internal sealed partial class ShardRootGrain
{
    /// <summary>An admission has ended and the routing generation has not been raised for it yet.</summary>
    private bool _foldAdmissionEndUnfenced;

    /// <inheritdoc />
    public async Task<bool> AdmitFoldAsync(string operationId, int[] sortedSlots, int virtualShardCount)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        ArgumentNullException.ThrowIfNull(sortedSlots);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(virtualShardCount);
        EnsureInternalOrigin(LatticeOperation.Admin);

        var needed = state.State.MovedAwayVirtualShardCount == virtualShardCount
            && Array.Exists(sortedSlots, state.State.MovedAwaySlots.ContainsKey);
        var stands = state.State.FoldAdmission is { } current
            && current.OperationId == operationId
            && current.VirtualShardCount == virtualShardCount
            && current.Slots.AsSpan().SequenceEqual(sortedSlots);
        if (needed ? !stands : state.State.FoldAdmission is not null)
        {
            await SaveFoldAdmissionAsync(needed
                ? new FoldAdmission { OperationId = operationId, Slots = (int[])sortedSlots.Clone(), VirtualShardCount = virtualShardCount }
                : null);
        }

        await FenceEndedFoldAdmissionAsync();
        return needed;
    }

    /// <inheritdoc />
    public async Task EndFoldAdmissionAsync(string operationId)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);
        EnsureInternalOrigin(LatticeOperation.Admin);

        if (state.State.FoldAdmission?.OperationId == operationId)
            await SaveFoldAdmissionAsync(null);

        await FenceEndedFoldAdmissionAsync();
    }

    /// <summary>
    /// Whether the current call is a prepare of the admitted fold for <paramref name="key"/> in
    /// <paramref name="slot"/>, which this shard has sealed.
    /// </summary>
    private bool IsAdmittedFoldPrepare(string key, int slot, int virtualShardCount) =>
        state.State.FoldAdmission is { } admission
        && LatticeFoldOperationContext.Current == admission.OperationId
        && admission.Covers(slot, virtualShardCount)
        && LatticePreparedContext.Current
        && LatticeTransactionContext.Current != Guid.Empty
        && LatticeForwardedPrepareContext.Current
        && LatticeOriginalPrepareStampContext.TryGetStamp(key, out _);

    /// <summary>
    /// Ends the admission of a fold of <paramref name="slots"/> that has brought them, when the
    /// reclaim found no seal left to lift and so has no write of its own to end it with.
    /// </summary>
    private async Task EndFoldAdmissionOfAsync(int[] slots, int virtualShardCount)
    {
        if (AdmitsAnyOf(slots, virtualShardCount))
            await SaveFoldAdmissionAsync(null);

        await FenceEndedFoldAdmissionAsync();
    }

    private bool AdmitsAnyOf(int[] slots, int virtualShardCount) =>
        state.State.FoldAdmission is { } admission && Array.Exists(slots, slot => admission.Covers(slot, virtualShardCount));

    private async Task SaveFoldAdmissionAsync(FoldAdmission? next)
    {
        var previous = state.State.FoldAdmission;
        state.State.FoldAdmission = next;
        try
        {
            await WriteShardStateAsync();
        }
        catch
        {
            // Stands in memory as it may in storage, so a repeat of the call writes again.
            state.State.FoldAdmission = previous;
            throw;
        }

        _foldAdmissionEndUnfenced |= previous is not null;
    }

    /// <summary>
    /// Raises the routing generation once for an admission that has ended. A failure propagates and
    /// the caller's repeat raises it. An activation that ends first need not: its prepares fail with it.
    /// </summary>
    private async Task FenceEndedFoldAdmissionAsync()
    {
        if (!_foldAdmissionEndUnfenced)
            return;

        if (IsAppendFenceGateOpen())
            await RaiseAndReclaimRoutingGenerationAsync();

        _foldAdmissionEndUnfenced = false;
    }
}
