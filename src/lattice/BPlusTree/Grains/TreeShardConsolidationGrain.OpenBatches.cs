using Microsoft.Extensions.Logging;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Whether a row of the survivor whose key the donor does not hold can be the value of a batch (issue #7023). The value
/// reaches the shards one after the other, so for a moment only the survivor may have it. Its age says that only as long as
/// batches end within <see cref="LongestOpenBatch"/>, so the fold asks the batch registry.
/// </summary>
internal sealed partial class TreeShardConsolidationGrain
{
    /// <summary>
    /// How long a fold waits for a batch. The coordinator of one whose silo has stopped goes on within minutes. Counted from
    /// when the registry was first asked about the batch, so that the folds of a reshard do not each wait for it.
    /// </summary>
    internal static readonly TimeSpan LongestWaitForBatch = TimeSpan.FromMinutes(15);

    /// <summary>
    /// How long a fold waits for the registry's answer once the donor is frozen, for no write to the folding slots gets
    /// through meanwhile. The registry answers from memory, normally within milliseconds, but not while its silo is lost.
    /// </summary>
    internal static readonly TimeSpan LongestWaitForAnswer = TimeSpan.FromSeconds(3);

    /// <summary>The batches a fold waits for. Not stored: a restart asks again.</summary>
    /// <param name="OperationId">The fold.</param>
    /// <param name="AskedAtTicks">When it asked first. Every batch it was told of began before.</param>
    private sealed record EarlierBatches(string? OperationId, long AskedAtTicks)
    {
        /// <summary>Those that have not ended yet, or <see langword="null"/> before the first answer.</summary>
        internal HashSet<Guid>? Open { get; set; }

        /// <summary>Whether all have ended, or <see langword="null"/> while the fold waits.</summary>
        internal bool? HaveEnded { get; set; }
    }

    private EarlierBatches? _earlierBatches;

    /// <summary>
    /// Whether the fold may go on: each batch that was open when it asked first has ended, or it does not wait any longer.
    /// </summary>
    private async Task<bool> HaveEarlierBatchesEndedAsync()
    {
        if (_earlierBatches?.OperationId != state.State.OperationId)
            _earlierBatches = new(state.State.OperationId, Clock.GetUtcNow().UtcTicks);
        var earlier = _earlierBatches!;
        if (earlier.HaveEnded is not null)
            return true;
        if (await GetOpenBatchesAsync() is not { } open)
        {
            earlier.HaveEnded = false;
            return true;
        }

        var isFirstAnswer = earlier.Open is null;
        if (earlier.Open is null)
            earlier.Open = [.. open.Keys];
        else
            earlier.Open.IntersectWith(open.Keys);
        if (earlier.Open.Count == 0)
        {
            earlier.HaveEnded = true;
            return true;
        }

        var stuck = earlier.Open.Where(batch => open[batch] >= LongestWaitForBatch).ToArray();
        if (stuck.Length == 0)
        {
            if (isFirstAnswer)
            {
                Logger.LogInformation(
                    "Consolidation {OperationId} on tree {TreeId} waits for {Count} atomic batch(es) that are open on shard {Donor} or {Survivor}, for up to {Wait}, {Batch} among them. Reads and writes go on meanwhile.",
                    state.State.OperationId, TreeId, earlier.Open.Count, state.State.DonorShardIndex, state.State.SurvivorShardIndex, LongestWaitForBatch, earlier.Open.First());
            }

            return false;
        }

        Logger.LogWarning(
            "Consolidation {OperationId} on tree {TreeId} goes on although {Count} atomic batch(es) on shard {Donor} or {Survivor} have not ended within {Wait}, {Batch} among them. It tells old rows by their age then.",
            state.State.OperationId, TreeId, stuck.Length, state.State.DonorShardIndex, state.State.SurvivorShardIndex, LongestWaitForBatch, stuck[0]);
        earlier.HaveEnded = false;
        return true;
    }

    /// <summary>
    /// Whether no batch that touches either shard is open, now that the donor is frozen. <see langword="false"/> as well if
    /// that cannot be told, or not in time.
    /// </summary>
    private async Task<bool> IsNoBatchOpenAsync()
    {
        try
        {
            return await GetOpenBatchesAsync().WaitAsync(LongestWaitForAnswer, Clock) is { Count: 0 };
        }
        catch (TimeoutException)
        {
            Logger.LogInformation(
                "Consolidation {OperationId} on tree {TreeId} tells old rows by their age: the registry of atomic batches has not answered within {Wait}.",
                state.State.OperationId, TreeId, LongestWaitForAnswer);
            return false;
        }
    }

    /// <summary>
    /// The batches that touch either shard and have not ended on all shards, or <see langword="null"/> if that cannot be
    /// told: the registry holds batches of another cluster, runs an older build, or does not answer. A batch is on record
    /// under the tree's logical id. A fold of an older build can run under the id of a resized copy.
    /// </summary>
    private async Task<Dictionary<Guid, TimeSpan>?> GetOpenBatchesAsync()
    {
        int[] shards = [state.State.DonorShardIndex, state.State.SurvivorShardIndex];
        try
        {
            return await TxRegistryFanOut.GetOpenBatchesAsync(grainFactory, TxRegistryRouting.OwnerOf(TreeId, TreeId), shards);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Logger.LogDebug(ex, "Consolidation {OperationId} on tree {TreeId} could not ask which atomic batches are open.", state.State.OperationId, TreeId);
            return null;
        }
    }

    /// <summary>
    /// The wall-clock tick at or below which a row of the survivor is no batch's value, so it is a copy whose key the donor
    /// deleted if the donor does not hold it.
    /// <para>
    /// Every row, if no batch is open once the donor is frozen: a batch is on record before its first prepare, and neither
    /// shard takes a prepare of a folding slot from then on. A batch that has ended has brought its values to both. If the donor
    /// got its prepare so late that the end did not reach it, it still holds the prepare, and that protects the row.
    /// </para>
    /// <para>
    /// Otherwise its age decides (<see cref="ReapCutoffTicks"/>). If every batch that was open when the fold asked first has
    /// ended, those that are open now began after that, so a row from before is none of theirs however long such a batch
    /// stays open. The earlier of the two limits counts, so this never takes a row for old that its age does not.
    /// </para>
    /// </summary>
    private long OldRowCutoffTicks(bool noBatchIsOpen, TimeSpan minimumAge, TimeSpan? maximumAge = null)
    {
        if (noBatchIsOpen)
            return long.MaxValue;
        var byAge = ReapCutoffTicks(minimumAge, maximumAge);
        return _earlierBatches is { HaveEnded: true } earlier && earlier.OperationId == state.State.OperationId
            ? Math.Min(byAge, earlier.AskedAtTicks)
            : byAge;
    }
}
