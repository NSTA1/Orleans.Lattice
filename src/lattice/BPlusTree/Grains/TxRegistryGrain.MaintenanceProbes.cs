namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class TxRegistryGrain
{
    /// <inheritdoc />
    public async Task<Dictionary<Guid, bool>> HasUndecidedParticipantsManyAsync(IReadOnlyList<Guid> txids)
    {
        ArgumentNullException.ThrowIfNull(txids);
        if (txids.Count > ITxRegistryGrain.MaxMaintenanceProbeBatchSize)
            throw new ArgumentOutOfRangeException(nameof(txids));

        var result = new Dictionary<Guid, bool>(txids.Count);
        foreach (var txid in txids)
            result[txid] = await HasUndecidedParticipantsAsync(txid);
        return result;
    }

    /// <inheritdoc />
    public async Task<bool> IsPurgedAsync(Guid txid)
    {
        while (true)
        {
            var purged = (!state.State.Participants.TryGetValue(txid, out var participants) || participants.Count == 0)
                && (!state.State.Decisions.TryGetValue(txid, out var status)
                    || status is not (TxStatus.Committed or TxStatus.Aborted));
            if (await WhenDurableAsync(txid))
                return purged;
        }
    }

    /// <summary>The most batches <see cref="_askedAboutSince"/> keeps.</summary>
    internal const int MaxBatchesAskedAbout = 10_000;

    /// <summary>
    /// Since when somebody has waited for a batch. Kept here and not where they wait, so that a batch that never ends is
    /// waited for once, and not once for each merge of a reshard. Not stored: the wait starts again on another silo.
    /// </summary>
    private readonly Dictionary<Guid, long> _askedAboutSince = [];

    /// <inheritdoc />
    public Task<Dictionary<Guid, TimeSpan>?> GetOpenBatchesAsync(IReadOnlyList<int> shards)
    {
        ArgumentNullException.ThrowIfNull(shards);
        foreach (var batch in _askedAboutSince.Keys)
        {
            if (!state.State.Participants.ContainsKey(batch))
                _askedAboutSince.Remove(batch);
        }

        var now = TimeProvider.GetTimestamp();
        var open = new Dictionary<Guid, TimeSpan>();
        foreach (var (batch, participants) in state.State.Participants)
        {
            if ((participants.Count > 0 && !participants.Overlaps(shards))
                || (state.State.Decisions.TryGetValue(batch, out var decision) && decision == TxStatus.Aborted))
            {
                continue;
            }

            if (state.State.TerminalArrivals.ContainsKey(batch)
                || state.State.ExpectedTerminals.ContainsKey(batch)
                || state.State.ReceiverDecisionAuthorities.ContainsKey(batch))
            {
                return Task.FromResult<Dictionary<Guid, TimeSpan>?>(null);
            }

            if (!_askedAboutSince.TryGetValue(batch, out var since))
            {
                // Without a note of it, whoever waits would wait without an end.
                if (_askedAboutSince.Count >= MaxBatchesAskedAbout)
                    return Task.FromResult<Dictionary<Guid, TimeSpan>?>(null);
                _askedAboutSince[batch] = since = now;
            }

            open[batch] = TimeProvider.GetElapsedTime(since, now);
        }

        return Task.FromResult<Dictionary<Guid, TimeSpan>?>(open);
    }
}
