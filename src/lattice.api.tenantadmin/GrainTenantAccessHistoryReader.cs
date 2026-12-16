using Orleans.Lattice.Api.State;

namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// The production <see cref="ITenantAccessHistoryReader"/>: reads a reserved access
/// tree's entry history through the tree's <see cref="ILattice"/> grain under system
/// origin, exactly as the membership and policy stores write it. Reached only after a
/// facade has authorized the caller for the tenant whose key it composed.
/// </summary>
internal sealed class GrainTenantAccessHistoryReader(IGrainFactory grainFactory) : ITenantAccessHistoryReader
{
    /// <summary>The per-revision value and delta preview budget, in bytes.</summary>
    internal const int PreviewBudget = 4096;

    /// <inheritdoc />
    public async Task<TenantAccessHistoryPage> ReadAsync(
        string treeId, string key, int limit, string? continuationToken, CancellationToken cancellationToken)
    {
        EntryHistoryPage page;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var tree = grainFactory.GetGrain<ILattice>(treeId);
            if (!await tree.TreeExistsAsync(cancellationToken).ConfigureAwait(false))
            {
                return new TenantAccessHistoryPage { Status = StateQueryStatus.TreeNotFound };
            }

            page = await tree
                .ScanEntryHistoryAsync(key, null, null, limit, continuationToken, reverse: false, cancellationToken)
                .ConfigureAwait(false);
        }

        return Map(page, string.IsNullOrEmpty(continuationToken));
    }

    /// <summary>Maps a core history page onto the tenant-access history page.</summary>
    internal static TenantAccessHistoryPage Map(EntryHistoryPage page, bool freshRead)
    {
        var bound = page.Source switch
        {
            EntryHistorySource.View => EntryHistoryBound.BoundedByAge,
            EntryHistorySource.WalWindow when page.Truncated => EntryHistoryBound.Truncated,
            _ => EntryHistoryBound.WalWindowFallback,
        };

        if (freshRead && page.Revisions.Count == 0 && bound != EntryHistoryBound.Truncated)
        {
            return new TenantAccessHistoryPage { Status = StateQueryStatus.KeyNotFound };
        }

        var records = new EntryRevisionRecord[page.Revisions.Count];
        for (var i = 0; i < records.Length; i++)
        {
            records[i] = MapRevision(page.Revisions[i]);
        }

        return new TenantAccessHistoryPage
        {
            Status = StateQueryStatus.Found,
            Revisions = records,
            ContinuationToken = page.Continuation,
            Bound = bound,
            EarliestAvailable = bound == EntryHistoryBound.Truncated ? page.EarliestAvailable : HybridLogicalClock.Zero,
        };
    }

    private static EntryRevisionRecord MapRevision(in EntryRevision revision)
    {
        var truncated = revision.ValueTruncated;

        var valuePreview = revision.ValuePreview;
        if (valuePreview is not null && valuePreview.Length > PreviewBudget)
        {
            valuePreview = valuePreview[..PreviewBudget];
            truncated = true;
        }

        var deltaPreview = revision.Delta;
        if (deltaPreview is not null && deltaPreview.Length > PreviewBudget)
        {
            deltaPreview = deltaPreview[..PreviewBudget];
            truncated = true;
        }

        return new EntryRevisionRecord
        {
            Hlc = revision.Hlc,
            Kind = revision.Kind,
            Category = MutationCategory.User,
            SourceKey = revision.SourceKey,
            OriginClusterId = revision.OriginClusterId,
            ValuePreview = valuePreview,
            ValueLength = revision.ValueLength,
            Truncated = truncated,
            ValueHash = revision.ValueHash,
            Delta = deltaPreview,
            Mode = revision.Mode,
            Retention = new RevisionRetention
            {
                Mode = revision.RetentionShape,
                ValueRetained = revision.ValuePreview is not null || revision.Delta is not null,
            },
            EndKey = revision.EndKey,
            Principal = revision.Principal,
        };
    }
}
