using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Rows that an opening has put above an older batch's change (issue #7182). A batch's value or delete goes above the row it replaces with a stamp
/// of its own (<see cref="StoreAboveWhatCameBefore"/>). An open leaf logs that row; an opening does not, since most keys are never written again.
/// <para>
/// But a change that is made on the row names its stamp. The next opening would find that stamp nowhere in the log, and drop all that is older as
/// replaced: the value too, whose prepare has another stamp. So the row is logged before the first change of the key.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    private Dictionary<string, (Guid Batch, HybridLogicalClock Stamp, DeleteScope? Scope)>? _rowsRaisedByOpening;

    /// <summary>
    /// Logs the row of <paramref name="key"/> as it is now, if a change of it would name such a stamp. If that fails, so does the change. Not a row
    /// that may hold what does not belong there (<see cref="IsRowInDoubt"/>).
    /// </summary>
    private async ValueTask LogRaisedRowAsync(string key)
    {
        if (_rowsRaisedByOpening?.TryGetValue(key, out var raised) != true || IsRowInDoubt(key))
            return;
        if (DeclaresKey(key) && Cache.TryGetRow(key, out var row) && DeleteUnderPrepare(key) == raised.Stamp)
        {
            var isAsRaised = row.Timestamp == raised.Stamp;
            var record = isAsRaised
                ? RowLeftByCommit(key, row, row.IsTombstone ? ResolveMergeMode() : LatticeMergeMode.LwwRegister, delete: null) with { KnowsDeletes = !row.IsTombstone, DeleteScope = raised.Scope }
                : RowLeftByCommit(key, row, Cache.GetMergeMode(key) ?? ResolveMergeMode(), raised.Stamp);
            _rowsToTell?.RemoveAll(told => told.Key == key && told.Timestamp == row.Timestamp);
            (_rowsToTell ??= []).Add(record with { TransactionId = raised.Batch });
            await LogRowsLeftByCommitsAsync();
        }

        _rowsRaisedByOpening?.Remove(key);
    }
}
