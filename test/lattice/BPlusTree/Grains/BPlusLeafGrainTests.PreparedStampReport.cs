using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6900: the leaf half of a saga's prepared batch reporting each key's
/// original prepare stamp. The report must be exactly what the read-back would
/// find (<see cref="IBPlusLeafGrain.GetOriginalPrepareStampsAsync"/>) for the
/// batch's keys, or nothing at all, because the saga commits on it without
/// reading the stamps back.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<PreparedSetManyResult> PrepareBatchAsync(
        BPlusLeafGrain grain, Guid transactionId, string? route, params string[] keys)
    {
        var entries = keys.Select(k => new KeyValuePair<string, byte[]>(k, Utf8($"saga-{k}"))).ToList();
        LatticeTransactionContext.Set(transactionId);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                if (route is not null)
                    LatticeOriginalPrepareStampContext.StampPreparedRoute(route);
                try
                {
                    return await grain.SetManyPreparedAsync(entries, WalRoutingStamp.Unstamped);
                }
                finally
                {
                    RequestContext.Remove(LatticeEventConstants.PreparedRouteRequestContextKey);
                }
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    [Test]
    public async Task A_prepared_batch_reports_each_key_at_the_stamp_the_read_back_finds()
    {
        var (grain, _) = CreateStampLeaf();
        var tx = Guid.NewGuid();

        var result = await PrepareBatchAsync(grain, tx, OwnRoute, "a", "b", "c");

        var readBack = await grain.GetOriginalPrepareStampsAsync(tx);
        Assert.That(result.Stamps, Is.Not.Null, "the leaf bucketed every entry, so it reports them");
        Assert.That(result.Stamps, Is.EquivalentTo(readBack!), "the report is the read-back's answer for these keys");
        Assert.That(result.Stamps!.Values, Has.All.Not.Null, "a prepare routed to this shard is marked");
        Assert.That(result.Split, Is.Null);
    }

    [Test]
    public async Task A_prepared_batch_reports_an_unmarked_prepare_without_a_stamp()
    {
        var (grain, _) = CreateStampLeaf();
        var tx = Guid.NewGuid();

        var result = await PrepareBatchAsync(grain, tx, route: $"{StampTreeId}/7", "a");

        Assert.That(result.Stamps!.Keys, Is.EquivalentTo(new[] { "a" }), "the unmarked prepare is accounted for");
        Assert.That(result.Stamps["a"], Is.Null,
            "an unmarked prepare's stamp may be this leaf's own clock, not the original P");
        Assert.That((await grain.GetOriginalPrepareStampsAsync(tx))!["a"], Is.Null, "as the read-back reports it");
    }

    [Test]
    public async Task A_re_prepared_key_is_reported_at_the_stamp_its_bucket_holds()
    {
        // A second prepare of the same key under the same saga merges into the
        // bucket; the report reads the bucket, not the stamp the call minted.
        var (grain, _) = CreateStampLeaf();
        var tx = Guid.NewGuid();
        await PrepareStampedAsync(grain, tx, "a", "first", OwnRoute);

        var result = await PrepareBatchAsync(grain, tx, OwnRoute, "a");

        Assert.That(result.Stamps!["a"], Is.EqualTo((await grain.GetOriginalPrepareStampsAsync(tx))!["a"]));
    }

    [Test]
    public async Task A_batch_written_outside_a_saga_prepare_reports_nothing()
    {
        var (grain, _) = CreateStampLeaf();

        var result = await grain.SetManyPreparedAsync([new("a", Utf8("plain"))], WalRoutingStamp.Unstamped);

        Assert.That(result.Stamps, Is.Null, "a plain write has no prepare stamp to report");
        Assert.That(await ReadAsync(grain, "a"), Is.EqualTo("plain"), "and is written as SetManyAsync writes it");
    }

    [Test]
    public async Task A_late_prepare_for_a_saga_whose_terminal_already_landed_reports_nothing()
    {
        var (grain, _) = CreateStampLeaf();
        var tx = Guid.NewGuid();
        await PrepareStampedAsync(grain, tx, "a", "saga", OwnRoute);
        await grain.ApplyTxTerminalAsync(tx, committed: true);

        var result = await PrepareBatchAsync(grain, tx, OwnRoute, "b");

        Assert.That(result.Stamps, Is.Null,
            "the late prepare is dropped, so 'b' has no bucket and the saga must read its stamps back");
    }

    [Test]
    public async Task A_prepared_batch_with_a_key_forwarded_to_a_sibling_reports_nothing()
    {
        // 'x' lies beyond the span a split narrowed this leaf to, so it is forwarded
        // to the sibling and bucketed there; this leaf buckets only 'a' and cannot
        // vouch for the batch.
        var (grain, state, _) = CreateNarrowableDonor();
        state.State.TreeId = StampTreeId;
        state.State.ShardIndex = StampShardIndex;
        NarrowTo(state, "m");
        var tx = Guid.NewGuid();

        var result = await PrepareBatchAsync(grain, tx, OwnRoute, "a", "x");

        Assert.That((await grain.GetOriginalPrepareStampsAsync(tx))!.Keys, Is.EquivalentTo(new[] { "a" }),
            "PRECONDITION: only the in-span key is bucketed here");
        Assert.That(result.Stamps, Is.Null, "a report missing 'x' would let the saga commit without its stamp");
    }
}
