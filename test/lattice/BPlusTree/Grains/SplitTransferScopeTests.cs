using System.Reflection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>The keys a leaf division sets in the request context (issue #7137).</summary>
[TestFixture]
public sealed class SplitTransferScopeTests
{
    [TearDown]
    public void TearDown() => RequestContext.Clear();

    [Test]
    public void Keys_names_every_key_the_scope_declares()
    {
        var declared = typeof(SplitTransferScope)
            .GetFields(BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public)
            .Where(field => field is { IsLiteral: true } && field.FieldType == typeof(string))
            .Select(field => (string)field.GetRawConstantValue()!);

        Assert.That(SplitTransferScope.Keys, Is.EquivalentTo(declared));
    }

    [Test]
    public async Task RunAsync_with_every_note_sets_all_keys_and_no_other()
    {
        var stamp = new HybridLogicalClock { WallClockTicks = 1 };
        var notes = new SplitTransferScope.Notes(
            new() { ["k"] = stamp }, stamp, new() { ["k"] = LatticeMergeMode.PnCounter }, LatticeMergeMode.PnCounter, new() { ["k"] = stamp }, new() { ["k"] = stamp }, DividesOn: true);
        string[] set = [];

        await SplitTransferScope.RunAsync(() =>
        {
            set = [.. RequestContext.Keys];
            return Task.CompletedTask;
        }, notes);

        Assert.That(set, Is.EquivalentTo(SplitTransferScope.Keys));
        Assert.That(RequestContext.Keys, Is.Empty);
    }

    /// <summary>Four are more than a stamp can name: rows that carried them would be logged unstamped (issue #7131).</summary>
    [Test]
    public async Task RunAsync_leaves_out_the_leaves_that_the_write_behind_the_division_came_through([Values(1, 4)] int forwards)
    {
        Guid[]? during = null;
        Guid[]? before = null;
        Guid[]? after = null;

        Task ForwardAsync(int left) => left > 0
            ? WalForwardChain.ForwardAsync(Guid.NewGuid(), Guid.NewGuid(), () => ForwardAsync(left - 1))
            : TransferAsync();

        async Task TransferAsync()
        {
            before = WalForwardChain.Current;
            await SplitTransferScope.RunAsync(() =>
            {
                during = WalForwardChain.Current;
                return Task.CompletedTask;
            });
            after = WalForwardChain.Current;
        }

        await ForwardAsync(forwards);

        Assert.That(before, Is.Not.Null, "precondition");
        Assert.That(during, Is.Null);
        Assert.That(after, Is.EqualTo(before), "the write goes on as it was");
    }
}