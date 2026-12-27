using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7068: batch writes of a shard run side by side, so while its log is slow every
/// further batch stays in memory. <see cref="LatticeOptions.MaxConcurrentBatchWritesPerShard"/>
/// bounds how many. The leaf here holds every batch, as a leaf does that waits for its log,
/// and the tests count what reaches it.
/// </summary>
[TestFixture]
public class ShardRootGrainBatchWriteLimitTests
{
    private const string TreeId = "tree";
    private const string ShardKey = TreeId + "/0";

    private readonly List<TaskCompletionSource<SplitResult?>> _atLeaf = [];
    private readonly List<TaskCompletionSource<ConditionalSetManyResult>> _guardedAtLeaf = [];
    private LatticeOptions _options = null!;
    private ShardRootGrain _grain = null!;

    [SetUp]
    public void SetUp()
    {
        _atLeaf.Clear();
        _guardedAtLeaf.Clear();
        _options = new LatticeOptions();

        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", ShardKey));
        var state = new FakePersistentState<ShardRootState>();
        state.State.RootNodeId = GrainId.Create("leaf", "root-leaf");
        state.State.RootIsLeaf = true;
        var factory = Substitute.For<IGrainFactory>();
        var optionsResolver = TestOptionsResolver.Create(baseOptions: _options, factory: factory);

        var leaf = Substitute.For<IBPlusLeafGrain>();
        leaf.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>()).Returns(_ => Hold());
        leaf.SetManyStampedAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<WalRoutingStamp>()).Returns(_ => Hold());
        leaf.SetManyWherePredicateAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<LatticePredicateNode>()).Returns(_ => HoldGuarded());
        leaf.SetManyWherePredicateStampedAsync(default!, default!, default).ReturnsForAnyArgs(_ => HoldGuarded());
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(leaf);

        _grain = new ShardRootGrain(
            context, state, factory, optionsResolver,
            NullLogger<ShardRootGrain>.Instance, TestMutationObservers.NoObservers());
    }

    [TearDown]
    public void TearDown() => RequestContext.Clear();

    [Test]
    public async Task Without_a_limit_every_batch_is_open_at_once()
    {
        _options.MaxConcurrentBatchWritesPerShard = null;

        var writes = Start(10);

        Assert.That(_atLeaf, Has.Count.EqualTo(10), "each one is held until the log has it");
        Release();
        await Task.WhenAll(writes);
    }

    [Test]
    public async Task A_batch_past_the_limit_is_refused_and_never_reaches_the_leaf()
    {
        _options.MaxConcurrentBatchWritesPerShard = 4;

        var writes = Start(10);

        Assert.That(_atLeaf, Has.Count.EqualTo(4));
        Assert.That(writes.Count(w => !w.IsCompleted), Is.EqualTo(4));
        foreach (var refused in writes.Where(w => w.IsCompleted))
        {
            var ex = Assert.ThrowsAsync<LatticeSaturatedException>(() => refused)!;
            Assert.That(ex.SaturationSource, Is.EqualTo(LatticeSaturationSource.ShardBatchWrites));
            Assert.That(ex.TreeId, Is.EqualTo(TreeId));
            Assert.That(ex.WriteOutcomeUnknown, Is.False);
        }

        Release();
        await Task.WhenAll(writes.Where(w => !w.IsFaulted));
        var next = Start(4);
        Assert.That(next, Has.None.Matches<Task>(w => w.IsFaulted), "all four places are free again");
        Release();
        await Task.WhenAll(next);
    }

    [Test]
    public void A_batch_that_fails_or_is_cancelled_gives_its_place_back([Values] bool cancelled)
    {
        _options.MaxConcurrentBatchWritesPerShard = 1;
        var write = _grain.SetManyAsync(Batch());

        if (cancelled) _atLeaf[^1].SetCanceled();
        else _atLeaf[^1].SetException(new InvalidOperationException("refused by the leaf"));

        Assert.CatchAsync(() => write);
        var next = _grain.SetManyAsync(Batch());
        Assert.That(next.IsFaulted, Is.False);
        Assert.That(_atLeaf, Has.Count.EqualTo(2));
    }

    [Test]
    public void A_change_of_the_limit_applies_to_the_next_batch()
    {
        _options.MaxConcurrentBatchWritesPerShard = 1;
        Start(2);
        Assert.That(_atLeaf, Has.Count.EqualTo(1));

        _options.MaxConcurrentBatchWritesPerShard = 2;
        Start(2);
        Assert.That(_atLeaf, Has.Count.EqualTo(2));

        _options.MaxConcurrentBatchWritesPerShard = null;
        Start(2);
        Assert.That(_atLeaf, Has.Count.EqualTo(4));
    }

    [Test]
    public void A_guarded_batch_is_refused_too()
    {
        _options.MaxConcurrentBatchWritesPerShard = 1;
        Start(1);

        var refused = Assert.ThrowsAsync<LatticeSaturatedException>(
            () => _grain.SetManyWherePredicateAsync(Batch(), LatticePredicateNode.Member("Score")))!;

        Assert.That(refused.SaturationSource, Is.EqualTo(LatticeSaturationSource.ShardBatchWrites));
    }

    [Test]
    public async Task A_guarded_batch_gives_its_place_back([Values] bool fails)
    {
        _options.MaxConcurrentBatchWritesPerShard = 1;
        var guarded = _grain.SetManyWherePredicateAsync(Batch(), LatticePredicateNode.Member("Score"));
        Assert.That(_grain.SetManyAsync(Batch()).IsFaulted, Is.True, "the guarded batch holds the only place");

        if (fails) _guardedAtLeaf.Single().SetException(new InvalidOperationException("refused by the leaf"));
        else _guardedAtLeaf.Single().SetResult(new ConditionalSetManyResult { WrittenKeys = [] });
        try { await guarded; } catch (InvalidOperationException) when (fails) { }

        Assert.That(_grain.SetManyAsync(Batch()).IsFaulted, Is.False);
    }

    [Test]
    public void The_prepare_of_an_atomic_batch_is_let_in_and_takes_a_place()
    {
        _options.MaxConcurrentBatchWritesPerShard = 2;
        Start(1);

        using (LatticePreparedContext.BeginScope())
        {
            LatticeOriginalPrepareStampContext.StampPreparedRoute(ShardKey);
            Assert.That(_grain.SetManyAsync(Batch()).IsFaulted, Is.False);
            Assert.That(_grain.SetManyAsync(Batch()).IsFaulted, Is.False, "past the limit");
        }

        Assert.That(_atLeaf, Has.Count.EqualTo(3));
        Assert.That(_grain.SetManyAsync(Batch()).IsFaulted, Is.True, "a plain batch finds no place");
    }

    private Task<SplitResult?> Hold()
    {
        var held = new TaskCompletionSource<SplitResult?>();
        _atLeaf.Add(held);
        return held.Task;
    }

    private Task<ConditionalSetManyResult> HoldGuarded()
    {
        var held = new TaskCompletionSource<ConditionalSetManyResult>();
        _guardedAtLeaf.Add(held);
        return held.Task;
    }

    private Task[] Start(int count) => [.. Enumerable.Range(0, count).Select(_ => _grain.SetManyAsync(Batch()))];

    private void Release()
    {
        foreach (var held in _atLeaf.ToArray()) held.TrySetResult(null);
    }

    private static List<KeyValuePair<string, byte[]>> Batch() => [new("a", [1])];
}
