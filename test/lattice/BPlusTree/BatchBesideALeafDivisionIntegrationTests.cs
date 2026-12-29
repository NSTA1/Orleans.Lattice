using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.Serialization.Invocation;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A leaf divides while an atomic batch has one of its keys prepared. The key goes to the new leaf, and the
/// prepare stays on the old one until the batch ends. The batches are real ones, held on their way.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchBesideALeafDivisionIntegrationTests
{
    private const string Key = "z";

    /// <summary>How the trees are called whose counts end a page after every leaf.</summary>
    private const string OneLeafPerPage = "batch-division-one-leaf-per-page-";

    /// <summary>How the trees are called whose registry reports a decision for a second only after the batch's end.</summary>
    private const string ForgetsSoon = "batch-division-forgets-soon-";

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private TestCluster _cluster = null!;

    /// <summary>What is asked for the key.</summary>
    public enum Ask
    {
        /// <summary>A read of the key.</summary>
        Read,

        /// <summary>A read of the key together with another key of the batch.</summary>
        ReadBoth,

        /// <summary>A read of the key with its version.</summary>
        ReadVersion,

        /// <summary>Whether the key exists.</summary>
        Exists,

        /// <summary>How many keys there are from the key on.</summary>
        Count,

        /// <summary>How many keys there are.</summary>
        CountAll,

        /// <summary>A scan of the keys from the key on.</summary>
        KeyScan,

        /// <summary>A scan of all keys and values.</summary>
        EntryScan,

        /// <summary>A scan of the keys and values from the key on.</summary>
        EntryScanFromKey,

        /// <summary>A write that asks for the key to be absent, and returns the value otherwise.</summary>
        GetOrSet,

        /// <summary>A write that asks for the key to have no version.</summary>
        SetIfAbsent,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => HeldCall.LetAllGo();

    /// <summary>
    /// The batch creates the key, so no row of it moves. Once the batch has committed, the new leaf must not
    /// take the key for absent, although the value has not come yet.
    /// </summary>
    [Test]
    public Task Key_that_a_batch_creates_is_not_absent_on_the_new_leaf_once_the_batch_committed([Values] Ask ask) =>
        AskNewLeafAfterCommitAsync(ask, existed: false);

    /// <summary>The same for a key that had a value: once the batch has committed, nobody may get the old one.</summary>
    [Test]
    public Task Key_that_a_batch_changes_has_its_new_value_on_the_new_leaf_once_the_batch_committed([Values] Ask ask) =>
        AskNewLeafAfterCommitAsync(ask, existed: true);

    /// <summary>
    /// The batch's end does not come, as when its coordinator is lost (issue #7128). The new leaf gets the
    /// value from the old one after a moment, and the end, when it comes at last, changes nothing.
    /// </summary>
    [Test]
    public async Task Committed_value_comes_to_the_new_leaf_although_the_batchs_end_is_held_back([Values] Ask ask, [Values] bool existed)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed);

        var answer = await AskAsync(tree, ask).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the end has not come");
        Assert.That(answer, Is.EqualTo(AnswerAfterCommit(ask)));

        await tree.SetAsync(Key, Bytes("later"));
        end.LetGo();
        await batch.WaitAsync(Limit);

        Assert.That((Text(await tree.GetAsync("a")), Text(await tree.GetAsync(Key))), Is.EqualTo(("new", "later")), "the end came after a later write");
    }

    /// <summary>
    /// The same on a tree that was resized before (issue #7168). Its leaves belong to a copy, and the batch is on record under
    /// the tree's own name. A leaf that asks for the batch under another name never carries it out, and the new leaf refuses
    /// reads for good. The shard is rebuilt then, which brings the markers and prepares back.
    /// </summary>
    [Test]
    public async Task Committed_value_comes_to_the_new_leaf_of_a_tree_that_was_resized_before(
        [Values(Ask.Read, Ask.ReadBoth, Ask.Exists, Ask.CountAll, Ask.KeyScan, Ask.EntryScan, Ask.GetOrSet)] Ask ask, [Values] bool rebuilt)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed: true, resized: true);
        if (rebuilt)
            await tree.RebuildLeafProjectionAsync(0).WaitAsync(Limit);

        Assert.That(await AskAsync(tree, ask).WaitAsync(Limit), Is.EqualTo(AnswerAfterCommit(ask)));
        Assert.That(batch.IsCompleted, Is.False, "precondition: the end has not come");
        end.LetGo();
        await batch.WaitAsync(Limit);
        Assert.That(Text(await tree.GetAsync(Key)), Is.EqualTo("new"));
    }

    /// <summary>
    /// The batch has ended everywhere, and so long ago that the registry does not report its decision any more. Then the shard
    /// is rebuilt from the log, on a tree that was resized before or not (issue #7168).
    /// </summary>
    [Test]
    public async Task Key_is_readable_after_a_rebuild_long_after_its_batch_ended([Values] bool resized, [Values] bool existed)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var treeId = ForgetsSoon + resized + existed;
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed, treeId: treeId, resized: resized);
        end.LetGo();
        await batch.WaitAsync(Limit);
        await TestPoll.UntilAsync(
            async () => (await TxRegistryFanOut.SnapshotAsync(_cluster.GrainFactory, treeId)).Values.All(static status => status == TxStatus.Indeterminate),
            "the registry to stop reporting the decision", timeout: Limit);

        await tree.RebuildLeafProjectionAsync(0).WaitAsync(Limit);

        foreach (var ask in Enum.GetValues<Ask>())
            Assert.That(await AskAsync(tree, ask).WaitAsync(Limit), Is.EqualTo(AnswerAfterCommit(ask)), $"{ask}");
    }

    /// <summary>The key moves on once more before anybody asks, so the prepare is two leaves away.</summary>
    [Test]
    public async Task Committed_value_comes_to_the_new_leaf_after_a_second_division([Values] bool oldLeafDividesToo)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard, batch, _) = await CommitOnADividedLeafAsync(existed: true);
        var firstNewLeaf = await LeafOfAsync(shard);
        await tree.SetManyAsync(Rows("ijklmn")).WaitAsync(Limit);
        await TestPoll.UntilAsync(async () => await LeafOfAsync(shard) != firstNewLeaf, "the second division to take the key", timeout: Limit);
        if (oldLeafDividesToo)
            await tree.SetManyAsync([.. Enumerable.Range(0, 8).Select(i => new KeyValuePair<string, byte[]>($"a{i}", Bytes("row")))]).WaitAsync(Limit);

        Assert.That(await AskAsync(tree, Ask.Read).WaitAsync(Limit), Is.EqualTo("new"));
        Assert.That(batch.IsCompleted, Is.False, "precondition: the end has not come");
    }

    /// <summary>The same for a delete in the batch, which older builds do not pass on.</summary>
    [Test]
    public async Task Committed_delete_comes_to_the_new_leaf_although_the_batchs_end_is_held_back()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed: true, deletes: true);

        Assert.That(await AskAsync(tree, Ask.Read).WaitAsync(Limit), Is.EqualTo("absent"));
        Assert.That(batch.IsCompleted, Is.False, "precondition: the end has not come");
        Assert.That(await AskAsync(tree, Ask.CountAll), Is.EqualTo("8"));
        end.LetGo();
        await batch.WaitAsync(Limit);
        Assert.That(await AskAsync(tree, Ask.Read), Is.EqualTo("absent"));
    }

    /// <summary>
    /// A caller of an older build does not say that it asks again, so a scan or a count must not refuse it:
    /// it gets what the leaf has, as before. The shard root is asked directly, as such a caller does.
    /// </summary>
    [Test]
    public async Task Scan_or_count_of_an_older_caller_is_not_refused_while_a_committed_value_is_on_its_way()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (_, shard, batch, end) = await CommitOnADividedLeafAsync(existed: false);

        var count = await shard.CountBoundedAsync(Key, null).WaitAsync(Limit);
        var keys = await shard.GetSortedKeysBatchAsync(Key, null, 10, null, null, null).WaitAsync(Limit);
        Assert.That(async () => await LatticeMissingValueContext.AskAsync(() => shard.CountBoundedAsync(Key, null)),
            Throws.TypeOf<StaleShardRoutingException>(), "the same call of a caller that asks again");
        end.LetGo();
        await batch.WaitAsync(Limit);

        Assert.That((count.Count, keys.Keys.Count), Is.EqualTo((0, 0)));
    }

    /// <summary>
    /// A leaf of an older build does not pass on a delete whose key it has handed over, so the new leaf keeps
    /// the marker of the committed batch. Scans and counts then answer as such a build does, and only the
    /// first one waits.
    /// </summary>
    [Test]
    public async Task Scans_and_counts_answer_when_the_end_of_a_committed_batch_never_comes()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard, batch, end) = await CommitOnADividedLeafAsync(existed: true, deletes: true);
        var newLeaf = await LeafOfAsync(shard);
        using var lost = HeldCall.Drop(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.ApplyTxTerminalAsync), call => call.TargetId == newLeaf);
        end.LetGo();
        await batch.WaitAsync(Limit);

        // A scan or count waits by asking again each time it is refused.
        var before = HeldCall.Refused;
        var clock = Stopwatch.StartNew();
        var first = await AskAsync(tree, Ask.CountAll).WaitAsync(Limit);
        var firstTook = clock.Elapsed;
        var refusedFirst = HeldCall.Refused - before;
        var later = new[] { await AskAsync(tree, Ask.CountAll), await AskAsync(tree, Ask.KeyScan), await AskAsync(tree, Ask.EntryScanFromKey) };
        var refusedLater = HeldCall.Refused - before - refusedFirst;

        TestContext.Out.WriteLine($"first: {first} after {firstTook}, refused {refusedFirst} times; later: {string.Join("; ", later)}, refused {refusedLater} times");
        Assert.That((first, string.Join("; ", later)), Is.EqualTo(("9", $"9; {Key}; old")));
        Assert.That(firstTook, Is.GreaterThan(TimeSpan.FromSeconds(5)), "precondition: the marker stayed");
        Assert.That(refusedFirst, Is.GreaterThan(1), "precondition: the first one waited");
        Assert.That(refusedLater, Is.Zero, "the later ones do not wait");
    }

    /// <summary>
    /// Neither the batch's end nor the old leaf's help comes. Once scans and counts give up on the key, they show its old
    /// value, or leave it out if it had none, and they leave out no other key.
    /// </summary>
    [Test]
    public async Task Scans_and_counts_leave_out_no_other_key_when_they_give_up_on_one([Values] bool existed, [Values] bool resized)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        using var lost = HeldCall.Drop(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.CarryOutCommittedBatchAsync), static _ => true);
        var (tree, shard, batch, end) = await CommitOnADividedLeafAsync(existed, resized: resized);
        string[] others = ["a", "b", "c", "d", "e", "f", "g", "h"];
        string[] all = existed ? [.. others, Key] : others;

        List<string> scanned = [], entries = [], backwards = [];
        await foreach (var key in tree.ScanKeysAsync())
            scanned.Add(key);
        await foreach (var entry in tree.ScanEntriesAsync())
            entries.Add($"{entry.Key}={Text(entry.Value)}");
        await foreach (var key in tree.ScanKeysAsync(reverse: true))
            backwards.Insert(0, key);
        var count = await tree.CountAsync();
        var ofOldCaller = (await shard.GetSortedKeysBatchAsync(null, null, 100, null, null, null)).Keys;
        var rows = (await shard.GetDiagnosticsAsync(deep: true)).LiveKeys;
        Assert.That(batch.IsCompleted, Is.False, "precondition: the end has not come");
        end.LetGo();
        await batch.WaitAsync(Limit);

        Assert.Multiple(() =>
        {
            Assert.That(scanned, Is.EqualTo(all), "keys");
            Assert.That(entries.Select(entry => entry.Split('=')[0]), Is.EqualTo(all), "entries");
            Assert.That(entries.Contains(Key + "=old"), Is.EqualTo(existed), "the key's old value");
            Assert.That(backwards, Is.EqualTo(all), "backwards");
            Assert.That(ofOldCaller, Is.EqualTo(all), "a caller of an older build");
            Assert.That(count, Is.EqualTo(all.Length), "count");
            Assert.That(rows, Is.EqualTo(all.Length), "the shard's row count");
        });
    }

    /// <summary>
    /// The same marker holds back reads by key, which do not give up. Once the key is written again, or deleted again, they
    /// answer.
    /// </summary>
    [Test]
    public async Task Key_whose_reads_are_refused_for_good_can_be_read_once_it_is_written_again([Values] bool deletes)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard, batch, end) = await CommitOnADividedLeafAsync(existed: true, deletes: true);
        var newLeaf = await LeafOfAsync(shard);
        using var lost = HeldCall.Drop(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.ApplyTxTerminalAsync), call => call.TargetId == newLeaf);
        end.LetGo();
        await batch.WaitAsync(Limit);
        Assert.That(async () => await shard.GetAsync(Key), Throws.TypeOf<StaleShardRoutingException>(), "precondition: the marker stayed");

        if (deletes)
            await tree.DeleteAsync(Key);
        else
            await tree.SetAsync(Key, Bytes("again"));

        Assert.That(Text(await tree.GetAsync(Key).WaitAsync(Limit)), Is.EqualTo(deletes ? "absent" : "again"));
        Assert.That((await tree.GetManyAsync(["a", Key]).WaitAsync(Limit)).Count, Is.EqualTo(deletes ? 1 : 2));
    }

    /// <summary>A key without a row that the batch deletes is absent either way, so nobody has to wait for the end.</summary>
    [Test]
    public async Task Key_that_never_existed_is_absent_at_once_when_a_batch_deletes_it([Values(Ask.Read, Ask.ReadBoth, Ask.Exists, Ask.CountAll, Ask.KeyScan)] Ask ask)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed: false, deletes: true);

        // Whoever waits for the value asks again each time it is refused.
        var before = HeldCall.Refused;
        var answer = await AskAsync(tree, ask).WaitAsync(Limit);
        var refused = HeldCall.Refused - before;
        end.LetGo();
        await batch.WaitAsync(Limit);

        Assert.That((refused, answer), Is.EqualTo((0, ask switch
        {
            Ask.ReadBoth => "new, absent",
            Ask.Exists => "False",
            Ask.CountAll => "8",
            Ask.KeyScan => "",
            _ => "absent",
        })));
    }

    /// <summary>
    /// The old leaf still has the prepare of a key that a division took. If the value comes to the new leaf
    /// after the old one was counted, the key must not count on both.
    /// </summary>
    [Test]
    public async Task Count_names_a_key_once_when_its_value_comes_between_the_two_leaves([Values] bool existed)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed, treeId: OneLeafPerPage + existed);

        // A batch's end waits for the page that is being counted, so it comes between two pages.
        var next = HeldCall.Of(typeof(IShardRootGrain), nameof(IShardRootGrain.CountBoundedAsync), call => call.Request.GetArgument(0) is not null);
        var asked = tree.CountAsync();
        // It asks for no next page if it has to wait for the value first, and nothing tells that it does.
        await Task.WhenAny(next.Reached, Task.Delay(TimeSpan.FromSeconds(2)));
        end.LetGo();
        await batch.WaitAsync(Limit);
        next.LetGo();

        Assert.That(await asked.WaitAsync(Limit), Is.EqualTo(9));
    }

    /// <summary>
    /// The old leaf has the committed value of a key that a division took. A new leaf that runs an older
    /// build does not look whether a value is missing, so the count must not leave the key to it alone.
    /// </summary>
    [Test]
    public async Task Count_does_not_miss_a_key_whose_new_leaf_does_not_know_that_its_value_is_missing()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        using var unknown = HeldCall.Drop(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.MarkSagaShadowAsync), _ => true);
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed: false);

        var asked = tree.CountAsync();
        // Gives a wrong answer its time. The right one may wait for the value.
        await Task.WhenAny(asked, Task.Delay(TimeSpan.FromSeconds(2)));
        end.LetGo();
        await batch.WaitAsync(Limit);

        Assert.That(await asked.WaitAsync(Limit), Is.EqualTo(9));
    }

    /// <summary>
    /// A leaf divides while a range read of it waits for the registry because of a marker. The read must
    /// not name a key that has left, since the next leaf names it too.
    /// </summary>
    [Test]
    public async Task Range_read_that_waited_for_the_registry_names_no_key_that_left_meanwhile()
    {
        const string Moving = "y";
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard) = await CreateTreeAsync();
        var commit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var undecided = tree.SetManyAtomicAsync([new("a", Bytes("new")), new(Key, Bytes("new"))]);
        await commit.Reached.WaitAsync(Limit);
        var oldLeaf = await LeafOfAsync(shard);
        await tree.SetManyAsync(Rows("cdefgh")).WaitAsync(Limit);
        await TestPoll.UntilAsync(async () => await LeafOfAsync(shard) != oldLeaf, "the division to take the key", timeout: Limit);
        var leaf = await LeafOfAsync(shard);

        var end = HeldCall.Of(typeof(IShardRootGrain), nameof(IShardRootGrain.AppendTxTerminalAsync));
        var committed = tree.SetManyAtomicAsync([new(Moving, Bytes("new"))]);
        await end.Reached.WaitAsync(Limit);
        Assert.That(await shard.GetLeafIdForKeyAsync(Moving), Is.EqualTo(leaf), "precondition: the leaf has the marker and the prepare");

        var status = HeldCall.OfRegistry(nameof(ITxRegistryGrain.GetStatusAsync), call => call.SourceId == leaf);
        var asked = LatticeMissingValueContext.AskAsync(
            () => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetKeysAndNextSiblingAsync(null, null));
        await status.Reached.WaitAsync(Limit);

        // The last step of the division waits for the read that is held. By then the leaf has given up the range.
        var moved = HeldCall.Of(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync), call => call.SourceId == leaf);
        var division = tree.SetManyAsync(Rows("ijklm"));
        await moved.Reached.WaitAsync(Limit);
        moved.LetGo();
        await GivesUpAsync(leaf, Moving);
        status.LetGo();

        // Refused, because the value that the leaf still holds for the key belongs to the next leaf now.
        Assert.That(async () => await asked.WaitAsync(Limit), Throws.TypeOf<StaleShardRoutingException>());
        await division.WaitAsync(Limit);
        commit.LetGo();
        end.LetGo();
        await Task.WhenAll(undecided, committed).WaitAsync(Limit);
        Assert.That(await shard.GetLeafIdForKeyAsync(Moving), Is.Not.EqualTo(leaf), "precondition: the key has left");
        Assert.That(await tree.CountAsync(), Is.EqualTo(15));
    }

    /// <summary>
    /// One batch creates the key and a later one deletes it. Once the later one has committed, nobody may
    /// get the first one's value.
    /// </summary>
    [Test]
    public async Task Key_that_one_batch_creates_and_a_later_one_deletes_is_absent_once_the_later_one_committed()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard) = await CreateTreeAsync();
        var firstCommit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var first = tree.SetManyAtomicAsync([new("a", Bytes("new")), new(Key, Bytes("new"))]);
        await firstCommit.Reached.WaitAsync(Limit);
        var secondCommit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var second = tree.SetManyAtomicAsync([new("b", Bytes("new"))], [Key], Guid.NewGuid().ToString("N"));
        await secondCommit.Reached.WaitAsync(Limit);

        var oldLeaf = await LeafOfAsync(shard);
        await tree.SetManyAsync(Rows("cdefgh")).WaitAsync(Limit);
        await TestPoll.UntilAsync(async () => await LeafOfAsync(shard) != oldLeaf, "the division to take the key", timeout: Limit);
        firstCommit.LetGo();
        await first.WaitAsync(Limit);
        Assert.That(Text(await tree.GetAsync(Key)), Is.EqualTo("new"), "precondition: the first batch's value has come");

        var end = HeldCall.Of(typeof(IShardRootGrain), nameof(IShardRootGrain.AppendTxTerminalAsync));
        secondCommit.LetGo();
        await end.Reached.WaitAsync(Limit);
        var asked = AskAsync(tree, Ask.Read);
        // Gives a wrong answer its time. The right one may wait for the value.
        await Task.WhenAny(asked, Task.Delay(TimeSpan.FromSeconds(2)));
        end.LetGo();
        await second.WaitAsync(Limit);

        Assert.That(await asked.WaitAsync(Limit), Is.EqualTo("absent"));
    }

    private async Task AskNewLeafAfterCommitAsync(Ask ask, bool existed)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed);

        // A wrong answer would come before the value. The right one may wait for it, so this only gives a wrong one its time.
        var before = HeldCall.Refused;
        var asked = AskAsync(tree, ask);
        await Task.WhenAny(asked, Task.Delay(TimeSpan.FromSeconds(2)));
        var refused = HeldCall.Refused - before;
        end.LetGo();
        await batch.WaitAsync(Limit);
        var answer = await asked.WaitAsync(Limit);
        var stored = Text(await tree.GetAsync(Key));

        TestContext.Out.WriteLine($"{ask}: answered {answer}, refused {refused} times before the value came, value at the end {stored}");
        Assert.That((answer, stored), Is.EqualTo((AnswerAfterCommit(ask), "new")));
    }

    private static string AnswerAfterCommit(Ask ask) => ask switch
    {
        Ask.ReadBoth => "new, new",
        Ask.EntryScan => "new, new",
        Ask.Exists => "True",
        Ask.Count => "1",
        Ask.CountAll => "9",
        Ask.KeyScan => Key,
        Ask.SetIfAbsent => "False",
        _ => "new",
    };

    /// <summary>Commits a batch whose key a division has taken to a new leaf, and holds the delivery of its values.</summary>
    private async Task<(ILattice Tree, IShardRootGrain Shard, Task Batch, HeldCall End)> CommitOnADividedLeafAsync(
        bool existed, bool deletes = false, string? treeId = null, bool resized = false)
    {
        var (tree, shard) = await CreateTreeAsync(treeId, resized);
        if (existed)
            await tree.SetAsync(Key, Bytes("old"));
        var commit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = deletes
            ? tree.SetManyAtomicAsync([new("a", Bytes("new"))], [Key], Guid.NewGuid().ToString("N"))
            : tree.SetManyAtomicAsync([new("a", Bytes("new")), new(Key, Bytes("new"))]);
        await commit.Reached.WaitAsync(Limit);

        var oldLeaf = await LeafOfAsync(shard);
        await tree.SetManyAsync(Rows("cdefgh")).WaitAsync(Limit);
        await TestPoll.UntilAsync(async () => await LeafOfAsync(shard) != oldLeaf, "the division to take the key", timeout: Limit);
        Assert.That(Text(await tree.GetAsync(Key)), Is.EqualTo(existed ? "old" : "absent"), "precondition: nothing to see before the commit");

        var end = HeldCall.Of(typeof(IShardRootGrain), nameof(IShardRootGrain.AppendTxTerminalAsync));
        commit.LetGo();
        await end.Reached.WaitAsync(Limit);
        Assert.That(Text((await tree.GetManyAsync(["a"])).GetValueOrDefault("a")), Is.EqualTo("new"), "precondition: the batch's other key shows the commit");
        return (tree, shard, batch, end);
    }

    /// <summary>
    /// The key was written again after the batch had prepared it, and that newer row has moved. While the
    /// old leaf is still asked, the committed prepare there must not hide it.
    /// </summary>
    [Test]
    public async Task Newer_value_that_moved_is_not_hidden_by_an_older_committed_prepare_on_the_old_leaf()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard) = await CreateTreeAsync();
        await tree.SetAsync(Key, Bytes("old"));
        var commit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = tree.SetManyAtomicAsync([new(Key, Bytes("new"))]);
        await commit.Reached.WaitAsync(Limit);
        await tree.SetAsync(Key, Bytes("newest"));

        var oldLeaf = await LeafOfAsync(shard);
        // The rows have left the old leaf, and it still answers for them.
        var moved = HeldCall.Of(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync), call => call.SourceId == oldLeaf);
        var division = tree.SetManyAsync(Rows("cdefgh"));
        await moved.Reached.WaitAsync(Limit);

        var end = HeldCall.Of(typeof(IShardRootGrain), nameof(IShardRootGrain.AppendTxTerminalAsync));
        commit.LetGo();
        await end.Reached.WaitAsync(Limit);
        var one = Text(await tree.GetAsync(Key).WaitAsync(Limit));
        var many = Text((await tree.GetManyAsync([Key]).WaitAsync(Limit)).GetValueOrDefault(Key));
        var scanned = (await AskAsync(tree, Ask.EntryScan).WaitAsync(Limit)).Split(", ")[1];
        end.LetGo();
        moved.LetGo();
        await batch.WaitAsync(Limit);
        await division.WaitAsync(Limit);
        var stored = Text(await tree.GetAsync(Key));

        TestContext.Out.WriteLine($"one key: {one}; many keys: {many}; scan: {scanned}; value at the end: {stored}");
        Assert.That((one, many, scanned, stored), Is.EqualTo(("newest", "newest", "newest", "newest")));
    }

    /// <summary>
    /// The leaf divides while a conditional write waits for the registry, and the row moves. The write must
    /// then be decided where the row went.
    /// </summary>
    [Test]
    public async Task Conditional_write_is_decided_anew_when_the_key_moves_while_it_waits_for_the_registry(
        [Values(Ask.GetOrSet, Ask.SetIfAbsent)] Ask ask)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard) = await CreateTreeAsync();
        await tree.SetAsync(Key, Bytes("old"));
        var commit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = tree.SetManyAtomicAsync([new(Key, Bytes("new"))]);
        await commit.Reached.WaitAsync(Limit);
        var oldLeaf = await LeafOfAsync(shard);

        var status = HeldCall.OfRegistry(nameof(ITxRegistryGrain.GetStatusAsync), call => call.SourceId == oldLeaf);
        var asked = AskAsync(tree, ask);
        await status.Reached.WaitAsync(Limit);

        // The last step of the division waits for the turn that is held, so only the rows are waited for.
        var moved = HeldCall.Of(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync), call => call.SourceId == oldLeaf);
        var division = tree.SetManyAsync(Rows("cdefgh"));
        await moved.Reached.WaitAsync(Limit);
        moved.LetGo();
        await GivesUpAsync(oldLeaf, Key);
        status.LetGo();

        var answer = await asked.WaitAsync(Limit);
        await division.WaitAsync(Limit);
        var stored = Text(await tree.GetAsync(Key));
        commit.LetGo();
        await batch.WaitAsync(Limit);
        Assert.That((answer, stored), Is.EqualTo((ask == Ask.GetOrSet ? "old" : "False", "old")));
    }

    /// <summary>Waits until a leaf that divides has given up the range of the key. This call is let in beside the turn that is held.</summary>
    private Task GivesUpAsync(GrainId leaf, string key) => TestPoll.UntilAsync(
        async () => (await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf).GetKeyRangeAndPrevSiblingAsync()).KeyRange.HighKeyExclusive is { } high
            && string.CompareOrdinal(key, high) >= 0,
        "the leaf to give up the range of the key",
        timeout: Limit);

    // The scans go through the extensions, which start again if the wait let another worker take the call.
    private static async Task<string> AskAsync(ILattice tree, Ask ask)
    {
        switch (ask)
        {
            case Ask.Read:
                return Text(await tree.GetAsync(Key));
            case Ask.ReadBoth:
                var both = await tree.GetManyAsync(["a", Key]);
                return $"{Text(both.GetValueOrDefault("a"))}, {Text(both.GetValueOrDefault(Key))}";
            case Ask.ReadVersion:
                return Text((await tree.GetWithVersionAsync(Key)).Value);
            case Ask.Exists:
                return (await tree.ExistsAsync(Key)).ToString();
            case Ask.Count:
                return (await tree.CountAsync(Key, null)).ToString();
            case Ask.KeyScan:
                var keys = new List<string>();
                await foreach (var key in tree.ScanKeysAsync(Key))
                    keys.Add(key);
                return string.Join(", ", keys);
            case Ask.CountAll:
                return (await tree.CountAsync()).ToString();
            case Ask.EntryScanFromKey:
                var last = new List<string>();
                await foreach (var entry in tree.ScanEntriesAsync(Key))
                    last.Add(Text(entry.Value));
                return string.Join(", ", last);
            case Ask.EntryScan:
                var entries = new Dictionary<string, byte[]>();
                await foreach (var entry in tree.ScanEntriesAsync())
                    entries[entry.Key] = entry.Value;
                return $"{Text(entries.GetValueOrDefault("a"))}, {Text(entries.GetValueOrDefault(Key))}";
            case Ask.GetOrSet:
                return Text(await tree.GetOrSetAsync(Key, Bytes("other")));
            default:
                return (await tree.SetIfVersionAsync(Key, Bytes("other"), HybridLogicalClock.Zero)).ToString();
        }
    }

    private async Task<(ILattice Tree, IShardRootGrain Shard)> CreateTreeAsync(string? treeId = null, bool resized = false)
    {
        treeId ??= $"batch-division-{Guid.NewGuid():N}";
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = resized ? 8 : 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("a", Bytes("old"));
        await tree.SetAsync("b", Bytes("old"));
        if (resized)
        {
            await tree.ResizeAsync(4, 8);
            await TestPoll.UntilAsync(() => tree.IsResizeCompleteAsync(), "the resize to complete", timeout: Limit);
        }

        return (tree, _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{await registry.ResolveAsync(treeId)}/0"));
    }

    private static async Task<GrainId> LeafOfAsync(IShardRootGrain shard) => (await shard.GetLeafIdForKeyAsync(Key))!.Value;

    private static List<KeyValuePair<string, byte[]>> Rows(string keys) => [.. keys.Select(key => new KeyValuePair<string, byte[]>(key.ToString(), Bytes("row")))];

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static string Text(byte[]? value) => value is null ? "absent" : Encoding.UTF8.GetString(value);

    /// <summary>Holds the next call of one grain method before it is delivered.</summary>
    private sealed class HeldCall(Type grain, string method, Func<IOutgoingGrainCallContext, bool>? only)
    {
        private static readonly ConcurrentDictionary<HeldCall, bool> Waiting = new();

        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _letGo = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task Reached => _reached.Task;

        internal static HeldCall OfRegistry(string method, Func<IOutgoingGrainCallContext, bool>? only = null) => Of(typeof(ITxRegistryGrain), method, only);

        internal static HeldCall Of(Type grain, string method, Func<IOutgoingGrainCallContext, bool>? only = null)
        {
            var held = new HeldCall(grain, method, only);
            All.Enqueue(held);
            Waiting[held] = true;
            return held;
        }

        private static readonly ConcurrentQueue<HeldCall> All = new();

        private static readonly ConcurrentDictionary<HeldCall, bool> Dropping = new();

        /// <summary>Drops every such call until the result is disposed. The caller takes it for done.</summary>
        internal static IDisposable Drop(Type grain, string method, Func<IOutgoingGrainCallContext, bool> only)
        {
            var dropped = new HeldCall(grain, method, only);
            Dropping[dropped] = true;
            return new Disposing(() => Dropping.TryRemove(dropped, out _));
        }

        private sealed class Disposing(Action action) : IDisposable
        {
            public void Dispose() => action();
        }

        internal void LetGo()
        {
            Waiting.TryRemove(this, out _);
            _letGo.TrySetResult();
        }

        internal static void LetAllGo()
        {
            while (All.TryDequeue(out var held))
                held.LetGo();
        }

        internal static async Task PassAsync(IOutgoingGrainCallContext call)
        {
            foreach (var held in Waiting.Keys)
            {
                if (held.Matches(call) && Waiting.TryRemove(held, out _))
                {
                    held._reached.TrySetResult();
                    await held._letGo.Task;
                }
            }

            if (Dropping.Keys.Any(dropped => dropped.Matches(call)))
            {
                call.Response = Response.Completed;
                return;
            }

            try
            {
                await call.Invoke();
            }
            catch (StaleShardRoutingException)
            {
                Interlocked.Increment(ref s_refused);
                throw;
            }
        }

        private static int s_refused;

        /// <summary>How many calls of this silo have been answered with "ask again".</summary>
        internal static int Refused => Volatile.Read(ref s_refused);

        private bool Matches(IOutgoingGrainCallContext call) =>
            call.InterfaceMethod is { } called && called.DeclaringType == grain && called.Name == method && only?.Invoke(call) != false;
    }

    private sealed class HeldCallFilter : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) => HeldCall.PassAsync(context);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));

            // So that a batch write divides its leaf itself, and reads run beside it.
            siloBuilder.ConfigureLattice(o => o.AsyncLeafSplitCompletion = false);
            foreach (var existed in new[] { false, true })
                siloBuilder.ConfigureLattice(OneLeafPerPage + existed, o => o.MaxLeavesPerScanPage = 1);
            foreach (var tree in new[] { "FalseFalse", "FalseTrue", "TrueFalse", "TrueTrue" })
                siloBuilder.ConfigureLattice(ForgetsSoon + tree, o => o.TxDecisionRetention = TimeSpan.FromSeconds(1));

            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<HeldCallFilter>();
        }
    }
}
