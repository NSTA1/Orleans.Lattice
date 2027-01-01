using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A move that resumes compares what the target holds with the source. With the source
/// fenced that took longer than the lease once the log was long, so every attempt gave up
/// and the move never ended. It is compared, and what the target lacks is copied, while the source serves.
/// </summary>
public sealed partial class LatticeAdminGrainWalMoveTests
{
    private const int CheckedLog = 1_000;

    [TestCase(false)]
    [TestCase(true)]
    public async Task A_resumed_move_compares_what_the_target_holds_before_it_fences_the_source(bool batch)
    {
        var harness = CheckedHarness(targetHolds: 800);
        var (ahead, fenced) = RecordReads(harness);

        await MoveAsync(harness, batch);

        Assert.Multiple(() =>
        {
            Assert.That(ahead.Min(), Is.EqualTo(-1), "the whole prefix is compared while the source serves");
            Assert.That(fenced.Min(), Is.EqualTo(798), "with the source fenced only the last compared record is read again");
            Assert.That(harness.Target.AppendedOffsets, Is.EqualTo(Enumerable.Range(800, 200)));
        });
    }

    [Test]
    public async Task A_repeated_attempt_does_not_compare_what_the_last_one_copied()
    {
        var harness = CheckedHarness(targetHolds: 0);
        harness.Target.FailOnAppendCall = 4;
        Assert.That(() => MoveAsync(harness), Throws.InvalidOperationException, "precondition: 256 records are copied");
        var (ahead, fenced) = RecordReads(harness);

        await MoveAsync(harness);

        Assert.That(ahead.Concat(fenced).Min(), Is.EqualTo(254));
        Assert.That(harness.Target.Offsets, Is.EqualTo(Enumerable.Range(0, CheckedLog)));
    }

    [Test]
    public async Task What_an_attempt_copied_without_knowing_it_readable_is_compared()
    {
        var harness = CheckedHarness(targetHolds: 0);
        harness.Target.FailOnAppendCall = 4;
        harness.Target.VisibilityFault = new InvalidOperationException("the commit was lost");
        Assert.That(() => MoveAsync(harness), Throws.InvalidOperationException.With.Message.Contains("scripted append failure"));
        harness.Target.VisibilityFault = null;
        var (ahead, fenced) = RecordReads(harness);

        await MoveAsync(harness);

        Assert.That(ahead.Min(), Is.EqualTo(-1));
        Assert.That(fenced.Min(), Is.EqualTo(254));
    }

    /// <summary>A serving source can have a later batch stored before an earlier one.</summary>
    [Test]
    public async Task A_record_the_serving_source_has_not_stored_yet_does_not_stop_the_move()
    {
        var harness = CreateHarness();
        harness.Source.Seed(0, 1, 2, 3, 4, 6, 7);
        harness.Target.Seed(0, 1, 2, 3, 4, 5);
        harness.QuiesceScript.Add(() =>
        {
            harness.Source.Seed(5);
            return Quiesced(highest: 7);
        });

        await MoveAsync(harness);

        Assert.That(harness.Target.Offsets, Is.EqualTo(Enumerable.Range(0, 8)));
    }

    [Test]
    public async Task A_trim_of_the_source_during_the_comparison_is_not_a_difference()
    {
        var harness = CheckedHarness(targetHolds: 800);
        var (ahead, fenced) = RecordReads(harness);
        var record = harness.Source.OnRead!;
        harness.Source.OnRead = from =>
        {
            record(from);
            if (from == 255)
            {
                harness.Source.TrimAsync(TreeId, 0, 599, CancellationToken.None);
            }
        };

        await MoveAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(ahead, Does.Contain(599), "the comparison goes on at the source's new lowest offset");
            Assert.That(fenced.Min(), Is.EqualTo(798));
            Assert.That(harness.Target.Offsets, Is.EqualTo(Enumerable.Range(600, 400)), "what the source gave up is not kept");
        });
    }

    [Test]
    public async Task What_the_fenced_source_trims_before_it_was_compared_is_not_kept()
    {
        var harness = CreateHarness();
        harness.Source.Seed(Range(0, 10));
        harness.Target.Seed(Range(0, 10));
        harness.QuiesceScript.Add(() => Quiesced(highest: 9));
        harness.Source.OnRead = _ =>
        {
            if (harness.QuiesceCalls > 0)
            {
                harness.Source.TrimAsync(TreeId, 0, 9, CancellationToken.None);
            }
        };

        await MoveAsync(harness);

        Assert.That(harness.Target.Offsets, Is.Empty);
        Assert.That(harness.Target.Trims, Is.EqualTo(new long[] { 9 }));
    }

    /// <summary>A log that was purged and filled anew has other records at the same offsets.</summary>
    [Test]
    public void A_source_filled_anew_since_the_last_attempt_is_compared_from_its_start()
    {
        var harness = CreateHarness();
        harness.Source.Seed(Range(0, 10));
        harness.Target.Seed(Range(0, 6));
        harness.QuiesceScript.Add(() => Quiesced(highest: 9));
        harness.Target.FailOnAppendCall = 1;
        Assert.That(() => MoveAsync(harness), Throws.InvalidOperationException, "precondition: 0 to 5 are compared");
        harness.Source.TrimAsync(TreeId, 0, 9, CancellationToken.None);
        harness.Source.Seed(0, 1, 3, 4, 6, 7, 8, 9);

        Assert.That(
            () => MoveAsync(harness),
            Throws.InvalidOperationException.With.Message.Contains("does not hold the source's record at offset 2,"));
        Assert.That(PinWasFlipped(harness), Is.False);
    }

    [Test]
    public async Task A_move_copies_while_the_source_serves_and_only_the_rest_with_it_fenced()
    {
        var harness = ServingHarness(log: 1_000, heads: [1_000, 1_300, 1_310], out var atFence);

        var receipt = await Admin(harness).ExecuteWalMoveAsync(TreeId, 0, SecondaryKey);

        Assert.Multiple(() =>
        {
            Assert.That(atFence(), Is.EqualTo(1_300), "two rounds; what is left then is less than a page");
            Assert.That(harness.Target.AppendedOffsets, Is.EqualTo(Enumerable.Range(0, 1_310)), "each record once, in order");
            Assert.That((receipt.CopiedFromOffset, receipt.CopiedThroughOffset), Is.EqualTo((0L, 1_309L)), "the receipt covers both parts");
        });
    }

    [Test]
    public async Task What_was_copied_while_the_source_served_is_not_compared_with_it_fenced()
    {
        var harness = ServingHarness(log: 1_000, heads: [1_000], out _);
        var (_, fenced) = RecordReads(harness);

        await MoveAsync(harness);

        Assert.That(fenced.Min(), Is.EqualTo(998));
    }

    /// <summary>A record above an append that is still open is stored already; the copy waits for both.</summary>
    [Test]
    public async Task Nothing_is_copied_above_an_append_the_source_still_has_open()
    {
        var harness = ServingHarness(log: 1_000, heads: [500], out var atFence);
        harness.Source.TrimOut(500);
        harness.QuiesceScript.Insert(0, () =>
        {
            harness.Source.Seed(500);
            return Quiesced(highest: 999);
        });

        await MoveAsync(harness);

        Assert.That(atFence(), Is.EqualTo(500));
        Assert.That(harness.Target.AppendedOffsets, Is.EqualTo(Enumerable.Range(0, 1_000)));
    }

    [TestCase(599)]
    [TestCase(999)]
    public async Task A_trim_of_the_serving_source_during_the_copy_leaves_the_target_as_the_source(int through)
    {
        var harness = ServingHarness(log: 1_000, heads: [1_000], out var atFence);
        harness.Source.OnRead = from =>
        {
            if (from == 255)
            {
                harness.Source.TrimAsync(TreeId, 0, through, CancellationToken.None);
            }
        };
        harness.QuiesceScript.Insert(0, () =>
        {
            harness.Source.Seed(1_000);
            return Quiesced(highest: 1_000);
        });

        await MoveAsync(harness);

        Assert.That(atFence(), Is.GreaterThan(0), "precondition: it copied while the source served");
        Assert.That(harness.Target.Offsets, Is.EqualTo(harness.Source.Offsets));
        Assert.That(harness.Target.Offsets.Min(), Is.EqualTo(through + 1));
    }

    [Test]
    public async Task A_log_shard_of_an_earlier_build_is_copied_with_its_source_fenced()
    {
        var harness = ServingHarness(log: 1_000, heads: [1_000], out var atFence);
        harness.Wal.GetPublishedHeadAsync(Arg.Any<CancellationToken>()).Returns(_ => ValueTask.FromException<long>(ShardBulkLoadCompletionTests.MethodUnknown()));

        await MoveAsync(harness);

        Assert.That(atFence(), Is.Zero);
        Assert.That(harness.Target.Offsets, Is.EqualTo(Enumerable.Range(0, 1_000)));
    }

    [Test]
    public async Task Writers_that_are_faster_than_the_copy_do_not_hold_up_the_fence()
    {
        var harness = ServingHarness(log: 1_000, heads: [1_000, 2_000, 3_000, 4_000], out var atFence);

        await MoveAsync(harness);

        Assert.That(atFence(), Is.EqualTo(1_000));
        Assert.That(harness.Target.Offsets, Is.EqualTo(Enumerable.Range(0, 2_000)));
    }

    /// <summary>A coordinator left over from a lost silo holds no fence while it copies.</summary>
    [TestCase(1, 0, 0)]
    [TestCase(2, 1, 0)]
    [TestCase(3, 1, 1_000)]
    public async Task A_coordinator_whose_successor_has_moved_the_log_leaves_the_target_alone(int lookedAt, int settled, int copied)
    {
        var harness = ServingHarness(log: 1_000, heads: [1_000, 1_500, 1_900], out _);
        var (pin, moved) = (WalPlacementPin.Create(), WalPlacementPin.Create().WithPartition(0, SecondaryKey, 1));
        var looks = 0;
        harness.Registry.GetWalPlacementAsync(TreeId).Returns(_ => Task.FromResult(looks++ < lookedAt ? pin : moved));

        var receipt = await Admin(harness).ExecuteWalMoveAsync(TreeId, 0, SecondaryKey);

        Assert.Multiple(() =>
        {
            Assert.That(receipt.Outcome, Is.EqualTo(WalMoveOutcome.AlreadyAtTarget));
            Assert.That(harness.Target.AppendedOffsets, Has.Count.EqualTo(copied), "nothing after the log lives there");
            Assert.That(harness.Target.Reconciles, Is.EqualTo(settled));
            Assert.That(harness.Target.Trims, Is.Empty);
        });
    }

    /// <summary>A log that grows to the next of <paramref name="heads"/> each time the move asks how far it is readable.</summary>
    private static Harness ServingHarness(int log, long[] heads, out Func<int> copiedAtFence)
    {
        var harness = CreateHarness(targetMaxAppendBatchEntries: 100);
        harness.Source.Seed(Range(0, log));
        var (asked, copied, highest) = (0, -1, log - 1L);
        harness.Wal.GetPublishedHeadAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            var head = heads[Math.Min(asked++, heads.Length - 1)];
            if (head > highest + 1)
            {
                harness.Source.Seed(Range(highest + 1, (int)(head - highest - 1)));
                highest = head - 1;
            }

            return new ValueTask<long>(head);
        });
        harness.QuiesceScript.Add(() => Quiesced(highest));
        harness.Registry.When(registry => registry.RaiseWalMoveFencesAsync(
                TreeId, Arg.Any<long>(), Arg.Any<IReadOnlyCollection<int>>(), Arg.Any<string>(), Arg.Any<TimeSpan>(), false))
            .Do(_ => copied = harness.Target.AppendedOffsets.Count);
        copiedAtFence = () => copied;
        return harness;
    }

    private static Harness CheckedHarness(int targetHolds)
    {
        var harness = CreateHarness(targetMaxAppendBatchEntries: 100);
        harness.Source.Seed(Range(0, CheckedLog));
        harness.Target.Seed(Range(0, targetHolds));
        harness.QuiesceScript.Add(() => Quiesced(highest: CheckedLog - 1));
        return harness;
    }

    /// <summary>The start of every read of either log, by whether the move had fenced the source.</summary>
    private static (List<long> Ahead, List<long> Fenced) RecordReads(Harness harness)
    {
        var before = harness.QuiesceCalls;
        List<long> ahead = [], fenced = [];
        harness.Source.OnRead = harness.Target.OnRead = from => (harness.QuiesceCalls == before ? ahead : fenced).Add(from);
        return (ahead, fenced);
    }

    private static async Task MoveAsync(Harness harness, bool batch = true)
    {
        var outcome = batch
            ? (await Admin(harness).ExecuteWalMoveAsync(TreeId, Move(0, SecondaryKey))).Outcome
            : (await Admin(harness).ExecuteWalMoveAsync(TreeId, 0, SecondaryKey)).Outcome;
        Assert.That(outcome, Is.EqualTo(WalMoveOutcome.Moved));
    }
}
