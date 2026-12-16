using Orleans.Lattice.Explorer.EndToEnd.HostContract;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Import;

/// <summary>
/// The settle that ends an import's memory proof (#6115): a process still draining work the
/// import queued is read once it has drained, and a process that keeps state is still read
/// as keeping it.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class WorkingSetSamplerTests
{
    private const long Mb = 1024L * 1024;

    [Test]
    public async Task A_draining_heap_is_read_once_it_stops_falling()
    {
        var readings = new Queue<long[]>([[250 * Mb, 180 * Mb], [200 * Mb, 180 * Mb], [160 * Mb, 179 * Mb], [158 * Mb, 179 * Mb], [158 * Mb, 179 * Mb], [157 * Mb, 179 * Mb], [100 * Mb, 100 * Mb]]);

        var settled = await WorkingSetSampler.SettleUntilDrainedAsync(() => Task.FromResult(readings.Dequeue()), () => Task.CompletedTask, rounds: 12);

        Assert.Multiple(() =>
        {
            Assert.That(settled, Is.EqualTo(new[] { 157 * Mb, 179 * Mb }));
            Assert.That(readings, Has.Count.EqualTo(1), "the drain stops after three settles in a row that did not fall");
        });
    }

    [Test]
    public async Task A_heap_that_keeps_state_is_read_after_three_more_settles()
    {
        var settles = 0;

        var settled = await WorkingSetSampler.SettleUntilDrainedAsync(
            () => Task.FromResult<long[]>([250 * Mb - (++settles * Mb)]), () => Task.CompletedTask, rounds: 12);

        Assert.Multiple(() =>
        {
            Assert.That(settled, Is.EqualTo(new[] { 246 * Mb }));
            Assert.That(settles, Is.EqualTo(4));
        });
    }

    [Test]
    public async Task A_heap_that_holds_level_between_batches_is_read_once_it_has_drained()
    {
        var readings = new Queue<long[]>([[250 * Mb], [249 * Mb], [248 * Mb], [200 * Mb], [199 * Mb], [199 * Mb], [199 * Mb], [100 * Mb]]);

        var settled = await WorkingSetSampler.SettleUntilDrainedAsync(() => Task.FromResult(readings.Dequeue()), () => Task.CompletedTask, rounds: 12);

        Assert.Multiple(() =>
        {
            Assert.That(settled, Is.EqualTo(new[] { 199 * Mb }));
            Assert.That(readings, Has.Count.EqualTo(1), "a fall after a level settle restarts the quiet window");
        });
    }

    [Test]
    public async Task The_drain_is_bounded()
    {
        var settles = 0;

        var settled = await WorkingSetSampler.SettleUntilDrainedAsync(
            () => Task.FromResult<long[]>([500 * Mb - (++settles * 10 * Mb)]), () => Task.CompletedTask, rounds: 3);

        Assert.Multiple(() =>
        {
            Assert.That(settles, Is.EqualTo(4));
            Assert.That(settled, Is.EqualTo(new[] { 460 * Mb }));
        });
    }

    [Test]
    public void The_held_peak_ignores_a_single_transient_reading()
    {
        long[] series = [180 * Mb, 216 * Mb, 185 * Mb, 190 * Mb, 182 * Mb];

        Assert.That(WorkingSetSampler.HeldPeak(177 * Mb, series), Is.EqualTo(185 * Mb));
    }

    [Test]
    public void The_held_peak_counts_a_heap_held_across_two_readings()
    {
        long[] series = [180 * Mb, 230 * Mb, 228 * Mb, 181 * Mb];

        Assert.That(WorkingSetSampler.HeldPeak(177 * Mb, series), Is.EqualTo(228 * Mb));
    }

    [Test]
    public void The_working_set_held_peak_ignores_a_collector_commit_shorter_than_the_window()
    {
        long[] series = [520 * Mb, 540 * Mb, 651 * Mb, 648 * Mb, 600 * Mb, 560 * Mb, 545 * Mb, 538 * Mb, 552 * Mb, 549 * Mb, 547 * Mb];

        Assert.That(WorkingSetSampler.HeldPeak(496 * Mb, series, WorkingSetSampler.HeldWindow), Is.EqualTo(538 * Mb));
    }

    [Test]
    public void The_working_set_held_peak_counts_a_working_set_held_across_the_window()
    {
        long[] series = [.. Enumerable.Repeat(500 * Mb, 3), .. Enumerable.Repeat(700 * Mb, WorkingSetSampler.HeldWindow), 690 * Mb];

        Assert.That(WorkingSetSampler.HeldPeak(496 * Mb, series, WorkingSetSampler.HeldWindow), Is.EqualTo(700 * Mb));
    }

    [Test]
    public void The_working_set_held_peak_of_a_series_shorter_than_the_window_is_the_baseline()
    {
        long[] series = [.. Enumerable.Repeat(700 * Mb, WorkingSetSampler.HeldWindow - 1)];

        Assert.That(WorkingSetSampler.HeldPeak(496 * Mb, series, WorkingSetSampler.HeldWindow), Is.EqualTo(496 * Mb));
    }

    [Test]
    public void The_held_peak_is_never_below_the_baseline()
    {
        Assert.Multiple(() =>
        {
            Assert.That(WorkingSetSampler.HeldPeak(177 * Mb, []), Is.EqualTo(177 * Mb));
            Assert.That(WorkingSetSampler.HeldPeak(177 * Mb, [300 * Mb]), Is.EqualTo(177 * Mb));
            Assert.That(WorkingSetSampler.HeldPeak(177 * Mb, [150 * Mb, 160 * Mb]), Is.EqualTo(177 * Mb));
        });
    }

    [Test]
    public async Task A_heap_over_what_it_may_keep_is_settled_further_until_it_is_under()
    {
        var readings = new Queue<long[]>([[245 * Mb, 180 * Mb], [244 * Mb, 180 * Mb], [150 * Mb, 181 * Mb], [100 * Mb, 100 * Mb]]);

        var drained = await WorkingSetSampler.HoldUntilUnderAsync(
            [246 * Mb, 180 * Mb], () => Task.FromResult(readings.Dequeue()), () => Task.CompletedTask, [207 * Mb, 207 * Mb], rounds: 36);

        Assert.Multiple(() =>
        {
            Assert.That(drained, Is.EqualTo(new[] { 150 * Mb, 180 * Mb }));
            Assert.That(readings, Has.Count.EqualTo(1), "the hold ends once every heap is under what it may keep");
        });
    }

    [Test]
    public async Task A_heap_under_what_it_may_keep_is_not_held()
    {
        var settles = 0;
        long[] settled = [190 * Mb];

        var drained = await WorkingSetSampler.HoldUntilUnderAsync(
            settled, () => Task.FromResult<long[]>([++settles * Mb]), () => Task.CompletedTask, [207 * Mb], rounds: 36);

        Assert.Multiple(() =>
        {
            Assert.That(drained, Is.EqualTo(settled));
            Assert.That(settles, Is.Zero);
        });
    }

    [Test]
    public async Task The_hold_is_bounded_and_leaves_the_settled_reading_alone()
    {
        var settles = 0;
        long[] settled = [246 * Mb];

        var drained = await WorkingSetSampler.HoldUntilUnderAsync(
            settled, () => Task.FromResult<long[]>([246 * Mb - (++settles * Mb)]), () => Task.CompletedTask, [207 * Mb], rounds: 3);

        Assert.Multiple(() =>
        {
            Assert.That(settles, Is.EqualTo(3));
            Assert.That(drained, Is.EqualTo(new[] { 243 * Mb }), "a heap that keeps state is still read as keeping it");
            Assert.That(settled, Is.EqualTo(new[] { 246 * Mb }), "the settled reading the in-flight bound uses is not changed");
        });
    }

    /// <summary>
    /// The net working set leaves out only committed memory above the live heap; a collector
    /// reporting less committed than live leaves the working set whole.
    /// </summary>
    [Test]
    public void NetWorkingSet_subtracts_only_committed_memory_above_the_live_heap()
    {
        Assert.Multiple(() =>
        {
            Assert.That(WorkingSetSampler.NetWorkingSet(new JourneyMemoryReading(100 * Mb, 300 * Mb, 500 * Mb, "server")), Is.EqualTo(300 * Mb));
            Assert.That(WorkingSetSampler.NetWorkingSet(new JourneyMemoryReading(100 * Mb, 90 * Mb, 500 * Mb, "server")), Is.EqualTo(500 * Mb));
        });
    }
}
