using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Api.Mcp.RepoContext.Tests.Harness;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.Mcp.RepoContext.Tests.Retrieval;

/// <summary>
/// Guards the resumability of
/// <see cref="RepoContextVectorWriter.LoadEmbeddedMemoryKeysAsync"/>, which is the
/// backstop the memory arm falls back on when the per-source membership flag has
/// been lost to a timed-out write.
/// <para>
/// These pin the fix for issue #2071. The marker load used to be a single walk of
/// the whole marker range that kept nothing when it failed: on a real,
/// leaf-fragmented membership tree a page could not be filled inside the shard's
/// page-fill ceiling, the scan threw, and the next reconcile restarted it from the
/// very beginning and threw in the same place. It therefore never completed once,
/// which left the orphan sweep permanently un-run and the marker evidence
/// permanently unavailable. The fix banks each completed page and its continuation
/// token, so progress is monotonic across passes and the walk finishes in a bounded
/// number of them.
/// </para>
/// </summary>
/// <remarks>
/// Marked <c>Integration</c>: each test co-hosts a real Orleans silo via
/// <see cref="RepoContextMcpHarness"/>, so it is excluded from the fast unit loop.
/// </remarks>
[TestFixture]
[Category("Integration")]
public sealed class RepoContextVectorWriterResumableMarkerScanTests
{
    private const string RepoId = "acme";

    /// <summary>
    /// Comfortably more markers than one scan page holds, so the walk is genuinely
    /// multi-page and a fault can land part-way through it.
    /// </summary>
    private const int MarkerCount = 96;

    private CancellationToken Ct => TestContext.CurrentContext.CancellationToken;

    private static string[] MarkerKeys()
        => Enumerable.Range(0, MarkerCount)
            .Select(i => RepoContextKeys.Memory(RepoId, "gotchas", $"note-{i:D3}"))
            .ToArray();

    /// <summary>
    /// An injector aimed at the shard-level range read the marker walk actually
    /// performs. It starts passive (<see cref="LatticeTreeFaultInjector.FailFirst"/>
    /// zero), so a test can first use its
    /// <see cref="LatticeTreeFaultInjector.Matched"/> tally to measure what a
    /// healthy walk costs and only then start faulting at a measured point - which
    /// is what makes "part-way through" deterministic without hard-coding the
    /// tree's shard fan-out.
    /// </summary>
    private static LatticeTreeFaultInjector RangeReadInjector() => new()
    {
        TreeId = RepoContextTrees.VectorMembership,
        Method = "GetSortedEntriesBatchAsync",
        IncludeShardGrains = true,
        FailFirst = 0,
    };

    private static RepoContextMcpHarnessOptions Options(
        LatticeTreeFaultInjector injector, RangeReadRecorder? recorder = null) => new()
    {
        Posture = RepoContextMcpAuthPosture.Writer,
        ConfigureSilo = silo =>
        {
            silo.Services.AddSingleton(injector);
            silo.Services.AddSingleton<IIncomingGrainCallFilter, LatticeTreeFaultInjectingFilter>();
            if (recorder is not null)
            {
                silo.Services.AddSingleton<IIncomingGrainCallFilter>(recorder);
            }
        },
    };

    /// <summary>
    /// Records the start key of every shard-level range read on the membership
    /// tree, tagged with the walk that issued it. The tag travels in the
    /// <see cref="RequestContext"/>, which Orleans propagates from the facade call
    /// to every shard call it fans out, so a read is attributed to the walk that
    /// caused it even when it lands after that walk has returned.
    /// </summary>
    private sealed class RangeReadRecorder : IIncomingGrainCallFilter
    {
        public const string WindowKey = "marker-scan-test-window";

        private readonly System.Collections.Concurrent.ConcurrentQueue<(string? Window, string? Start)> reads = new();

        public IReadOnlyList<string?> StartsIn(string window)
            => reads.Where(r => r.Window == window).Select(r => r.Start).ToList();

        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (context.InterfaceMethod?.Name == "GetSortedEntriesBatchAsync"
                && context.TargetContext.GrainId.Key.ToString()
                    .StartsWith(RepoContextTrees.VectorMembership + "/", StringComparison.Ordinal))
            {
                reads.Enqueue((RequestContext.Get(WindowKey) as string, context.Request.GetArgument(0) as string));
            }

            return context.Invoke();
        }
    }

    private static async Task<T> InWindowAsync<T>(string window, Func<Task<T>> walk)
    {
        RequestContext.Set(RangeReadRecorder.WindowKey, window);
        try
        {
            return await walk();
        }
        finally
        {
            RequestContext.Remove(RangeReadRecorder.WindowKey);
        }
    }

    [Test]
    public async Task The_marker_scan_walks_a_multi_page_range_to_completion()
    {
        var injector = RangeReadInjector();
        await using var harness = await RepoContextMcpHarness.StartAsync(Options(injector), Ct);
        var writer = harness.Services.GetRequiredService<RepoContextVectorWriter>();
        var reporter = harness.Services.GetRequiredService<RepoContextMemoryMarkerScanReporter>();
        var keys = MarkerKeys();

        await writer.MarkMemoryEmbeddedAsync(RepoId, keys, Ct);

        var before = injector.Matched;
        var armsBefore = reporter.Snapshot();
        var markers = await writer.LoadEmbeddedMemoryKeysAsync(RepoId, Ct);
        var rangeReads = injector.Matched - before;
        var armsAfter = reporter.Snapshot();

        Assert.Multiple(() =>
        {
            Assert.That(markers.Keys, Is.EquivalentTo(keys), "Every marker is read,");
            Assert.That(markers.Complete, Is.True, "the walk reached the end of the range,");
            Assert.That(markers.Fault, Is.Null, "with nothing to report,");
            Assert.That(rangeReads, Is.GreaterThan(1),
                "and it took several bounded range reads rather than one. The page size is the interval at "
                + "which progress is banked, so a walk that took a single read would have nothing to resume "
                + "from when the next one stalls.");

            Assert.That(armsAfter.Complete - armsBefore.Complete, Is.EqualTo(1),
                "A walk that exhausted the range without banking anything scores the complete arm,");
            Assert.That(armsAfter.Resumed - armsBefore.Resumed, Is.Zero,
                "and NOT the resumed arm - conflating the two would make the resumable cursor "
                + "unobservable exactly when it is working.");
            Assert.That(armsAfter.Banked - armsBefore.Banked, Is.Zero,
                "and nothing was banked.");
        });
    }

    [Test]
    public async Task A_stalled_marker_scan_banks_its_progress_resumes_and_then_starts_over()
    {
        // The whole lifecycle in one test, because each step is the precondition of
        // the next and the fault point is measured from the previous step rather
        // than guessed.
        var injector = RangeReadInjector();
        var recorder = new RangeReadRecorder();
        await using var harness = await RepoContextMcpHarness.StartAsync(Options(injector, recorder), Ct);
        var writer = harness.Services.GetRequiredService<RepoContextVectorWriter>();
        var reporter = harness.Services.GetRequiredService<RepoContextMemoryMarkerScanReporter>();
        var keys = MarkerKeys();

        await writer.MarkMemoryEmbeddedAsync(RepoId, keys, Ct);

        var armsBefore = reporter.Snapshot();

        // 1. Measure a healthy whole walk.
        var mark = injector.Matched;
        var calibration = await InWindowAsync("calibration", () => writer.LoadEmbeddedMemoryKeysAsync(RepoId, Ct));
        var wholeWalkReads = injector.Matched - mark;
        Assert.That(calibration.Complete, Is.True, "Precondition: a healthy walk completes.");
        Assert.That(wholeWalkReads, Is.GreaterThan(1),
            "Precondition: a whole walk takes more than one range read, so it can stall part-way.");

        // 2. Stall it part-way: let roughly the first half of a walk's reads
        //    through, then fail every one after that.
        injector.FailAfterMatches = injector.Matched + (wholeWalkReads / 2);
        injector.FailFirst = int.MaxValue;
        var partial = await InWindowAsync("partial", () => writer.LoadEmbeddedMemoryKeysAsync(RepoId, Ct));

        // 3. A second attempt that cannot read a single page must still hold
        //    everything the first one banked.
        var retriedWhileStalled = await InWindowAsync("stalled", () => writer.LoadEmbeddedMemoryKeysAsync(RepoId, Ct));

        // 4. The store recovers: the walk resumes rather than restarting.
        injector.FailFirst = 0;
        mark = injector.Matched;
        var resumed = await InWindowAsync("resume", () => writer.LoadEmbeddedMemoryKeysAsync(RepoId, Ct));
        var resumeReads = injector.Matched - mark;

        // 5. Once complete the cursor is dropped, so the pass after that walks the
        //    whole range again and sees markers added or disabled since.
        mark = injector.Matched;
        var fresh = await InWindowAsync("fresh", () => writer.LoadEmbeddedMemoryKeysAsync(RepoId, Ct));
        var freshReads = injector.Matched - mark;

        var armsAfter = reporter.Snapshot();

        // "Resumed rather than restarted" is proven by WHERE the resume's range
        // reads start, not by how many there were (#6622). A raw read count is not
        // deterministic: LatticeGrain is a stateless worker, so under CPU load a
        // MoveNext can land on a worker that does not hold the enumerator, and the
        // resilient ScanEntriesAsync reopens from its last key - correct and
        // gap-free, but it re-reads every shard, inflating a 2-page resume to the
        // read count of a 3-page whole walk. A reopen never starts at or before the
        // walk's start key; a restart always does.
        var walkStart = recorder.StartsIn("calibration").Min(StringComparer.Ordinal);
        var resumeStarts = recorder.StartsIn("resume");
        var freshStarts = recorder.StartsIn("fresh");

        Assert.Multiple(() =>
        {
            Assert.That(partial.Complete, Is.False, "The stalled walk reports itself incomplete,");
            Assert.That(partial.Fault, Is.Not.Null, "carrying the fault that stopped it,");
            Assert.That(partial.Keys, Is.Not.Empty,
                "and keeps the pages it did read rather than discarding them.");
            Assert.That(partial.Keys, Has.Count.LessThan(MarkerCount),
                "It is genuinely partial, so the assertions below are not vacuous.");

            Assert.That(retriedWhileStalled.Complete, Is.False);
            Assert.That(retriedWhileStalled.Keys, Is.EquivalentTo(partial.Keys),
                "A retry that reads nothing still returns the banked keys. Before the fix this came back "
                + "empty every time, which is exactly why the walk never finished.");

            Assert.That(resumed.Keys, Is.EquivalentTo(keys), "The resumed walk sees every marker,");
            Assert.That(resumed.Complete, Is.True, "and reports complete,");
            Assert.That(resumed.Passes, Is.GreaterThan(1),
                "reporting the passes the walk actually took, which is what makes 'the range was exhausted "
                + "after N passes' observable in a log rather than inferred from an absent warning.");
            Assert.That(resumeStarts, Is.Not.Empty,
                "The resumed walk issued range reads,");
            Assert.That(resumeStarts.Where(s => string.CompareOrdinal(s, walkStart) <= 0), Is.Empty,
                "and none of them started at the walk's start key, because it resumed from the banked "
                + $"continuation token instead of re-reading the range from the start (resume reads: "
                + $"{resumeReads}, whole walk: {freshReads}; counts vary with reopens and are not asserted).");
            Assert.That(freshStarts, Does.Contain(walkStart),
                "The pass after completion does start at the walk's start key, so the check above is not "
                + "vacuous.");

            Assert.That(fresh.Keys, Is.EquivalentTo(keys),
                "and the pass after completion walks the whole range again rather than serving a stale "
                + "cursor, so a marker added or disabled since is still observed.");
            Assert.That(fresh.Passes, Is.EqualTo(1),
                "counting from one again, because completion dropped the cursor and this is a new walk.");

            // The same five walks, read off the instrument rather than the return
            // values. This is the half that survives into production: Complete,
            // Passes and Fault are visible only to this caller, whereas these arms
            // are the only way anyone operating the system can tell a converging
            // marker scan from one that banks forever.
            Assert.That(armsAfter.Banked - armsBefore.Banked, Is.EqualTo(2),
                "Both stalled walks scored the banked arm - the state the log grep currently looks for,");
            Assert.That(armsAfter.Resumed - armsBefore.Resumed, Is.EqualTo(1),
                "the walk that finished off banked progress scored the resumed arm, which is the ONLY "
                + "positive evidence anywhere that the resumable cursor works end to end,");
            Assert.That(armsAfter.Complete - armsBefore.Complete, Is.EqualTo(2),
                "and the two single-pass walks scored the complete arm. Splitting resumed out of complete "
                + "is what stops 'never needed to bank' and 'banked and recovered' reading identically.");
        });
    }
}
