using System.Diagnostics;
using System.Globalization;
using Orleans.Lattice;

namespace VehicleFleetSimulator.AzureThroughput.Engine;

/// <summary>Builds the estate trees (#6917).</summary>
internal static class BenchEstate
{
    /// <summary>Attempts per estate write call before it is counted as lost.</summary>
    public const int MaxAttempts = 8;

    /// <summary>
    /// Writes every estate tree <see cref="BenchEstateSettings.Rounds"/> times,
    /// <see cref="BenchEstateSettings.BuildParallelism"/> trees at a time, one
    /// <c>SetManyAsync</c> per tree and round. A failed call is retried with a
    /// linear back-off (1 s per attempt); after <see cref="MaxAttempts"/> it is
    /// counted as lost and the build moves on, so a saturated estate still
    /// yields a cohort rather than aborting it. <paramref name="prepare"/>, when
    /// given, runs once per tree before its first round (a reshard or a WAL
    /// spread); a failed preparation is logged and the tree is written anyway.
    /// </summary>
    public static async Task<BenchEstateBuildResult> BuildAsync(
        Func<int, ILattice> latticeFor,
        BenchEstateSettings settings,
        Action<string> log,
        CancellationToken ct,
        Func<TimeSpan, CancellationToken, Task>? delay = null,
        Func<int, CancellationToken, Task>? prepare = null)
    {
        ArgumentNullException.ThrowIfNull(latticeFor);
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(log);
        delay ??= Task.Delay;

        var sw = Stopwatch.StartNew();
        long entries = 0, failedAttempts = 0, lostCalls = 0, treesDone = 0;
        using var gate = new SemaphoreSlim(settings.BuildParallelism);
        var tasks = new List<Task>(settings.Trees);
        for (var t = 0; t < settings.Trees; t++)
        {
            await gate.WaitAsync(ct).ConfigureAwait(false);
            var tree = t;
            tasks.Add(Task.Run(async () =>
            {
                try
                {
                    var lattice = latticeFor(tree);
                    if (prepare is not null)
                    {
                        try
                        {
                            await prepare(tree, ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception ex)
                        {
                            log(string.Create(CultureInfo.InvariantCulture,
                                $"[producer] estate-build tree={tree} prepare failed class={BenchEstateProbe.ClassifyFailure(ex)}: {ex.Message}"));
                        }
                    }

                    for (var round = 0; round < settings.Rounds; round++)
                    {
                        var batch = new List<KeyValuePair<string, byte[]>>(settings.KeysPerTree);
                        for (var k = 0; k < settings.KeysPerTree; k++)
                        {
                            batch.Add(new(BenchEstateSettings.KeyFor(k), BenchEstateSettings.PayloadFor(k, round)));
                        }

                        var landed = false;
                        for (var attempt = 1; attempt <= MaxAttempts && !landed; attempt++)
                        {
                            try
                            {
                                await lattice.SetManyAsync(batch, ct).ConfigureAwait(false);
                                landed = true;
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                Interlocked.Increment(ref failedAttempts);
                                if (attempt == MaxAttempts)
                                {
                                    Interlocked.Increment(ref lostCalls);
                                    log(string.Create(CultureInfo.InvariantCulture,
                                        $"[producer] estate-build tree={tree} round={round} lost after {attempt} attempts class={BenchEstateProbe.ClassifyFailure(ex)}"));
                                }
                                else
                                {
                                    await delay(TimeSpan.FromSeconds(attempt), ct).ConfigureAwait(false);
                                }
                            }
                        }

                        if (landed) Interlocked.Add(ref entries, batch.Count);
                    }

                    var done = Interlocked.Increment(ref treesDone);
                    if (done % 8 == 0 || done == settings.Trees)
                    {
                        log(string.Create(CultureInfo.InvariantCulture,
                            $"[producer] estate-build-progress trees={done}/{settings.Trees} entries={Interlocked.Read(ref entries)} elapsedMs={sw.ElapsedMilliseconds}"));
                    }
                }
                finally
                {
                    gate.Release();
                }
            }, CancellationToken.None));
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
        sw.Stop();
        return new BenchEstateBuildResult(entries, failedAttempts, lostCalls, sw.Elapsed);
    }
}
