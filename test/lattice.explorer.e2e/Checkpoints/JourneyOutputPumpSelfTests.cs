using System.Collections.Concurrent;
using System.Diagnostics;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Checkpoints;

/// <summary>
/// The estate's output pump (#6792), with no estate: a host's redirected output is read on
/// dedicated threads, so a quiet host never parks a thread-pool thread for its lifetime.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class JourneyOutputPumpSelfTests
{
    /// <summary>Every line of both streams arrives, and none is read on a thread-pool thread.</summary>
    [Test]
    public void Output_is_read_on_dedicated_threads_not_the_thread_pool()
    {
        var info = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        info.ArgumentList.Add("--version");
        using var process = new Process { StartInfo = info };
        var lines = new ConcurrentQueue<(string Line, bool PoolThread, string? ThreadName)>();
        using var done = new CountdownEvent(1);

        process.Start();
        JourneyOutputPump.Start(
            process,
            "self-test",
            line =>
            {
                lines.Enqueue((line, Thread.CurrentThread.IsThreadPoolThread, Thread.CurrentThread.Name));
                if (!done.IsSet)
                {
                    done.Signal();
                }
            },
            line => lines.Enqueue((line, Thread.CurrentThread.IsThreadPoolThread, Thread.CurrentThread.Name)));

        Assert.That(process.WaitForExit(TimeSpan.FromSeconds(30)), Is.True, "dotnet --version exits");
        Assert.That(done.Wait(TimeSpan.FromSeconds(10)), Is.True, "the version line was pumped");

        Assert.Multiple(() =>
        {
            Assert.That(lines.Select(entry => entry.Line), Has.Some.Match(@"^\d+\.\d+"));
            Assert.That(lines.Where(entry => entry.PoolThread), Is.Empty, "no line was read on a thread-pool thread");
            Assert.That(lines.Select(entry => entry.ThreadName), Has.All.EqualTo("self-test stdout").Or.EqualTo("self-test stderr"));
        });
    }
}
