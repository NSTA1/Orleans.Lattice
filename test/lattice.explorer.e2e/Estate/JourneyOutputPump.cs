using System.Diagnostics;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;

/// <summary>
/// Reads a started process's redirected standard output and error line by line on two
/// dedicated background threads, never on the thread pool.
/// </summary>
/// <remarks>
/// <see cref="Process.BeginOutputReadLine"/> is not used because on Windows the redirected
/// pipes are not opened for overlapped I/O, so each asynchronous read parks a thread-pool
/// thread in a synchronous <c>ReadFile</c> for as long as the child stays quiet. With the
/// estate's dozen or so hosts that pinned about twenty pool threads for the whole run, and
/// the test host's Playwright continuations queued behind them for tens of seconds (#6792).
/// </remarks>
internal static class JourneyOutputPump
{
    /// <summary>Starts pumping both streams of <paramref name="process"/>, which must already be started.</summary>
    /// <param name="process">A started process with both streams redirected.</param>
    /// <param name="name">Names the pump threads, for a dump.</param>
    /// <param name="output">Receives each standard-output line.</param>
    /// <param name="error">Receives each standard-error line.</param>
    public static void Start(Process process, string name, Action<string> output, Action<string> error)
    {
        ArgumentNullException.ThrowIfNull(process);
        Pump(process.StandardOutput, $"{name} stdout", output);
        Pump(process.StandardError, $"{name} stderr", error);
    }

    private static void Pump(StreamReader reader, string name, Action<string> line)
    {
        var thread = new Thread(() =>
        {
            try
            {
                while (reader.ReadLine() is { } next)
                {
                    line(next);
                }
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
                // The process was disposed or its pipe broke: there is nothing left to read.
            }
        })
        {
            IsBackground = true,
            Name = name,
        };
        thread.Start();
    }
}
