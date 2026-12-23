using System.Collections.Concurrent;
namespace Orleans.Lattice.BPlusTree.Grains;
internal static class W3Probe
{
    internal static readonly bool NoC32 = Environment.GetEnvironmentVariable("W3_NOC32") == "1";
    internal static readonly bool NoC34 = Environment.GetEnvironmentVariable("W3_NOC34") == "1";
    internal static readonly bool No7019 = Environment.GetEnvironmentVariable("W3_NO7019") == "1";
    internal static readonly ConcurrentDictionary<string, long> Counts = new();
    internal static volatile int TrimPauseMs;
    internal static void Count(string what, long by = 1) => Counts.AddOrUpdate(what, by, (_, n) => n + by);
}
