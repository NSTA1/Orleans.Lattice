using System.Globalization;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;
using Orleans.Serialization.TypeSystem;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// Keeps in a file which silo each leaf opened on, and when. A leaf can lose a row while it opens
/// (#6985), on any version, and by the time a read shows it the leaf may be on another silo.
/// </summary>
internal sealed class OracleLeafRecorder(IGrainFactory grains, string path)
{
    private static readonly TimeSpan Every = TimeSpan.FromSeconds(2);
    private static readonly string[] Leaves = [RuntimeTypeNameFormatter.Format(typeof(BPlusLeafGrain))];
    private readonly Dictionary<string, HashSet<GrainId>> _listed = new(StringComparer.Ordinal);

    /// <summary>Records until <paramref name="stop"/>. A silo that does not answer gets a line without a leaf: what opened there meanwhile is seen late, or not at all.</summary>
    public async Task RunAsync(CancellationToken stop)
    {
        await using var file = new StreamWriter(path);
        await file.WriteLineAsync("seen\tsilo\tleaf").ConfigureAwait(false);
        var management = grains.GetGrain<IManagementGrain>(0);
        while (!stop.IsCancellationRequested)
        {
            try
            {
                var silos = await management.GetDetailedHosts(onlyActive: true).ConfigureAwait(false);
                var answers = await Task.WhenAll(silos.Select(async silo => (silo.SiloName, Leaves: await ListAsync(management, silo.SiloAddress).ConfigureAwait(false)))).ConfigureAwait(false);
                var seen = DateTime.UtcNow.ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture);
                foreach (var (silo, leaves) in answers)
                {
                    foreach (var leaf in leaves is null ? [""] : OpenedOn(silo, leaves).Select(static id => id.ToString()))
                    {
                        await file.WriteLineAsync($"{seen}\t{silo}\t{leaf}").ConfigureAwait(false);
                    }
                }
            }
            catch (Exception)
            {
                // The silo that was asked for the others is being replaced.
            }

            await file.FlushAsync(CancellationToken.None).ConfigureAwait(false);
            await Task.Delay(Every, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>The leaves that were not on the silo when it last answered. One that closed and opened again counts again.</summary>
    internal IReadOnlyList<GrainId> OpenedOn(string silo, IEnumerable<GrainId> leaves)
    {
        var now = leaves.ToHashSet();
        var before = _listed.GetValueOrDefault(silo);
        _listed[silo] = now;
        return [.. now.Where(leaf => before?.Contains(leaf) != true)];
    }

    private static async Task<IEnumerable<GrainId>?> ListAsync(IManagementGrain management, SiloAddress silo)
    {
        try
        {
            return (await management.GetDetailedGrainStatistics(Leaves, [silo]).ConfigureAwait(false)).Select(static s => s.GrainId);
        }
        catch (Exception)
        {
            return null;
        }
    }
}
