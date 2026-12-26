using System.Text.Json;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>What a run must have left behind, saved so that a copy of its storage can be checked later.</summary>
internal sealed record OracleRecord(
    Dictionary<string, OracleModel.KeyRecord> First,
    Dictionary<string, OracleModel.KeyRecord> Second,
    string[][][] Groups)
{
    /// <summary>Saves what <paramref name="trees"/> must hold.</summary>
    public static void Save(string path, OracleTrees trees, IEnumerable<(string[] InFirst, string[] InSecond)> groups)
    {
        ArgumentNullException.ThrowIfNull(trees);
        var record = new OracleRecord(trees.FirstModel.Export(), trees.SecondModel.Export(), [.. groups.Select(static g => new[] { g.InFirst, g.InSecond })]);
        File.WriteAllText(path, JsonSerializer.Serialize(record));
    }

    /// <summary>Loads a saved run into <paramref name="trees"/> and returns its atomic batches.</summary>
    public static List<(string[] InFirst, string[] InSecond)> Load(string path, OracleTrees trees)
    {
        ArgumentNullException.ThrowIfNull(trees);
        var record = JsonSerializer.Deserialize<OracleRecord>(File.ReadAllText(path)) ?? throw new InvalidDataException($"{path} holds no record.");
        trees.FirstModel.Import(record.First);
        trees.SecondModel.Import(record.Second);
        return [.. record.Groups.Select(static g => (g[0], g[1]))];
    }
}
