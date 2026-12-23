namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>The trees of the test and what the first two must hold; the third has been deleted.</summary>
internal sealed record OracleTrees(string First, string Second, string Deleted)
{
    /// <summary>What <see cref="First"/> must hold.</summary>
    public OracleModel FirstModel { get; } = new();

    /// <summary>What <see cref="Second"/> must hold.</summary>
    public OracleModel SecondModel { get; } = new();
}
