using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.Fakes;

/// <summary>A substitute <see cref="ILeafCursorReporter"/> whose pin store accepts every birth pin.</summary>
internal static class TestLeafCursorReporter
{
    public static ILeafCursorReporter Create()
    {
        var reporter = Substitute.For<ILeafCursorReporter>();
        reporter.SeedDurableMaterialiserBlockManyAsync(
                Arg.Any<string>(), Arg.Any<IReadOnlyList<MaterialiserPinReport>>(), Arg.Any<CancellationToken>())
            .Returns(true);
        return reporter;
    }
}
