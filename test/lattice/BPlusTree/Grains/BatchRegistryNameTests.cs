using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing.Hygiene;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7168. A batch is on record under its tree's own name, and a leaf's tree id can be that of a copy. So a leaf asks the
/// registry in one place only, which knows the difference.
/// </summary>
[TestFixture]
public sealed class BatchRegistryNameTests
{
    private const string AllowedFile = "BPlusLeafGrain.BatchRegistry.cs";

    [Test]
    public void A_leaf_reaches_the_registry_in_one_place_only()
    {
        var grains = Path.Combine(HygieneRepository.FindRepoRoot(), "src", "lattice", "BPlusTree", "Grains");
        var files = Directory.GetFiles(grains, "BPlusLeafGrain*.cs");
        Assert.That(files.Select(Path.GetFileName), Has.Member(AllowedFile).And.Exactly(1).EqualTo("BPlusLeafGrain.cs"));

        var elsewhere = files
            .Where(static file => Path.GetFileName(file) != AllowedFile)
            .SelectMany(static file => File.ReadLines(file).Select((line, at) => (File: Path.GetFileName(file), Line: at + 1, Text: line.Trim())))
            .Where(static line => !line.Text.StartsWith("//", StringComparison.Ordinal))
            .Where(static line => line.Text.Contains(nameof(TxRegistryRouting) + ".", StringComparison.Ordinal)
                || line.Text.Contains(nameof(TxRegistryFanOut) + ".", StringComparison.Ordinal)
                || line.Text.Contains("<ITxRegistryGrain>(", StringComparison.Ordinal))
            .Select(static line => $"{line.File}:{line.Line}: {line.Text}")
            .ToArray();
        Assert.That(elsewhere, Is.Empty);
    }

    [TestCase("tree", "tree", "tree")]
    [TestCase("tree/resized/1", "tree", "tree")]
    [TestCase("tree/restored/1", "tree", "tree")]
    [TestCase("tree/resized/1", "tree/resized/1", "tree", Description = "a copy from before v10 does not name its tree on its entry")]
    [TestCase("tree/resized/", "tree/resized/", "tree/resized/")]
    public void The_registry_of_a_copy_is_that_of_its_tree(string treeId, string nameOnEntry, string expected) =>
        Assert.That(TxRegistryRouting.OwnerOf(treeId, nameOnEntry), Is.EqualTo(expected));
}
