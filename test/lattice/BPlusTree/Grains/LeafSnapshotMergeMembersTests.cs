using System.Reflection;
using System.Text.RegularExpressions;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing.Hygiene;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A merge of two snapshots builds a new one member by member. A member that is left out is lost without any error, and the
/// leaf that opens from the merged snapshot takes that for "nothing to say".
/// </summary>
[TestFixture]
public class LeafSnapshotMergeMembersTests
{
    private static readonly Dictionary<string, string> NotMerged = new()
    {
        [nameof(LeafSnapshotBlob.SegmentCount)] = "neither side has segments; set when the merged snapshot is stored",
        [nameof(LeafSnapshotBlob.SegmentFrameBytes)] = "as SegmentCount",
        [nameof(LeafSnapshotBlob.SegmentGeneration)] = "as SegmentCount",
        [nameof(LeafSnapshotBlob.PendingSegmentRetirements)] = "taken over from the stored snapshot when the merged one is stored",
        [nameof(LeafSnapshotBlob.StoreKeepsUnappliedReplayRecords)] = "set on every load",
        [nameof(LeafSnapshotBlob.ClaimsWereLowered)] = "only matters for a snapshot that claims nothing, and a merged one claims something",
    };

    [Test]
    public void Every_stored_member_of_a_snapshot_is_merged_or_named_as_an_exception()
    {
        var source = File.ReadAllText(Path.Combine(
            HygieneRepository.FindRepoRoot(), "src", "lattice", "BPlusTree", "Grains", "LeafSnapshotStorageGrain.cs"));
        var merge = Regex.Match(
            source,
            @"private static LeafSnapshotBlob MergeMonotone\(.*?return new LeafSnapshotBlob\s*\{(?<members>.*?)\r?\n        \};",
            RegexOptions.Singleline);
        Assert.That(merge.Success, Is.True, "the merge was not found in the source");
        var merged = Regex.Matches(merge.Groups["members"].Value, @"^ {12}(\w+) = ", RegexOptions.Multiline)
            .Select(static member => member.Groups[1].Value)
            .ToArray();
        var stored = typeof(LeafSnapshotBlob)
            .GetProperties(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
            .Where(static member => member.GetCustomAttribute<IdAttribute>() is not null)
            .Select(static member => member.Name)
            .ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(stored.Except(merged).Except(NotMerged.Keys), Is.Empty,
                "lost when two snapshots are merged: add it to MergeMonotone, or here with the reason");
            Assert.That(NotMerged.Keys.Intersect(merged).Concat(NotMerged.Keys.Except(stored)), Is.Empty,
                "no longer an exception");
        });
    }
}
