using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class TreeDeletionGrainTests
{
    [Test]
    public async Task GetDeletionStatus_saturates_recovery_deadline_for_an_unbounded_soft_delete()
    {
        var (grain, _, _, _, _) = CreateGrain(new LatticeOptions { SoftDeleteDuration = TimeSpan.MaxValue });
        await grain.DeleteTreeAsync();

        var status = await grain.GetDeletionStatusAsync();

        Assert.Multiple(() =>
        {
            Assert.That(status.IsDeleted, Is.True);
            Assert.That(status.RecoveryDeadlineUtc, Is.EqualTo(DateTimeOffset.MaxValue));
        });
    }
}
