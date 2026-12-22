using System.Text;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A donor forwards writes to its sibling as soon as it has narrowed in memory. If it is
/// lost before the narrow is durable, it declares the moved keys again, and only the shared
/// log keeps it from answering with the row it held before the transfer (#6952, the
/// <c>LogPrivateToDonor</c> mutation of <c>DivisionReads</c>).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string MovedKey = "n";

    [Test]
    public async Task Donor_that_lost_its_narrow_replays_the_write_it_forwarded_to_the_sibling()
    {
        var donor = await ReactivateDividedDonorAsync(narrowDurable: false, forwardedDelete: false);

        Assert.That(await donor.GetAsync(MovedKey), Is.EqualTo(Encoding.UTF8.GetBytes("forwarded")));
    }

    [Test]
    public async Task Donor_that_lost_its_narrow_replays_the_delete_it_forwarded_to_the_sibling()
    {
        var donor = await ReactivateDividedDonorAsync(narrowDurable: false, forwardedDelete: true);

        Assert.That(donor.EntriesForTest[MovedKey].IsTombstone, Is.True, "the delete must be replayed as a row, not as a miss");
        Assert.That(await donor.GetAsync(MovedKey), Is.Null);
    }

    [Test]
    public async Task Donor_whose_narrow_is_durable_replays_no_row_of_the_moved_range()
    {
        var donor = await ReactivateDividedDonorAsync(narrowDurable: true, forwardedDelete: false);

        Assert.That(donor.EntriesForTest.Keys, Is.EquivalentTo(new[] { "a" }));
    }

    /// <summary>
    /// Activates a donor from what it had persisted when it was lost: its log holds its own
    /// write of the moved key, which its checkpoint covers, and then the sibling's.
    /// </summary>
    private static async Task<BPlusLeafGrain> ReactivateDividedDonorAsync(bool narrowDurable, bool forwardedDelete)
    {
        var wal = new GrowingWal();
        wal.GrowTo(3, offset => offset switch
        {
            1 => BuildCommittedSet("a", Encoding.UTF8.GetBytes("stays")),
            2 => BuildCommittedSet(MovedKey, Encoding.UTF8.GetBytes("before the transfer")),
            _ => new LatticeMutation
            {
                TreeId = MaterialiserTreeId,
                Kind = forwardedDelete ? MutationKind.Delete : MutationKind.Set,
                Key = MovedKey,
                Value = forwardedDelete ? null : Encoding.UTF8.GetBytes("forwarded"),
                IsTombstone = forwardedDelete,
                Timestamp = new HybridLogicalClock { WallClockTicks = 200 },
            },
        });

        var sibling = GrainId.Create("leaf", Guid.NewGuid().ToString("N"));
        var (donor, _, _, _) = CreateGrainWithMaterialiser(
            wal.Coordinator,
            persistedCheckpoint: 2,
            seedState: state =>
            {
                state.SplitKey = "m";
                state.SplitSiblingId = sibling;
                state.NextSibling = sibling;
                state.SplitState = SplitState.SplitInProgress;
                state.SplitInFlight = !narrowDurable;
                if (narrowDurable)
                {
                    state.HighKeyExclusive = "m";
                    state.SplitState = SplitState.SplitComplete;
                }
            });
        await ActivateAsync(donor);
        return donor;
    }
}
