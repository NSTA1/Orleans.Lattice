using NSubstitute;
using Orleans.Lattice;
using Orleans.Lattice.Benchmark.UpgradeSilo;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins that each WAL partition of the upgrade rig stays in one account (#6949): a record written to another would read as lost.</summary>
[TestFixture]
public class UpgradeOracleWalAccountsTests
{
    private IWalStorageProvider[] _accounts = null!;
    private IWalStorageProvider _router = null!;

    [SetUp]
    public void SetUp()
    {
        _accounts = [Substitute.For<IWalStorageProvider>(), Substitute.For<IWalStorageProvider>(), Substitute.For<IWalStorageProvider>()];
        _router = WalAccounts.Create(_accounts);
    }

    [Test]
    public async Task Every_call_for_a_partition_reaches_the_same_account_and_no_other()
    {
        _accounts[1].GetHighestOffsetAsync("t", 4, Arg.Any<CancellationToken>()).Returns(42);

        await _router.AppendBatchAsync("t", 4, [], CancellationToken.None);
        await _router.TrimAsync("t/resized/x", 4, 7, CancellationToken.None);
        _router.ReadAsync("t", 4, -1, 10, CancellationToken.None);
        var highest = await _router.GetHighestOffsetAsync("t", 4, CancellationToken.None);

        Assert.That(highest, Is.EqualTo(42));
        await _accounts[1].Received(1).AppendBatchAsync("t", 4, Arg.Any<IReadOnlyList<WalEntry>>(), Arg.Any<CancellationToken>());
        await _accounts[1].Received(1).TrimAsync("t/resized/x", 4, 7, Arg.Any<CancellationToken>());
        _accounts[1].Received(1).ReadAsync("t", 4, -1, 10, Arg.Any<CancellationToken>());
        Assert.That(_accounts[0].ReceivedCalls().Concat(_accounts[2].ReceivedCalls()), Is.Empty);
    }

    [Test]
    public async Task Members_with_a_default_body_answer_what_the_provider_answers()
    {
        _accounts[0].IsRemote.Returns(true);
        _accounts[0].MaxAppendBatchEntries.Returns(99);
        _accounts[2].GetTrimWatermarkAsync("t", 2, Arg.Any<CancellationToken>()).Returns(17);

        var watermark = await _router.GetTrimWatermarkAsync("t", 2, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(_router.IsRemote, Is.True);
            Assert.That(_router.MaxAppendBatchEntries, Is.EqualTo(99));
            Assert.That(watermark, Is.EqualTo(17));
        });
    }

    [Test]
    public void A_fault_of_the_provider_arrives_as_it_was_thrown()
    {
        _accounts[0].When(static a => a.TrimAsync("t", 0, 1, Arg.Any<CancellationToken>())).Do(static _ => throw new TimeoutException());

        Assert.That(() => _router.TrimAsync("t", 0, 1, CancellationToken.None), Throws.TypeOf<TimeoutException>());
    }
}
