using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Tests for the storage-account identity the Azure Table WAL provider reports
/// (epic #6907, item #6908): one account yields one identity whichever
/// authentication mode names it, distinct accounts yield distinct identities,
/// and no credential from a connection string reaches the identity.
/// </summary>
[TestFixture]
public sealed class AzureTableStorageAccountIdentityTests
{
    private const string AccountKey = "c2VjcmV0LWFjY291bnQta2V5LXRoYXQtbXVzdC1uZXZlci1sZWFr";

    [Test]
    public void Resolve_names_a_connection_string_account_by_its_host_and_drops_the_key()
    {
        var identity = AzureTableStorageAccountIdentity.Resolve(new AzureTableWalStorageOptions
        {
            ConnectionString = $"DefaultEndpointsProtocol=https;AccountName=AcctA;AccountKey={AccountKey};EndpointSuffix=core.windows.net",
        });

        Assert.That(identity, Is.EqualTo("accta.table.core.windows.net"));
        Assert.That(identity, Does.Not.Contain(AccountKey));
    }

    [Test]
    public void Resolve_agrees_across_authentication_modes_for_one_account()
    {
        var uri = new Uri("https://accta.table.core.windows.net");
        var fromUri = AzureTableStorageAccountIdentity.Resolve(new AzureTableWalStorageOptions
        {
            ServiceUri = uri,
            SharedKeyCredential = new TableSharedKeyCredential("accta", AccountKey),
        });
        var fromClient = AzureTableStorageAccountIdentity.Resolve(new AzureTableWalStorageOptions
        {
            ServiceClient = new TableServiceClient(uri, new TableSharedKeyCredential("accta", AccountKey)),
        });

        Assert.That(fromUri, Is.EqualTo("accta.table.core.windows.net"));
        Assert.That(fromClient, Is.EqualTo(fromUri));
    }

    [Test]
    public void Resolve_qualifies_a_path_style_emulator_endpoint_with_its_account()
    {
        var identity = AzureTableStorageAccountIdentity.Resolve(new AzureTableWalStorageOptions
        {
            ConnectionString = "UseDevelopmentStorage=true",
        });

        Assert.That(identity, Is.EqualTo("127.0.0.1:10002/devstoreaccount1"));
    }

    [Test]
    public void Resolve_returns_null_when_no_endpoint_can_be_named()
    {
        Assert.That(AzureTableStorageAccountIdentity.Resolve(new AzureTableWalStorageOptions()), Is.Null);
        Assert.That(
            AzureTableStorageAccountIdentity.Resolve(new AzureTableWalStorageOptions { ConnectionString = "not a connection string" }),
            Is.Null);
    }

    [TestCase("https://acct.table.core.windows.net", "acct", "acct.table.core.windows.net")]
    [TestCase("https://ACCT.table.core.windows.net:8443", "Acct", "acct.table.core.windows.net:8443")]
    [TestCase("http://azurite:10002/devstoreaccount1", "devstoreaccount1", "azurite:10002/devstoreaccount1")]
    [TestCase("https://acct.table.core.windows.net", null, "acct.table.core.windows.net")]
    public void Format_keeps_the_authority_and_adds_a_path_style_account(string endpoint, string? account, string expected)
    {
        Assert.That(AzureTableStorageAccountIdentity.Format(new Uri(endpoint), account), Is.EqualTo(expected));
    }

    [Test]
    public void Provider_reports_one_identity_per_account()
    {
        var a1 = CreateProvider("AcctA", "TableOne");
        var a2 = CreateProvider("accta", "TableTwo");
        var b = CreateProvider("acctb", "TableOne");

        var identityA1 = ((IStorageAccountIdentity)a1).StorageAccountIdentity;

        Assert.That(identityA1, Is.EqualTo("accta.table.core.windows.net"));
        Assert.That(((IStorageAccountIdentity)a2).StorageAccountIdentity, Is.EqualTo(identityA1));
        Assert.That(((IStorageAccountIdentity)b).StorageAccountIdentity, Is.EqualTo("acctb.table.core.windows.net"));
        Assert.That(StorageTargetKey.TryForAccount(identityA1, out _), Is.True, "the identity is a bare account identity");
    }

    private static AzureTableWalStorageProvider CreateProvider(string account, string table)
    {
        var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        return new AzureTableWalStorageProvider(
            Options.Create(new AzureTableWalStorageOptions
            {
                ConnectionString = $"DefaultEndpointsProtocol=https;AccountName={account};AccountKey={AccountKey};EndpointSuffix=core.windows.net",
                TableName = table,
                Compression = LatticeCompression.None,
            }),
            services.GetRequiredService<Serializer<WalRecord>>());
    }
}
