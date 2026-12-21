namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// Tests for <see cref="StorageTargetKey"/>: account keys compare by account
/// regardless of case, the two per-provider fallbacks never collide, and an
/// identity carrying credential or connection-string syntax is refused.
/// </summary>
[TestFixture]
public sealed class StorageTargetKeyTests
{
    [Test]
    public void TryForAccount_lower_cases_so_one_account_is_one_key()
    {
        Assert.That(StorageTargetKey.TryForAccount("Acct.Table.Core.Windows.Net", out var upper), Is.True);
        Assert.That(StorageTargetKey.TryForAccount("acct.table.core.windows.net", out var lower), Is.True);

        Assert.That(upper, Is.EqualTo(lower));
        Assert.That(upper == lower, Is.True);
        Assert.That(upper.GetHashCode(), Is.EqualTo(lower.GetHashCode()));
        Assert.That(upper.Value, Is.EqualTo("account:acct.table.core.windows.net"));
        Assert.That(upper.IsAccount, Is.True);
    }

    [TestCase("AccountName=acct;AccountKey=c2VjcmV0")]
    [TestCase("acct.table.core.windows.net?sv=2024&sig=c2VjcmV0")]
    [TestCase("user:c2VjcmV0@acct.table.core.windows.net")]
    [TestCase("acct.table.core.windows.net#frag")]
    [TestCase("acct table")]
    [TestCase("")]
    [TestCase(null)]
    public void TryForAccount_refuses_anything_but_a_bare_identity(string? identity)
    {
        Assert.That(StorageTargetKey.TryForAccount(identity, out var key), Is.False);
        Assert.That(key.IsEmpty, Is.True);
    }

    [Test]
    public void Fallback_keys_for_a_wal_provider_and_a_grain_storage_of_one_name_differ()
    {
        var wal = StorageTargetKey.ForWalProvider("lattice");
        var grain = StorageTargetKey.ForGrainStorage("lattice");

        Assert.That(wal, Is.Not.EqualTo(grain));
        Assert.That(wal != grain, Is.True);
        Assert.That(wal.Value, Is.EqualTo("wal:lattice"));
        Assert.That(grain.Value, Is.EqualTo("grain-storage:lattice"));
        Assert.That(wal.IsAccount || grain.IsAccount, Is.False);
        Assert.That(wal, Is.EqualTo(StorageTargetKey.ForWalProvider("lattice")), "a fallback key is stable");
    }

    [Test]
    public void Default_key_names_no_target()
    {
        var key = default(StorageTargetKey);

        Assert.That(key.IsEmpty, Is.True);
        Assert.That(key.IsAccount, Is.False);
        Assert.That(key.Value, Is.Null);
        Assert.That(key.ToString(), Is.Empty);
        Assert.That(key.GetHashCode(), Is.Zero);
        Assert.That(key, Is.Not.EqualTo(StorageTargetKey.ForWalProvider("default")));
    }

    [Test]
    public void Fallback_factories_reject_a_missing_name()
    {
        Assert.That(() => StorageTargetKey.ForWalProvider(null!), Throws.ArgumentNullException);
        Assert.That(() => StorageTargetKey.ForWalProvider(string.Empty), Throws.ArgumentException);
        Assert.That(() => StorageTargetKey.ForGrainStorage(null!), Throws.ArgumentNullException);
        Assert.That(() => StorageTargetKey.ForGrainStorage(string.Empty), Throws.ArgumentException);
    }
}
