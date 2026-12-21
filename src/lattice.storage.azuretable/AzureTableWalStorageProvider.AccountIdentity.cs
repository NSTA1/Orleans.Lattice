namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Storage-account identity (epic #6907, item #6908): names the account this
/// provider writes, so estate load shedding scopes its pressure to that
/// account. Implemented explicitly, so it adds nothing to the public surface.
/// </summary>
public sealed partial class AzureTableWalStorageProvider : IStorageAccountIdentity
{
    private string? _accountIdentity;
    private int _accountIdentityResolved;

    /// <summary>
    /// The account this provider writes, derived once from its authentication
    /// mode by <see cref="AzureTableStorageAccountIdentity.Resolve"/> and cached,
    /// matching the options' read-once contract. Performs no I/O, never throws,
    /// and never carries a credential.
    /// </summary>
    string? IStorageAccountIdentity.StorageAccountIdentity
    {
        get
        {
            if (Volatile.Read(ref _accountIdentityResolved) == 1)
            {
                return _accountIdentity;
            }

            var identity = AzureTableStorageAccountIdentity.Resolve(_options);
            _accountIdentity = identity;
            Volatile.Write(ref _accountIdentityResolved, 1);
            return identity;
        }
    }
}
