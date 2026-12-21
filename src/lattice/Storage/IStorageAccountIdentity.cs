namespace Orleans.Lattice;

/// <summary>
/// Implemented by a storage provider - a WAL provider or a grain-state
/// provider - that can name the storage account it reads and writes, so
/// <see cref="StorageTargetResolver"/> can scope estate load shedding to that
/// account rather than to the provider registration (epic #6907, item #6908).
/// A provider that does not implement it, or reports <see langword="null"/>,
/// is keyed by its registration instead.
/// <para>
/// A decorator around a provider must forward this interface, or it hides the
/// account and the decorated provider falls back to a per-provider key.
/// </para>
/// </summary>
internal interface IStorageAccountIdentity
{
    /// <summary>
    /// The identity of the storage account: the endpoint authority (host, and
    /// port when it is not the scheme default), followed by <c>/{account}</c>
    /// when the account is addressed by path rather than by host (an emulator
    /// or IP endpoint) - for example <c>myaccount.table.core.windows.net</c> or
    /// <c>127.0.0.1:10002/devstoreaccount1</c>. <see langword="null"/> when the
    /// provider cannot name it.
    /// <para>
    /// It is logged and used as a metric tag value, so it must never carry a
    /// credential, connection string, query string, or user information; see
    /// <see cref="StorageTargetKey.TryForAccount"/>, which refuses one that does.
    /// Reading it must not perform I/O or throw.
    /// </para>
    /// </summary>
    string? StorageAccountIdentity { get; }
}
