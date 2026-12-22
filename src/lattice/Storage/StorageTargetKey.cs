namespace Orleans.Lattice;

/// <summary>
/// The identity of one storage target - one storage account - that estate
/// load shedding scopes its pressure observations and deferral decisions to
/// (epic #6907, item #6908).
/// <para>
/// A target is the storage <b>account</b> when the provider can name it (see
/// <see cref="IStorageAccountIdentity"/>), so two WAL partitions, or two
/// catalog keys, backed by the same account share one key. A provider that
/// cannot name its account gets a stable per-provider key instead: the WAL
/// catalog key for a WAL provider, the grain-storage name for a grain-state
/// provider. The two fallback forms carry distinct prefixes, so a WAL catalog
/// key and a grain-storage name that happen to be spelt the same never
/// collide.
/// </para>
/// <para>
/// <see cref="Value"/> is the canonical form - <c>account:{identity}</c>,
/// <c>wal:{catalogKey}</c> or <c>grain-storage:{name}</c> - and is safe to log
/// and to use as a metric tag value: an account identity is an endpoint
/// authority and account name only, and <see cref="TryForAccount"/> refuses
/// anything carrying connection-string or credential syntax. Equality and
/// hashing are ordinal over <see cref="Value"/>, and the key is a single
/// reference wide, so a lookup keyed by it allocates nothing and a write of it
/// is atomic.
/// </para>
/// </summary>
internal readonly struct StorageTargetKey : IEquatable<StorageTargetKey>
{
    /// <summary>The prefix of a key that names a storage account.</summary>
    internal const string AccountPrefix = "account:";

    /// <summary>The prefix of the fallback key of a WAL provider, followed by its catalog key.</summary>
    internal const string WalProviderPrefix = "wal:";

    /// <summary>The prefix of the fallback key of a grain-state provider, followed by its registration name.</summary>
    internal const string GrainStoragePrefix = "grain-storage:";

    private readonly string? _value;

    private StorageTargetKey(string value) => _value = value;

    /// <summary>
    /// The canonical form of the key, or <see langword="null"/> for the
    /// default (empty) key. Safe to log and to use as a metric tag value.
    /// </summary>
    public string? Value => _value;

    /// <summary>Whether this is the default key, which names no target.</summary>
    public bool IsEmpty => _value is null;

    /// <summary>
    /// Whether the key names a storage account, as opposed to a per-provider
    /// fallback.
    /// </summary>
    public bool IsAccount => _value is not null && _value.StartsWith(AccountPrefix, StringComparison.Ordinal);

    /// <summary>
    /// Creates the key of a storage account from a provider-reported identity
    /// (see <see cref="IStorageAccountIdentity.StorageAccountIdentity"/>). The
    /// identity is lower-cased, since hosts and account names compare
    /// case-insensitively.
    /// </summary>
    /// <param name="identity">The account identity: an endpoint authority, optionally followed by <c>/{account}</c>.</param>
    /// <param name="key">The account key when the method returns <see langword="true"/>.</param>
    /// <returns>
    /// <see langword="false"/> when <paramref name="identity"/> is empty or
    /// carries a character that can only belong to a credential, query, or
    /// connection string (<c>;</c>, <c>=</c>, <c>?</c>, <c>&amp;</c>, <c>#</c>,
    /// <c>@</c>, or whitespace). A refused identity is never echoed anywhere;
    /// the caller falls back to a per-provider key.
    /// </returns>
    public static bool TryForAccount(string? identity, out StorageTargetKey key)
    {
        if (string.IsNullOrEmpty(identity) || !IsBareIdentity(identity))
        {
            key = default;
            return false;
        }

        key = new StorageTargetKey(AccountPrefix + identity.ToLowerInvariant());
        return true;
    }

    /// <summary>
    /// Creates the stable fallback key of a WAL provider that cannot name its
    /// account, from the catalog key it is registered under.
    /// </summary>
    /// <param name="providerKey">The <see cref="IWalStorageProviderCatalog"/> key.</param>
    public static StorageTargetKey ForWalProvider(string providerKey)
    {
        ArgumentException.ThrowIfNullOrEmpty(providerKey);
        return new StorageTargetKey(WalProviderPrefix + providerKey);
    }

    /// <summary>
    /// Creates the stable fallback key of a grain-state provider that cannot
    /// name its account, from the name it is registered under.
    /// </summary>
    /// <param name="providerName">The grain-storage registration name, for example <see cref="LatticeOptions.StorageProviderName"/>.</param>
    public static StorageTargetKey ForGrainStorage(string providerName)
    {
        ArgumentException.ThrowIfNullOrEmpty(providerName);
        return new StorageTargetKey(GrainStoragePrefix + providerName);
    }

    /// <inheritdoc />
    public bool Equals(StorageTargetKey other) => string.Equals(_value, other._value, StringComparison.Ordinal);

    /// <inheritdoc />
    public override bool Equals(object? obj) => obj is StorageTargetKey other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() => _value is null ? 0 : StringComparer.Ordinal.GetHashCode(_value);

    /// <summary>Returns <see cref="Value"/>, or an empty string for the default key.</summary>
    public override string ToString() => _value ?? string.Empty;

    /// <summary>Compares two keys for ordinal equality.</summary>
    public static bool operator ==(StorageTargetKey left, StorageTargetKey right) => left.Equals(right);

    /// <summary>Compares two keys for ordinal inequality.</summary>
    public static bool operator !=(StorageTargetKey left, StorageTargetKey right) => !left.Equals(right);

    private static bool IsBareIdentity(string identity)
    {
        foreach (var c in identity)
        {
            if (c is ';' or '=' or '?' or '&' or '#' or '@' || char.IsWhiteSpace(c) || char.IsControl(c))
            {
                return false;
            }
        }

        return true;
    }
}
