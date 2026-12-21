using System.Globalization;
using Azure.Data.Tables;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Derives the storage-account identity an <see cref="AzureTableWalStorageProvider"/>
/// reports through <see cref="IStorageAccountIdentity"/> (epic #6907, item
/// #6908): the table service endpoint's authority, followed by
/// <c>/{account}</c> when the account is addressed by path (Azurite or an IP
/// endpoint) rather than by host.
/// <para>
/// Only the endpoint's host, port, and account name are read. A connection
/// string is parsed by the Azure SDK solely to learn its endpoint; the client
/// that parse builds, and the secret it holds, are discarded on return, and no
/// key, signature, query string, or user information reaches the identity.
/// </para>
/// </summary>
internal static class AzureTableStorageAccountIdentity
{
    /// <summary>
    /// Resolves the identity for the authentication mode configured on
    /// <paramref name="options"/>: the pre-built
    /// <see cref="AzureTableWalStorageOptions.ServiceClient"/>, the
    /// <see cref="AzureTableWalStorageOptions.ServiceUri"/>, or the
    /// <see cref="AzureTableWalStorageOptions.ConnectionString"/>, in the
    /// precedence the provider itself applies. Returns <see langword="null"/>
    /// when none is configured or the configured one cannot be parsed; it never
    /// throws, because an unnamed account only costs the provider its account
    /// key, not its ability to run.
    /// </summary>
    /// <param name="options">The provider's options.</param>
    internal static string? Resolve(AzureTableWalStorageOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        try
        {
            if (options.ServiceClient is { } client)
            {
                return Format(client.Uri, client.AccountName);
            }

            if (options.ServiceUri is { } serviceUri)
            {
                return Format(serviceUri, new TableUriBuilder(serviceUri).AccountName);
            }

            if (!string.IsNullOrWhiteSpace(options.ConnectionString))
            {
                var parsed = new TableServiceClient(options.ConnectionString);
                return Format(parsed.Uri, parsed.AccountName);
            }
        }
        catch (Exception)
        {
            // A malformed endpoint or connection string fails the provider at
            // first use with its own diagnostic; naming the account is best
            // effort and must not fail first, or report a partial name.
        }

        return null;
    }

    /// <summary>
    /// Formats an identity from a table service <paramref name="endpoint"/> and
    /// its <paramref name="accountName"/>: the lower-cased host, the port when
    /// it is not the scheme default, and <c>/{account}</c> unless the host
    /// already begins with the account (host-style addressing). Returns
    /// <see langword="null"/> for a missing or relative endpoint.
    /// </summary>
    /// <param name="endpoint">The table service endpoint.</param>
    /// <param name="accountName">The storage account name, when known.</param>
    internal static string? Format(Uri? endpoint, string? accountName)
    {
        if (endpoint is null || !endpoint.IsAbsoluteUri || string.IsNullOrEmpty(endpoint.Host))
        {
            return null;
        }

        var host = endpoint.Host.ToLowerInvariant();
        var authority = endpoint.IsDefaultPort
            ? host
            : host + ":" + endpoint.Port.ToString(CultureInfo.InvariantCulture);
        if (string.IsNullOrEmpty(accountName))
        {
            return authority;
        }

        var account = accountName.ToLowerInvariant();
        var hostStyle = string.Equals(host, account, StringComparison.Ordinal)
            || (host.Length > account.Length
                && host[account.Length] == '.'
                && host.StartsWith(account, StringComparison.Ordinal));
        return hostStyle ? authority : authority + "/" + account;
    }
}
