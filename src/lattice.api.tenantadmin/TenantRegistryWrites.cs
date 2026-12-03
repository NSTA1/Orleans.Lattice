using Orleans.Lattice.Tenancy;

namespace Orleans.Lattice.Api.TenantAdmin;

/// <summary>
/// Facade-side tenant-registry writes that report a tenant deleted between the
/// facade's read and its write as the public <see cref="TenantNotFoundException"/>
/// (#6241). The registry refuses that update with
/// <see cref="TenantRecordNotFoundException"/>, a <c>lattice.tenancy</c> type no
/// transport binding references, so left untranslated it surfaced as an
/// unmapped fault (gRPC <c>Internal</c>) rather than the not-found the same
/// request reports when the deletion lands before the read.
/// </summary>
internal static class TenantRegistryWrites
{
    /// <summary>
    /// Merges <paramref name="record"/> into its existing stored record, as
    /// <see cref="ITenantRegistry.PutAsync"/> does.
    /// </summary>
    /// <param name="registry">The tenant registry.</param>
    /// <param name="record">The updated record.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>The committed record.</returns>
    /// <exception cref="TenantNotFoundException">The tenant's record is no longer stored.</exception>
    internal static Task<TenantRecord> PutExistingAsync(
        this ITenantRegistry registry,
        TenantRecord record,
        CancellationToken cancellationToken)
        => RequireExistingAsync(() => registry.PutAsync(record, cancellationToken));

    /// <summary>
    /// Runs a registry update and rethrows a missing-record refusal as
    /// <see cref="TenantNotFoundException"/>.
    /// </summary>
    /// <typeparam name="T">The write's result.</typeparam>
    /// <param name="write">Starts the registry update. Invoked inside the translation, so a synchronous refusal is translated too.</param>
    /// <returns>The write's result.</returns>
    /// <exception cref="TenantNotFoundException">The tenant's record is no longer stored.</exception>
    internal static async Task<T> RequireExistingAsync<T>(Func<Task<T>> write)
    {
        try
        {
            return await write().ConfigureAwait(false);
        }
        catch (TenantRecordNotFoundException ex)
        {
            throw new TenantNotFoundException(ex.Tenant.Value, ex.Message);
        }
    }
}
