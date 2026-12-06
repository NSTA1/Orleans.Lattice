using Grpc.Core;
using Orleans.Lattice.Api.Auth;
using Orleans.Lattice.Api.Auth.Grpc;
using Orleans.Lattice.Api.Backup;
using Orleans.Lattice.Api.Backup.Grpc;
using Orleans.Lattice.Api.Data;
using Orleans.Lattice.Api.Data.Grpc;
using Orleans.Lattice.Api.TreeAdmin.Grpc;
using Orleans.Lattice.Auth;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Membership;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

/// <summary>The facade calls the contracts share: idempotent writes, counts, and catalogue lookups.</summary>
public static class ContractCalls
{
    private const int PageSize = 500;

    /// <summary>Creates a group (or renames it) and adds every pinned member; idempotent.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="group">The pinned group.</param>
    public static async Task UpsertGroupAsync(LatticeAuthApiGrpcClient auth, PinnedGroup group)
    {
        await auth.UpsertGroupAsync(new AuthGroup { GroupId = group.GroupId, DisplayName = group.DisplayName });
        var members = (await auth.ListGroupMembersAsync(new AuthGroupRef { GroupId = group.GroupId })).Values;
        foreach (var user in group.Users.Where(user => !members.Contains(user)))
        {
            await auth.AddMemberAsync(new AuthMemberEdge { GroupId = group.GroupId, MemberId = user, MemberKind = MembershipMemberKind.User });
        }

        foreach (var nested in group.Groups.Where(nested => !members.Contains(nested)))
        {
            await auth.AddMemberAsync(new AuthMemberEdge { GroupId = group.GroupId, MemberId = nested, MemberKind = MembershipMemberKind.Group });
        }
    }

    /// <summary>Whether the group exists and holds every pinned member; a read that fails transiently is retried.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="group">The pinned group.</param>
    public static async Task<bool> GroupHoldsAsync(LatticeAuthApiGrpcClient auth, PinnedGroup group)
    {
        if ((await ContractWait.RetryingAsync($"the group {group.GroupId}", () => auth.GetGroupAsync(new AuthGroupRef { GroupId = group.GroupId }))).Group is null)
        {
            return false;
        }

        var members = (await ContractWait.RetryingAsync($"the members of {group.GroupId}", () => auth.ListGroupMembersAsync(new AuthGroupRef { GroupId = group.GroupId }))).Values;
        return group.Users.Concat(group.Groups).All(members.Contains);
    }

    /// <summary>Whether a group exists.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="groupId">The group id.</param>
    public static async Task<bool> GroupExistsAsync(LatticeAuthApiGrpcClient auth, string groupId) =>
        (await auth.GetGroupAsync(new AuthGroupRef { GroupId = groupId })).Group is not null;

    /// <summary>The members of a group, or none when it does not exist.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="groupId">The group id.</param>
    public static async Task<IReadOnlyList<string>> MembersAsync(LatticeAuthApiGrpcClient auth, string groupId) =>
        await GroupExistsAsync(auth, groupId)
            ? (await auth.ListGroupMembersAsync(new AuthGroupRef { GroupId = groupId })).Values
            : [];

    /// <summary>Writes a pinned rule record; idempotent.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="rule">The record.</param>
    public static Task PutRuleAsync(LatticeAuthApiGrpcClient auth, PinnedRule rule) =>
        auth.PutRuleAsync(new AuthPutRule { Rule = rule.ToRule() });

    /// <summary>The stored rule a pinned record names, or <see langword="null"/>.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="rule">The record.</param>
    public static async Task<LatticeAuthorizationRule?> GetRuleAsync(LatticeAuthApiGrpcClient auth, PinnedRule rule) =>
        (await auth.GetRuleAsync(new AuthRuleRef { TreeId = rule.TreeId, RuleId = rule.RuleId })).Rule;

    /// <summary>Whether the stored rule matches the pinned record: subject, scope, operations and effect.</summary>
    /// <param name="auth">The Auth API.</param>
    /// <param name="rule">The record.</param>
    public static async Task<bool> RuleHoldsAsync(LatticeAuthApiGrpcClient auth, PinnedRule rule) =>
        await GetRuleAsync(auth, rule) is { } stored
        && stored.Subject == rule.Subject
        && stored.Scope == LatticeScope.Tree(rule.TreeId)
        && stored.Operations == rule.Operations
        && stored.Effect == LatticeEffect.Allow;

    /// <summary>Every stored rule, across every page; a page that fails transiently (a stalled scan under load) is read again.</summary>
    /// <param name="auth">The Auth API.</param>
    public static async Task<IReadOnlyList<LatticeAuthorizationRule>> AllRulesAsync(LatticeAuthApiGrpcClient auth)
    {
        var rules = new List<LatticeAuthorizationRule>();
        string? token = null;
        do
        {
            var page = await ContractWait.RetryingAsync("a page of rules", () => auth.ListRulesAsync(new AuthPageRequest { PageSize = AuthPageRequest.MaxPageSize, PageToken = token }));
            rules.AddRange(page.Entries);
            token = page.NextPageToken;
        }
        while (token is not null);

        return rules;
    }

    /// <summary>Every stored group, across every page; a page that fails transiently (a stalled scan under load) is read again.</summary>
    /// <param name="auth">The Auth API.</param>
    public static async Task<IReadOnlyList<AuthGroup>> AllGroupsAsync(LatticeAuthApiGrpcClient auth)
    {
        var groups = new List<AuthGroup>();
        string? token = null;
        do
        {
            var page = await ContractWait.RetryingAsync("a page of groups", () => auth.ListGroupsAsync(new AuthPageRequest { PageSize = AuthPageRequest.MaxPageSize, PageToken = token }));
            groups.AddRange(page.Entries);
            token = page.NextPageToken;
        }
        while (token is not null);

        return groups;
    }

    /// <summary>
    /// Seeds the empty tree <paramref name="treeId"/> with <paramref name="entries"/> as one bulk
    /// load, as the Explorer's import seeds a tree. A bulk load stamps its rows from a zero-based
    /// clock, so a contract that seeds this way leaves the rows a journey's import would.
    /// </summary>
    /// <param name="admin">The Tree Admin API.</param>
    /// <param name="treeId">The empty tree.</param>
    /// <param name="entries">The entries; sorted here by key.</param>
    public static async Task BulkLoadAsync(LatticeTreeAdminApiGrpcClient admin, string treeId, IEnumerable<StoryEntry> entries)
    {
        var sorted = entries.OrderBy(entry => entry.Key, StringComparer.Ordinal).ToArray();
        await admin.BulkLoadStreamAsync(treeId, "contract-seed-" + treeId, Stream(sorted));

        static async IAsyncEnumerable<DataEntry> Stream(StoryEntry[] sorted)
        {
            foreach (var entry in sorted)
            {
                yield return new DataEntry { Key = entry.Key, Value = entry.Value };
            }

            await Task.CompletedTask;
        }
    }

    /// <summary>Upserts <paramref name="entries"/> in batches; idempotent.</summary>
    /// <param name="data">The Data API.</param>
    /// <param name="treeId">The tree.</param>
    /// <param name="entries">The entries.</param>
    public static async Task SetManyAsync(LatticeDataApiGrpcClient data, string treeId, IEnumerable<StoryEntry> entries)
    {
        foreach (var batch in entries.Chunk(PageSize))
        {
            await ContractWait.RetryingAsync($"writing {batch.Length} entries to {treeId}", () =>
                data.SetManyAsync(new DataSetManyRequest
                {
                    TreeId = treeId,
                    Upserts = [.. batch.Select(entry => new DataEntry { Key = entry.Key, Value = entry.Value })],
                }));
        }
    }

    /// <summary>Every live entry of <paramref name="treeId"/> in <c>[start, end)</c>.</summary>
    /// <param name="data">The Data API.</param>
    /// <param name="treeId">The tree.</param>
    /// <param name="start">The first key, or <see langword="null"/> for the tree's first.</param>
    /// <param name="end">The key the range stops before, or <see langword="null"/> for the tree's end.</param>
    public static async Task<IReadOnlyList<DataEntry>> RangeAsync(LatticeDataApiGrpcClient data, string treeId, string? start = null, string? end = null)
    {
        var entries = new List<DataEntry>();
        string? token = null;
        do
        {
            var page = await data.ReadRangeAsync(new DataRangeRequest
            {
                TreeId = treeId,
                StartInclusive = start,
                EndExclusive = end,
                PageSize = PageSize,
                ContinuationToken = token,
            });
            entries.AddRange(page.Entries);
            token = page.ContinuationToken;
        }
        while (token is not null);

        return entries;
    }

    /// <summary>How many live keys share <paramref name="prefix"/>.</summary>
    /// <param name="data">The Data API.</param>
    /// <param name="treeId">The tree.</param>
    /// <param name="prefix">The prefix.</param>
    public static async Task<int> CountPrefixAsync(LatticeDataApiGrpcClient data, string treeId, string prefix) =>
        (await RangeAsync(data, treeId, prefix, PrefixEnd(prefix))).Count;

    /// <summary>The value of a key, or <see langword="null"/> when it has none.</summary>
    /// <param name="data">The Data API.</param>
    /// <param name="treeId">The tree.</param>
    /// <param name="key">The key.</param>
    public static async Task<byte[]?> GetAsync(LatticeDataApiGrpcClient data, string treeId, string key)
    {
        var read = await data.GetAsync(new DataGetRequest { TreeId = treeId, Key = key });
        return read.Found ? read.Value : null;
    }

    /// <summary>The key just past every key starting with <paramref name="prefix"/>.</summary>
    /// <param name="prefix">A non-empty prefix.</param>
    public static string PrefixEnd(string prefix) => prefix[..^1] + (char)(prefix[^1] + 1);

    /// <summary>Whether a tree is live: registered and not soft-deleted.</summary>
    /// <param name="admin">The TreeAdmin API.</param>
    /// <param name="treeId">The tree.</param>
    public static async Task<bool> TreeIsLiveAsync(LatticeTreeAdminApiGrpcClient admin, string treeId)
    {
        if (!(await admin.CheckTreeExistsAsync(treeId)).Exists)
        {
            return false;
        }

        return !(await admin.GetTreeDeletionStatusAsync(treeId)).IsDeleted;
    }

    /// <summary>Whether a tree is gone for good: never registered, or purged.</summary>
    /// <param name="admin">The TreeAdmin API.</param>
    /// <param name="treeId">The tree.</param>
    public static async Task<bool> TreeIsPurgedAsync(LatticeTreeAdminApiGrpcClient admin, string treeId)
    {
        if (!(await admin.CheckTreeExistsAsync(treeId)).Exists)
        {
            return true;
        }

        return (await admin.GetTreeDeletionStatusAsync(treeId)).PurgeComplete;
    }

    /// <summary>Soft-deletes a tree, then purges it and waits for the purge; idempotent.</summary>
    /// <param name="admin">The TreeAdmin API.</param>
    /// <param name="treeId">The tree.</param>
    public static async Task DeleteAndPurgeAsync(LatticeTreeAdminApiGrpcClient admin, string treeId)
    {
        await BeginDeleteAndPurgeAsync(admin, treeId);
        await WaitForPurgeAsync(admin, treeId);
    }

    /// <summary>Soft-deletes a tree and starts its purge, without waiting for it; idempotent.</summary>
    /// <param name="admin">The TreeAdmin API.</param>
    /// <param name="treeId">The tree.</param>
    public static async Task BeginDeleteAndPurgeAsync(LatticeTreeAdminApiGrpcClient admin, string treeId)
    {
        if (await TreeIsPurgedAsync(admin, treeId))
        {
            return;
        }

        if (!(await admin.GetTreeDeletionStatusAsync(treeId)).IsDeleted)
        {
            await admin.DeleteTreeAsync(treeId);
        }

        await admin.PurgeTreeAsync(treeId, confirm: true);
    }

    /// <summary>How long a purge may go without purging another shard.</summary>
    public static readonly TimeSpan PurgeStall = TimeSpan.FromMinutes(3);

    /// <summary>The absolute deadline for one purge, however steadily it advances.</summary>
    public static readonly TimeSpan PurgeCeiling = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Waits for a started purge to complete. A purge walks the tree's shards one after another,
    /// so its length scales with the shard count: the wait fails only when the walk stops
    /// purging shards for <see cref="PurgeStall"/>, or runs past <see cref="PurgeCeiling"/>, and
    /// reports the walk's trajectory (#5724).
    /// </summary>
    /// <param name="admin">The TreeAdmin API.</param>
    /// <param name="treeId">The tree.</param>
    public static async Task WaitForPurgeAsync(LatticeTreeAdminApiGrpcClient admin, string treeId)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var purged = -1;
        var trajectory = new List<string>();
        await ContractWait.UntilAdvancingAsync(
            $"the purge of {treeId}",
            async () =>
            {
                if (!(await admin.CheckTreeExistsAsync(treeId)).Exists)
                {
                    return true;
                }

                var status = await admin.GetTreeDeletionStatusAsync(treeId);
                if (status.PurgedShardCount != purged)
                {
                    purged = status.PurgedShardCount;
                    trajectory.Add($"{status.PurgedShardCount}/{status.PurgeShardCount} at {clock.Elapsed.TotalSeconds:0} s");
                }

                return status.PurgeComplete;
            },
            () => purged,
            PurgeStall,
            PurgeCeiling,
            () => trajectory.Count == 0 ? "no status read" : string.Join(", ", trajectory));
    }

    /// <summary>Every catalogued backup of <paramref name="treeId"/> (or of every tree), newest first.</summary>
    /// <param name="backup">The Backup API.</param>
    /// <param name="treeId">The tree, or <see langword="null"/> for every tree.</param>
    /// <param name="cancellationToken">Cuts the read.</param>
    public static async Task<IReadOnlyList<BackupManifest>> BackupsAsync(LatticeBackupApiGrpcClient backup, string? treeId = null, CancellationToken cancellationToken = default)
    {
        var manifests = new List<BackupManifest>();
        string? token = null;
        do
        {
            var page = await backup.ListBackupsAsync(new BackupCatalogRequest
            {
                PageSize = 200,
                PageToken = token,
                TreeId = treeId,
                OrderByCreatedDescending = true,
            }, cancellationToken);
            manifests.AddRange(page.Entries);
            token = page.NextPageToken;
        }
        while (token is not null);

        return manifests;
    }

    /// <summary>The newest catalogued backup named <paramref name="name"/>, or <see langword="null"/>.</summary>
    /// <param name="backup">The Backup API.</param>
    /// <param name="name">The backup's name.</param>
    /// <param name="treeId">Its tree, or <see langword="null"/> for any.</param>
    public static async Task<BackupManifest?> FindBackupAsync(LatticeBackupApiGrpcClient backup, string name, string? treeId = null) =>
        (await BackupsAsync(backup, treeId)).FirstOrDefault(manifest => manifest.Name == name);

    /// <summary>
    /// Captures a backup and returns the id it recorded, honouring the two retry contracts the
    /// product documents for a capture. A start refused with the control API's transient
    /// <c>Unavailable</c> "retry" is retried under one caller-chosen operation id, so a retry
    /// either starts the capture or returns the one an earlier attempt already started, never a
    /// second. A capture that ends <c>Failed</c> on a <see cref="ScanPageStalledException"/> is
    /// started again, at most <see cref="StalledCaptureAttempts"/> times in all: that exception
    /// documents that the page fill was abandoned so the operation can be retried, while the
    /// capture service treats it as terminal (#6352). A capture that ends <c>Failed</c> because a
    /// capture call timed out - the close releasing its pin (#6356), a page read (#6357), or a
    /// topology range-digest read (#6359) - may
    /// already have published its manifest, so that manifest is returned when the catalogue holds
    /// it, and the capture is started again when it does not. Any other failure surfaces on the
    /// first attempt.
    /// </summary>
    /// <param name="backup">The Backup API.</param>
    /// <param name="request">The capture.</param>
    /// <param name="what">The capture, for messages.</param>
    /// <returns>The captured backup's id.</returns>
    public static Task<string> CaptureBackupAsync(LatticeBackupApiGrpcClient backup, LatticeBackupCaptureRequest request, string what) =>
        CaptureWithRetriesAsync(
            operationId => backup.StartBackupAsync(request, operationId),
            handle => CapturedBackupIdAsync(backup, handle, what),
            async startedAt => (await BackupsAsync(backup, request.Scope.TreeId))
                .FirstOrDefault(manifest => manifest.Name == request.Name && manifest.CreatedAtUtc >= startedAt)?.Id,
            what);

    /// <summary>
    /// Captures an incremental backup and returns the id it recorded, under the same retry
    /// contracts as <see cref="CaptureBackupAsync"/>.
    /// </summary>
    /// <param name="backup">The Backup API.</param>
    /// <param name="request">The incremental capture.</param>
    /// <param name="what">The capture, for messages.</param>
    /// <returns>The captured backup's id.</returns>
    public static Task<string> CaptureIncrementalBackupAsync(LatticeBackupApiGrpcClient backup, LatticeBackupIncrementalCaptureRequest request, string what) =>
        CaptureWithRetriesAsync(
            operationId => backup.StartIncrementalBackupAsync(request, operationId),
            handle => CapturedBackupIdAsync(backup, handle, what),
            async startedAt => (await BackupsAsync(backup, request.Scope.TreeId))
                .FirstOrDefault(manifest => manifest.Name == request.Name && manifest.CreatedAtUtc >= startedAt)?.Id,
            what);

    /// <summary>
    /// Captures a backup set under the same retry contracts as <see cref="CaptureBackupAsync"/>.
    /// A set counts as published once the catalogue lists a member for every scope it captured.
    /// </summary>
    /// <param name="backup">The Backup API.</param>
    /// <param name="request">The set capture.</param>
    /// <param name="what">The capture, for messages.</param>
    /// <returns>The capture's operation id.</returns>
    public static Task<string> CaptureBackupSetAsync(LatticeBackupApiGrpcClient backup, LatticeBackupSetCaptureRequest request, string what) =>
        CaptureWithRetriesAsync(
            operationId => backup.StartBackupSetAsync(request, operationId),
            async handle =>
            {
                await ContractWait.SucceededAsync(what, () => backup.GetBackupOperationStatusAsync(handle), TimeSpan.FromMinutes(5));
                return handle;
            },
            async startedAt => (await BackupsAsync(backup))
                .Count(manifest => manifest.SetName == request.Name && manifest.CreatedAtUtc >= startedAt) >= request.Scopes.Count
                    ? request.Name
                    : null,
            what);

    /// <summary>
    /// Starts a capture under one caller-chosen operation id per attempt and retries the
    /// failures <see cref="CaptureBackupAsync"/> documents.
    /// </summary>
    /// <param name="start">Starts the capture under the given operation id.</param>
    /// <param name="finish">Waits for the started operation and returns its result.</param>
    /// <param name="published">The result of a capture published since the given instant, or <see langword="null"/>.</param>
    /// <param name="what">The capture, for messages.</param>
    private static async Task<string> CaptureWithRetriesAsync(
        Func<string, Task<Orleans.Lattice.Api.Operations.LatticeOperationHandle>> start,
        Func<string, Task<string>> finish,
        Func<DateTimeOffset, Task<string?>> published,
        string what)
    {
        for (var attempt = 1; ; attempt++)
        {
            var operationId = $"contract-capture-{Guid.NewGuid():N}";
            var startedAt = DateTimeOffset.UtcNow.AddMinutes(-1);
            var handle = await ContractWait.RetryingAsync($"the start of {what}", () => start(operationId), TimeSpan.FromMinutes(5));
            try
            {
                return await finish(handle.OperationId);
            }
            catch (InvalidOperationException ex) when (attempt < StalledCaptureAttempts && ex.Message.Contains(nameof(ScanPageStalledException), StringComparison.Ordinal))
            {
                TestContext.Progress.WriteLine($"{what} attempt {attempt} abandoned a stalled page fill; capturing again: {ex.Message}");
            }
            catch (InvalidOperationException ex) when (attempt < StalledCaptureAttempts && IsCursorCallTimeout(ex))
            {
                if (await published(startedAt) is { } result)
                {
                    TestContext.Progress.WriteLine($"{what} attempt {attempt} published {result} before a capture call timed out (#6356).");
                    return result;
                }

                TestContext.Progress.WriteLine($"{what} attempt {attempt} timed out on a capture call before publishing (#6356, #6357, #6359, #6374, #6446); capturing again: {ex.Message}");
            }
            catch (InvalidOperationException ex) when (attempt < StalledCaptureAttempts && ex.Message.Contains(RunnerLeaseExpired, StringComparison.Ordinal))
            {
                // The lease fails the record while the runner may still be capturing, so
                // wait out the abandoned attempt's publish before starting another.
                if (await PublishedAfterLeaseLossAsync(published, startedAt) is { } result)
                {
                    TestContext.Progress.WriteLine($"{what} attempt {attempt} published {result} after its operation lease expired (#6369).");
                    return result;
                }

                TestContext.Progress.WriteLine($"{what} attempt {attempt} lost its operation lease before publishing (#6369); capturing again: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Whether a failed capture's message is a capture-call response timeout: the pin-release close
    /// (#6356), a page read while capturing (#6357), a topology range-digest read (#6359), or the
    /// pre-pin size-gate count (#6374), or the snapshot cursor open (#6446).
    /// </summary>
    /// <param name="exception">The failure <see cref="ContractWait.SucceededAsync"/> raised.</param>
    private static bool IsCursorCallTimeout(InvalidOperationException exception) =>
        exception.Message.Contains("did not arrive on time", StringComparison.Ordinal)
        && (exception.Message.Contains(nameof(ILattice.CloseCursorAsync), StringComparison.Ordinal)
            || exception.Message.Contains($".{nameof(ILattice.CountAsync)}(", StringComparison.Ordinal)
            || exception.Message.Contains("NextRawEntriesAsync", StringComparison.Ordinal)
            || exception.Message.Contains(nameof(ILattice.GetLeafProjectionDigestForRangeAsync), StringComparison.Ordinal)
            || exception.Message.Contains(nameof(ILattice.OpenSnapshotEntryCursorAsync), StringComparison.Ordinal));

    /// <summary>The failure reason of an operation whose tracking lease expired (#6369).</summary>
    private const string RunnerLeaseExpired = "runner stopped reporting for longer than";

    /// <summary>
    /// Polls for a publish by a capture whose lease expired while its runner kept
    /// working, for as long as one capture can run, and returns <see langword="null"/>
    /// when none appears.
    /// </summary>
    /// <param name="published">The result of a capture published since the given instant, or <see langword="null"/>.</param>
    /// <param name="startedAt">When the attempt started.</param>
    private static async Task<string?> PublishedAfterLeaseLossAsync(Func<DateTimeOffset, Task<string?>> published, DateTimeOffset startedAt)
    {
        var deadline = DateTimeOffset.UtcNow + TimeSpan.FromMinutes(2);
        while (true)
        {
            if (await published(startedAt) is { } result)
            {
                return result;
            }

            if (DateTimeOffset.UtcNow >= deadline)
            {
                return null;
            }

            await Task.Delay(TimeSpan.FromSeconds(5));
        }
    }

    /// <summary>How many times <see cref="CaptureBackupAsync"/> starts a capture whose page fill stalls.</summary>
    private const int StalledCaptureAttempts = 3;

    /// <summary>The backup a finished capture recorded.</summary>
    /// <param name="backup">The Backup API.</param>
    /// <param name="handle">The capture's operation id.</param>
    /// <param name="what">The capture, for messages.</param>
    public static async Task<string> CapturedBackupIdAsync(LatticeBackupApiGrpcClient backup, string handle, string what)
    {
        var status = await ContractWait.SucceededAsync(what, () => backup.GetBackupOperationStatusAsync(handle), TimeSpan.FromMinutes(5));
        return status.Result.TryGetValue(BackupOperationResultKeys.BackupId, out var id) && !string.IsNullOrEmpty(id)
            ? id
            : throw new InvalidOperationException($"{what} succeeded but recorded no backup id.");
    }

    /// <summary>Whether <paramref name="exception"/> says the target does not exist.</summary>
    /// <param name="exception">The failure.</param>
    public static bool IsNotFound(RpcException exception) => exception.StatusCode == StatusCode.NotFound;
}
