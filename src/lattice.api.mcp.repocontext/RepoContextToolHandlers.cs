using System.ComponentModel;
using System.IO;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// The adapter behind the repository-context tool module. It exposes the
/// read-only repository-context probes, recall and search tools, structural graph
/// navigation, context bundles, usage statistics, drift reports, and claim status;
/// and, when the tool group contributes them, the mutating onboarding, memory
/// capture, memory maintenance, destructive repository, and claim-management tools.
/// </summary>
/// <remarks>
/// Handlers resolve collaborators from the request service provider and add no
/// authorization path of their own - advertisement and invocation both inherit the
/// fail-closed gate from the MCP discovery core.
/// </remarks>
internal static class RepoContextToolHandlers
{
    /// <summary>Reports host health, or passive repository readiness when an id is supplied.</summary>
    /// <param name="context">The authorized MCP request context.</param>
    /// <param name="repoId">The optional repository identity; omitted preserves the host-only response.</param>
    /// <returns>The health payload for the requested scope.</returns>
    public static async Task<RepoContextHealthResult> HealthAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("Optional repository id. When supplied, report passive per-repository readiness and component evidence instead of process-wide readiness. No embedding, search, or recovery probe is executed.")]
        string? repoId = null)
    {
        if (repoId is null)
        {
            return Health(context);
        }

        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter must be a non-empty identifier when supplied.");
        }

        repoId = repoId.Trim();
        RepoIndexProgress? ingest = null;
        string? ingestReason = null;
        try
        {
            ingest = await IndexStatusAsync(context, repoId).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            context.Services!.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(RepoContextToolHandlers))
                .LogWarning(ex, "Could not read ingest metadata for repository readiness of {RepoId}.", repoId);
            ingestReason = "ingest_metadata_unavailable:" + ex.GetType().Name;
        }
        // One freshness policy with repocontext_list_repos (issue #6871): the same served
        // value, and the same single-flight background refresh when it is pending. The
        // refresh is started only for a repository with indexing state, so an arbitrary
        // id supplied here never allocates a memo or a membership scan.
        var coverage = context.Services!.GetRequiredService<RepoContextVectorWriter>()
            .ServeEmbeddedCount(repoId, refreshIfPending: ingest is { Status: not RepoIndexStatus.None });
        var sourceIndexing = context.Services!.GetService<RepoContextIndexingOptions>()?.SourceIndexing ?? true;
        var repository = ResolveSearchService(context).DescribeReadiness(repoId, ingest, ingestReason, coverage, sourceIndexing);
        return new RepoContextHealthResult
        {
            Available = true,
            Group = LatticeApiMcpGroupCapabilityMap.DisplayName(LatticeApiMcpGroup.RepoContext),
            Status = repository.Reason ?? "Semantic retrieval is serving for this repository.",
            RetrievalReady = repository.Verdict != RepoContextRetrievalReadinessPhase.NothingRegistered
                && RepoContextRetrievalReadinessState.IsReadyPhase(repository.Verdict),
            RetrievalPhase = RepoContextRetrievalReadinessState.PhaseTag(repository.Verdict),
            Repository = repository,
        };
    }

    /// <summary>
    /// Reports that the repository-context surface is reachable and the caller is
    /// authorized, together with whether retrieval can actually serve.
    /// <para>
    /// <b>It is not a constant.</b> This handler previously returned a shared
    /// immutable instance, which made it structurally incapable of reporting a
    /// degraded host: reachability was the only fact it carried, so a plane that
    /// could not serve semantic retrieval still read green at the probe an agent is
    /// instructed to call first. It now folds in the same
    /// <see cref="RepoContextRetrievalReadinessState"/> that the <c>/health/ready</c>
    /// endpoint reads, so the MCP probe and the HTTP probe answer from one signal.
    /// </para>
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the shared retrieval readiness state.</param>
    /// <returns>The health result for this host's current readiness.</returns>
    public static RepoContextHealthResult Health(RequestContext<CallToolRequestParams> context)
    {
        var readiness = ResolveReadinessState(context);

        // Read the phase exactly once. It is time-dependent (the fault hold-down is
        // evaluated on each read), so sampling it again for readiness could straddle
        // the hold-down boundary and report the self-contradictory pair
        // "ready = true, phase = building".
        var phase = readiness.Phase;
        var ready = RepoContextRetrievalReadinessState.IsReadyPhase(phase);

        return new RepoContextHealthResult
        {
            Available = true,
            Group = LatticeApiMcpGroupCapabilityMap.DisplayName(LatticeApiMcpGroup.RepoContext),
            Status = HealthStatusLine(phase),
            RetrievalReady = ready,
            RetrievalPhase = RepoContextRetrievalReadinessState.PhaseTag(phase),
        };
    }

    /// <summary>
    /// The human-readable status line for a readiness phase. Every arm names the
    /// phase's consequence for the caller rather than only its label, because the
    /// prose is what a reader acts on.
    /// </summary>
    /// <param name="phase">The observed readiness phase.</param>
    /// <returns>A status line describing what this host can currently serve.</returns>
    private static string HealthStatusLine(RepoContextRetrievalReadinessPhase phase) => phase switch
    {
        RepoContextRetrievalReadinessPhase.Serving =>
            "The Orleans.Lattice repository-context MCP surface is registered and reachable, "
            + "and semantic retrieval is serving.",
        RepoContextRetrievalReadinessPhase.KeywordOnly =>
            "The Orleans.Lattice repository-context MCP surface is registered and reachable. "
            + "No embedding provider is bound, so keyword retrieval is the intended steady state "
            + "and this host is ready.",
        RepoContextRetrievalReadinessPhase.NothingRegistered =>
            "The Orleans.Lattice repository-context MCP surface is registered and reachable. "
            + "No repository is onboarded yet, so there is nothing to retrieve from.",
        RepoContextRetrievalReadinessPhase.Building =>
            "The Orleans.Lattice repository-context MCP surface is registered and reachable, "
            + "but semantic retrieval is NOT serving: searches are answered by degraded keyword "
            + "recall. Treat retrieval results as incomplete until this clears.",
        RepoContextRetrievalReadinessPhase.SaturatedUnavailable =>
            "The Orleans.Lattice repository-context MCP surface is registered and reachable, "
            + "but semantic retrieval is NOT serving and is NOT expected to start at the present "
            + "capacity: an admission gate has refused the vector plane's open past its declared "
            + "bound. Searches are answered by degraded keyword recall. The open keeps retrying "
            + "and this clears by itself once admission recovers, so the remedy is capacity rather "
            + "than a restart.",
        _ => throw new ArgumentOutOfRangeException(
            nameof(phase), phase, "No status line is declared for this readiness phase."),
    };

    /// <summary>
    /// Reports an aggregate roll-up of the repository-context surface's usage over a bounded
    /// recent window, counted over the answered <c>repocontext_context</c> bundles: how many were
    /// answered, the estimated response tokens they spent, the
    /// whole-file read tokens they conservatively replaced, and the net tokens saved. Read-only
    /// and behind the fail-closed authorization gate; it returns only summed token figures and
    /// never any body, query, path, or repository identity.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the usage recorder.</param>
    /// <returns>The aggregate usage summary.</returns>
    public static RepoContextStatsResult Stats(RequestContext<CallToolRequestParams> context)
    {
        var recorder = ResolveUsageRecorder(context);
        return RepoContextStatsResult.From(recorder.Summarize(), recorder.Window);
    }

    /// <summary>
    /// Starts (or re-attaches to) an asynchronous indexing job for a repository:
    /// walks the tree, records a structural node and content digest per file, and
    /// reconciles the scan against the stored records idempotently (unchanged files
    /// are skipped, changed files updated, and deleted files pruned). Reaching this
    /// handler means the caller cleared the fail-closed authorization gate and the
    /// host opted writes in.
    /// <para>
    /// The call returns as soon as the job is durably recorded and handed to the
    /// background runner - it does not wait for the walk to finish - so a dropped
    /// MCP stream can never abort the index. Poll <c>repocontext_index_status</c>
    /// with the returned <c>repoId</c> to follow the run to completion.
    /// </para>
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the workspace
    /// guard and the job grain from the request service provider.</param>
    /// <param name="repoRoot">The absolute path to the repository working tree the
    /// server should walk.</param>
    /// <param name="repoId">The stable repository identity records are filed under.</param>
    /// <param name="includeGlobs">Optional include globs; when non-empty a file is
    /// ingested only if it matches at least one.</param>
    /// <param name="excludeGlobs">Optional exclude globs; a match removes a file
    /// from the walk even when it also matched an include.</param>
    /// <param name="respectGitignore">When <see langword="true"/> (the default), the
    /// tree's <c>.gitignore</c> files are honoured so ignored files and directories
    /// are not ingested.</param>
    /// <param name="excludeBinary">When <see langword="true"/> (the default), files
    /// that look binary (a NUL byte in their leading bytes) are dropped so compiled
    /// artefacts, images, and other blobs are not ingested.</param>
    /// <returns>The progress snapshot at acceptance, with the job running.</returns>
    /// <exception cref="McpException">A required argument is missing, the workspace
    /// boundary is not configured, the repository root resolves outside the
    /// workspace, or it does not exist (caller errors).</exception>
    public static Task<RepoIndexProgress> BootstrapAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("Absolute path to the repository working tree the server should walk and ingest.")]
        string repoRoot,
        [Description("Stable repository identity to file records under, so re-ingesting the same codebase updates the same records.")]
        string repoId,
        [Description("Optional include globs (for example 'src/**' or '*.cs'); when non-empty a file is ingested only if it matches at least one. '**' matches any depth, '*' a single path segment.")]
        IReadOnlyList<string>? includeGlobs = null,
        [Description("Optional exclude globs; a match removes a file even when it also matched an include. The '.git' directory is always skipped.")]
        IReadOnlyList<string>? excludeGlobs = null,
        [Description("When true (the default), the tree's .gitignore files are honoured so ignored files and directories are not ingested. Set false to ingest every file regardless of ignore rules.")]
        bool respectGitignore = true,
        [Description("When true (the default), files that look binary (a NUL byte in their leading bytes) are dropped so compiled artefacts, images, and other blobs are not ingested. Set false to ingest binary files too.")]
        bool excludeBinary = true)
    {
        if (string.IsNullOrWhiteSpace(repoRoot))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoRoot' parameter is required and must be a non-empty path.");
        }

        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        return StartIndexAsync(context, repoRoot, repoId.Trim(), includeGlobs, excludeGlobs, respectGitignore, excludeBinary);
    }

    /// <summary>
    /// Fetches a single repository-context entry by its full key and projects it,
    /// evaluating memory link staleness (the target-digest drift surfaced through
    /// <c>stale</c> / <c>staleLinks</c>) for a memory record. A key with no live
    /// entry projects with <c>exists=false</c>.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key to recall.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The projected entry view.</returns>
    /// <exception cref="McpException">The key is missing or malformed.</exception>
    public static Task<RepoContextEntryView> RecallAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key to fetch, for example 'repo/{repoId}/file/{path}' or 'repo/{repoId}/mem/{topic}/{id}'.")]
        string key,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        return ResolveStore(context).RecallAsync(key, evaluateStaleness: true, cancellationToken);
    }

    /// <summary>
    /// Returns one ordered, paged range of live entries under a repository scope
    /// (files, packages, symbols, all memory, or a single memory topic).
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="repoId">The repository to scan.</param>
    /// <param name="scope">The range to walk: Files, Packages, Symbols, Memory, or MemoryTopic.</param>
    /// <param name="topic">The topic, required when scope is MemoryTopic.</param>
    /// <param name="pathPrefix">An optional directory path prefix, honoured only for the Files scope.</param>
    /// <param name="continuationToken">An opaque token from a prior page, or null to start at the beginning.</param>
    /// <param name="pageSize">The maximum entries per page (clamped to [1, 500]).</param>
    /// <param name="cancellationToken">Cancels the scan.</param>
    /// <returns>A page of projected entries with a continuation token.</returns>
    /// <exception cref="McpException">A required argument is missing or the scope is unknown.</exception>
    public static Task<RepoContextScanResult> ScanAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier to scan.")]
        string repoId,
        [Description("The range to walk: 'Files', 'Packages', 'Symbols', 'Memory', or 'MemoryTopic'.")]
        string scope,
        [Description("The memory topic to scan; required when scope is 'MemoryTopic', otherwise ignored.")]
        string? topic = null,
        [Description("An optional directory path prefix to restrict a 'Files' scan to a subtree (for example 'src/'); rejected for other scopes.")]
        string? pathPrefix = null,
        [Description("An opaque continuation token from a prior page; omit to start at the beginning of the range.")]
        string? continuationToken = null,
        [Description("The maximum number of entries to return on this page. Clamped to the range [1, 500]; defaults to 100.")]
        int pageSize = 0,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (!Enum.TryParse<RepoContextScanScope>(scope, ignoreCase: true, out var parsedScope)
            || !Enum.IsDefined(parsedScope)
            || !string.Equals(parsedScope.ToString(), scope, StringComparison.OrdinalIgnoreCase))
        {
            throw McpToolClientErrors.InvalidArgument(
                $"The 'scope' value '{scope}' is not recognised. Use one of: Files, Packages, Symbols, Memory, MemoryTopic.");
        }

        return ResolveStore(context)
            .ScanAsync(repoId, parsedScope, topic, pathPrefix, continuationToken, pageSize, cancellationToken);
    }

    /// <summary>
    /// Enumerates the distinct agent memory topics for a repository with their
    /// live entry counts.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="repoId">The repository whose topics to list.</param>
    /// <param name="cancellationToken">Cancels the enumeration.</param>
    /// <returns>The distinct topics and their entry counts.</returns>
    /// <exception cref="McpException">The repository id is missing.</exception>
    public static Task<RepoContextTopicsResult> ListTopicsAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier whose memory topics to enumerate.")]
        string repoId,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        return ResolveStore(context).ListTopicsAsync(repoId, cancellationToken);
    }

    /// <summary>
    /// Creates or updates an agent memory or decision entry, merging into any
    /// existing record at the same key and applying an optional time-to-live.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="repoId">The repository the entry belongs to.</param>
    /// <param name="topic">The topic bucket to file the entry under; free-form but not enforced, so prefer a small, stable vocabulary (for example 'decisions', 'gotchas', 'conventions', 'glossary', 'todo', or a stable feature name) for cross-session consistency.</param>
    /// <param name="id">The per-topic id, or null to generate one (create).</param>
    /// <param name="kind">The memory kind applied on creation: Decision, Note, or Memory.</param>
    /// <param name="title">An optional short title.</param>
    /// <param name="body">An optional free-form body.</param>
    /// <param name="author">An optional author identity.</param>
    /// <param name="provenance">An optional provenance descriptor.</param>
    /// <param name="tags">Optional tags to add to the entry.</param>
    /// <param name="addLinks">Optional knowledge-linking edges to add (relation to target keys).</param>
    /// <param name="removeLinks">Optional knowledge-linking edges to remove (relation to target keys).</param>
    /// <param name="ttlSeconds">An optional explicit time-to-live in seconds.</param>
    /// <param name="fencingToken">The fencing token from repocontext_claim, when writing under a claim.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>The write outcome.</returns>
    /// <exception cref="McpException">A required argument is missing, the kind is unknown, the TTL is not positive, the body carries leaked tool-call framing, the body, title, author, or provenance carries a URL with a password-bearing userinfo component, or a link target is malformed.</exception>
    /// <exception cref="RepoContextClaimConflictException">The entry is claimed and the presented token does not entitle this write.</exception>
    public static Task<RepoContextRememberResult> RememberAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier the entry belongs to.")]
        string repoId,
        [Description("The topic bucket to file the memory entry under. Free-form and not enforced, but prefer a small, stable vocabulary so related notes stay groupable across sessions rather than fragmenting into synonyms - for example 'decisions' (design choices with rationale), 'gotchas' (non-obvious pitfalls), 'conventions' (project norms), 'glossary' (domain terms), 'todo' (follow-ups), or a stable feature or component name.")]
        string topic,
        [Description("The per-topic entry id. Omit to create a new entry with a generated id; supply an existing id to update in place.")]
        string? id = null,
        [Description("The memory kind applied when the entry is created: 'Decision', 'Note', or 'Memory'. Defaults to 'Note'.")]
        string? kind = null,
        [Description("An optional short title for the entry.")]
        string? title = null,
        [Description("An optional free-form body for the entry.")]
        string? body = null,
        [Description("An optional author identity (the agent or session that wrote the entry).")]
        string? author = null,
        [Description("An optional provenance descriptor (where the context came from).")]
        string? provenance = null,
        [Description("Optional tags to add to the entry's add-wins tag set.")]
        IReadOnlyList<string>? tags = null,
        [Description("Optional knowledge-linking edges to add, as a map from relation name (for example 'broader', 'narrower', 'related', 'partOf') to the target repository-context keys the entry links to. Memory entries only; each target must be a well-formed key.")]
        IReadOnlyDictionary<string, IReadOnlyList<string>>? addLinks = null,
        [Description("Optional knowledge-linking edges to remove, as a map from relation name to the target keys to unlink. Memory entries only.")]
        IReadOnlyDictionary<string, IReadOnlyList<string>>? removeLinks = null,
        [Description("An optional explicit time-to-live in seconds. When omitted, a newly created entry uses the repository's default memory TTL (if configured), otherwise it is durable.")]
        long? ttlSeconds = null,
        [Description("The fencing token returned by repocontext_claim, presented as proof of the caller's claim on this entry. Required when the entry is claimed: a write carrying no token, or a token the entry has already moved past, is refused rather than silently merged. Omit it for an unclaimed entry.")]
        long? fencingToken = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (string.IsNullOrWhiteSpace(topic))
        {
            throw McpToolClientErrors.InvalidArgument("The 'topic' parameter is required and must be a non-empty identifier.");
        }

        // MemoryKind.Unspecified is the "never classified" default, not a kind a caller
        // may choose: accepting it would file an entry under a kind the documented
        // contract (Decision, Note, Memory) does not offer.
        var memoryKind = MemoryKind.Note;
        if (!string.IsNullOrWhiteSpace(kind)
            && (!Enum.TryParse(kind, ignoreCase: true, out memoryKind)
                || !Enum.IsDefined(memoryKind)
                || memoryKind == MemoryKind.Unspecified
                || !string.Equals(memoryKind.ToString(), kind, StringComparison.OrdinalIgnoreCase)))
        {
            throw McpToolClientErrors.InvalidArgument(
                $"The 'kind' value '{kind}' is not recognised. Use one of: Decision, Note, Memory.");
        }

        GuardBody(RepoContextBodyFraming.RememberBodyLocation, body);
        GuardText("The 'title' argument", title);
        GuardText("The 'author' argument", author);
        GuardText("The 'provenance' argument", provenance);

        return ResolveStore(context).RememberAsync(
            repoId, topic, id, memoryKind, title, body, author, provenance, tags,
            addLinks, removeLinks, ttlSeconds, fencingToken, cancellationToken);
    }

    /// <summary>
    /// Patches scalar fields and tags on an existing structural or memory record
    /// using CRDT-merge semantics (never a blind overwrite).
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key of the record to patch.</param>
    /// <param name="fields">The scalar field patches, keyed by field name.</param>
    /// <param name="addTags">Tags to add to the record.</param>
    /// <param name="removeTags">Tags to remove from the record.</param>
    /// <param name="addLinks">Knowledge-linking edges to add (relation to target keys). Memory records only.</param>
    /// <param name="removeLinks">Knowledge-linking edges to remove (relation to target keys). Memory records only.</param>
    /// <param name="fencingToken">The fencing token from repocontext_claim, when patching under a claim.</param>
    /// <param name="cancellationToken">Cancels the read-merge-write.</param>
    /// <returns>The patch outcome.</returns>
    /// <exception cref="McpException">The key is missing or malformed, no record exists, a field is invalid, the patched body carries leaked tool-call framing, any patched field carries a URL with a password-bearing userinfo component, or a link target is malformed.</exception>
    /// <exception cref="RepoContextClaimConflictException">The record is claimed and the presented token does not entitle this write.</exception>
    public static Task<RepoContextUpdateResult> UpdateAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key of the record to patch, for example 'repo/{repoId}/file/{path}'.")]
        string key,
        [Description("Scalar field patches keyed by field name (for example {\"digest\":\"...\",\"language\":\"csharp\"}). Valid names depend on the record family.")]
        IReadOnlyDictionary<string, string>? fields = null,
        [Description("Tags to add to the record's add-wins set.")]
        IReadOnlyList<string>? addTags = null,
        [Description("Tags to remove from the record's add-wins set.")]
        IReadOnlyList<string>? removeTags = null,
        [Description("Knowledge-linking edges to add, as a map from relation name (for example 'broader', 'narrower', 'related', 'partOf') to target repository-context keys. Memory records only; each target must be a well-formed key.")]
        IReadOnlyDictionary<string, IReadOnlyList<string>>? addLinks = null,
        [Description("Knowledge-linking edges to remove, as a map from relation name to the target keys to unlink. Memory records only.")]
        IReadOnlyDictionary<string, IReadOnlyList<string>>? removeLinks = null,
        [Description("The fencing token returned by repocontext_claim, presented as proof of the caller's claim on this record. Required when the record is claimed: a patch carrying no token, or a token the record has already moved past, is refused rather than silently merged. Memory records only.")]
        long? fencingToken = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        if (fields is not null)
        {
            foreach (var field in fields)
            {
                if (string.Equals(field.Key, "body", StringComparison.OrdinalIgnoreCase))
                {
                    GuardBody(RepoContextBodyFraming.UpdateBodyLocation, field.Value);
                }
                else
                {
                    // Every other field is guarded for the credential shape but not
                    // for framing: the shape corrupts whichever field carries it,
                    // whereas leaked tool-call framing is a body-shaped problem.
                    GuardText(DescribeFieldLocation(field.Key), field.Value);
                }
            }
        }

        return ResolveStore(context).UpdateAsync(
            key, fields, addTags, removeTags, addLinks, removeLinks, fencingToken, cancellationToken);
    }

    /// <summary>
    /// Refuses a body that ends in leaked MCP tool-call framing, or that carries a
    /// URL with a password-bearing userinfo component.
    /// </summary>
    /// <remarks>
    /// This is the <c>body</c>-specific guard, which is the only field framing
    /// contamination can meaningfully reach. The credential check it delegates to
    /// <see cref="GuardText"/> runs over every stored free-text field, because that
    /// defect is not field-specific.
    /// </remarks>
    /// <param name="location">Names how the offending body was supplied.</param>
    /// <param name="body">The candidate body.</param>
    /// <exception cref="McpException">
    /// The body ends in tool-call framing, or carries a URL of the shape an upstream
    /// redaction rewrites into a value this store can no longer decode.
    /// </exception>
    private static void GuardBody(string location, string? body)
    {
        var framing = RepoContextBodyFraming.Inspect(body);
        if (framing.IsContaminated)
        {
            throw McpToolClientErrors.RejectedContent(
                RepoContextBodyFraming.DescribeRejection(location, framing.DisplacedArguments));
        }

        // Framing is checked first because it means the *call* was malformed and
        // arguments were silently dropped, which the caller must know about before
        // anything else. A credential-bearing URL is a problem with the body's
        // content, and the body arrived intact.
        GuardText(location, body);
    }

    /// <summary>
    /// Refuses any stored free-text value carrying a URL with a password-bearing
    /// userinfo component.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <strong>This is deliberately wider than the framing guard, and the asymmetry
    /// is the point.</strong> Framing contamination is genuinely specific to a
    /// <c>body</c>: it is leaked tool-call text at the end of a long free-form
    /// field, and it cannot meaningfully appear in an author identity. The
    /// credential-shaped URL is not specific to any field. The rewrite that mangles
    /// it happens in transit, before this store sees the call, and the structural
    /// character it swallows belongs to the serialised record rather than to the
    /// field. A <c>title</c> carrying the shape therefore freezes an entry exactly
    /// as a <c>body</c> does.
    /// </para>
    /// <para>
    /// Guarding only <c>body</c> would leave that path open while reading as
    /// closed, which is the worse of the two failure modes: a partial guard invites
    /// the conclusion that the seam is covered.
    /// </para>
    /// </remarks>
    /// <param name="location">How the offending value was supplied.</param>
    /// <param name="text">The candidate value. May be <see langword="null"/>.</param>
    private static void GuardText(string location, string? text)
    {
        var credentials = RepoContextBodyCredentials.Inspect(text);
        if (credentials.CarriesCredentialUrl)
        {
            throw McpToolClientErrors.RejectedContent(
                RepoContextBodyCredentials.DescribeRejection(location, credentials));
        }
    }

    /// <summary>
    /// The <c>fields</c> entry names this surface will name back to a caller in a
    /// rejection message.
    /// </summary>
    /// <remarks>
    /// A rejection message must never echo caller-supplied text, which is why
    /// <see cref="RepoContextBodyCredentialInspection"/> carries no strings at all.
    /// A field <em>name</em> is caller-supplied too, so
    /// <see cref="DescribeFieldLocation"/> emits the matched constant from this set
    /// rather than the caller's own string, and falls back to an unnamed
    /// description otherwise. The guarantee is then structural in both directions.
    /// </remarks>
    private static readonly string[] NameableFields =
    [
        "body", "title", "author", "provenance", "digest", "language", "kind",
    ];

    /// <summary>
    /// Names where in an <c>update</c> call a rejected value was supplied, without
    /// echoing the caller's own field name.
    /// </summary>
    /// <param name="fieldName">The caller-supplied field name.</param>
    /// <returns>A location description built only from this surface's constants.</returns>
    private static string DescribeFieldLocation(string fieldName)
    {
        foreach (var known in NameableFields)
        {
            if (string.Equals(known, fieldName, StringComparison.OrdinalIgnoreCase))
            {
                return "The '" + known + "' entry of the 'fields' argument";
            }
        }

        return "An entry of the 'fields' argument";
    }

    /// <summary>
    /// Walks the knowledge-linking edges out of a memory entry and returns the
    /// adjacent entries, hydrated from the store of record, as a bounded
    /// breadth-first traversal.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The seed key to traverse from.</param>
    /// <param name="relation">An optional relation to restrict the walk to.</param>
    /// <param name="depth">The maximum number of hops, clamped to [1, 3].</param>
    /// <param name="maxNodes">The maximum number of neighbors to return, clamped to [1, 100].</param>
    /// <param name="cancellationToken">Cancels the traversal.</param>
    /// <returns>The reached neighbors and whether the walk was truncated.</returns>
    /// <exception cref="McpException">The key is missing or malformed.</exception>
    public static Task<RepoContextNeighborsResult> NeighborsAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The seed repository-context key to walk knowledge-linking edges from, for example 'repo/{repoId}/mem/{topic}/{id}'.")]
        string key,
        [Description("An optional relation name to restrict the walk to (for example 'broader' or 'related'); omit to follow every relation.")]
        string? relation = null,
        [Description("The maximum number of hops to traverse. Clamped to the range [1, 3]; defaults to 1 (immediate neighbors).")]
        int depth = 1,
        [Description("The maximum number of neighbor entries to return. Clamped to the range [1, 100]; defaults to 50.")]
        int maxNodes = 50,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        return ResolveStore(context).NeighborsAsync(key, relation, depth, maxNodes, cancellationToken);
    }

    /// <summary>
    /// Forgets an entry by hard-deleting it, or by re-writing it with a short
    /// time-to-live so it lapses on its own.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key of the entry to forget.</param>
    /// <param name="lapse">When true, soft-lapse via a short TTL; otherwise hard delete immediately.</param>
    /// <param name="lapseSeconds">The lapse window in seconds; defaults to 60 when lapsing.</param>
    /// <param name="fencingToken">The fencing token from repocontext_claim, when forgetting under a claim.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    /// <returns>The forget outcome.</returns>
    /// <exception cref="McpException">The key is missing or malformed, or the lapse window is not positive.</exception>
    /// <exception cref="RepoContextClaimConflictException">The entry is claimed and the presented token does not entitle this write.</exception>
    public static Task<RepoContextForgetResult> ForgetAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key of the entry to forget.")]
        string key,
        [Description("When true, re-write the entry with a short time-to-live so it lapses; when false (the default), hard-delete it immediately.")]
        bool lapse = false,
        [Description("The lapse window in seconds when 'lapse' is true; defaults to 60. Ignored for a hard delete.")]
        long? lapseSeconds = null,
        [Description("The fencing token returned by repocontext_claim, presented as proof of the caller's claim on this entry. Required when the entry is claimed: forgetting a claimed entry without a valid token is refused. Memory entries only.")]
        long? fencingToken = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        return ResolveStore(context).ForgetAsync(key, lapse, lapseSeconds, fencingToken, cancellationToken);
    }

    /// <summary>
    /// Claims a memory record for exclusive authorship, returning the fencing token
    /// every later write under the claim must present.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key of the memory record to claim.</param>
    /// <param name="owner">The claiming agent identity.</param>
    /// <param name="leaseSeconds">The lease length to request, or null for the configured default.</param>
    /// <param name="maxWaitSeconds">How long to queue for the claim, or null to fail fast under contention.</param>
    /// <param name="cancellationToken">Cancels the claim.</param>
    /// <returns>The claim outcome.</returns>
    /// <exception cref="McpException">The key or owner is missing, the key does not address a memory record, or a duration is not positive.</exception>
    public static Task<RepoContextClaimResult> ClaimAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key of the memory record to claim, for example 'repo/{repoId}/mem/{topic}/{id}'. Claims are supported on memory records only.")]
        string key,
        [Description("The claiming agent's identity, recorded on the record so a later reader can see who holds the claim. Prefer a stable session or agent id.")]
        string owner,
        [Description("The lease length to request in seconds. Always pass this explicitly for work that outlives a few seconds: omitting it defers to the cluster's configured default lease, which is deliberately short (30 seconds unless the host overrides it), on the reasoning that a caller which named no length is not one that should be granted a long one. The lock clamps any request to the configured maximum, so the granted length may be shorter than the one requested; act on the returned 'leaseSeconds' and 'leaseExpiresAtUtc', never on the value you asked for.")]
        long? leaseSeconds = null,
        [Description("How long to wait in the lock's first-in-first-out queue for the claim, in seconds. Omit to fail immediately when the record is already claimed, which is what a work-stealing agent wants.")]
        long? maxWaitSeconds = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        if (string.IsNullOrWhiteSpace(owner))
        {
            throw McpToolClientErrors.InvalidArgument("The 'owner' parameter is required and must be a non-empty identity.");
        }

        return ResolveStore(context).ClaimAsync(key, owner, leaseSeconds, maxWaitSeconds, cancellationToken);
    }

    /// <summary>
    /// Extends the lease on a claim the caller already holds, without changing its
    /// fencing token.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key of the claimed memory record.</param>
    /// <param name="fencingToken">The token from the original grant.</param>
    /// <param name="leaseSeconds">The lease length to request, or null for the configured default.</param>
    /// <param name="cancellationToken">Cancels the renew.</param>
    /// <returns>The renew outcome; not granted means the claim was superseded.</returns>
    /// <exception cref="McpException">The key is missing, does not address a memory record, or a duration is not positive.</exception>
    public static Task<RepoContextClaimResult> RenewClaimAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key of the claimed memory record.")]
        string key,
        [Description("The fencing token returned by the repocontext_claim call that took this claim.")]
        long fencingToken,
        [Description("The lease length to request in seconds. Always pass this explicitly. Omitting it defers to the same deliberately short cluster default as a claim (30 seconds unless the host overrides it), so a renew that omits it SHORTENS a claim currently held for longer - and still reports 'granted: true', with the loss surfacing only on the next renew as 'superseded'. A renew that shortens its lease is flagged in 'leaseShortened'. The lock clamps any request to the configured maximum; act on the returned 'leaseSeconds' and 'leaseExpiresAtUtc', never on the value you asked for.")]
        long? leaseSeconds = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        return ResolveStore(context).RenewClaimAsync(key, fencingToken, leaseSeconds, cancellationToken);
    }

    /// <summary>
    /// Releases a claim, handing the record to the next waiter and admitting
    /// unfenced writes again.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key of the claimed memory record.</param>
    /// <param name="fencingToken">The token from the grant being released.</param>
    /// <param name="cancellationToken">Cancels the release.</param>
    /// <returns>The release outcome.</returns>
    /// <exception cref="McpException">The key is missing or does not address a memory record.</exception>
    public static Task<RepoContextReleaseClaimResult> ReleaseClaimAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key of the claimed memory record.")]
        string key,
        [Description("The fencing token returned by the repocontext_claim call that took this claim.")]
        long fencingToken,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        return ResolveStore(context).ReleaseClaimAsync(key, fencingToken, cancellationToken);
    }

    /// <summary>
    /// Reports the claim recorded on a memory record alongside the live status of
    /// the lock that grants it. Read-only.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="key">The full repository-context key of the memory record.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The claim status.</returns>
    /// <exception cref="McpException">The key is missing or does not address a memory record.</exception>
    public static Task<RepoContextClaimStatusResult> ClaimStatusAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The full repository-context key of the memory record whose claim to inspect.")]
        string key,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw McpToolClientErrors.InvalidArgument("The 'key' parameter is required and must be a non-empty repository-context key.");
        }

        return ResolveStore(context).ClaimStatusAsync(key, cancellationToken);
    }

    /// <summary>
    /// Finds the repository-context records most relevant to a natural-language
    /// query, hydrated from the store of record and ranked best-first. Runs the
    /// configured semantic search (approximate by default) when an embedder and vectors are available and
    /// otherwise degrades to a keyword/structural scan.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the search service.</param>
    /// <param name="repoId">The repository to search.</param>
    /// <param name="query">The natural-language query.</param>
    /// <param name="k">The maximum number of hits to return (clamped to [1, 100]).</param>
    /// <param name="cancellationToken">Cancels the search.</param>
    /// <returns>The ranked hits and the mode that produced them.</returns>
    /// <exception cref="McpException">The repository id or query is missing.</exception>
    public static Task<RepoContextSearchResult> SearchAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier to search.")]
        string repoId,
        [Description("The natural-language query to find relevant repository-context records for.")]
        string query,
        [Description("The maximum number of hits to return. Clamped to the range [1, 100]; defaults to 10.")]
        int k = 0,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (string.IsNullOrWhiteSpace(query))
        {
            throw McpToolClientErrors.InvalidArgument("The 'query' parameter is required and must be a non-empty query string.");
        }

        var search = ResolveSearchService(context);
        return RunInForegroundAsync(
            context, () => search.SearchAsync(repoId, query, k, cancellationToken));
    }

    /// <summary>
    /// Builds a budgeted, ranked, explained context bundle for a natural-language
    /// task in a single call, packing as much relevant source as fits under a hard
    /// token ceiling. The <paramref name="top"/>, <paramref name="responseBudgetTokens"/>,
    /// and <paramref name="detail"/> inputs are validated and clamped by the bundle
    /// service, so a wire caller can never drive unbounded work.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the bundle service.</param>
    /// <param name="repoId">The repository to bundle context from.</param>
    /// <param name="task">The natural-language task to pack context for.</param>
    /// <param name="top">The maximum number of files to consider (clamped to [1, 50]).</param>
    /// <param name="responseBudgetTokens">The hard token ceiling for the bundle (clamped to [1, 200000]).</param>
    /// <param name="detail">The requested detail level: <c>paths</c>, <c>outline</c>, <c>slices</c>, or <c>auto</c>; an unrecognised value resolves to <c>auto</c>.</param>
    /// <param name="seen">Opaque unit receipts the caller already holds; each matching unit is suppressed and never re-charged.</param>
    /// <param name="known">Whole-file possession claims of the form <c>path@hash</c>; each is honoured only for a version the tool actually delivered whole to the same session.</param>
    /// <param name="session">A named caller session that persists reuse bookkeeping across calls.</param>
    /// <param name="cancellationToken">Cancels the bundle.</param>
    /// <returns>The packed bundle, whose exact BPE total never exceeds the clamped budget.</returns>
    /// <exception cref="McpException">The repository id or task is missing, or the session id exceeds 256 characters.</exception>
    public static Task<RepoContextContextResult> ContextAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier to bundle context from.")]
        string repoId,
        [Description("The natural-language task to pack a ranked, explained context bundle for.")]
        string task,
        [Description("The maximum number of files to consider. Clamped to the range [1, 50]; defaults to 10.")]
        int top = 0,
        [Description(
            "The hard token ceiling for the whole bundle, measured with the exact BPE token counter. "
            + "Clamped to the range [1, 200000]; defaults to 8192. The bundle's reported total never exceeds it.")]
        int responseBudgetTokens = 0,
        [Description(
            "How much of each file to pack: 'paths' (path only, cheapest), 'outline' (declared-symbol skeleton), "
            + "'slices' (bounded body text, richest), or 'auto' (default) which picks the richest level that fits "
            + "and reports the level it settled on. An unrecognised value is treated as 'auto'.")]
        string? detail = null,
        [Description(
            "Opaque unit receipts (from a prior bundle's entry units) the caller already holds. Each matching unit "
            + "is suppressed - the rest of its file still arrives - acknowledged under 'reused', and never charged "
            + "against 'top' or the token budget.")]
        string[]? seen = null,
        [Description(
            "Whole-file possession claims of the form 'path@hash' (from a prior entry's path and contentHash). A claim "
            + "is honoured only for a version this tool actually delivered as a complete body to the same 'session'; "
            + "a partial (outline/paths) delivery can never satisfy it. A honoured claim suppresses the whole file.")]
        string[]? known = null,
        [Description(
            "A named caller session id. Its recorded deliveries auto-suppress units the session already holds and "
            + "validate 'known' claims, and this call's deliveries are recorded into it, so a session never pays "
            + "twice for the same context across calls. At most 256 characters.")]
        string? session = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (string.IsNullOrWhiteSpace(task))
        {
            throw McpToolClientErrors.InvalidArgument("The 'task' parameter is required and must be a non-empty task description.");
        }

        if (session is { Length: > RepoContextBundleService.MaxSessionIdLength })
        {
            throw McpToolClientErrors.InvalidArgument(
                $"The 'session' parameter must be at most {RepoContextBundleService.MaxSessionIdLength} characters.");
        }

        var bundle = ResolveBundleService(context);
        var parsedDetail = ParseDetail(detail);
        return RunInForegroundAsync(
            context,
            () => bundle.BuildAsync(repoId, task, top, responseBudgetTokens, parsedDetail, seen, known, session, cancellationToken));
    }

    /// <summary>
    /// Parses the wire <c>detail</c> argument to a <see cref="RepoContextContextDetail"/>,
    /// case-insensitively and trimming surrounding whitespace. Any unrecognised,
    /// empty, or null value resolves to <see cref="RepoContextContextDetail.Auto"/>,
    /// so a wire caller can never fault the tool with a bad level.
    /// </summary>
    /// <param name="detail">The raw wire value, or <see langword="null"/>.</param>
    /// <returns>The parsed detail level, defaulting to auto.</returns>
    private static RepoContextContextDetail ParseDetail(string? detail)
        => detail?.Trim().ToLowerInvariant() switch
        {
            "paths" => RepoContextContextDetail.Paths,
            "outline" => RepoContextContextDetail.Outline,
            "slices" => RepoContextContextDetail.Slices,
            _ => RepoContextContextDetail.Auto,
        };

    /// <summary>
    /// Builds the structural outline of one indexed file - its declared symbols with
    /// kind, signature, and line span, plus the token cost of reading the whole file -
    /// so an agent can grasp a file's shape and budget a full read without fetching its
    /// body. A pure read over stored records; it never touches disk.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the graph service.</param>
    /// <param name="repoId">The repository the file belongs to.</param>
    /// <param name="path">The repository-relative file path to outline.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The file's outline, or an <c>exists=false</c> result when no node is stored.</returns>
    /// <exception cref="McpException">The repository id or path is missing.</exception>
    public static Task<RepoContextOutlineResult> OutlineAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier the file belongs to.")]
        string repoId,
        [Description("The repository-relative file path to outline, for example 'src/foo/Bar.cs'.")]
        string path,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (string.IsNullOrWhiteSpace(path))
        {
            throw McpToolClientErrors.InvalidArgument("The 'path' parameter is required and must be a non-empty file path.");
        }

        return ResolveGraphService(context).OutlineAsync(repoId, path, cancellationToken);
    }

    /// <summary>
    /// Reports the drift between the stored index and the current workspace - the files
    /// added, updated, and removed by content digest, without git - plus the indexed
    /// files that depend on the changed ones. The workspace is read only through the
    /// fail-closed workspace guard, so a caller-supplied path can never escape the
    /// mounted workspace.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the graph service.</param>
    /// <param name="repoId">The repository whose index is compared.</param>
    /// <param name="path">The workspace path to compare against the index.</param>
    /// <param name="cancellationToken">Cancels the walk and reads.</param>
    /// <returns>The added, updated, removed, and dependent file lists.</returns>
    /// <exception cref="McpException">The repository id or path is missing, or the path
    /// resolves outside the workspace or is not an existing directory.</exception>
    public static async Task<RepoContextChangedResult> ChangedAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier whose stored index is compared.")]
        string repoId,
        [Description("The repository root to compare, or a directory inside it to scope the report to that subtree. The walk is always rooted at the repository's indexed root and uses the filters it was ingested with, so the report compares the same path space the index was built in. Resolved through the mounted workspace boundary; a path outside the indexed repository root is refused.")]
        string path,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (string.IsNullOrWhiteSpace(path))
        {
            throw McpToolClientErrors.InvalidArgument("The 'path' parameter is required and must be a non-empty workspace path.");
        }

        try
        {
            return await ResolveGraphService(context).ChangedAsync(repoId, path, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (RepoContextWorkspaceViolationException ex)
        {
            throw McpToolClientErrors.InvalidArgument(ex.Message);
        }
        catch (ArgumentException ex)
        {
            throw McpToolClientErrors.InvalidArgument(ex.Message);
        }
        catch (DirectoryNotFoundException ex)
        {
            throw McpToolClientErrors.InvalidArgument(ex.Message);
        }
    }

    /// <summary>
    /// Resolves the structural neighbourhood of one file: the type-names it references
    /// (outbound imports), the indexed symbols that reference its declarations (inbound
    /// dependents), and the test types that cover them. A pure read over stored records;
    /// it never touches disk.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the graph service.</param>
    /// <param name="repoId">The repository the file belongs to.</param>
    /// <param name="path">The repository-relative file path whose neighbourhood to resolve.</param>
    /// <param name="cancellationToken">Cancels the reads.</param>
    /// <returns>The related-neighbourhood result, or an <c>exists=false</c> result when no node is stored.</returns>
    /// <exception cref="McpException">The repository id or path is missing.</exception>
    public static Task<RepoContextRelatedResult> RelatedAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identifier the file belongs to.")]
        string repoId,
        [Description("The repository-relative file path whose related neighbourhood to resolve, for example 'src/foo/Bar.cs'.")]
        string path,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        if (string.IsNullOrWhiteSpace(path))
        {
            throw McpToolClientErrors.InvalidArgument("The 'path' parameter is required and must be a non-empty file path.");
        }

        return ResolveGraphService(context).RelatedAsync(repoId, path, cancellationToken);
    }

    /// <summary>
    /// Registers a repository under the mounted workspace and starts an
    /// asynchronous indexing job for it: it resolves the requested path against the
    /// workspace boundary, then hands a durable job to the background runner that
    /// walks the tree and reconciles the scan against the store idempotently. This
    /// is the workspace-mode replacement for <c>repocontext_bootstrap</c> - the
    /// client mounts a broad parent read-only once and adds individual
    /// repositories beneath it on demand, rather than baking a single repository
    /// path into the container's configuration. Reaching this handler means the
    /// caller cleared the fail-closed authorization gate and the host opted writes
    /// in.
    /// <para>
    /// The call returns as soon as the job is durably recorded - it does not wait
    /// for the walk - so a dropped MCP stream cannot abort the index. Poll
    /// <c>repocontext_index_status</c> with the repository id to follow the run.
    /// </para>
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the workspace
    /// guard and the job grain.</param>
    /// <param name="path">The path to the repository under the mounted workspace.</param>
    /// <param name="repoId">The repository identity to file records under, or
    /// <see langword="null"/> to derive it from the final path segment.</param>
    /// <param name="includeGlobs">Optional include globs; when non-empty a file is
    /// ingested only if it matches at least one.</param>
    /// <param name="excludeGlobs">Optional exclude globs; a match removes a file
    /// even when it also matched an include.</param>
    /// <param name="respectGitignore">When <see langword="true"/> (the default), the
    /// tree's <c>.gitignore</c> files are honoured so ignored files and directories
    /// are not ingested.</param>
    /// <param name="excludeBinary">When <see langword="true"/> (the default), files
    /// that look binary (a NUL byte in their leading bytes) are dropped so compiled
    /// artefacts, images, and other blobs are not ingested.</param>
    /// <returns>The progress snapshot at acceptance, with the job running.</returns>
    /// <exception cref="McpException">The workspace boundary is not configured, or
    /// the path is missing, resolves outside the workspace, does not exist, or
    /// yields no repository id (caller errors).</exception>
    public static Task<RepoIndexProgress> AddRepoAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("Path to the repository to register, under the mounted workspace root (for example '/workspace/my-repo'). Resolved against the workspace boundary; a path outside it is rejected.")]
        string path,
        [Description("Optional stable repository identity to file records under; when omitted it is derived from the final path segment. Re-adding the same id updates the same records.")]
        string? repoId = null,
        [Description("Optional include globs (for example 'src/**' or '*.cs'); when non-empty a file is ingested only if it matches at least one. '**' matches any depth, '*' a single path segment.")]
        IReadOnlyList<string>? includeGlobs = null,
        [Description("Optional exclude globs; a match removes a file even when it also matched an include. The '.git' directory is always skipped.")]
        IReadOnlyList<string>? excludeGlobs = null,
        [Description("When true (the default), the tree's .gitignore files are honoured so ignored files and directories are not ingested. Set false to ingest every file regardless of ignore rules.")]
        bool respectGitignore = true,
        [Description("When true (the default), files that look binary (a NUL byte in their leading bytes) are dropped so compiled artefacts, images, and other blobs are not ingested. Set false to ingest binary files too.")]
        bool excludeBinary = true)
    {
        if (string.IsNullOrWhiteSpace(path))
        {
            throw McpToolClientErrors.InvalidArgument("The 'path' parameter is required and must be a non-empty path under the workspace root.");
        }

        var resolvedId = string.IsNullOrWhiteSpace(repoId) ? DeriveRepoId(path) : repoId!.Trim();
        if (string.IsNullOrWhiteSpace(resolvedId))
        {
            throw McpToolClientErrors.InvalidArgument(
                "A repository id could not be derived from the path; supply the 'repoId' parameter explicitly.");
        }

        // The workspace-boundary refusal lives in StartIndexAsync, the one seam
        // both onboarding tools funnel through, so add_repo and bootstrap cannot
        // diverge on what they will read. The registration extension additionally
        // withholds this tool entirely when no root is configured.
        return StartIndexAsync(context, path, resolvedId, includeGlobs, excludeGlobs, respectGitignore, excludeBinary);
    }

    /// <summary>
    /// Lists every repository currently registered in the context store, each with
    /// its last-ingested marker and recorded file count, so the caller can discover
    /// what is queryable before it recalls, scans, searches, or removes a
    /// repository.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="cancellationToken">Cancels the scan.</param>
    /// <returns>The registered repositories and their count.</returns>
    public static Task<RepoContextRepoListResult> ListReposAsync(
        RequestContext<CallToolRequestParams> context,
        CancellationToken cancellationToken = default)
        => ResolveStore(context).ListReposAsync(cancellationToken);

    /// <summary>
    /// Removes every record for a repository from the context store: its
    /// structural nodes, agent memory, and vector data are tombstoned and the
    /// repository is dropped from <c>repocontext_list_repos</c>. The working tree
    /// on disk is never touched. Removing an unknown repository is a no-op that
    /// reports zero deletions. Reaching this handler means the caller cleared the
    /// fail-closed authorization gate and the host opted writes in.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the store.</param>
    /// <param name="repoId">The repository identity whose records to remove.</param>
    /// <param name="cancellationToken">Cancels the removal.</param>
    /// <returns>The repository id and the number of entries removed.</returns>
    /// <exception cref="McpException">The repository id is missing (a caller error).</exception>
    public static Task<RepoContextRepoRemovalResult> RemoveRepoAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identity whose records to remove from the context store. The working tree on disk is not touched.")]
        string repoId,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        return ResolveStore(context).RemoveRepoAsync(repoId, cancellationToken);
    }

    /// <summary>
    /// Drops a repository's code index and its derived planes but preserves its
    /// durable agent-memory records: the same cancel/drain/clear preamble runs
    /// as <c>repocontext_remove_repo</c>, then the structural, symbol, content,
    /// cross-reference, session, and every vector tree are tombstoned for the
    /// repository, while the repository root marker is preserved with index-derived
    /// fields cleared. The
    /// <see cref="RepoContextTrees.Memory"/> tree is not touched, so every
    /// memory entry survives with its fields, tags, links, and remaining
    /// time-to-live intact. The repository stays registered and re-indexable, so
    /// a subsequent <c>repocontext_add_repo</c> rebuilds the code index and its
    /// derived planes from the working files. Resetting the index for an
    /// unknown repository is a no-op that reports zero deletions. Reaching this
    /// handler means the caller cleared the fail-closed authorization gate and
    /// the host opted writes in.
    /// <para>
    /// The reset reports its own lifecycle through <c>repocontext_index_status</c>,
    /// the same surface onboarding uses: while the sweep runs the status is
    /// <c>Running</c> in phase <c>Resetting</c> with advancing tree/entry counters,
    /// and it flips to <c>Completed</c> only once the sweep finishes. So a caller
    /// that loses this call's response can still poll to learn whether the reset
    /// finished, rather than being forced to re-run a destructive verb because
    /// still-working and wedged looked identical.
    /// </para>
    /// <para>
    /// The sweep runs on a background task bound to the host lifetime, not to this
    /// request, so cancelling the request - or losing the connection - abandons only
    /// the wait for the result: the reset keeps running under the caller's
    /// credential and still reaches <c>Completed</c> (or <c>Failed</c>) on the
    /// status surface. Only a host shutdown interrupts it, leaving it
    /// <c>Running</c>/<c>Resetting</c> and never complete; re-running the reset,
    /// which is idempotent, finishes it.
    /// </para>
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the reset launcher.</param>
    /// <param name="repoId">The repository identity whose code index to reset.</param>
    /// <param name="cancellationToken">Cancels the caller's wait for the result; never the reset itself.</param>
    /// <returns>The repository id and the number of code-index entries dropped.</returns>
    /// <exception cref="McpException">The repository id is missing (a caller error).</exception>
    public static Task<RepoContextIndexResetResult> ResetIndexAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identity whose code index to reset. Agent memory for this repository is preserved.")]
        string repoId,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context tool cannot resolve its reset launcher.");
        return services.GetRequiredService<RepoIndexResetLauncher>().ResetAsync(repoId, cancellationToken);
    }

    /// <summary>
    /// Derives a repository id from the final segment of a path, tolerating
    /// trailing separators of either platform. Returns an empty string when no
    /// segment remains (for example a bare root path).
    /// </summary>
    /// <param name="path">The repository path.</param>
    /// <returns>The derived repository id, or an empty string.</returns>
    private static string DeriveRepoId(string path)
    {
        var trimmed = path.Trim().TrimEnd('/', '\\');
        if (trimmed.Length == 0)
        {
            return string.Empty;
        }

        var lastSeparator = trimmed.LastIndexOfAny(new[] { '/', '\\' });
        return lastSeparator < 0 ? trimmed : trimmed[(lastSeparator + 1)..];
    }

    /// <summary>
    /// Returns the current progress snapshot for a repository's indexing job so a
    /// caller can follow an asynchronous onboarding pass to completion, or an
    /// in-flight reset (phase <c>Resetting</c>) as it tears the index down, so one
    /// status verb answers whether a repository is being built up or torn down
    /// right now. Read-only. A repository that was never onboarded reports status
    /// <c>None</c>.
    /// </summary>
    /// <param name="context">The MCP request context, used to resolve the job grain.</param>
    /// <param name="repoId">The repository identity whose indexing job to inspect.</param>
    /// <returns>The point-in-time progress snapshot.</returns>
    /// <exception cref="McpException">The repository id is missing (a caller error).</exception>
    public static Task<RepoIndexProgress> IndexStatusAsync(
        RequestContext<CallToolRequestParams> context,
        [Description("The repository identity whose indexing job to inspect. A repository that was never onboarded reports status 'None'.")]
        string repoId)
    {
        if (string.IsNullOrWhiteSpace(repoId))
        {
            throw McpToolClientErrors.InvalidArgument("The 'repoId' parameter is required and must be a non-empty identifier.");
        }

        var runner = context.Services?.GetRequiredService<IRepoIndexRunner>()
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context tool cannot resolve the index runner.");
        return runner.GetProgressAsync(repoId.Trim());
    }

    /// <summary>
    /// Resolves and workspace-guards the path synchronously at the tool seam, then
    /// hands a durable job to the indexing job grain and returns its acceptance
    /// snapshot without waiting for the run. Guarding here - not inside the
    /// resumable job - means a persisted, later-resumed job never re-derives a path
    /// that could escape the workspace.
    /// </summary>
    /// <param name="context">The MCP request context.</param>
    /// <param name="repoRoot">The caller-supplied repository path.</param>
    /// <param name="repoId">The already-resolved repository identity.</param>
    /// <param name="includeGlobs">Optional include globs.</param>
    /// <param name="excludeGlobs">Optional exclude globs.</param>
    /// <param name="respectGitignore">Whether the tree's <c>.gitignore</c> files are honoured.</param>
    /// <param name="excludeBinary">Whether files that look binary are dropped from the walk.</param>
    /// <returns>The progress snapshot at acceptance.</returns>
    /// <exception cref="McpException">The path resolves outside the workspace or
    /// does not exist (caller errors).</exception>
    private static async Task<RepoIndexProgress> StartIndexAsync(
        RequestContext<CallToolRequestParams> context,
        string repoRoot,
        string repoId,
        IReadOnlyList<string>? includeGlobs,
        IReadOnlyList<string>? excludeGlobs,
        bool respectGitignore,
        bool excludeBinary)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the onboarding tool cannot resolve its collaborators.");

        var guard = services.GetRequiredService<RepoContextWorkspaceGuard>();

        // Fail closed, at the one seam every onboarding path funnels through.
        // Both wire-facing onboarding tools - repocontext_add_repo and
        // repocontext_bootstrap - take their path straight from an MCP tool
        // parameter, and a guard with no configured root admits every path
        // (Resolve short-circuits to Path.GetFullPath). Honouring either call
        // under an inert guard would turn a caller-supplied string into an
        // arbitrary local filesystem read whose contents the retrieval tools
        // then serve straight back, so a data-plane write grant would escalate
        // to disclosure of anything the silo process can read. Bootstrap's path
        // was historically described as host configuration; it is not, it is
        // caller input exactly like add_repo's, so the two are refused
        // identically here rather than one of them being trusted. The
        // registration extension additionally withholds both tools when no root
        // is configured; this check is what covers a host that registered its
        // own non-enforcing guard. It runs before any ingest work, so nothing is
        // read, and before the store is resolved.
        if (!guard.IsEnforcing)
        {
            throw new McpException(
                "The repository-context workspace boundary is not configured, so repository onboarding is "
                + "refused. The host must supply a workspace root (AddRepoContextTools(workspaceRoot: ...)) "
                + "before a repository can be indexed from a caller-supplied path.");
        }

        // Mount-versus-git mutual exclusion, enforced at the one seam that registers
        // a mounted path. A repository whose truth is declared to live in a git
        // remote must never also be indexed from whatever a caller happened to mount,
        // because the two sources would race to define the same path space and the
        // commit anchor would stop naming what is actually served.
        var sourceGate = services.GetService<RepoContextIndexSourceGate>();
        if (sourceGate is not null && sourceGate.IsGitSourced(repoId))
        {
            throw new McpException(
                $"The repository '{repoId}' is configured with a git source, so it cannot also be "
                + "registered from a mounted path. Its index tracks the configured git ref and "
                + "refreshes on its own; remove the git source configuration to mount it instead.");
        }

        string resolvedRoot;
        try
        {
            resolvedRoot = guard.Resolve(repoRoot);
        }
        catch (RepoContextWorkspaceViolationException ex)
        {
            throw McpToolClientErrors.InvalidArgument(ex.Message);
        }
        catch (ArgumentException ex)
        {
            throw McpToolClientErrors.InvalidArgument(ex.Message);
        }

        if (!Directory.Exists(resolvedRoot))
        {
            throw McpToolClientErrors.NotFound(
                $"The repository root '{repoRoot}' does not exist or is not a directory.");
        }

        var request = new RepoIndexJobRequest
        {
            RepoRoot = resolvedRoot,
            RepoId = repoId,
            IncludeGlobs = includeGlobs,
            ExcludeGlobs = excludeGlobs,
            RespectGitignore = respectGitignore,
            ExcludeBinary = excludeBinary,
        };

        // The self-index grain is the single owner of this repository's "reach and
        // stay fully indexed" guarantee: EnsureRunningAsync arms the durable
        // per-repository keep-alive reminder and background gap scan, then drives the
        // initial indexing pass and returns its snapshot. Onboarding and self-heal
        // recovery therefore funnel through exactly one path, so they can never drift.
        var grainFactory = services.GetRequiredService<IGrainFactory>();
        return await grainFactory
            .GetGrain<IRepoContextSelfIndexGrain>(repoId).EnsureRunningAsync(request).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the <see cref="RepoContextStore"/> from the MCP request's service
    /// provider, failing with a clear message when the provider is absent.
    /// </summary>
    /// <param name="context">The MCP request context.</param>
    /// <returns>The resolved store.</returns>
    private static RepoContextStore ResolveStore(RequestContext<CallToolRequestParams> context)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context tool cannot resolve its store.");
        return services.GetRequiredService<RepoContextStore>();
    }

    /// <summary>
    /// Executes a foreground operation while signalling the indexing pacer to yield.
    /// </summary>
    /// <param name="context">The MCP request context.</param>
    /// <param name="operation">The foreground operation to execute while indexing yields.</param>
    /// <returns>The result of the foreground operation.</returns>
    internal static async Task<T> RunInForegroundAsync<T>(
        RequestContext<CallToolRequestParams> context, Func<Task<T>> operation)
    {
        // An agent waiting on a search or a context bundle is the latency that
        // matters, so the indexing pacer yields its next embedding batch, bounded,
        // while the request is in flight (issue #3447). The lease is taken here, at
        // the tool seam, and not inside the search service, because the service is
        // also called by the background warmup, which must not look like foreground.
        using var lease = context.Services?.GetService<RepoContextIndexingPacer>()?.EnterForeground();
        return await operation().ConfigureAwait(false);
    }

    private static RepoContextSearchService ResolveSearchService(RequestContext<CallToolRequestParams> context)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context search tool cannot resolve its service.");
        return services.GetRequiredService<RepoContextSearchService>();
    }

    /// <summary>
    /// Resolves the <see cref="RepoContextBundleService"/> from the MCP request's
    /// service provider, failing with a clear message when the provider is absent.
    /// </summary>
    /// <param name="context">The MCP request context.</param>
    /// <returns>The resolved bundle service.</returns>
    private static RepoContextBundleService ResolveBundleService(RequestContext<CallToolRequestParams> context)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context bundle tool cannot resolve its service.");
        return services.GetRequiredService<RepoContextBundleService>();
    }

    /// <summary>
    /// Resolves the <see cref="RepoContextGraphService"/> from the MCP request's
    /// service provider, failing with a clear message when the provider is absent.
    /// </summary>
    /// <param name="context">The MCP request context.</param>
    /// <returns>The resolved graph service.</returns>
    private static RepoContextGraphService ResolveGraphService(RequestContext<CallToolRequestParams> context)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context graph tool cannot resolve its service.");
        return services.GetRequiredService<RepoContextGraphService>();
    }

    /// <summary>
    /// Resolves the <see cref="IRepoContextUsageRecorder"/> from the MCP request's
    /// service provider, failing with a clear message when the provider is absent.
    /// </summary>
    /// <param name="context">The MCP request context.</param>
    /// <returns>The resolved usage recorder.</returns>
    private static IRepoContextUsageRecorder ResolveUsageRecorder(RequestContext<CallToolRequestParams> context)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context stats tool cannot resolve its service.");
        return services.GetRequiredService<IRepoContextUsageRecorder>();
    }

    /// <summary>
    /// Resolves the shared retrieval readiness state the health probe reports.
    /// <para>
    /// Deliberately <see cref="ServiceProviderServiceExtensions.GetRequiredService{T}"/>
    /// rather than an optional lookup with a healthy default: the registration that
    /// advertises these tools registers this singleton in the same call, so its absence
    /// is a wiring fault. Defaulting to "ready" there would reinstate the exact defect
    /// this probe was changed to remove - a host reporting green because nothing
    /// measured it.
    /// </para>
    /// </summary>
    private static RepoContextRetrievalReadinessState ResolveReadinessState(
        RequestContext<CallToolRequestParams> context)
    {
        var services = context.Services
            ?? throw new InvalidOperationException(
                "The MCP request has no service provider; the repository-context health tool cannot resolve its readiness state.");
        return services.GetRequiredService<RepoContextRetrievalReadinessState>();
    }
}
