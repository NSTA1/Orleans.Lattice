using ModelContextProtocol.Server;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// The repository-context tool module: the <see cref="ILatticeApiMcpToolGroup"/>
/// for <see cref="LatticeApiMcpGroup.RepoContext"/>. It plugs the companion
/// repository-context package into the <c>Orleans.Lattice.Api.Mcp</c> binding's
/// permission-aware discovery core so a caller holding a data read-or-write grant
/// is offered the <c>repocontext_*</c> tools scoped exactly like the built-in
/// groups (per-session discovery, region routing, and the fail-closed
/// authorization gate all come from the core seam - this module adds none of its
/// own).
/// </summary>
/// <remarks>
/// <para>
/// In the default single-repository mode the group contributes the always-on
/// read-only tools (<c>repocontext_health</c>, <c>repocontext_recall</c>,
/// <c>repocontext_scan</c>, <c>repocontext_list_topics</c>,
/// <c>repocontext_search</c>, <c>repocontext_index_status</c>,
/// <c>repocontext_neighbors</c>, <c>repocontext_outline</c>,
/// <c>repocontext_related</c>, <c>repocontext_context</c>,
/// <c>repocontext_stats</c>, and <c>repocontext_claim_status</c>. The read-only
/// path-drift tool <c>repocontext_changed</c> is also contributed when an
/// enforcing workspace guard is registered. When the host opts writes in, the
/// mutating onboarding tool <c>repocontext_bootstrap</c> is added together with
/// <c>repocontext_remember</c>, <c>repocontext_update</c>,
/// <c>repocontext_forget</c>, and the claim trio <c>repocontext_claim</c>,
/// <c>repocontext_renew_claim</c>, and <c>repocontext_release_claim</c>. In
/// workspace mode the read-only <c>repocontext_list_repos</c> is added and the
/// single-repository <c>repocontext_bootstrap</c> is replaced by the mutating
/// <c>repocontext_add_repo</c>, <c>repocontext_reset_index</c>, and
/// <c>repocontext_remove_repo</c>; <c>repocontext_add_repo</c> is withheld when
/// the workspace guard is not enforcing.
/// </para>
/// <para>
/// The tool list is built <b>once</b> in the constructor, so the per-session
/// discovery filter selects from this prebuilt list and never re-materialises a
/// tool per <c>tools/list</c> or <c>tools/call</c>.
/// </para>
/// </remarks>
internal sealed class RepoContextToolGroup : ILatticeApiMcpToolGroup
{
    /// <summary>
    /// Builds the repository-context tool list once. When
    /// <paramref name="enableWrites"/> is <see langword="false"/> (the default)
    /// only the read-only tools are contributed; when <see langword="true"/> the
    /// mutating tools are added.
    /// <para>
    /// When <paramref name="workspaceMode"/> is <see langword="false"/> (the
    /// default) the surface targets a single, host-configured repository: the
    /// mutating onboarding tool is <c>repocontext_bootstrap</c>. When
    /// <see langword="true"/> the host mounts a broad parent workspace read-only
    /// and the client manages repositories dynamically: the read-only
    /// <c>repocontext_list_repos</c> is added, and <c>repocontext_bootstrap</c> is
    /// replaced by the workspace-scoped <c>repocontext_add_repo</c>,
    /// <c>repocontext_reset_index</c>, and <c>repocontext_remove_repo</c>.
    /// </para>
    /// The tools resolve any collaborators from the request service provider at
    /// call time, so no per-session state is captured here.
    /// </summary>
    /// <param name="enableWrites">Whether the mutating repository-context tools are
    /// contributed.</param>
    /// <param name="workspaceMode">Whether the dynamic multi-repository workspace
    /// tools replace the single-repository onboarding tool.</param>
    /// <param name="workspaceGuarded">Whether an enforcing workspace path guard is
    /// registered. When <see langword="false"/> <b>no</b> path-taking tool is
    /// contributed: not <c>repocontext_add_repo</c> in workspace mode, not
    /// <c>repocontext_bootstrap</c> in single-repository mode, and not the
    /// read-only <c>repocontext_changed</c>. All three take an unbounded
    /// caller-supplied path straight from the wire, so an unconfigured guard would
    /// turn any of them into an arbitrary local filesystem read whose contents (or,
    /// for the drift report, whose file names) the caller then receives; the group
    /// therefore withholds each exactly as it withholds the others, and never
    /// substitutes one for another. <c>repocontext_remove_repo</c> is unaffected
    /// - it takes a repository id, never a path, and never touches the working
    /// tree.</param>
    public RepoContextToolGroup(
        bool enableWrites = false,
        bool workspaceMode = false,
        bool workspaceGuarded = true)
    {
        var offerAddRepo = workspaceMode && workspaceGuarded;
        var offerBootstrap = !workspaceMode && workspaceGuarded;
        var capacity = 12
            + (workspaceGuarded ? 1 : 0)
            + (workspaceMode ? 1 : 0)
            + (enableWrites
                ? 6 + (workspaceMode ? (offerAddRepo ? 3 : 2) : (offerBootstrap ? 1 : 0))
                : 0);
        var tools = new List<McpServerTool>(capacity)
        {
            McpServerTool.Create(
                RepoContextToolHandlers.HealthAsync,
                new McpServerToolCreateOptions
                {
                    Name = "repocontext_health",
                    Title = "Repository-context health",
                    Description =
                        "Reports whether the Orleans.Lattice repository-context surface is registered and "
                        + "reachable for the current authenticated caller, and whether retrieval can actually "
                        + "serve. Returns success only when the caller cleared the fail-closed authorization "
                        + "gate. 'available' reports reachability and authorization ONLY: it stays true on a "
                        + "host whose vector plane cannot serve, because capture, recall, and scan still work. "
                        + "Read 'retrievalReady' and 'retrievalPhase' for retrieval capability. 'retrievalPhase' "
                        + "discriminates the two reasons a host answers keyword recall: 'keyword_only' is an "
                        + "intended keyword-only deployment and IS ready, while 'building' is a plane that "
                        + "cannot serve and is NOT - treat its search results as degraded and incomplete. "
                        + "Without repoId this is the same readiness signal the host's /health/ready endpoint reads. "
                        + "Supply repoId for a passive per-repository verdict, its actual blocking reason, "
                        + "vector coverage, ANN phase/generation, breaker and last observed content-tree health. "
                        + "That snapshot is authoritative=false and never runs an embedding, search or recovery probe. "
                        + "Unknown evidence is not empty; a first real query can demonstrate the exact fallback. "
                        + "When the embedded count is pending for a repository with indexing state, the call starts the same "
                        + "single-flight background count refresh repocontext_list_repos does; an id with no indexing state starts none. "
                        + "Read-only.",
                    ReadOnly = true,
                    Destructive = false,
                    UseStructuredContent = true,
                }),
            BuildRecallTool(),
            BuildScanTool(),
            BuildListTopicsTool(),
            BuildSearchTool(),
            BuildIndexStatusTool(),
            BuildNeighborsTool(),
            BuildOutlineTool(),
            BuildRelatedTool(),
            BuildContextTool(),
            BuildStatsTool(),
            BuildClaimStatusTool(),
        };

        // Advertisement follows enforcement. repocontext_changed takes a caller-supplied
        // filesystem path exactly as the two onboarding tools do, and an inert guard bounds
        // none of them, so it is withheld on the same flag rather than being offered as a
        // call that can only be refused.
        if (workspaceGuarded)
        {
            tools.Add(BuildChangedTool());
        }

        if (workspaceMode)
        {
            tools.Add(BuildListReposTool());
        }

        if (enableWrites)
        {
            if (workspaceMode)
            {
                if (offerAddRepo)
                {
                    tools.Add(BuildAddRepoTool());
                }

                tools.Add(BuildRemoveRepoTool());
                tools.Add(BuildResetIndexTool());
            }
            else if (offerBootstrap)
            {
                tools.Add(BuildBootstrapTool());
            }

            tools.Add(BuildRememberTool());
            tools.Add(BuildUpdateTool());
            tools.Add(BuildForgetTool());
            tools.Add(BuildClaimTool());
            tools.Add(BuildRenewClaimTool());
            tools.Add(BuildReleaseClaimTool());
        }

        // Bracket every tool call with a timestamped start / completion line. The
        // decorator forwards name, schema, annotations, and metadata unchanged, so
        // the wrapped list is indistinguishable from the raw tools to discovery.
        for (var i = 0; i < tools.Count; i++)
        {
            tools[i] = new RepoContextToolInvocationLogger(tools[i]);
        }

        Tools = tools;
    }

    /// <inheritdoc />
    public LatticeApiMcpGroup Group => LatticeApiMcpGroup.RepoContext;

    /// <summary>
    /// The mutating repository-context tools. Each writes to, removes from, or
    /// drives an ingest that writes to the store, so a caller holding only a read
    /// grant must neither see nor reach them. The group's coarse capability mask
    /// admits the whole group on any data-plane operation - deliberately wide, so
    /// discovery stays cheap - which without this refinement would advertise the
    /// destructive tools to a read-only caller.
    /// </summary>
    private static readonly HashSet<string> MutatingTools = new(StringComparer.Ordinal)
    {
        "repocontext_remember",
        "repocontext_update",
        "repocontext_forget",
        "repocontext_claim",
        "repocontext_renew_claim",
        "repocontext_release_claim",
        "repocontext_add_repo",
        "repocontext_remove_repo",
        "repocontext_reset_index",
        "repocontext_bootstrap",
    };

    /// <summary>The operations that make a mutating repository-context tool reachable.</summary>
    private const LatticeOperation MutatingOperations =
        LatticeOperation.Write
        | LatticeOperation.Delete
        | LatticeOperation.RangeDelete
        | LatticeOperation.CrdtApply
        | LatticeOperation.AtomicWrite
        | LatticeOperation.BulkLoad;

    /// <inheritdoc />
    public LatticeOperation RequiredOperationsFor(string toolName)
        => toolName is not null && MutatingTools.Contains(toolName)
            ? MutatingOperations
            : LatticeApiMcpGroupCapabilityMap.RequiredOperations(Group);

    /// <inheritdoc />
    public IReadOnlyList<McpServerTool> Tools { get; }

    private static McpServerTool BuildRecallTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.RecallAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_recall",
                Title = "Recall a repository-context entry",
                Description =
                    "Fetches a single repository-context record by its full key - a structural node, a symbol, "
                    + "or an agent memory entry - and returns its flattened fields, tags, links, and remaining "
                    + "life. For a memory entry it also evaluates link staleness: every live structural link (to "
                    + "a file or symbol) is checked against its target's present state, and one whose content "
                    + "digest has drifted, whose target has no live record at all, or for which no digest was "
                    + "ever captured is reported through 'stale' and 'staleLinks'. The subset of 'staleLinks' "
                    + "that points at nothing is also named in 'danglingLinks' - always a subset, never a "
                    + "partition - because the two states have opposite remedies: drift asks the caller to "
                    + "re-read the file, whereas a dangling link (typically a note about code that has not "
                    + "reached the indexed branch) asks it to wait and retry. A key with no live entry returns "
                    + "'exists=false' so the caller can tell an absent or expired entry from an empty one. "
                    + "Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildScanTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ScanAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_scan",
                Title = "Scan a repository-context range",
                Description =
                    "Walks an ordered range of repository-context entries under a scope (all files, packages, "
                    + "or symbols; all memory; or the memory under one topic) and returns one page at a time with "
                    + "an opaque continuation token. Expired and tombstoned entries are never returned. Because a "
                    + "scan is a bulk read it does not evaluate each entry's time-to-live or memory link staleness, "
                    + "so the expiry fields ('expires', 'hasExpired', 'expiresAtUtc', 'remainingSeconds') and the "
                    + "staleness fields ('stale', 'staleLinks', 'danglingLinks') are reported as null ('not "
                    + "evaluated'); call 'repocontext_recall' on a key for its authoritative expiry and "
                    + "staleness. Use the "
                    + "returned token as the next call's 'continuationToken' to page through the whole range. "
                    + "Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildListTopicsTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ListTopicsAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_list_topics",
                Title = "List repository memory topics",
                Description =
                    "Enumerates the distinct agent memory topics available for a repository, each with its live "
                    + "entry count, so an agent can discover what working memory, notes, and decisions have been "
                    + "captured before recalling or scanning them. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildSearchTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.SearchAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_search",
                Title = "Search the repository-context store",
                Description =
                    "Finds the repository-context records most relevant to a natural-language query and returns "
                    + "them hydrated from the store of record, ranked best-first. When an embedding provider and "
                    + "vectors are available it runs a semantic (nearest-neighbour) search, APPROXIMATE BY "
                    + "DEFAULT: it is answered from a persisted approximate index whose recall is bounded, not "
                    + "complete, with published floors of recall@10 >= 0.95 on a clustered corpus and >= 0.55 on "
                    + "an adversarially unclustered one, in exchange for a query cost that is sub-linear in the "
                    + "corpus and survives a restart. A host that needs complete recall configures the exact "
                    + "brute-force scan instead (LATTICE_REPOCONTEXT_SEMANTIC_RETRIEVAL=exact), whose cost is "
                    + "proportional to the corpus. While the approximate index is still building, the exact scan "
                    + "can answer in its place and the response reports the weaker approximate claim rather than "
                    + "over-promising. That fallback is bounded: a corpus too large to scan within the "
                    + "vector-metadata tree's page-fill budget is not gathered, so keyword recall answers with "
                    + "'keyword.vector_plane_unavailable'; and once a gather over that repository has stalled or "
                    + "failed with another capacity-shaped fault, the exact fallback is withheld until a probe or "
                    + "the finished index restores it, keyword recall serves, and the response says so with "
                    + "'keyword.exact_fallback_suppressed'. Without an embedder it "
                    + "degrades to a deterministic BM25 keyword/structural scan over record names and file content, "
                    + "so a query always returns the best available matches instead of failing. The result's 'mode' "
                    + "reports which path answered ('semantic', 'keyword', or 'empty'), and the additive "
                    + "'retrievalPath' says exactly which retrieval path served it and, for a keyword answer, WHY: "
                    + "'semantic.exact' (complete-recall vector search), 'semantic.approximate' (bounded-recall "
                    + "vector search - the default), 'keyword.no_embedder' (no embedding provider is bound - an intended "
                    + "keyword-only deployment, not a fault), 'keyword.vector_plane_unavailable' (an embedder is "
                    + "bound but the vector plane could not serve: unreachable embedder, failed embedding, or no "
                    + "vectors yet because the plane is still building or re-deriving), 'keyword.index_degraded' "
                    + "(the semantic index threw, or none of the candidates it ranked still hydrate), or "
                    + "'keyword.exact_fallback_suppressed' (the plane is not serving and the exact scan that would "
                    + "answer with complete recall is being withheld because a gather stalled or hit another "
                    + "capacity-shaped fault; it retries on its own). Treat the last three "
                    + "as a real capability loss and prefer distinctive identifier-like terms until they clear. "
                    + "Every hit carries a "
                    + "machine-readable 'reasons' list (server-derived, deterministic, ordinal-ordered, bounded, and "
                    + "never null) explaining why it ranked: a semantic hit lists 'semantic', the matched chunk kind "
                    + "('chunk:symbol', 'chunk:file', or 'chunk:memory'), and 'symbol:<fqName>' for a symbol vector "
                    + "or 'topic:<topic>' for a memory vector; a keyword hit "
                    + "lists 'path-name-match', 'symbol:<fqName>', 'tag:<tag>', 'topic-match', 'content-match', and "
                    + "'key-match' for whichever projected fields the query terms hit. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildIndexStatusTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.IndexStatusAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_index_status",
                Title = "Inspect a repository indexing job",
                Description =
                    "Reports the progress of a repository's asynchronous indexing job: its status (None, "
                    + "Running, Completed, or Failed), the phase it is executing (Pending, Walking, Reconciling, "
                    + "Applying, Vectorising, or Done - or Resetting while a repocontext_reset_index sweep tears "
                    + "the index down), the running file and chunk counters, the cumulative "
                    + "index-run count (a run-start tally that rises on every reconcile and back-fill, not a "
                    + "retry counter), and "
                    + "filesEmbedded (stored-file work accumulated across resumed drives, monotonic within "
                    + "one attempt and startedAt, reset only for a fresh job; not corpus coverage), and "
                    + "timing. Because onboarding runs in the background and survives a client disconnect or a "
                    + "host restart, poll this tool with the repository id to follow a long onboarding pass to "
                    + "completion. A repository that was never onboarded reports status 'None'. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildNeighborsTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.NeighborsAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_neighbors",
                Title = "Walk knowledge-linking edges",
                Description =
                    "Walks the typed knowledge-linking edges out of a memory entry and returns the adjacent "
                    + "entries, hydrated from the store of record, as a bounded breadth-first traversal. Follows "
                    + "each entry's link relations (for example 'broader', 'narrower', 'related', 'partOf') up to "
                    + "'depth' hops - optionally restricted to a single 'relation' - and stops once 'maxNodes' "
                    + "distinct neighbors have been collected; 'truncated' is reported only when another unvisited "
                    + "link remained after that cap was reached. A seed "
                    + "key with no live entry returns 'exists=false'; a dangling edge whose target has no live "
                    + "value is still returned with its own 'exists=false' so it is observable. Each walked memory "
                    + "entry has its link staleness evaluated ('stale' / 'staleLinks' / 'danglingLinks'), as "
                    + "'repocontext_recall' does, so the walk surfaces which linked concepts point at drifted "
                    + "code and which point at nothing. Use it to explore "
                    + "the curated concept graph an agent has captured across sessions. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildOutlineTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.OutlineAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_outline",
                Title = "Outline a file's declared symbols",
                Description =
                    "Returns the structural skeleton of one indexed file without reading its body: each symbol "
                    + "the file declares (its kind, signature, and 1-based start/end line span), ordered by "
                    + "position, plus the token cost of reading the whole file under the configured tokenizer "
                    + "profile. It is the cheapest way to grasp a file's shape and decide whether a full read is "
                    + "worth the tokens - prefer it over fetching the file when you only need to know what the "
                    + "file contains and where. The token count is read from the indexed per-file count when "
                    + "present and computed from the stored content projection otherwise; it is reported as null "
                    + "only when the file was never content-processed. A path with no stored file node returns "
                    + "'exists=false' so an absent file is distinguishable from an empty one. This is a pure read "
                    + "over stored records and never touches the workspace on disk. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildChangedTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ChangedAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_changed",
                Title = "Report workspace drift from the index",
                Description =
                    "Reports how the current workspace has drifted from the stored index - the files added, "
                    + "updated, and removed - by comparing each file's content digest against the indexed digest, "
                    + "without invoking git, so it works in any checkout regardless of version-control state. It "
                    + "also lists the indexed files that depend on the changed ones (the reverse-reference impact "
                    + "set), so an agent can see the blast radius of a set of edits before re-indexing. The walk is "
                    + "rooted at the repository's indexed root and reuses the filters it was ingested with, so the "
                    + "report always compares the same path space the index was built in; 'path' is therefore a "
                    + "scope - pass the repository root for the whole tree, or a directory inside it to restrict "
                    + "the report to that subtree. A path outside the indexed root is refused rather than compared. "
                    + "Unchanged files are settled by a stat against the stored size and ingest anchor instead of "
                    + "being re-read, so a whole-repository report stays cheap. The workspace is walked only "
                    + "through the fail-closed workspace boundary, so a supplied path that resolves outside the "
                    + "mounted workspace is refused. Use it to find what an index needs "
                    + "to catch up on, or to scope a review to what actually moved. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildRelatedTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.RelatedAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_related",
                Title = "Find a file's structural neighbours",
                Description =
                    "Resolves the structural neighbourhood of one file so an agent can navigate the code graph "
                    + "without full-file reads: the type-names the file references (its outbound imports), the "
                    + "indexed symbols that reference the file's declarations (its inbound dependents, resolved to "
                    + "the files that declare them), and the test types that cover it (recorded from the "
                    + "'{Name}Tests' / '{Name}Test' naming convention). Dependents and tests are maintained "
                    + "incrementally from a reverse cross-reference projection, so the lookup is a bounded read "
                    + "rather than a whole-repository scan. Edges are keyed by simple (unqualified) type-name, a "
                    + "syntactic approximation: two distinct types sharing a simple name are not disambiguated. A "
                    + "path with no stored file node returns 'exists=false'. This is a pure read over stored "
                    + "records and never touches the workspace on disk. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildContextTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ContextAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_context",
                Title = "Bundle budgeted context for a task",
                Description =
                    "Returns a ranked, explained bundle of source for a natural-language task, packed under a "
                    + "HARD token ceiling in a single call - collapsing the search -> recall -> read loop into one "
                    + "round trip that can never overrun your context budget. It searches the store for the task "
                    + "(semantic when an embedder and vectors are available - APPROXIMATE BY DEFAULT, with bounded "
                    + "rather than complete recall, or exact when the host configures it; otherwise a degraded "
                    + "keyword scan - a "
                    + "keyword bundle is still returned), resolves the top hits to unique files, and packs each at a "
                    + "detail level under the budget: 'paths' (path only), 'outline' (declared-symbol skeleton, "
                    + "reusing the outline projection), or 'slices' (bounded body text). The bundle carries the same "
                    + "additive 'retrievalPath' attribution as repocontext_search ('semantic.exact', "
                    + "'semantic.approximate' - the default, 'keyword.no_embedder', 'keyword.vector_plane_unavailable', "
                    + "'keyword.index_degraded' (the semantic path threw, or no ranked candidate hydrated), or "
                    + "'keyword.exact_fallback_suppressed' (the exact fallback was withheld after a stalled or "
                    + "capacity-shaped gather fault)), so a keyword bundle caused by a real capability loss is "
                    + "distinguishable from one served by an intended keyword-only box. 'auto' (the default) packs "
                    + "the richest level that yields a non-empty bundle and reports the concrete level in 'detail'. "
                    + "Every entry carries its match 'reasons', its exact BPE 'tokenCount', and the whole-file "
                    + "'fullReadTokenCount'. The bundle's 'responseTokens' estimates what the response actually "
                    + "costs you - delivered content plus each entry's JSON envelope and the bundle's own "
                    + "scaffolding, scaled by 3.5 because the MCP SDK serializes every result twice and the "
                    + "second copy is escaped JSON text that tokenizes worse - and never exceeds 'budgetTokens'; "
                    + "an empty bundle (it failed closed, the search matched nothing, or every candidate was "
                    + "already held) reports 0; 'totalTokens' reports the "
                    + "narrower BPE sum of the packed source text alone. A unit is a descriptor, not a second copy "
                    + "of the text: an entry's 'content' is the join of its units, so the text ships exactly once. "
                    + "When even the cheapest entry does not fit, it FAILS CLOSED: 'entries' is "
                    + "empty and 'retryBudgetTokens' reports a budget guaranteed to admit at least one entry on a "
                    + "retry (null when the search matched nothing, so no larger budget would help). 'truncated' "
                    + "flags a bundle that dropped lower-ranked candidates. The 'top', 'responseBudgetTokens', and "
                    + "'detail' arguments are validated and clamped, never trusted to drive unbounded work. "
                    + "REUSE ECONOMICS: never pay twice for context you already hold. Each delivered unit (a path "
                    + "pointer, a body span, or an outline symbol) carries a stable opaque 'receipt', and each entry "
                    + "a per-version 'contentHash'. Hand receipts back in 'seen' to suppress exactly those units (the "
                    + "rest of the file still arrives), or assert 'known' whole-file possession as 'path@hash'. Pass a "
                    + "'session' to persist this bookkeeping across calls: the session auto-suppresses units it "
                    + "already delivered and validates 'known' claims. A whole-file claim is honoured ONLY for a "
                    + "version actually delivered as a complete body, so partial evidence can never be promoted to "
                    + "whole-file possession. Suppressed content is acknowledged in 'reused' and is never charged "
                    + "against 'top' or the token budget. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildStatsTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.Stats,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_stats",
                Title = "Repository-context usage summary",
                Description =
                    "Reports an aggregate summary of the repository-context surface's own usage over a bounded "
                    + "recent window, so a team can see whether the surface actually reduces context cost. Returns "
                    + "only summed token figures over the answered repocontext_context bundles, the one call it "
                    + "records: how many were answered ('calls'), the estimated response tokens they spent "
                    + "('responseTokens', each bundle's own wire-cost estimate), the whole-file read tokens they "
                    + "conservatively replaced "
                    + "('readsReplacedTokens' - credited only for delivered whole-file-equivalent content, never for "
                    + "discovery or partial detail or content the caller already held), the net tokens saved "
                    + "('netSavedTokens' - signed: 'readsReplacedTokens' minus 'responseTokens', so it is negative "
                    + "when the responses cost more than the reads they replaced), and the window length "
                    + "('windowSeconds'). It carries no body, query, path, "
                    + "or repository identity - aggregate figures only. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildBootstrapTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.BootstrapAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_bootstrap",
                Title = "Bootstrap a repository into the context store",
                Description =
                    "Onboards a codebase into the repository-context store so an agent starts from a "
                    + "populated, queryable baseline instead of empty memory. Walks the repository at "
                    + "'repoRoot', records a structural node and content digest for every file under the "
                    + "'repoId' keyspace, and reconciles the scan against the stored records. Idempotent and "
                    + "resumable: re-running on an unchanged repository is a no-op, a changed repository "
                    + "updates only changed files and prunes deleted ones, and an interrupted run resumes "
                    + "without duplication. Starts asynchronously and returns at once with the job's initial "
                    + "progress; the walk continues in the background and survives a client disconnect or a "
                    + "host restart, so poll 'repocontext_index_status' with the same 'repoId' to follow it to "
                    + "completion. Fails closed: offered only to a caller who cleared the authorization gate "
                    + "and for whom the host opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildListReposTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ListReposAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_list_repos",
                Title = "List registered repositories",
                Description =
                    "Lists every repository currently registered in the context store, each with the "
                    + "filesystem root it was indexed from, its "
                    + "last-ingested marker and recorded file count, in ascending id order. Use it to discover "
                    + "which repositories under the mounted workspace are queryable before recalling, scanning, "
                    + "searching, or removing one. Read 'indexedRoot' before you trust an id: an id does not "
                    + "imply the tree it is about, because a repository's id defaults to the final segment of "
                    + "the path it was registered from, so a git worktree registered from the wrong workspace "
                    + "root indexes under the BASE repository's id while every record in it describes the "
                    + "worktree. In that state the marker, the file count and search ranking are all genuinely "
                    + "healthy and none of them is about the tree you mean, so the root is the only field that "
                    + "distinguishes it - check that it is the repository you intend rather than a worktree or "
                    + "a sibling. It is absent for a repository that was never indexed or whose index was "
                    + "reset. It enumerates committed, materialised structural records, "
                    + "which is a different source from the live progress counters 'repocontext_index_status' "
                    + "reports: a repository still in its first ingest can already show status 'Running' there "
                    + "while it is absent here - and not yet answering scan or search - until its structural "
                    + "records materialise, so treat 'repocontext_index_status' as the authority for an "
                    + "onboarding still in progress. The per-row marker and file count are likewise best-effort "
                    + "while an ingest runs, and 'embeddedVectorCount' is served from the last completed "
                    + "membership scan rather than measured on demand: it is absent when no scan has completed "
                    + "yet (which is not the same as zero), and 'embeddedVectorCountPending' is true whenever "
                    + "a refresh is outstanding - expect that throughout an active ingest, and poll again once "
                    + "it settles for an exact figure. 'embeddedVectorCountAsOf' is the UTC start of the "
                    + "completed scan that produced the served count, absent until one completes and carried "
                    + "unchanged while pending, so even hours of count lag are explicit. It is a scan-time "
                    + "anchor, not a transactional snapshot or a live ANN vector count. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildAddRepoTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.AddRepoAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_add_repo",
                Title = "Add a repository under the workspace",
                Description =
                    "Registers a repository under the mounted read-only workspace and starts indexing it, "
                    + "so it becomes queryable through recall, scan, and search. This is the workspace-mode "
                    + "onboarding tool - prefer it over any separate bootstrap step. Supply 'path' pointing at a "
                    + "repository under the workspace root; a path that resolves outside the workspace (via '..' "
                    + "or a symbolic link) is rejected. Omit 'repoId' to derive it from the final path segment. "
                    + "Walks the tree, records a structural node and content digest per file, and reconciles the "
                    + "scan against the store: idempotent and resumable, so re-adding an unchanged repository is "
                    + "a no-op and a changed one updates only what changed. Starts asynchronously and returns at "
                    + "once with the job's initial progress; the walk continues in the background and survives a "
                    + "client disconnect or a host restart, so poll 'repocontext_index_status' with the "
                    + "repository id to follow it to completion. Fails closed: offered only to a caller who "
                    + "cleared the authorization gate and for whom the host opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildResetIndexTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ResetIndexAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_reset_index",
                Title = "Reset a repository's code index and preserve its agent memory",
                Description =
                    "Drops a repository's code index and its derived planes - the structural, symbol, content, "
                    + "cross-reference, session, and every vector tree - and leaves the durable agent-memory "
                    + "records for that repository intact. Use it to repair a "
                    + "wedged, stale, or corrupt code index without discarding notes, decisions, and gotchas: "
                    + "the repository stays registered AND stays listed by 'repocontext_list_repos', now "
                    + "reporting no ingest, no file count, and no indexed commit, which is exactly the state "
                    + "it is in. That matters because 'repocontext_list_repos' is how a caller resolves a "
                    + "repository id, so a reset repository whose memory was deliberately preserved stays "
                    + "discoverable rather than reachable only by an id you already knew. A subsequent "
                    + "'repocontext_add_repo' rebuilds the "
                    + "index and its vectors from the working files and repopulates those fields, and the "
                    + "surviving memory records are "
                    + "re-embedded on the next indexing pass. The working tree on disk is never touched. "
                    + "Resetting an unknown repository is a no-op that reports zero deletions and does not "
                    + "register it. This is a "
                    + "lighter-consent operation than 'repocontext_remove_repo': it does not destroy "
                    + "store-of-record memory, and 'repocontext_remove_repo' remains the verb for that - and "
                    + "remains the only verb that drops a repository from the listing. The reset reports its "
                    + "own lifecycle through 'repocontext_index_status' (Running in phase Resetting while it "
                    + "sweeps, then Completed or Failed), and its sweep is bound to the host, not to this call: "
                    + "if the call times out or the connection drops, the reset keeps running, so poll "
                    + "'repocontext_index_status' rather than re-running it. Only a host restart interrupts it, "
                    + "leaving it Running/Resetting; re-running the reset, which is idempotent, finishes it. Fails "
                    + "closed: offered only to a caller who cleared the authorization gate and for whom the "
                    + "host opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildRemoveRepoTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.RemoveRepoAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_remove_repo",
                Title = "Remove a repository from the context store",
                Description =
                    "Removes every record for a repository from the context store - its structural nodes, "
                    + "agent memory, and vector data - and drops it from 'repocontext_list_repos'. The working "
                    + "tree on disk is never touched; only the indexed context is forgotten. Removing an unknown "
                    + "repository is a no-op that reports zero deletions. Fails closed: offered only to a caller "
                    + "who cleared the authorization gate and for whom the host opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildRememberTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.RememberAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_remember",
                Title = "Remember a repository memory entry",
                Description =
                    "Creates or updates an agent memory or decision entry under a repository topic, with an "
                    + "optional time-to-live. Omit 'id' to create a new entry with a generated id; supply an "
                    + "existing 'id' to merge into it in place using CRDT semantics rather than a blind "
                    + "overwrite. When no explicit 'ttlSeconds' is given, a newly created entry inherits the "
                    + "repository's default memory TTL if one is configured, otherwise it is durable. Fails "
                    + "closed: offered only to a caller who cleared the authorization gate and for whom the host "
                    + "opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildUpdateTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.UpdateAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_update",
                Title = "Update a repository-context record",
                Description =
                    "Patches scalar fields and tags on an existing structural or memory record using CRDT-merge "
                    + "semantics: each field is applied as a last-writer-wins register at a fresh logical tick and "
                    + "merged into the current record, so concurrent updates converge instead of clobbering each "
                    + "other. Any remaining time-to-live on the record is preserved. Fails if no record exists at "
                    + "the key. Fails closed: offered only to a caller who cleared the authorization gate and for "
                    + "whom the host opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildForgetTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ForgetAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_forget",
                Title = "Forget a repository-context entry",
                Description =
                    "Removes a repository-context entry. By default it hard-deletes the entry immediately; set "
                    + "'lapse' to true to instead re-write it with a short time-to-live (default 60 seconds) so it "
                    + "lapses on its own, which lets concurrent readers drain gracefully. On a memory entry whose "
                    + "value decodes, the lapse is merged with the expiry the entry already carries by keeping the "
                    + "later of the two: it lapses a durable entry, but it cannot shorten one whose existing expiry "
                    + "is later than the lapse window. Any other lapse - a non-memory record, or a memory entry "
                    + "that cannot be decoded - re-writes the entry directly with the lapse expiry, replacing any "
                    + "expiry it carried. Either way 'expiresAtUtc' reports the expiry actually in force. "
                    + "A lapse succeeds even "
                    + "when the stored value is malformed and cannot be decoded - retiring a record does not "
                    + "require reading it, so a corrupt entry is recoverable without the hard delete that would "
                    + "destroy it - and that case is reported back as 'undecodable', so a store can never quietly "
                    + "shed records it could not read. Fails closed: offered "
                    + "only to a caller who cleared the authorization gate and for whom the host opted writes in. "
                    + "Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildClaimTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ClaimAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_claim",
                Title = "Claim a repository-context memory record",
                Description =
                    "Claims a memory record for exclusive authorship and returns the fencing token that every "
                    + "later write under the claim must present, so two agents working the same backlog cannot "
                    + "both believe they own an item. It introduces no locking scheme of its own: mutual "
                    + "exclusion, first-in-first-out fairness, the bounded lease, expiry reclaim, and the "
                    + "strictly increasing fencing token all come from the cluster's distributed lock, and this "
                    + "tool records the granted token on the record as a fencing high-water mark. Losing a race "
                    + "is reported, not thrown: the result carries 'granted=false' with a 'reason' of "
                    + "'contended' (already claimed and no wait was requested), 'timeout' (the wait elapsed "
                    + "while queued), or 'missing' (no such record). Omit 'maxWaitSeconds' to fail fast, which "
                    + "is what a work-stealing agent wants; supply it to queue. Omitting 'leaseSeconds' requests "
                    + "the cluster's configured default, which is deliberately short because a caller that named "
                    + "no lease length is exactly the caller that should not hold a long one - pass an explicit "
                    + "length for work that will outlast it. The granted lease is clamped to "
                    + "the cluster's configured maximum, so honour the returned 'leaseSeconds' and "
                    + "'leaseExpiresAtUtc' rather than the length you asked for, and renew before it lapses - "
                    + "an expired lease is reclaimed and the next claimant is granted a strictly higher token "
                    + "that fences your writes out. Claims are supported on memory records only, because the "
                    + "fencing check is enforced on the memory record's own write path. Fails closed: offered "
                    + "only to a caller who cleared the authorization gate and for whom the host opted writes "
                    + "in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildRenewClaimTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.RenewClaimAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_renew_claim",
                Title = "Renew a repository-context claim",
                Description =
                    "Extends the lease on a claim the caller already holds, without changing its fencing token, "
                    + "so a long-running agent keeps its claim alive rather than having it reclaimed mid-task. "
                    + "ALWAYS pass 'leaseSeconds' explicitly: omitting it does not preserve the lease you are "
                    + "holding, it requests the cluster's configured default, which is deliberately short, so "
                    + "renewing a long claim without a length silently shortens it. That case is reported as "
                    + "'leaseShortened=true' with the prior expiry in 'previousLeaseExpiresAtUtc', because it is "
                    + "otherwise indistinguishable from a healthy renew - both are 'granted=true'. Treat it as a "
                    + "signal to renew again with an explicit length, not as success. "
                    + "A renew presenting a token that no longer holds the lock returns 'granted=false' with "
                    + "reason 'superseded' rather than throwing: that is the authoritative signal the holder was "
                    + "fenced out - typically because its lease lapsed and the next waiter was granted a higher "
                    + "token - and it must stop writing and re-claim rather than continue. Fails closed: offered "
                    + "only to a caller who cleared the authorization gate and for whom the host opted writes "
                    + "in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildReleaseClaimTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ReleaseClaimAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_release_claim",
                Title = "Release a repository-context claim",
                Description =
                    "Releases a claim, handing the record to the next waiter in the lock's queue and marking "
                    + "the record's claim as no longer live so unfenced writes are admitted again. It never "
                    + "lowers the fencing high-water mark, so a released token stays refused: write every result "
                    + "you owe the record BEFORE releasing, because a write presenting a released token is "
                    + "rejected. Idempotent and safe to retry - releasing a token the record's claim has moved "
                    + "past is a no-op reported as 'released=false' with reason 'stale', as is a release against "
                    + "a key with no record ('missing') or a record that was never claimed ('unclaimed'), never "
                    + "an error. "
                    + "Fails closed: offered only to a caller who cleared the authorization gate and for whom "
                    + "the host opted writes in. Destructive.",
                ReadOnly = false,
                Destructive = true,
                UseStructuredContent = true,
            });

    private static McpServerTool BuildClaimStatusTool()
        => McpServerTool.Create(
            RepoContextToolHandlers.ClaimStatusAsync,
            new McpServerToolCreateOptions
            {
                Name = "repocontext_claim_status",
                Title = "Inspect a repository-context claim",
                Description =
                    "Reports the claim recorded on a memory record - whether a claim is live, its fencing "
                    + "token, the highest released token, and the owner and region that took it - alongside the "
                    + "live status of the distributed lock that grants it ('isHeld', 'lockFencingToken', "
                    + "'leaseExpiresAtUtc', and the number of agents queued behind it). Use it to see who holds "
                    + "an item and how deep the queue is before deciding to wait. The answer is a point-in-time "
                    + "observation, never an entitlement: 'authoritative' is always false, because a claim can "
                    + "lapse or be superseded between this read and your next write. Only "
                    + "'repocontext_claim' grants the right to write, and only the fencing check on the write "
                    + "path enforces it - never gate a write on this tool's answer. Read-only.",
                ReadOnly = true,
                Destructive = false,
                UseStructuredContent = true,
            });
}
