---
applyTo: "src/lattice.api.mcp/**,src/lattice.api.mcp.apps/**,src/lattice.api.mcp.repocontext/**,src/lattice.api.mcp.repocontext.replication/**,src/lattice.api.mcp.telemetry/**,src/lattice.api.mcp.telemetry.azure/**,src/lattice.explorer/**,src/lattice.explorer.entra/**,src/lattice.explorer.entra.web/**,src/lattice.replication/**,src/lattice.replication.grpc/**,src/lattice.membership/**,src/lattice.membership.entra/**,src/lattice.membership.entra.graph/**,src/lattice.membership.oidc/**,src/lattice.api.auth/**,src/lattice.api.auth.grpc/**,src/lattice.auth/**,src/lattice.api.replication/**,src/lattice.api.replication.grpc/**,src/lattice.api.telemetry/**,src/lattice.api.telemetry.grpc/**,src/lattice.apps/**,src/lattice.api.apps/**,src/lattice.api.apps.grpc/**,src/lattice.tenancy/**,src/lattice.api.tenantadmin/**,src/lattice.api.tenantadmin.grpc/**"
---

# Security Boundaries and Invariants

These are load-bearing security invariants for the auth, membership, replication,
telemetry, MCP, Explorer, installable-app, and delegated tenant access control surfaces. They were established by the v8 security
hardening epic (#1270, sub-issues #1264-#1269). Do not regress them, and apply the
cross-cutting principles below to any new code on these surfaces. When you touch a
seam named here, re-read the invariant before changing it.

## Which packages this file governs

The `applyTo` list in the front matter names **one entry per package directory**,
because the glob matches path segments: `src/lattice.api.mcp/**` descends into
`src/lattice.api.mcp/`, and does **not** match the sibling directory
`src/lattice.api.mcp.repocontext/`. The dots read as nesting to a human and as an
ordinary character to the matcher, so every member of a governed family has to be
listed by name.

**The list is therefore not self-maintaining.** A package added to a governed
family tomorrow is ungoverned the moment it is created, and the failure is silent:
nothing is red, the instructions simply never attach. `SecurityInstructionsCoverageTests`
(in `test/lattice/Hygiene/`) is what makes that loud - it enumerates `src/`, and
fails the build for any directory whose name extends a listed package name by a dot
suffix without itself being listed. When you add such a package, add it here; the
gate will tell you if you forget.

## Cross-cutting principles

1. **Fail closed.** Every security gate denies on ambiguity, parse failure, missing
   context, or a null collaborator - it never falls through to allow. An
   unparseable matcher, a null `HttpContext`, a null authorizer, or an
   unresolvable principal is a denial, not a pass. New gates must have an explicit
   deny/allow decision on every branch, with deny as the default arm.
2. **Never trust peer- or wire-supplied classification.** Anything a remote peer or
   client can set (a replication batch's declared merge-mode, a tree id, a metric
   name, a requested tool) is re-resolved or re-validated locally against
   authoritative local state before it is honoured. The wire value is an assertion
   to check, never a fact to act on.
3. **Enforce at the single narrowest seam every path funnels through.** Put the
   check where all transports and callers converge (the applier, not each transport
   handler; a shared lock-step gate consulted at every enforcement point), so one
   well-tested rejection covers all current and future entry points. Do not scatter
   partial checks per transport.
4. **Isolate security context per request / per circuit.** Credential, auth-session,
   and connection state is scoped to the request or Blazor circuit, never a process
   singleton, and no singleton or hosted service may capture that scoped graph (a
   captive dependency silently re-globalises it). Adding a service on these surfaces
   requires auditing its lifetime and everything it captures.
5. **No dead security config.** A configuration flag or option that claims to
   enforce must be wired to real enforcement and covered by a test that proves the
   enforcement fires (and that it is skipped when the flag is off). Do not add a
   security knob that does nothing.
6. **Security hot paths keep the allocation bar.** Fail-closed and steady-state
   security paths allocate nothing avoidable: static/cached header value sets, a
   cached denied `Task`, span-based matching over substring allocation. Allocate
   only on the cold reject/diagnostic path, and comment any intentional allocation.
7. **Classify a gRPC call by the method it was routed to, never by its raw path.**
   ASP.NET Core endpoint routing matches a request path case-insensitively, so a call
   sent to a re-cased path reaches the canonical handler while
   `ServerCallContext.Method` reports the path as sent. An ordinal test of that raw
   path let such a call skip a server interceptor's authentication or authorization
   entirely. Every server interceptor resolves the method through its package's
   `GrpcRoutedMethod.Resolve` (the routed endpoint's `GrpcMethodMetadata`) before it
   scopes, exempts or describes a call.

## Surface-specific invariants

### Authorization decision (`src/lattice.auth`)
- A matched operator-layer rule (every id outside `tenant:`, including `Tree:*`
  and `app:`) is final, allow or deny. The tenant layer runs only when no operator
  rule matches, only on a tenant data tree `t/{tenant}/{name}`, and only with that
  tree owner's rules; a range filter composes the two layers per key on operator
  coverage, not on the operator rule's effect.
- `Telemetry` and `AppInstall` are conferred only by a tree-scope allow on
  `LatticeScope.ClusterWideTreeId` (`Telemetry` also by a platform allow over one
  tenant's capability scope), never by a key or prefix rule on the sentinel, a
  data-plane grant, the tenant layer or the default effect. An unmatched
  control-plane request is denied whatever the default effect, a key-filtered
  allow is refused where a whole-scope allow is required, and bootstrap
  administrators are the one root of trust. A batch is authorized only when every
  (tree, key) pair is, before any intent is placed.
- These are model-checked by `spec/auth-decision/` (`AuthDecision`), which also
  publishes the `Allowed(caller, op, scope)` contract the other authorization
  modules assume; its refinement note names the detector test for each guard.

### Orleans gateway trust boundary (`src/lattice`, `src/lattice.auth`)
- The Orleans client gateway port admits **trusted infrastructure only**;
  untrusted callers use the gRPC and HTTP facades. Orleans does not authenticate
  the client id a gateway connection announces, so the capability-stripping
  filter's `hosted-{silo}` recognition (own address or live member) is a
  plausibility check, not authentication: a client that names a live silo's
  hosted id keeps the reserved capability keys (#5346,
  `HostedClientProvenanceGapIntegrationTests`). Never describe that check as
  authenticating provenance, and never add a capability path that relies on it
  alone.
- `AddLatticeAuth` registers `GatewayTrustBoundaryWarner`, which warns at
  start-up when a gateway has no inbound connection middleware (no TLS). Orleans
  keeps `UseTls`'s `TlsOptions` in a closure, not in DI, so the client-certificate
  mode is not observable; with middleware present the warner logs that it cannot
  verify the mode. Do not upgrade that log to a positive assurance.

### MCP tool authorization (`src/lattice.api.mcp`)
- The tool authorizer is consulted at **both** enforcement points - `tools/list`
  advertisement (session configurator) and `tools/call` invocation (credential
  stamping tool) - through one shared **lock-step** gate. A tool that is hidden at
  advertisement must also be unreachable at invocation, and vice versa.
- The gate is **fail-closed**: a null `HttpContext` or null authorizer denies. The
  default `DenyAllMcpAuthorizer` means tools are denied until a host explicitly opts
  in a permissive authorizer. This is secure-by-default; do not add an implicit
  allow fallback.
- The `lattice_capabilities` meta-tool is the only ungated advertisement; do not
  widen the ungated set. `lattice_list_regions` is advertised only to a caller
  holding a facade grant, and its invocation re-checks that grant as well as the
  authorizer, because a session's tool collection outlives a revocation (#6205).
- Discovery must not advertise a capability the caller does not hold. The two
  scopeless operations, which name no tree (`LatticeOperation.Telemetry` and
  `LatticeOperation.AppInstall`), are carried only from an Allow rule written at
  cluster-wide scope - a tree-kind scope on `LatticeScope.ClusterWideTreeId`, as
  `LatticeScope.ClusterWide()` writes it - never from a rule scoped to one tree, and
  never from a key- or prefix-kind rule on the cluster-wide tree id, none of which
  can confer a scopeless capability at the gate (#3645, #3863, #4082). Inside a
  group the caller may use, the reported operations also set a per-tool minimum,
  applied unconditionally: a tool is withheld when the caller holds none of the
  operations it requires, and an access set that carries no granted operation
  reaches no tool at all, because missing evidence is a denial (#4082). So a caller
  holding only a read grant is offered neither a mutating data tool (#3863) nor a
  mutating repository-context tool.
- An asserted active tenant is validated, never trusted. The region catalog
  re-resolves the caller-supplied assertion (the `lattice-active-tenant` header by
  default) through `ITenantContextResolver` - the validating seam the data plane
  uses - and honours it only when the resolved tenant matches; a refused or
  unresolvable assertion degrades to the current region alone and is never
  echoed back (#3645).
- Client-error text is untrusted. Every client-error message a tool call raises -
  a missing, malformed or unknown argument, refused content, an unknown record -
  is sanitized once, at the credential-stamping tool every call funnels through,
  before it is echoed to the caller or written to the log: control characters and
  the Unicode line and paragraph separators are replaced and the text is truncated
  to a fixed length, so caller content can neither forge a log record nor choose
  its size (#4056). Unknown argument names are further reduced to a safe character
  set, truncated, and capped in number (#3972). An authorization denial is never
  marked as a client error; it surfaces as a denial.
- These are model-checked by `spec/mcp-tool-auth/` (`McpToolAuthorization`), over
  the `Allowed(caller, op, scope)` contract of `spec/auth-decision/`; its
  refinement note names the detector test for each guard.

### Telemetry metric-name allow-list (`src/lattice.api.telemetry`, consumed by `src/lattice.api.mcp.telemetry`)
- The PromQL `__name__` / metric-name allow-list fails closed: an unparseable,
  ambiguous, or non-exact-match `__name__` matcher is treated as **not** on the
  allow-list (deny), never as a bypass. Label-matcher parsing must not offer a path
  that evades the allow-list.
- A `*`-wildcard allow-list entry admits a name only by whole-name match: it is
  anchored with `\z` rather than `$` (which also matches before a trailing newline)
  and compiled without `Singleline`, so a name carrying a newline is refused in any
  position, and it compiles with `RegexOptions.NonBacktracking` because the names
  it tests are caller-supplied (#3929).
- Match `__name__` label names via span comparison; only allocate a substring on the
  actual matched-name path, never for every in-brace label.
- The allow-list (`TelemetryMetricAccessPolicy`) and the PromQL matcher parsing
  (`PromQlMetricExtractor`) live in the telemetry facade and are applied through
  `TelemetryQueryAuthorizer`. The MCP telemetry tools and the facade's query catalogue
  both authorize through that one authorizer, so harden it there, not in a binding.
- The allow-list narrows; it never authorizes. Its default `ReadAll` posture admits
  every metric name, so every MCP telemetry tool first checks the cluster-wide
  `LatticeOperation.Telemetry` capability through
  `TelemetryAccessAuthorizer.AuthorizeClusterTelemetryAsync` - the seam the
  transport-neutral `ILatticeTelemetry` facade also consults - before any backend
  call or range-guardrail evaluation, and applies the allow-list only after it
  (#3645). Discovery decides only which tools are offered; a tool gated only there
  is not gated at all, because a tool name is guessable.
- A `Telemetry` grant can be confined to one tenant: a platform rule over
  `LatticeScope.TenantCapability(tenant)`, the tenant's control-plane capability id
  `_lattice_tenant_admin_{tenant}` (#5582). Only the curated facade honours it, through
  `TelemetryTenantScopeResolver.AuthorizeAsync`: it tries the cluster-wide capability
  first, then the capability scope of the caller's *validated* active tenant (resolved
  through `ITenantContextResolver`, never a request field; the default tenant has no
  such scope), and the tenant it authorizes is the tenant it pins, so a confined grant
  never widens and never consults platform-operator validation. That pinning is safe
  only because every series selector in every catalogue template carries the `$scope$`
  slot (`TelemetryTemplateScopeGateTests`) and the `tenant` label is derived from the
  tree id where a series is published, never caller-supplied. The MCP telemetry tools
  evaluate caller-supplied PromQL that cannot be pinned, so they stay cluster-wide
  only; do not route them through the confined grant. `Admin` and `Telemetry` on the
  capability id are independent, and tenant-tier rules never carry `Telemetry`.

### Replication receiver enrollment gate (`src/lattice.replication`)
- The receiver gate lives at the **applier seam** (`ReplicationApplier.ApplyAsync` /
  `ApplyOriginRunAsync`), not any per-transport push handler, so every transport is
  covered by one rejection.
- A tree **not locally enrolled** for replication is **dropped** (no dead-letter - a
  non-enrolled tree id is peer-controlled and parking it would let a peer spawn
  unbounded dead-letter activations).
- A tree that **is** enrolled but whose **wire merge-mode disagrees** with the
  locally-resolved mode is **dead-lettered** (bounded, safe to park).
- The local merge-mode is **always re-resolved locally**; the wire header's mode is
  never trusted. The mode is a per-batch header field, so classify once per run, not
  per entry.
- Inbound per-peer contact (`ReplicationPeerStats`, the inbound gauges and the
  peer-status report) is recorded only for a run the gate **admitted**, through the
  same rule (`ReplicationInboundAdmission`) the gate uses, on every receive path
  including the dead-letter decorator's single-entry and per-entry branches (#4021).
  The inbound rows are capped, because an admitted run's origin id is still the
  peer's own claim; a new pair beyond the cap is not recorded.
- These are model-checked by `ReplicationAdmission` in `spec/replication-admission/`,
  whose merge mode is an open set of write classes; its refinement note names the
  detector test for each guard.

### Replication origin binding (`src/lattice.replication`, `src/lattice.replication.grpc`)
- A body-declared origin cluster id is never an authorization input on its own.
  The gRPC receiver refuses a data-plane call that consumes one (push,
  content-manifest exchange, peer high-water-mark read), and every saga control
  call, unless the transport-stamped origin header is present and names the same
  cluster; an absent header is refused rather than tolerated (#3893). A push is also
  refused when any entry of its batch names an origin other than the batch's
  (`ReplicationAdmittedPeer.EnsureEntriesFromCaller`), because the applier keys the
  high-water mark, dedupe and inbound contact on each entry's own origin; no conforming
  sender relays, so the sender is the only origin a receiver accepts from it (#6220).
- `LatticeReplicationSecurityOptions.BindCredentialToOriginCluster` defaults to
  `true` (#4082). With it on, the receiver's gRPC authentication interceptor also
  requires the presented credential to equal the secret this cluster would itself
  use to call the claimed origin
  (`ILatticeReplicationSecretSource.GetOutboundSecretAsync`), so the claimed origin
  is authenticated rather than self-asserted - matching the flat accepted-secret set
  proves only that the caller holds some accepted secret. A missing origin, an
  origin with no configured secret, and a mismatch are one indistinguishable
  `PermissionDenied`, compared in constant time. An estate running an asymmetric
+
+  origin for any security decision.
  origin for any security decision.
- Every method bound on the replication gRPC host is registered with one
  admitted-peer seam (`ReplicationAdmittedPeer`) under its admission class, and the
  interceptor refuses a method of the replication services the seam does not
  register (`Unimplemented`, before any credential). A new cross-cluster service
  registers its methods and calls the seam's checks
  (`ReplicationAdmittedPeer.EnsureDeclaredOriginIsCaller`,
  `ReplicationAdmittedPeer.CredentialBoundOrigin`) rather than re-implementing
  them. `ReplicationAdmittedPeerTests` enumerates every bound method and fails on an
  unregistered one. This is model-checked by `ReplicationOriginBinding` in
  `spec/replication-admission/`; its refinement note names the detector test for
  each guard and the gaps it does not yet close.
- A coordinated-restore participant acting on a **remote** coordinator's saga runs
  its restore steps under system origin (peer authority), because the operator was
  authorized on the coordinator cluster and the saga carries no user identity
  (#5443). `RestoreParticipant.HasPeerAuthority` grants it only when every seam is
  wired, the received coordinator id - the credential-bound origin the saga service
  stamped, never a body value - is a remote cluster in the current replication
  topology, the target (or each set member) is locally enrolled, and every tree the
  backup chain was captured from is the target or a locally replicated tree
  (`RestoreAdmissionReport.SourceTreeIds`; an empty list is unknown and refused).
  A failed elevated probe and an unreplicated source return the same refusal text to
  the peer, so the elevated probe is not an existence oracle, and a commit that must
  rebuild a lost shadow re-checks the sources before replaying anything.
  Anything else runs as the ambient caller and is authorized as such, including this
  cluster's own coordinator - with one exception (#5506): a commit or abort of this
  cluster's **own** saga runs under system origin
  (`RestoreParticipant.ResolveStepAuthorityAsync`) only on two pieces of local
  evidence, never on a request field. The first is the decision: this cluster's own
  `CrossClusterSagaCoordinatorGrain` for the saga id has durably recorded the matching
  decision (Commit for a commit, Abort for an abort), read from its immutable status
  snapshot; a coordinator that never started the saga, an undecided one, and a
  status read that fails all grant nothing. The second is the cached shadow: only a
  shadow build that succeeded in this process, authorized as its caller (`Restore`
  over the target and `Backup` over every captured source), puts it there, and the
  elevated step acts only on that shadow, never on a tree or backup the request
  names. The request's `CoordinatorClusterId` only selects which check applies, and
  a commit that names this cluster without a durable Commit decision is refused
  (`UnauthorizedAccessException`) before any fence or swap, whatever identity it
  arrives with, because no commit legitimately precedes the decision and cutting
  over a saga a peer may still abort breaks cross-cluster atomicity. An abort
  without a durable Abort decision is not refused (an operator compensating is the
  repair path) but runs as the ambient caller. The exception exists because the
  decision is redelivered by the coordinator's keepalive reminder or the
  participant's fence expiry with no user identity, and refusing it as anonymous
  after the write fence engaged left the tree fenced with the saga unable to finish.
  A participant that lost the cache rebuilds as the ambient caller; a missing
  options seam is a refusal. A failed cutover unblocks the
  tree's local writes before the failure propagates, so the decision is redelivered
  without the tree staying fenced. Do not widen it to other saga participants, or
  move it to the saga service or participant grain, where it would elevate
  host-registered participants too. This is model-checked by `RestorePeerAuthority`
  in `spec/replication-admission/` (`PeerAuthorityBounded`,
  `OwnSagaCommitNeedsDurableDecision`, `NoStrandedFence`), over the admitted-peer
  seam `ReplicationOriginBinding` checks; its refinement note names the detector
  test for each guard and the gaps it does not yet close.

### Identity-directory validation (`src/lattice.membership`, `src/lattice.api.auth`)
- Administrative membership-reference create paths (`UpsertGroupAsync`,
  `AddMemberAsync`) validate the supplied principal id against the identity
  directory when `LatticeIdentityDirectoryOptions.ValidationRequired` is set **and**
  a real provider is active (`DirectoryAvailable`, i.e. not `NullIdentityDirectory`).
- Rejection is fail-closed via `LatticeDirectoryValidationException` (an
  `ArgumentException`, so the gRPC layer maps it to `InvalidArgument` with no
  transport edit): an unresolvable id or a kind mismatch (User vs Group) is denied
  before any system-origin write.
- Ordering is fixed: authorize, then validate, then the system-origin write. Do not
  reorder validation after the write.
- The tenant administration facades apply the same gate - a real provider active and
  `ValidationRequired` set - before their writes: tenant creation and delegated
  tenant-admin grants (`LatticeTenantAdmin`, `LatticeTenantAccessAdmin`) require the
  id to resolve, whatever kind it resolves to, while the tenant identity directory
  (`LatticeTenantDirectoryAdmin`) also enforces the expected kind, as the cluster
  paths do.

### Explorer web head (`src/lattice.explorer`)
- Per-user auth, connection, and credential services are **scoped** (per Blazor
  circuit), never singleton - a process-global auth session leaks one operator's
  credential to every circuit. When adding an Explorer service, confirm no singleton
  or hosted service captures the scoped auth/connection graph.
- A sign-in is bound to the endpoint it was minted for. Repointing the console at a
  different endpoint signs out and clears the stored credential rather than
  re-applying it, and an endpoint that is not recognisably the same counts as
  different. The clear must not rest on deleting the credential cookie, which a
  Blazor circuit cannot do once its response has started: the cookie credential
  store revokes the presented value and refuses a revoked value on read (#3800).
  That store is a singleton holding no credential in memory - it reads each
  browser's own encrypted cookie from the ambient request - and its revocation set
  must stay process-wide, because a per-circuit set would forget the revocation on
  the next launch. Because that set is also bounded and process-local - a restart,
  a second web head, or an eviction loses it - the store additionally stamps the
  endpoint a credential was minted for inside the protected cookie payload and
  refuses on read a credential whose stamp is not recognisably the endpoint now
  configured, failing closed when no endpoint can be resolved; and only a value the
  store itself minted is admitted to the bounded revocation set, so fabricated
  logout posts cannot evict a genuine revocation (#3972).
- The web head emits security response headers (content-security-policy,
  x-content-type-options, x-frame-options / frame-ancestors, referrer-policy, and
  the rest of the hardening set) via middleware on the Explorer branch, using
  static header values (no per-response allocation). Applies to both the standalone
  and the mountable/co-hosted host.
- The app-frame endpoint is the one exemption from `X-Frame-Options: DENY`. It lifts
  that header only for a file it actually serves, never by path match, and the
  bootstrap document replaces the Explorer policy with its own sandboxed CSP carrying
  `frame-ancestors 'self'` (`AppFrameEndpointRouteBuilderExtensions`, `AppFrameRoute`).

### Installable apps (`src/lattice.apps`, `src/lattice.api.apps`, `src/lattice.api.apps.grpc`, `src/lattice.api.mcp.apps`)
- `LatticeOperation.AppInstall` is a scopeless, cluster-wide capability. It is
  deliberately excluded from `LatticeAuthOperations.All`, it is never inherited from a
  permissive data-plane default, and - apart from the root-of-trust
  `LatticeAuthOptions.BootstrapAdministrators`, who are allowed every operation - it is
  granted only by an Allow rule written over `LatticeScope.ClusterWide()`, so a
  whole-data-plane grant never confers the authority to install, upgrade, or uninstall
  an app. The app role compiler never emits it (or `LatticeOperation.Telemetry`) as a
  role operation; a manifest role that asks for one is reported as an operations excess
  whatever the install ceiling allows.
- Every verb of the app control facade (`ILatticeAppsControl`), the read verbs
  included, authorizes `AppInstall` over the cluster-wide scope through the shared
  access gate before it touches registry, source, or activation state, so a denied
  caller learns nothing about which apps exist. The catalogue facade
  (`ILatticeAppCatalog`) and the role re-binding facade (`ILatticeAppRoleBindings`)
  apply the same gate, and the control and catalogue facades' capability probes run
  it too, reporting the outcome as a flag instead of throwing. The registry and
  activation-status reads beneath them are ungated in-process surfaces, so the gate
  belongs at the facade; do not add a verb that reaches them first.
- The per-user workspace facade (`ILatticeAppWorkspace`) is gated per caller instead:
  every verb requires the caller to match at least one app-owned compiled rule of an
  enabled install in the active tenant, fails closed on a missing membership context
  or an unresolved tenant, and answers a caller without a grant exactly as it
  answers for an app that does not exist. Consent, capability ceilings, approved
  exception scopes and role-to-group bindings stay behind `AppInstall`.
- Rule ids in the app-owned namespace (`LatticeAppRuleIds.Prefix`, `app:`) are written
  only from inside a system-origin scope, by the app activation path persisting the
  rules the role compiler produced. The authorization
  policy store rejects any other write or delete of such an id with
  `LatticeAppOwnedRuleException` before it issues any read or write, so a rejected
  delete does not disclose whether the rule exists.
- App MCP tools are gated per tool on the declared role's compiled grants, and the
  same evaluation runs when a tool is advertised and again when it is invoked, against
  the current registry snapshot - the lock-step rule of the MCP surface above. Only an
  unfiltered allow holds a role's operation on its scope; a key-filtered decision
  fails closed, on a prefix scope exactly as on a tree scope (#3863).
- Alias changes are bounded by tree ownership. The tree registry consults the core
  `ITreeOwnershipGuard` seam on every alias assignment - system-origin maintenance
  included - after its namespace and target-control checks: a denial throws
  `LatticeTreeOwnershipDeniedException`, a default decision denies, and a guard
  failure propagates without writing the alias. The apps package backs the seam
  with its tree ownership ledger (the reserved `sys-app-trees` tree), so for every
  caller an alias is allowed only when the logical tree and the tree its physical
  target derives from (or the target itself) have the same owner - the same
  install, or no app at all; a host without the apps package gets an allow-all
  guard. Do not add an alias write that bypasses the guard.
- The gRPC binding is default-deny: `DenyAppsApiAuthorizer` is registered unless the
  host supplies its own `ILatticeAppsApiAuthorizer`.
- An install is pinned to what the operator reviewed. Every `AppDescriptor` carries
  the `ManifestDigest` of the manifest and provenance it describes, and an install or
  upgrade whose `AppInstallRequest.ExpectedManifestDigest` differs from the digest of
  the manifest re-resolved at commit is refused before anything is recorded (#4021).
  A review-then-install client must send the digest; the Explorer does.
- **The installable-app seams' formal model is `spec/apps-install/`.** Module
  `AppsInstall` (over the authorization contract's abstract `Allowed`) checks the
  cluster-wide `AppInstall` gate, the manifest digest pin, the role compiler's
  refusal of scopeless capabilities and reserved trees, system-origin-only `app:`
  rules with a non-disclosing refused delete, the alias tree-ownership guard
  binding every caller, and the app UI bridge's non-disclosure of an app not
  installed at the requested revision. Its mutations and detectors are in
  `spec/apps-install/Refinement.md`. Change the model with the seam.

### Delegated tenant access administration (`src/lattice.auth`, `src/lattice.membership`, `src/lattice.tenancy`, `src/lattice.api.tenantadmin`, `src/lattice.api.tenantadmin.grpc`, `src/lattice.api.auth`, `src/lattice.apps`)
- **Operator verdicts are final.** The operator layer - every rule whose id is not in
  the tenant-tier `tenant:` namespace (`LatticeTenantRuleIds`), the `Tree:*` tier and
  `app:` rules included - is evaluated first, and a matched verdict, allow or deny,
  ends the decision. The tenant layer runs only when no operator rule matches, only
  for a tenant-layer tree (`t/{tenant}/{name}`, never `default`, never an app-owned
  `a/...`, `sys-` or `_lattice_` tree), and it is always the tree **owner's** layer.
  Range and scan filters compose the two layers per key on operator **coverage**, not
  on the operator rule's effect. Do not add a path that consults a tenant rule before,
  or instead of, the operator layer.
- **Tenant-tier rules are written only under system origin, and confined for every
  caller.** The policy store refuses a `tenant:` id off system origin with
  `LatticeTenantOwnedRuleException` before any read or write. Independently of origin
  it refuses a tenant-tier rule outside its tenant's tenant-layer trees and tenant-wide
  scope or outside `LatticeAuthOperations.All`, a tenant-wide `t/{x}/*` scope on any
  rule that is not that tenant's own tenant-tier rule, and any rule naming a tenant
  group on a tree outside that group's tenant (an `app:` rule may also use that
  tenant's app-owned trees). The only writer of `tenant:` rules is the tenant policy
  facade, after its own tenant-admin check.
- **The `t/` group namespace is reserved to the tenant tier.** The cluster auth facade
  refuses to create a `t/` group (`LatticeTenantOwnedGroupException`), and the
  membership directory refuses, for every caller, an edge that nests a tenant group in
  a cluster group or in another tenant's group (`LatticeTenantGroupNestingException`).
  Test the whole `t/` prefix (`LatticeTenantTrees.SegmentPrefix`), never only the
  well-formed `LatticeTenantGroupId` shape: `t/default/...` and malformed `t/` ids are
  reserved too.
- **Asserted tenant-group claims are always stripped once tenancy is registered.**
  The claim filter (`ITenantGroupClaimFilter`) removes every asserted `t/` group -
  token claim, overage or `ClaimToGroups` projection - before group expansion,
  keeping only groups the membership directory records, **whatever the
  delegated-access flag says**. Operator rules and app role bindings that name a
  tenant group are honoured whatever the flag, so a flag-gated filter would let a
  token asserting `t/{T}/x` match them after a rollback or on a silo whose flag lags.
  Never make the filter follow the flag, and never let an identity-provider-asserted
  id confer tenant group membership.
- **No bypass of tenant isolation.** Tenant membership, group-aware admin checks and
  tenant-tier rules never bypass the tenant gate or the cross-tenant grant protocol.
  Admin-set, member-set and app role-binding entries may name only users, cluster
  groups and the tenant's own groups; another tenant's group never counts, even in a
  record that arrived by replication or restore. The reserved `default` tenant has no
  tenant groups, members or tenant-tier rules, and the facades refuse it.
- **A cross-tenant `t/` mutation is decided by the tenant gate, never by the
  reserved-namespace guard, and is denied when no gate can decide it (#6386).** The
  data plane's reserved `t/` guard (`LatticeGrain`) and the tree-administration
  facade's `ThrowIfReserved` share one rule (`LatticeTenantCrossingGuard`): a
  well-formed `t/{owner}/` id whose owner is not the ambient active tenant passes to
  the access gate only when the tenancy marker
  (`LatticeTenantCrossingEnforcementMarker`) is registered, the gate is real (not
  `NullLatticeAccessGate`) and not bypassed, so the gate admits it exactly on an
  Active delegated grant carrying the operation. In every other case it is refused
  as `LatticeAuthorizationDeniedException`, never as a namespace argument error and
  never by falling through. Ownership comes from the composed id and the ambient
  tenant, never from a wire-supplied classification. A `t/` id with no active
  tenant, or a malformed one, stays a reserved-namespace rejection.
- **The tenant facades authorize first and are the single enforcement point.** Every
  `ILatticeTenantDirectoryAdmin` and `ILatticeTenantPolicyAdmin` operation authorizes
  the caller (a platform operator, or an admin of the named tenant) before the feature
  flag, the reserved-tenant check or any read, so a denied caller learns nothing, and
  only then runs its store work under system origin. They compose every group, tree
  and rule id from the tenant the call names; never accept a caller-supplied full id.
  The MCP tools and gRPC binding add no authorization path of their own, and a denial
  is never downgraded to a client error.
- **Feature-off is inert and costs nothing.** `LatticeTenancyOptions.DelegatedAccessAdministrationEnabled`
  is off by default. While off, active-tenant validation is the exact-subject-id admin
  check, the snapshot builds no member, group or tenant-rule index, the evaluator
  reads one `bool`, and the facades refuse with
  `TenantAccessAdministrationDisabledException` (posture excepted). The claim filter
  is the deliberate exception: it stays active (see above), costing one ordinal prefix
  test per claim-derived group on a cold resolution only. The auth and membership seams
  default to null implementations registered with `TryAdd`, so without tenancy claim
  resolution does no prefix work; those packages must never reference tenancy. A flip
  to off takes effect at once, without waiting for the snapshot rebuild, and deletes
  nothing.
- **Admin-set and member-set writes are race-safe.** A removal of an admin-set entry,
  through `ILatticeTenantAccessAdmin` or by removing a tenant group, re-applies the
  last-admin guard to the merged record inside the registry's compare-and-set loop, so
  a racing removal is refused with nothing written; never reintroduce a
  remove-then-re-grant repair, whose second write can fail and strand the tenant.
  Every removal from either set is stamped later than the slot it supersedes, so a
  silo whose clock runs behind still removes the entry. A cap withdrawal is retried a
  bounded number of times, and one that never lands is reported as a
  `LatticeQuotaExceededException` saying the cap may stay exceeded, never as success.
- **A death is not proof a silo stopped.** A tenant registry write returns only after
  every silo that could trust the old policy has acknowledged the new epoch or let its
  lease lapse, and a fresh `TenantPolicyEpochGrain` or `AppRegistryEpochGrain`
  activation holds every advance for one lease plus the margin, in case a previous
  activation granted leases still live. It may end that grace early only once every
  member has leased from it, or has been seen dead by it for one lease plus the margin:
  a silo falsely declared dead keeps serving on a lease from the previous activation
  until it learns it is dead (#5719). Both grains record the first sighting of each
  death per activation and measure the window from it. Such a silo can also commit a
  registry write after its declaration and stop before publishing it, so every silo
  re-invalidates its tenant and app-registry snapshots on a fixed cadence for a
  false-death horizon after any newly-dead silo, and the tenant registry refuses writes
  on a silo membership reports dead (#6216). That assumes a silo falsely declared dead
  stops within the horizon (`LatticeTenancyOptions.FalseDeathHorizon`). Model-checked by
  `spec/tenant-isolation/` (`TenantIsolation`: `NoStaleAuthority` and
  `NoEarlyGraceRelease`); its refinement note names the detector for each guard.
- **The conformance suite is the regression guard.** `TenantAccessConformanceTests`
  (`test/lattice.api.tenantadmin/Security/`, Category `Integration`, filter
  `FullyQualifiedName~TenantAccessConformanceTests`) proves the invariants above end to
  end on a real cluster: layering, confinement, claim stripping, isolation, revocation,
  feature-off equivalence, deletion purge, break-glass removal and caps under
  concurrency. Run it, and extend it, when you change any of these seams.
- **The formal model is `spec/tenant-access-admin/`.** Module `TenantAccessAuthorization`
  (over the authorization contract's abstract `Allowed`, `spec/auth-decision/`) checks
  tenant-tier rule confinement, the reserved `t/` namespace, claim stripping whatever
  the flag, feature-off inertness, authorize-before-disclose and the authorize, validate,
  write order, each with a mutation that turns it red and detectors in
  `spec/tenant-access-admin/RefinementAuthorization.md`. Change the model with the seam.
  Module `TenantAccessMembership` checks the concurrency half: the last-admin guard
  re-applied to the merged record inside the registry compare-and-set loop and
  counting only admissible entries, removals stamped later than the slot they
  supersede on a lagging silo, and admin-set, member-set and role-binding entries
  that arrive by replication or restore never letting another tenant's group count,
  with detectors in `spec/tenant-access-admin/RefinementMembership.md`.
- **A registry update never creates a record.** `ITenantRegistry.PutAsync` (and the
  guarded put) merges into a stored record and throws `TenantRecordNotFoundException`
  when there is none; only `ITenantRegistry.CreateAsync`, used by tenant creation and
  seeding, creates. A facade that read a record before its tenant was deleted is
  refused instead of re-creating the tenant, with its stale status, admins and grants,
  from that copy (#6230). Never seed or create a tenant through `PutAsync`.
- **The cross-tenant grant protocol's formal model is `spec/tenant-grants/`.** Module
  `TenantGrants` (over the authorization contract's abstract `Allowed`, with snapshot
  freshness in the form `spec/tenant-isolation/` guarantees) checks two-party
  activation, each grant step on its own side, either party able to revoke,
  non-disclosure of unoffered grants and unregistered tenants, and cross-tenant reads
  admitted only under the reader's own authorization and an active grant, with the
  staleness after a returned revocation bounded by the publication window. Its
  mutations and detectors are in `spec/tenant-grants/Refinement.md`. Change the model
  with the seam.

### Admin audit trail (`src/lattice.auth`, every administration facade)
- **Every committed protected mutation has exactly one audit record attributing the
  principal the facade authorized.** `LatticeAdminAudit.RunAsync` writes the intent
  before the commit and refuses the call when it cannot (fail closed); the final record
  is written create-only by `AdminAuditStore.WriteFinalAsync`, by the caller or by the
  reconciler, never both. The actor is the resolved caller subject, never a request id.
- **A record never claims more than the evidence proves.** Committed comes only from
  the call's own result, taken from the store's merge against the stored record (for
  tenant records, `IGuardedTenantRegistry.PutProbedAsync` with a
  `TenantStoredRecordProbe`), never from the authorization read; no change only when
  `AdminAuditEvidence.CheckMovementAsync` proves nothing has written the anchor since
  the intent (a truncated or replay-headed history window is unproven, never unmoved);
  a fault that may follow the commit, or an accepted activation, stays pending.
  The reconciler (`AdminAuditEvidence.ResolveAsync`) never records Committed, records
  not committed only past the maximum pending age, and resolves only its own region's
  intents. Every refusal, of a read or a mutation, writes one Denied record or is
  counted; records carry allow-listed, bounded fields only. A replicated or restored
  record is applied as data and never re-audited.
- **The formal model is `spec/audit-trail/`.** Module `AdminAuditTrail` checks these
  properties, each with a mutation that turns it red and detectors in
  `spec/audit-trail/Refinement.md`. Change the model with the seam.

### Tenant tree-count admission (`src/lattice.tenancy`, consumed by `src/lattice.api.treeadmin`)
- **Every registry row a tenant adds passes tree-count admission.** `MaxTreeCount`
  bounds the rows under the tenant's prefix, read authoritatively from the registry at
  the decision. A create, and an alias onto a logical id that has no registry row,
  both pass `ITenantAdmissionController.IsTreeCreateAdmittedAsync` against that one
  count, after authorization and before the registry write; a re-point of an existing
  logical id adds no row and is not charged. Admission does not reserve, so concurrent
  admissions can overshoot by the number in flight. The design, its mutations and its
  detectors are `TenantTreeCount` in
  [`spec/tenant-quotas/`](../../spec/tenant-quotas/RefinementTreeCount.md). In the
  tree-admin facade the alias check is `LatticeTreeAdmin.SetTreeAliasAsync`; do not add a
  verb that writes a registry row without it.

## Release-status note for security fixes

When labelling or writing changelog/PR prose for a change on these surfaces, judge
"breaking" by whether the change alters **previously shipped behaviour**, not by the
change's surface area. Most packages in the family have shipped a release tag, but not
all: `lattice.api.mcp.repocontext` and `lattice.api.mcp.repocontext.replication` are
still unreleased, as are the installable-app packages (`lattice.apps`,
`lattice.api.apps`, `lattice.api.apps.grpc`, and `lattice.api.mcp.apps`) and the
`Orleans.Lattice.Explorer.AppKit` package built from
`src/lattice.explorer/` (see
`PACKAGES.md`), and `lattice.membership.oidc`, `lattice.api.telemetry`, and
`lattice.api.telemetry.grpc` first shipped at 9.5.0. So verify a package's shipped
versions with
`git tag | Select-String <package>` and reserve the `breaking` label for a behavioural
or API change that alters behaviour a released version already exposed. An opt-in
change (guarded by a default-off flag, like `ValidationRequired`) is additive, not
breaking, and an additive hardening change (a new response header, a new fail-closed
gate that no prior version promised to leave open) is an `enhancement`/`security`
change, not breaking.
