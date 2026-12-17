---
agent_spec: "docs/agents/api/schema.json"
---

# Orleans.Lattice.Api.Schema.Grpc architecture

This page describes the code-first gRPC binding and its two-layer, fail-closed authorization model. The gRPC service, method definitions, marshallers, interceptor, and default auth-scheme plumbing are internal and are described here by behaviour; the public client, options, and wire records are named.

## Code-first binding

The binding defines its RPCs in C# rather than a `.proto`. A method-definition singleton builds one gRPC `Method` per operation from the Orleans serializers resolved out of DI, under the service name `orleans.lattice.api.schema`. The server-side service and the public `LatticeSchemaApiGrpcClient` share those definitions, so the wire contract is identical on both ends by construction and there is no generated stub to keep in sync.

RPC request and response contracts are `[GenerateSerializer]` records marshalled with the Orleans binary serializer. Most RPCs wrap facade DTOs in transport records such as `SetPolicyRequest` and `GetPolicyResponse`; the dead-letter stream and capability probe carry shared schema DTOs directly. That is why the client's `Create` factory takes an `IServiceProvider` with `AddSerializer()` registered: the per-message marshallers are built from those serializers, so a client and server that share the Orleans serialization configuration cannot disagree on the wire format.

The operations map to two gRPC shapes: unary for runtime-catalog, policy, count, versioning, remediation, compliance, capability, and auth-scheme discovery; server-streaming for `StreamDeadLetters`. The streaming RPC is what lets a large dead-letter set move with bounded memory end to end - the facade streams, the service forwards each item as it arrives, and the client re-exposes it as an `IAsyncEnumerable<T>`.

## Two-layer authorization

Every protected call passes through two independent gates. The transport gate is closed by default; the facade gate is closed by default only once the `Orleans.Lattice.Auth` add-on is registered (see below).

### 1. Transport meta-authorizer

An authorization interceptor runs first, before the facade is touched. It treats `GetAuthScheme` as the only unauthenticated discovery call; every other schema-control RPC is protected when `RequireAuthorization` is true. The binding defaults to deny, so protected calls are rejected with `PermissionDenied` until the host configures authorization or sets `RequireAuthorization` to `false` behind a trusted boundary. The interceptor is registered globally but scopes its enforcement to the schema control-API service by the method each call was routed to (read from the routed endpoint, not the raw request path, which routing matches case-insensitively), so other gRPC services on the same host are unaffected.

The interceptor decodes each protected call into a `LatticeSchemaApiAuthorizationContext` - the `LatticeSchemaApiOperation`, the governed tree id as `TargetId` (`null` for an operation status, list, or cancel, which names no tree), and the underlying `ServerCallContext` - and asks the registered `ILatticeSchemaApiAuthorizer` whether the call may run. An operation the interceptor does not recognise is presented to the authorizer as `Unknown` rather than being waved through, so a deny-by-default policy refuses a future or unmapped RPC. Separately, server faults the binding does not map are returned with safe gRPC status codes rather than leaking implementation details (see [Status mapping](#status-mapping)).

### 2. Facade scope authorization

Once past the transport gate, the service invokes the control facade. The facade then authorizes the operation's tree scope through the schema engine's internal authorization component, exactly as an in-process facade caller would. Reads require Read authority; mutations require SchemaAdmin authority. With the `Orleans.Lattice.Auth` add-on registered (its `LatticeAuthOptions.DefaultEffect` defaults to `Deny`), an anonymous or unauthorized caller is denied here even when the transport gate allowed the call; without it the core no-op access gate allows every call (see [Credential bridging](#credential-bridging)).

The two gates are complementary, not redundant: the transport gate is a coarse edge control keyed by headers, operation, and target, while the facade gate is the engine's own fine-grained, per-tree, fail-closed authorization. A deployment can run a permissive transport gate behind a trusted boundary and still get full per-tree enforcement from the facade, or tighten both.

## Credential bridging

The default credential path reads a single configurable header (`CredentialHeaderName`, default `authorization`), strips a case-insensitive scheme prefix (`CredentialScheme`, default `Bearer`), and lifts the remaining token onto the ambient Lattice credential for the registered credential authenticator to resolve into a subject. A host with a bespoke identity source - a client TLS certificate, a signed edge header, a pre-resolved principal - registers its own `ILatticeSchemaApiCredentialBridge`, and the built-in default steps aside. Returning no credential leaves the caller anonymous; the schema facade then denies protected operations when auth-backed schema control is active.

When the authorization add-on is not registered, the default bridge still reads and bridges the header, but the core no-op access gate ignores the credential, so the schema control API behaves exactly as it does without a credential layer.

## Auth-scheme discovery

`GetAuthScheme` is deliberately unauthenticated so a client can discover how to sign in before it holds a credential. The response is built from the host-configured `AdvertisedAuthSchemes` (empty by default, so a client falls back to manual or Basic selection). Because the advertisement is served without a credential, it must contain only public configuration - scheme ids and public parameters like an OIDC authority or client id - and never a secret or user-specific data.

## Status mapping

A denial from either gate reaches the client as a `PermissionDenied` `RpcException`, so a caller handles authorization failure uniformly regardless of which layer refused the call.

The binding also translates the facade's other failure shapes into stable gRPC status codes, so a client can branch on the code rather than parse a message:

| Facade outcome | gRPC `StatusCode` | Notes |
| --- | --- | --- |
| Authorization denied (transport gate or facade scope check), or a fail-closed tenant resolution (`LatticeTenantAccessDeniedException`) | `PermissionDenied` | The detail is safe to surface; never names a secret. |
| Entry not found (`KeyNotFoundException`) | `NotFound` | |
| Admission cap reached (`LatticeQuotaExceededException`) | `ResourceExhausted` | Mapped ahead of the `InvalidOperationException` row below, which would otherwise shadow it. A remediation or version migration rebuilds the tree into a fresh destination one entry at a time under the same per-tree admission caps (`LatticeOptions.MaxLiveKeys` / `MaxEstimatedBytes`) as any other write, but that build runs after its start RPC has returned, so a cap it reaches is reported in the operation status's `FailureReason` rather than as this status. See [Quota refusals](#quota-refusals). |
| Storage back-pressure (`LatticeSaturatedException`) | `ResourceExhausted` | The store is busy and refused the request; retry after a short backoff. No quota trailers are attached. A transient storage fault (`LatticeSaturationSource.WalStorageFault`, [#6863](https://github.com/NSTA1/Orleans.Lattice/issues/6863)) maps to the same status, but its detail says the outcome of any write the call made is unknown: it may have been applied, so retry only an idempotent write. |
| Precondition failure (`InvalidOperationException`) | `FailedPrecondition` | Most often a versioning operation when the host has not registered `AddLatticeSchemaVersioning(...)` (non-versioning schema operations may still be available); also an unversioned tree, a target version that does not advance, or an advance-and-migrate start whose target has no registered descriptor and contiguous migration path. A conflicting remediation already in flight, or a remediation or migration refused because the tree is deleted or a resize or restore holds its alias reservation, is decided after the start RPC has returned and is reported in the operation status's `FailureReason`. |
| Invalid argument (`ArgumentException`) | `InvalidArgument` | For example a policy or remediation target policy the engine cannot compile - a rule incomplete for its kind, a regex the non-backtracking engine rejects, or a `MaxByteLength` encoding rule with a negative limit. |
| Request cancelled | `Cancelled` | On the server-streaming `StreamDeadLetters` RPC a cancelled call simply ends the stream instead. |
| Grain-call timeout (`TimeoutException`) | `DeadlineExceeded` | A grain call timed out inside the cluster, so the outcome is unknown and a write may already have applied. Retry an idempotent read; confirm state before retrying a write. Logged at Warning (#5742). |
| Silo unavailable, message rejected, or remote enumeration lost (`OrleansMessageRejectionException` (including `SiloUnavailableException`) or `EnumerationAbortedException`) | `Unavailable` | A silo was unavailable or rejected the message, or a remote enumerator was lost to a grain deactivation mid-read: a transient cluster fault. Retry after a short backoff. Logged at Warning (#5742). |
| WAL shard quiesced for a placement move (`LatticeWalQuiescingException`) | `Unavailable` | The write was refused without being applied, and the shard accepts writes again once the move lifts its fence. Retry after a short backoff. Logged at Warning (#5800). |
| Cross-cluster write fence, for example a restore (`LatticeWriteFencedException`) | `Unavailable` | The write was refused without being applied, and the fence lifts at the operation's decision or its cutover deadline. Retry after a short backoff. Logged at Warning (#6611). |
| Tree purge still settling (`LatticeTreePurgeSettlingException`) | `Unavailable` | The write was refused without being applied. Retry after about a minute. Logged at Warning (#6611). |
| Silo shutting down (`LatticeShuttingDownException`) | `Unavailable` | The operation was refused without being applied. Retry, which reaches another silo or the restarted one. Logged at Warning (#6611). |
| Tracked-operation RPC on a host that does not serve it | `Unimplemented` | The compliance-scan RPCs when the host registers no `ILatticeSchemaComplianceOperations`; the remediation and migration operation RPCs when the registered `ILatticeSchemaControl` does not also implement `ILatticeSchemaOperations`. |
| Any other fault | `Internal` | The detail is deliberately opaque; the real exception is logged server-side, not returned. (A remediation or migration cutover the host's `ITreeOwnershipGuard` refuses with `LatticeTreeOwnershipDeniedException` runs after its start RPC has returned, so it is reported in the operation status's `FailureReason`.) |

The server-streaming `StreamDeadLetters` RPC maps a narrower set: an authorization denial or fail-closed tenant resolution to `PermissionDenied`, an invalid argument to `InvalidArgument`, storage back-pressure to `ResourceExhausted`, a grain-call timeout to `DeadlineExceeded`, a silo unavailable, rejected message, lost remote enumeration or quiesced WAL shard to `Unavailable`, and a cancellation to a clean end of the stream. Any other fault on the stream - including an `InvalidOperationException` or a `KeyNotFoundException` - surfaces as `Internal`.

The `FailedPrecondition` shape is the one an operator most often needs to act on for versioning: the endpoint is reachable, but the silo intentionally did not register the optional versioning add-on. The detail should be clear enough for an operator UI to explain which registration is missing.

### Quota refusals

When an RPC does surface a `LatticeQuotaExceededException`, the `ResourceExhausted` refusal carries the breached dimension - and, where the dimension has one, the observed value and the configured ceiling - as response trailers, so a client can branch without parsing the status message:

| Trailer | Value |
| --- | --- |
| `lattice-quota-dimension` | `keys` or `bytes` for the per-tree admission caps a remediation build can reach. |
| `lattice-quota-tree` | The tree whose admission quota was breached (the remediation destination, not the caller's source id). |
| `lattice-quota-current` | The observed value on the breached dimension. Omitted for a dimension with no numeric ceiling. |
| `lattice-quota-limit` | The configured ceiling on the breached dimension. Omitted for a dimension with no numeric ceiling. |

No tenant id is echoed back: it is a server-side attribution decision, and the dimension is what the caller needs to act on. For a remediation or migration, whose quota refusal arrives as the operation's `FailureReason`, the remedy is to reduce the source tree's footprint or raise the cap, then start the same remediation again - it resumes idempotently. See [`LatticeQuotaExceededException`](../lattice/api.md#admission-back-pressure---latticequotaexceededexception) for the full contract.

## Wire compatibility

Wire messages live under `Model/*` and use Orleans aliases prefixed `oisg.`. The facade's shared abstractions record (`LatticeSchemaCapabilities`) uses the `ois.` prefix, and the schema engine's records carried on the wire keep the engine's own `ols.` aliases. Contract evolution is additive-only: new fields use new `[Id(n)]` values, and aliases or field numbers are never renumbered. That lets a newer response decode under an older client while preserving the stable wire names.
