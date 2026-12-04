# Security model

[English](security.md) · [中文](../zh/security.md)

Production peers use SPIFFE X.509 identities and mutual TLS. Controller IDs are
explicitly allowlisted. Onboarding binds a `NodeID` to its
transport-authenticated `WorkloadID`, `Tenant`, and `Cell`; a request cannot
replace that binding with a claimed Node or tenant. `DevInsecure` is for local
development only. Onboarding atomically compares token version and creates the
full Node plus an `OnboardingResult` retry record under the leader fence.
Request IDs bind to token ID and authenticated workload. Replays still require a
valid, unrevoked token and an existing active Node; deleted or disabled Nodes
are not revived. An exhausted token may retrieve its committed result, but
cannot onboard another Node. Replays on another Controller cell reject
mismatched cell bindings instead of redirecting the Node to that cell.

Managed enrollment uses a distinct token prefix (`fmenroll.`) and a signed CSR
over HTTPS with hostname and server certificate verification. The Controller
assigns the SPIFFE URI and records the public key binding with the Node. The
token use, registered Node, `OnboardingResult`, and certificate chain are
committed together. Only the same proved key can retrieve that result while the
token remains valid. Managed discovery and renewal also check the registered
key; `SessionAuth` falls back to authoritative object-store reads when a cached
Node entry would reject a session (eliminating stale-cache false denials after
key rotation). Each `RenewEnrollment` rotates to a new local ECDSA P-256 private
key (persisted before network I/O for crash-safe replay on response loss); the
Controller atomically updates `EnrollmentKey` via CAS and retains
`PreviousEnrollmentKey` only until the prior leaf certificate's `NotAfter` so
active streams transition smoothly. Renewal also requires trust bundle overlap
with the prior bundle unless `AllowBundleReplacement` is explicitly enabled.
Pre-provisioned `RegistrationService.RegisterNode` uses `fmreg.*` tokens and
returns the token's bound tenant so Nodes fail fast on tenant configuration
mismatches. The host must authorize token creation for the requested workload
and tenant. Node private keys are generated locally and persisted in the
protected state directory.

## Signed plan boundary

The only mesh contract is `fastmesh.plan.v1`, with capability `mesh.plan.v1`.
Unsupported discovery types are rejected with `codes.Unimplemented`. DSSE PAE
binds the type URL and exact received JSON body (`internal/plansign`). The Node
verifies an asymmetric Controller signature and current trust before decoding. It
checks recipient tenant/Node/workload, deadline and durable input revision
watermark. Unsigned input, digest-only signatures and unsupported plan types are
rejected. The topology hash is an authenticated declaration, not a replacement
for a signature.

## Multi-trust-domain SPIFFE federation

Peers can authenticate workloads across remote SPIFFE trust domains via
`spiffe.BundleSet`, `spiffe.SVID.FederatedBundles`, and
`spiffe.X509Source.SetFederatedBundles` (as well as static
`workloadapi.FileSource.FederatedBundlePaths` and SPIRE
`SPIRESource.FederatedTrustDomains`). Verification uses per-domain cached CA
pools with strict trust-domain isolation: a remote domain's CA roots can only
verify SVIDs belonging to that exact trust domain, and the local trust domain
bundle is immutable and cannot be overridden by federated bundles. On the
control plane, `model.TrustBundle` (`mesh.TrustBundle`, managed via
`PutTrustBundle` / `DeleteTrustBundle` or `MeshSpec.TrustBundles`) is projected
with least privilege into `Plan.TrustBundles`—a Node only receives remote bundles
for trust domains referenced by its compiled inbound or outbound peers.

Unknown execution requirements cannot broaden authorization. Invalid entries are
filtered before execution, while valid siblings may continue. Raw signed input is
retained for recovery; parsed journal fields are reconstructed from verified bytes.

## Authorization and lifecycle

`BindPolicy` controls publication; `AuthorizationPolicy` controls consumption
with optional `Action` (`ALLOW` / `AUDIT` / `DENY`), HTTP method/path predicates,
first-class `GRPCMatch` (`Service`, `Method`, `Methods`), and port-level
`ServicePort.RequiresL7`. Evaluation is always default deny, explicit `DENY`
overrides `ALLOW`, `AUDIT` rules are pure observation emitted via
`node.AuditObserver` without altering the decision, and any L7-scoped `DENY`
rule on a raw TCP listener fails closed. `PrincipalGroup` membership is resolved
during compilation. `DeleteService` cascades the service, its endpoints, and all
referencing `BindPolicy`, `AuthorizationPolicy`, and `TrafficPolicy` objects so
recreating a same-named service never resurrects old permissions. When a large topology and policy mutation exceeds a
backend's `TransactionLimiter` capacity, `Controller.commitChanges` commits in
safety order (revocations before new policies and retirements) so every
intermediate state grants at most `old ∪ new`. Established outbound connections
follow authorized owners; new connections also require usable endpoint leases.
Generation tombstones prevent delayed registrations from reviving an instance
during retention. HTTP authorization rejects ambiguous paths, dot segments and
encoded separators. `PathPrefix` matches segments: `/api` includes `/api/x`,
but excludes `/apix`.

## Durable recovery

A Node exclusively owns its state directory (`StateDir`). `internal/node/state`
enforces `layout.json` (`{"layout":1}`) and rejects non-empty unversioned or
mismatched directories with `node.ErrUnsupportedStateFormat` (`clean reset required`),
alongside `node.ErrRecoveryRequired` and `node.ErrStateTooLarge` for recovery
and size bounds. Controllers enforce `StoreSchema` (`controller.ErrStoreSchema`)
before election. Prepare/commit records and last-good state preserve revision
fences. Only versioned last-good `fastmesh.plan.v1` envelopes are accepted. Recovery
authenticates the exact saved plan and checks recipient and revision. An expired
leaf signer may be authenticated at its previous validity only for local
recovery, with execution bounded by that certificate's original expiry; this
cannot accept fresh network input or extend policy validity. Non-leaf trust must
remain valid.

Protect identity material, state directories, Controller stores, and
registration/enrollment tokens. Plan validity bounds offline authorization; tune
it to deployment requirements.

## Resource limits

Mesh JSON bodies are limited to 3 MiB before signing/verification copies and decoding.
Discovery responses (`StreamAggregatedResources` and `FetchSnapshot`) are checked
as complete protobuf messages against 4 MiB, including signature chains and metadata.
Oversized new policy is rejected; last-good retains its signed deadline. These limits
do not truncate permissions. Snapshot/journal decoding and encoding enforce a 64 MiB
decompressed JSON budget; this includes host state and encrypted materials. Existing
larger state fails closed on recovery. The encoder may allocate JSON before checking
the budget, and decoded objects/cache snapshots add memory, so these are not peak-RSS
guarantees. Compiler cache `TopologyBytes` reports only retained serialized topology;
`MaxTopologyBytes` limits that portion (64 MiB by default), alongside entry and
pending-work limits.
