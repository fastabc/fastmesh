# Changelog

## v0.4.0 — 2026-12-03

Industry-aligned five-domain concept refactoring (Envoy xDS, Istio / Ambient, SPIFFE / SPIRE, Consul, OpenZiti, Kubernetes) with zero compatibility shims (retaining `fastmesh.plan.v1` during active development):

- **Wire protocols (`api/`)**: Replaced `fastmesh.catalog.v1.Catalog` with `fastmesh.endpoint.v1.EndpointRegistry` (`EndpointLease.owner_workload_id`), extracted pre-provisioned mTLS node registration from `discovery.proto` into `fastmesh.registration.v1.RegistrationService` (`RegisterNode`, `registration_token`, `node_version`), and removed the unimplemented `DeltaAggregatedResources` / `DeltaDiscovery*` contracts.
- **Domain models & internal protocol**: Split `model/catalog.go` into `model/{service,principal,policy,endpoint}.go`; renamed `BindGrant` → `BindPolicy` (`mesh.BindPolicy`, field `Principal`) and `ServiceAccess` → `AuthorizationPolicy` (`mesh.AuthorizationPolicy`); standardized SPIFFE identity fields to `WorkloadID` (`workload_id`) and `AgentVersion` → `NodeVersion` (`node_version`); renamed `internal/protocol/bootstrap` → `internal/protocol/enrollment`.
- **Control-plane five-domain decoupling**: Replaced `controller/admission` with `internal/controller/sessionauth` (`Authenticator`) and `internal/controller/registration` (`Server`); replaced `controller/catalog.go` with `controller/{topology,policy,registration}.go` (`CreateRegistrationToken` / `RevokeRegistrationToken`, `PutBindPolicy` / `DeleteBindPolicy`, `PutAuthorizationPolicy` / `DeleteAuthorizationPolicy`); renamed `internal/controller/{catalog,catalogrpc}` → `internal/controller/{compiler,endpointrpc}`; physically isolated `KindRegistrationToken` (`fmreg.*`) and `KindEnrollmentToken` (`fmenroll.*`).
- **Node SDK & local state**: Renamed `node.Join` → `node.Enroll`, `Config.JoinToken` / `WithJoinToken` / `WithJoinTokenFile` → `Config.RegistrationToken` / `WithRegistrationToken` / `WithRegistrationTokenFile`, and `EnrollmentOptions.AgentVersion` → `NodeVersion`; fixed inverted local state filenames (`policy/state/enrollment_identity.go` for `credentials.json`, `policy/state/registration.go` for `registration.json` / `RegistrationRequestID`).
- **Documentation & release guards**: Added bilingual [docs/glossary.md](docs/glossary.md) and the five-domain orthogonal architecture in `README.md` / `README.zh.md`, synced all cookbook and example guides, and added permanent stale-term checks in `test/release/docs_test.go`.

## v0.3.0 — 2026-12-03

Production hardening, declarative control-plane APIs, bilingual documentation, and scalability improvements over `v0.2.0`:

- **Declarative APIs & developer experience**: Added declarative `Controller.Apply` (atomic diffing with `WorkloadGroup` / provider-group expansion and reference validation), unified `Controller.ExplainAccess` diagnostics, `node.Open` / `node.ServeGRPC` with unified `node.Option` helpers, `devmesh.Start` for single-process local clusters, and `fastmesh.Version()` backed by `runtime/debug.ReadBuildInfo`.
- **Store & transaction boundaries**: Added `store.TransactionLimiter` and `store.ErrTransactionTooLarge`, etcd `MaxTxnOps-1` precheck, safety-ordered batched commits (`Controller.commitChanges`), batched fenced `DeleteObjects`, and blocking backpressure on etcd `WatchRevisions` (with larger buffers and `DroppedWatchEvents()` on memory/file stores).
- **Control-plane scalability**: Sharded per-service copy-on-write endpoint deadlines in `index`, coalesced watch batch application, throttled `PruneExpired` scans, in-memory `ServiceSpec` / `NodeObject` hot-path reads, single full signed discovery stream convergence, O(1) per-tenant `plancache` epoch eviction, 1-second quantized plan clock with cached signatures, and heartbeat skipping of NACKed versions while preserving reauthorization.
- **Security & API contracts**: Managed enrollment renewal (`node.RenewEnrollment`) rotates local P-256 keys with crash-safe `PendingKey` replay, CAS `PreviousEnrollmentKey` bounded by prior leaf `NotAfter`, and trust bundle overlap verification (`AllowBundleReplacement`); `DeleteService` cascades `BindGrant` and `ServiceAccess`; `Bootstrap.Register` returns `tenant` for fast-fail mismatch detection; `Controller.Apply` validates declared group and port references; shared-token concurrent joins use jittered CAS backoff.
- **Dataplane & lifecycle**: Single atomic `ExecutionState` capture, zero-copy resource cache, transient `Accept` error backoff on inbound listeners, circuit-aware `usable` / `needsDrainFallback` draining fallback with O(1) outbound endpoint admission, `Listener.Close` preserving `SetServing(false)`, and asynchronous controller lease renewal decoupled from reconciliation.
- **Examples, testing & documentation**: Rewrote the five-scenario example matrix (`quickstart`, `app-config`, `microservices`, `managed-enrollment`, `observability`), migrated the isolated smoke suite to pure Go (`test/smoke`), added documentation link/stale-term guard tests (`test/release`), and shipped bilingual English/Chinese documentation across the cookbook and all examples.

## v0.2.0

Initial FastMesh SDK baseline:

- Embedded TCP, HTTP and gRPC with SPIFFE mutual authentication.
- Controller enrollment (preprovisioned mTLS bootstrap and managed HTTPS CSR enrollment with SVID issuance/renewal), catalog authorization, groups and independent Endpoint leases.
- Single `fastmesh.plan.v1` header/topology protocol with raw-byte asymmetric signatures.
- Transactional apply, durable recovery, revision fences, revocation and draining.
- Memory, file and etcd storage; Controller HA through shared etcd.
- Current behavior tests, isolated examples and source-based documentation.

Reliability and performance changes before release:

- Managed HTTPS enrollment (`controller.WithEnrollment`, `node.Join`, `node.RenewEnrollment`, `spiffe.X509Issuer`) commits token use, Node registration and issued SVID chain atomically with local key persistence and stat-cached identity reads.
- Atomic enrollment with an optional persisted request ID; revoked/expired tokens
  and deleted/disabled Nodes cannot replay a result. Preserve committed retry records
  on rollback. Custom Controller stores must support fenced object transactions.
- Change coalescing uses a fixed window from the first event, including during churn.
- Expired leases cannot renew their token; reacquisition creates a new token.
- Mesh body/envelope limits are 3/4 MiB; decoded local state is limited to 64 MiB.
  Previously accepted oversized local state now fails closed and needs operator review.
- Bound serialized topology cache retention and expose byte accounting. Large
  standalone plans use service and per-source rule indexes; catalog compilation
  pre-indexes grants and access rules by service; memory transactions copy only changed objects.

This baseline uses fresh state and has no previous-version compatibility paths.
See [release preparation](docs/cookbook/en/release.md) for validation and publication criteria.
