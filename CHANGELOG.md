# Changelog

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
