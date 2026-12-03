# Changelog

## v0.3.0 — pending release

Store transaction boundaries, control-plane scalability, managed enrollment security, and dataplane availability improvements:

- **Store & transaction boundaries**: Added `store.TransactionLimiter` and `store.ErrTransactionTooLarge`, etcd `MaxTxnOps-1` precheck, safety-ordered batched commits (`Controller.commitChanges`), batched fenced `DeleteObjects`, and blocking backpressure on etcd `WatchRevisions` (with larger buffers and `DroppedWatchEvents()` on memory/file stores).
- **Control-plane scalability**: Sharded per-service copy-on-write endpoint deadlines in `index`, coalesced watch batch application, throttled `PruneExpired` scans, in-memory `ServiceSpec` / `NodeObject` hot-path reads, O(1) per-tenant `plancache` epoch eviction, 1-second quantized plan clock with cached signatures, and heartbeat skipping of NACKed versions while preserving reauthorization.
- **Security & API contracts**: Managed enrollment renewal (`node.RenewEnrollment`) rotates local P-256 keys with crash-safe `PendingKey` replay, CAS `PreviousEnrollmentKey` bounded by prior leaf `NotAfter`, and trust bundle overlap verification (`AllowBundleReplacement`); `DeleteService` cascades `BindGrant` and `ServiceAccess`; `Bootstrap.Register` returns `tenant` for fast-fail mismatch detection; `Controller.Apply` validates declared group and port references; shared-token concurrent joins use jittered CAS backoff.
- **Dataplane & lifecycle**: Transient `Accept` error backoff on inbound listeners, circuit-aware `usable` / `needsDrainFallback` draining fallback with O(1) outbound endpoint admission, `Listener.Close` preserving `SetServing(false)`, asynchronous controller lease renewal decoupled from reconciliation, and `fastmesh.Version()` backed by `runtime/debug.ReadBuildInfo`.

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
