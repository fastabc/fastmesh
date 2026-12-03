# v0.3.0 release preparation

[English](release.md) · [中文](../zh/release.md)

This release builds on the `v0.2.0` baseline with production store transaction
boundaries, control-plane scalability, managed enrollment key rotation and
dataplane availability hardening. The supported mesh plan remains a single v1
header/topology contract signed over original bytes (`fastmesh.plan.v1`,
enrollment capability `mesh.plan.v1`).

## Included

- Embedded TCP, HTTP and gRPC with SPIFFE mutual authentication and `fastmesh.Version()`.
- Preprovisioned bootstrap (with fast-fail tenant mismatch checks) and managed HTTPS CSR enrollment (`node.Join`, `node.RenewEnrollment` with per-renewal P-256 key rotation and trust bundle continuity, `spiffe.X509Issuer`).
- Controller catalog (`Apply` with dangling reference validation and safety-ordered `commitChanges` batching, `DeleteService` cascading grants/access/endpoints, `ExplainAccess`), sharded CoW endpoint deadlines, throttled `PruneExpired`, async leader lease renewal, and O(1) `plancache` epoch eviction with 1-second quantized signature caching.
- Durable Node apply/recovery, revision fences, `Listener.Close` preserving `SetServing(false)`, transient `Accept` error backoff, circuit-aware draining fallback and O(1) outbound endpoint admission.
- Memory, exclusively owned file, and shared-etcd storage (`TransactionLimiter`, batched fenced `DeleteObjects`, backpressured `WatchRevisions`).

Use fresh state for this baseline. There is no old plan projection, capability
downgrade, inline endpoint migration, unversioned snapshot reader or YAML object
coercion. Protocol version v1 and module version v0.3.0 are separate identifiers.

## Release gate

Before tagging, require unit/integration tests, race detector, vet, isolated
example smoke, real-etcd tests without skips, fuzz seeds, protobuf regeneration
without drift and the CI vulnerability scan. Review the diff and
security/recovery behavior. Record actual local results in [review](review.md);
CI still has to validate Linux.

A release is published only after these checks and creation of the `v0.3.0` tag.
This document and changelog do not create a tag or publish a module. Go API
changes remain possible during v0; consumers should pin a released tag.
