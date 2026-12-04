# v0.4.0 release notes

[English](release.md) · [中文](../zh/release.md)

This release converges FastMesh onto an industry-aligned five-domain
architecture (see [glossary](../../glossary.md)) with a 16-package guarded
public Go surface and zero compatibility shims, standardizes pre-GA on the
`fastmesh.plan.v1` (capability `mesh.plan.v1`) contract with fail-fast startup
guards for unversioned stores and state directories, and ships traffic
governance, authorization extensions, follower-safe read-only controller
queries, and SPIFFE multi-trust-domain federation. Upgrading from `v0.3.0`
requires a clean reset; see the [v0.4.0 migration guide](../../migration-v0.4.0.md).

## Included

- **Five-domain convergence & guarded 16-package public API**: Separated `fastmesh.registration.v1.RegistrationService`, `fastmesh.endpoint.v1.EndpointRegistry`, and `fastmesh.discovery.v1.Discovery` (`discovery.v1.Node.workload_id`, removed unused `DiscoveryRequest.resource_names`); internalized plan signing (`internal/plansign`), node state/pipeline/control/breaker (`internal/node/{state,pipeline,control,breaker}`), discovery server (`internal/controller/discovery`), and token management (`internal/controller/onboarding`, `enrollment.go` / `EnrollmentIdentity`); exposed `controller.DiscoveryConfig`, `controller.RegistrationTokenRequest`, `controller.EnrollmentTokenRequest`, `controller.TokenInfo`, `controller.IssuedToken`, `node.ErrRecoveryRequired`, `node.ErrStateTooLarge`, `node.ErrUnsupportedStateFormat`, `NodeStatus.OnboardedAt`, and optional `ServicePort.Number`; converged policy symbols to `PrincipalGroup`, `BindPolicy`, `AuthorizationPolicy`, `WorkloadID`, `NodeVersion`, and `node.Enroll`. Guarded by `test/release/packages_test.go`.
- **Traffic Governance (`model.TrafficPolicy`, `mesh.TrafficPolicy`)**: Orthogonal per-service / per-port `Timeout` (`Connect`, `Request`, `PerTry`), idempotent `Retry` (`MaxAttempts`, jittered backoff, `RetryOn`, `IdempotentOnly` default true), parameterized `OutlierDetection`, `CellAffinity` (`PreferLocalCell`, `FailoverMinHealthy` P2C), and canary `Weights` (`Owner` / `MatchLabels`), with `Endpoint.Cell`/`Labels`, `Plan.Cell`, `PutTrafficPolicy`/`DeleteTrafficPolicy`, and declarative `ServiceSpec.Traffic`/`PortTraffic`.
- **Authorization Extensions & Read-Only Queries**: Added first-class `GRPCMatch` (`Service`, `Method`, `Methods`), port-level `ServicePort.RequiresL7`, optional `Action` (`ALLOW` / `AUDIT` / `DENY`, default deny, explicit `DENY` > `ALLOW`, pure observation `AUDIT` via `node.AuditObserver`, fail-closed L7-DENY on raw TCP), `ExplainAccess` gRPC + `Audited`/`DeniedByPolicy` (`denied_by_policy`), and follower-safe `Controller.ListServices`, `ListNodes`, and `ListEndpoints`.
- **SPIFFE Multi-Trust-Domain Federation**: Added `spiffe.SVID.FederatedBundles`, `spiffe.BundleSet`, `spiffe.X509Source` per-domain cached verification and `SetFederatedBundles` (immutable local trust domain, strict per-TD CA isolation), `workloadapi.FileSource.FederatedBundlePaths` & `SPIRESource.FederatedTrustDomains`, and control-plane `model.TrustBundle` (`mesh.TrustBundle`, `PutTrustBundle`/`DeleteTrustBundle`, `MeshSpec.TrustBundles`) projected with least privilege into `Plan.TrustBundles`.
- **Plan contract v1 & format guards**: Standardized on `fastmesh.plan.v1` / `mesh.plan.v1` (unsupported discovery types return `codes.Unimplemented`); added control-plane `StoreSchema` version guard (`controller.ErrStoreSchema`) and Node `StateDir` `layout.json` guard (`node.ErrUnsupportedStateFormat`), failing closed at startup with `clean reset required`.
- **Internal decoupling & robustness**: Moved endpoint records (`Record`, `Decode`, `Deadline`) and `grpc.go` into `internal/controller/endpoint`; folded expiry into `internal/controller/index/expiry.go` and renamed `compiler/compiler.go` → `decode.go`; added authoritative store fallback in `sessionauth.Authenticator` on stale cached-node rejection; split `starting`/`started` states with locked `nodeID`/`conns` init in `Node.Start`; deferred `Node.Close` identity context cancellation until after drain completes; aligned `Controller.Serve` transient election standby fallback, leading `requireLeader()` token guards, and batched `PruneExpired`.
- **Core mesh & storage**: Embedded SPIFFE mTLS TCP, HTTP and gRPC with `fastmesh.Version()`; managed HTTPS CSR enrollment (`node.Enroll`, `node.RenewEnrollment` with per-renewal P-256 key rotation and bundle continuity) and pre-provisioned mTLS registration; `memory`, exclusively owned `file`, and shared `etcd` storage (`TransactionLimiter`, batched fenced `DeleteObjects`, backpressured `WatchRevisions`).

Use fresh state for this release: clear both the Controller store and all Node
`StateDir`s before starting `v0.4.0`. There is no unversioned store/state reader
or `v0.3.0` wire compatibility shim. Protocol version `v1` and module version
`v0.4.0` are separate identifiers.

## Release gate

Before tagging, require unit/integration tests, race detector, vet, isolated
example smoke (`-tags=smoke`), real-etcd tests without skips, fuzz seeds,
protobuf regeneration without drift, cross-version v0.3.0 rejection checks, and
the vulnerability scan (`govulncheck`). Review the diff and security/recovery
behavior. Record actual local results in [review](review.md); CI still has to
validate Linux.

A release is published only after these checks and creation of the `v0.4.0` tag.
This document and changelog do not create a tag or publish a module. Go API
changes remain possible during v0; consumers should pin a released tag.
