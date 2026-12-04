# v0.4.0 release notes

[English](release.md) · [中文](../zh/release.md)

This release converges FastMesh onto an industry-aligned five-domain
architecture (see [glossary](../../glossary.md)) with zero compatibility shims,
upgrades the mesh plan contract to `fastmesh.plan.v2` (capability
`mesh.plan.v2`), adds fail-fast startup guards for unversioned stores and state
directories, and hardens control-plane and Node lifecycle robustness. Upgrading
from `v0.3.0` requires a clean reset; see the
[v0.4.0 migration guide](../../migration-v0.4.0.md).

## Included

- **Five-domain convergence & public APIs**: Separated `fastmesh.registration.v1.RegistrationService`, `fastmesh.endpoint.v1.EndpointRegistry`, and `fastmesh.discovery.v1.Discovery`; internalized token management into `internal/controller/onboarding` with public `controller.RegistrationTokenRequest`, `controller.EnrollmentTokenRequest`, `controller.TokenInfo`, `controller.IssuedToken`, and `OnboardingResult`; converged policy principal groups to `PrincipalGroup` (`mesh.PrincipalGroup`, `PutPrincipalGroup` / `DeletePrincipalGroup`), `BindPolicy`, `AuthorizationPolicy`, `WorkloadID`, `NodeVersion`, `node.Enroll`, and `ExplainAccess` diagnostic codes (`missing_authorization_policy`, `missing_bind_policy`).
- **Plan contract v2 & format guards**: Upgraded `PlanTypeURL` / `PlanCapability` to `fastmesh.plan.v2` / `mesh.plan.v2` (unsupported discovery types return `codes.Unimplemented`); added control-plane `StoreSchema` version guard (`controller.ErrStoreSchema`) and Node `StateDir` `layout.json` guard (`state.ErrUnsupportedStateFormat`), failing closed at startup with `clean reset required`.
- **Internal decoupling & robustness**: Moved endpoint records (`Record`, `Decode`, `Deadline`) into `internal/controller/endpoint` (eliminating `endpoint → compiler` dependency); split `internal/controller/index` by responsibility (`TenantView.DecodedState()`); added authoritative store fallback in `sessionauth.Authenticator` on stale cached-node rejection; split `starting`/`started` states with locked `nodeID`/`conns` init in `Node.Start`; deferred `Node.Close` identity context cancellation until after drain completes (supporting context-sensitive SPIRE `X509Source`); aligned `Controller.Serve` transient election standby fallback, leading `requireLeader()` token guards, and batched `PruneExpired` with per-pass cap and conflict fallback.
- **Core mesh & storage**: Embedded SPIFFE mTLS TCP, HTTP and gRPC with `fastmesh.Version()`; managed HTTPS CSR enrollment (`node.Enroll`, `node.RenewEnrollment` with per-renewal P-256 key rotation and bundle continuity) and pre-provisioned mTLS registration; `memory`, exclusively owned `file`, and shared `etcd` storage (`TransactionLimiter`, batched fenced `DeleteObjects`, backpressured `WatchRevisions`).

Use fresh state for this release: clear both the Controller store and all Node
`StateDir`s before starting `v0.4.0`. There is no old plan projection,
capability downgrade, or unversioned store/state reader. Protocol version v2 and
module version v0.4.0 are separate identifiers.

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
