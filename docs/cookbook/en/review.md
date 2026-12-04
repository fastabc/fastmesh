# v0.4.0 code review and validation

[English](review.md) · [中文](../zh/review.md)

## Five-domain convergence, public surface guard, new v0.4.0 features, and pre-release hardening on 2026-12-04

Following the initial `v0.4.0` five-domain refactoring (`f91f00c` / `9753f60`),
the `v0.4.0` convergence and feature phases finalized public APIs, wire
contracts, internal package boundaries, traffic governance, authorization
extensions, read-only controller queries, SPIFFE multi-trust-domain federation,
and release guards:

- **Phase 1 (`531b205`)**: Internalized token management into
  `internal/controller/onboarding` with public `controller.RegistrationTokenRequest`,
  `controller.EnrollmentTokenRequest`, `controller.TokenInfo`, and
  `controller.IssuedToken` sharing the `OnboardingResult` store kind; converged
  policy principal groups to `model.PrincipalGroup` (`mesh.PrincipalGroup`,
  `PutPrincipalGroup` / `DeletePrincipalGroup`); updated `devmesh`, `examples`,
  and `.github/workflows/ci.yml`.
- **Phase 2 (`f1472e6`) & Plan v1 standardization**: Standardized pre-GA on
  `fastmesh.plan.v1` / `mesh.plan.v1`; aligned unsupported discovery type
  handling to `codes.Unimplemented` on both `StreamAggregatedResources` and
  `FetchSnapshot`; added control-plane `StoreSchema` guard
  (`internal/controller/storeschema`) and Node `StateDir` `layout.json` guard
  (`internal/node/state/open.go`, surfacing `node.ErrUnsupportedStateFormat`)
  failing fast with `clean reset required`, removing the legacy snapshot
  special case.
- **Phase 3 (`0f9db39`, `9538936`) & Public package internalization**: Moved
  endpoint storage records (`Record`, `Decode`, `Deadline`) and `grpc.go` into
  `internal/controller/endpoint`; folded expiry into
  `internal/controller/index/expiry.go`; renamed `compiler/compiler.go` →
  `decode.go` and `onboarding/managed.go` → `enrollment.go`
  (`EnrollmentIdentity`); internalized plan signing (`internal/plansign`), node
  state/pipeline/control/breaker (`internal/node/{state,pipeline,control,breaker}`),
  and discovery server (`internal/controller/discovery`, configured via
  `controller.DiscoveryConfig`); aligned `NodeStatus.OnboardedAt`, optional
  `ServicePort.Number`, and `discovery.v1.Node.workload_id` (removing unused
  `DiscoveryRequest.resource_names`).
- **Phase 4 (`56b5724`–`fcfcb18`)**: Added authoritative store fallback in
  `sessionauth.Authenticator` on stale cached-node rejection; split
  `starting`/`started` states with locked `nodeID`/`conns` init in `Node.Start`;
  deferred `Node.Close` identity context cancellation until after drain
  completes (verified with a context-sensitive `spiffe.Source` stub); degraded
  `Controller.Serve` to Standby on transient initial election errors; added
  leading `requireLeader()` guards on registration token mutations; batched
  `onboarding.Manager.PruneExpired` deletes (`maxPrunePerPass = 256` with
  single-item conflict fallback); consolidated legacy test files, renamed demo
  token file to `registration-token`, and cleaned package GoDoc.
- **Feature phases (Traffic Governance, AuthZ Extensions, Read-Only Queries & SPIFFE Federation)**:
  Added `model.TrafficPolicy` (`mesh.TrafficPolicy`, timeouts, idempotent retries,
  parameterized outlier detection, cell affinity, canary weights, `Endpoint.Cell`/`Labels`,
  `Plan.Cell`); extended `model.AuthorizationPolicy` with `GRPCMatch`, port-level
  `ServicePort.RequiresL7`, `Action` (`ALLOW`/`AUDIT`/`DENY` with
  `node.AuditObserver` and fail-closed L7-DENY on raw TCP), and `ExplainAccess`
  gRPC + `Audited`/`DeniedByPolicy` (`denied_by_policy`); added follower-safe
  `ListServices`/`ListNodes`/`ListEndpoints`; added SPIFFE multi-trust-domain
  federation (`spiffe.BundleSet`, `SVID.FederatedBundles`, `SetFederatedBundles`,
  `FileSource.FederatedBundlePaths`, `SPIRESource.FederatedTrustDomains`, and
  least-privilege `model.TrustBundle` / `Plan.TrustBundles`).
- **Documentation & release guards**: Published clean-reset
  [v0.4.0 migration guide](../../migration-v0.4.0.md), upgraded
  [glossary](../../glossary.md) with fidelity-graded alignments, synced
  `CHANGELOG.md`, `README*.md`, `docs/cookbook/*`, `api/README.md`, and
  `examples/*`, added the 16-package public surface guard
  (`test/release/packages_test.go`), and expanded `test/release/docs_test.go`
  with span-level context-aware stale-term rules.

## Store transaction boundaries, index scalability, managed enrollment security and dataplane hardening on 2026-12-03

Following the v0.2.0 cleanup baseline (`78837d0`), Phases 0–3 (`0c2d330`–`240d6ef`)
plus `fastmesh.Version()` (`48ae051`) resolved 10 bugs and 7 scalability/usability
findings:

- **Phase 0 (`0c2d330`)**: added `store.TransactionLimiter` and
  `store.ErrTransactionTooLarge` with etcd `MaxTxnOps-1` prechecks and
  safety-ordered batched commits (`Controller.commitChanges`); made
  `DeleteService` cascade referencing `BindPolicy` and `AuthorizationPolicy` objects;
  added exponential backoff for transient `Accept` errors (`EMFILE`, etc.) in
  `dataplane.Listener.acceptLoop`; made `node.Listener.close` preserve
  `SetServing(false)`; and decoupled `Controller.runElection` from
  reconciliation with structured logging.
- **Phase 1 (`62086e0`)**: replaced full-tenant deadline cloning on renewal with
  per-service copy-on-write `deadlineShards` (`BenchmarkIndexLeaseRenewal10kEndpoints`:
  `11,405 ns/op`, `16,116 B/op`, `42 allocs/op`, well below 64 KiB/op); added
  blocking backpressure on etcd `WatchRevisions`, enlarged memory/file watch
  buffers with `DroppedWatchEvents()`, and coalesced batch application in
  `Index.consume`; batched etcd `fencedObjectStore.DeleteObjects`; throttled
  `onboarding.Manager.PruneExpired` with earliest-expiry tracking; and moved
  endpoint renewal `ServiceSpec` and `SessionAuth` `NodeObject` hot-path reads
  to the materialized index.
- **Phase 2 (`e2dd2ea`)**: implemented per-renewal ECDSA P-256 key rotation in
  `node.RenewEnrollment` with crash-safe `PendingKey` persistence, CAS
  `PreviousEnrollmentKey` bounded by prior leaf `NotAfter`, and trust bundle
  overlap verification (`AllowBundleReplacement`); added `tenant` to
  registration responses for fast-fail tenant mismatch detection; added dangling
  group/port reference validation to `Controller.Apply`; and added jittered CAS
  backoff for shared-token concurrent onboarding.
- **Phase 3 (`240d6ef`)**: quantized `Controller.build` plan clock to 1 second
  with shared cached DSSE signatures (`BenchmarkResourceSameSecond`: `76.04 ns/op`,
  `0 B/op`, `0 allocs/op`); skipped resending NACKed versions on discovery
  heartbeats while preserving session reauthorization; replaced O(N) LRU scans
  with O(1) per-tenant epoch eviction in `plancache`; and unified dataplane
  `usable` / `needsDrainFallback` circuit-aware drain fallback with single-lock
  circuit snapshots and O(1) `outboundEndpoints` gating
  (`BenchmarkAdmit512Endpoints`: `264.3 ns/op`).
- **SDK version (`48ae051`)**: added root `fastmesh.Version()` backed by
  `runtime/debug.ReadBuildInfo()`.

All packages passed `go vet ./...` and `go test -race ./...` on macOS arm64 /
Go 1.27.4.

## Architecture convergence, examples rewrite and test consolidation on 2026-12-02–2026-12-03

Following the 2026-11-29 audit, P0–P12 (`ed2c250`) and v0.2.0 cleanup Phases 1–4
converged the control/data plane contracts, examples, tests and documentation:

- **P0–P12 convergence (`ed2c250`)**: converged discovery onto the single full
  signed stream (`StreamAggregatedResources`); unified `node.Open` and
  `node.New` on a single `node.Option` type; shared one Node-owned
  `spiffe.X509Source` across control and data planes with on-demand HTTP/1.1
  and h2c transports; added atomic declarative `Controller.Apply` and
  `ExplainAccess` diagnostics; separated `TopologyEpoch` from `Revision` with
  immutable `BindOwners` indexing; added `MeteredStore.View` metrics; fixed
  gRPC/listener draining and revoke fencing; and completed `Cell`/`CellLabelKey`
  naming and error-prefix alignment.
- **Phase 1 (`9bd6b8f`)**: made `Controller.DeleteService` atomically delete a
  service and its endpoints within a single fenced transaction; unified
  `RegistrationTokenFile` loading inside `node.New`; stripped overridden fields
  (`Authorize`, `Watch`, `Builder`) from `controller.WithDiscovery`; removed
  dead code and legacy shims; and aligned package error prefixes.
- **Phase 2 (`da2c4be`)**: consolidated 153 fragmented test files into focused
  topic suites, relocated misplaced cross-package tests and benchmarks, unified
  package test declarations, and renamed legacy terminology with zero regression
  in coverage.
- **Phase 3 (`12c4606`)**: replaced legacy examples with the five-scenario
  matrix (`quickstart`, `app-config`, `microservices`, `managed-enrollment`,
  `observability`) and migrated isolated consumer smoke tests from Python to
  pure Go (`GOWORK=off go test -tags=smoke -v ./test/smoke`), verifying zero
  etcd transitive dependencies across all five standalone consumer modules.
- **Phase 4 (`78837d0`)**: resolved documentation drift, archived completed
  plans, and added `TestDocumentationNoStaleTerms` in `test/release/docs_test.go`.

## Publication boundary

Release validation on 2026-12-04 passed `go test ./...`, `go test -race ./...`,
`go vet ./...`, and all five smoke scenarios on macOS arm64 with Go 1.27.4.
Real-etcd integration checks, fuzz seed replay, protobuf regeneration drift
checks, `govulncheck`, and the `v0.3.0` cross-version rejection matrix are
executed prior to tagging `v0.4.0`.

Linux CI uses the pinned etcd image to validate the release commit. The Fuzz
workflow runs longer fuzz checks. [Release criteria](release.md)
