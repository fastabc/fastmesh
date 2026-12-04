# v0.3.0 code review and validation

[English](review.md) · [中文](../zh/review.md)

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
  `enrollment.Manager.PruneExpired` with earliest-expiry tracking; and moved
  endpoint renewal `ServiceSpec` and `Admission.NodeObject` hot-path reads to
  the materialized index.
- **Phase 2 (`e2dd2ea`)**: implemented per-renewal ECDSA P-256 key rotation in
  `node.RenewEnrollment` with crash-safe `PendingKey` persistence, CAS
  `PreviousEnrollmentKey` bounded by prior leaf `NotAfter`, and trust bundle
  overlap verification (`AllowBundleReplacement`); added `tenant` to
  `RegisterResponse` (regenerated `discovery.pb.go`) for fast-fail tenant
  mismatch detection; added dangling group/port reference validation to
  `Controller.Apply`; and added jittered CAS backoff for shared-token
  concurrent joins.
- **Phase 3 (`240d6ef`)**: quantized `Controller.build` plan clock to 1 second
  with shared cached DSSE signatures (`BenchmarkResourceSameSecond`: `76.04 ns/op`,
  `0 B/op`, `0 allocs/op`); skipped resending NACKed versions on discovery
  heartbeats while preserving session reauthorization; replaced O(N) LRU scans
  with O(1) per-tenant epoch eviction in `plancache`; and unified dataplane
  `usable` / `needsDrainFallback` circuit-aware drain fallback with single-lock
  circuit snapshots and O(1) `outboundEndpoints` admission
  (`BenchmarkAdmit512Endpoints`: `264.3 ns/op`).
- **SDK version (`48ae051`)**: added root `fastmesh.Version()` backed by
  `runtime/debug.ReadBuildInfo()`.

All packages passed `go vet ./...` and `go test -race ./...` on macOS arm64 /
Go 1.27.4.

## Architecture convergence, examples rewrite and test consolidation on 2026-12-02–2026-12-03

Following the 2026-11-29 audit, P0–P12 (`ed2c250`) and v0.2.0 cleanup Phases 1–4
converged the control/data plane contracts, examples, tests and documentation:

- **P0–P12 convergence (`ed2c250`)**: converged discovery onto the single full
  signed stream (`StreamAggregatedResources`, with `StreamAggregatedResources`
  returning `Unimplemented`); unified `node.Open` and `node.New` on a single
  `node.Option` type; shared one Node-owned `spiffe.X509Source` across control
  and data planes with on-demand HTTP/1.1 and h2c transports; added atomic
  declarative `Controller.Apply` and `ExplainAccess` diagnostics; separated
  `TopologyEpoch` from `Revision` with immutable `BindOwners` indexing; added
  `MeteredStore.View` metrics; fixed gRPC/listener draining and revoke fencing;
  and completed `Cell`/`CellLabelKey` naming and error-prefix alignment.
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

Release validation on 2026-12-04 passed `actionlint`, `go test ./...`,
`go test -race ./...`, `go vet ./...`, and all five smoke scenarios on macOS
arm64 with Go 1.27.4. The runner-side `/readyz` probe and CI's integration
checks also passed against etcd v3.7.2, with 161 tests and subtests and no skips.
The existing backpressure test covers delivery when the watch buffer fills.

Linux CI uses the pinned etcd image to validate the release commit. The Fuzz
workflow runs longer fuzz checks. [Release criteria](release.md)
