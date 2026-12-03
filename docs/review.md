# v0.2.0 code review and validation

## Architecture convergence, examples rewrite and test consolidation on 2026-12-02–2026-12-03

Following the 2026-11-29 audit, P0–P12 (`ed2c250`) and v0.2.0 cleanup Phases 1–4
converged the control/data plane contracts, examples, tests and documentation:

- **P0–P12 convergence (`ed2c250`)**: converged discovery onto the single full
  signed stream (`StreamAggregatedResources`, with `DeltaAggregatedResources`
  returning `Unimplemented`); unified `node.Open` and `node.New` on a single
  `node.Option` type; shared one Node-owned `spiffe.X509Source` across control
  and data planes with on-demand HTTP/1.1 and h2c transports; added atomic
  declarative `Controller.Apply` and `ExplainAccess` diagnostics; separated
  `TopologyEpoch` from `Revision` with immutable `BindOwners` indexing; added
  `MeteredStore.View` metrics; fixed gRPC/listener draining and revoke fencing;
  and completed `Cell`/`CellLabelKey` naming and error-prefix alignment.
- **Phase 1 (`9bd6b8f`)**: made `Controller.DeleteService` atomically delete a
  service and its endpoints within a single fenced transaction; unified
  `JoinTokenFile` loading inside `node.New`; stripped overridden fields
  (`Authorize`, `Watch`, `Builder`) from `controller.WithDiscovery`; removed
  dead code and legacy shims (`catalog.matches`, `ManagedIdentity.UnmarshalJSON`
  legacy `"region"` fallback, `applySequential`, `Bootstrap.ControllerAddrs`,
  redundant `WithControllerAddrs`/`WithAllowedControllerIDs`, and
  `planwire.PackPlan`); and aligned package error prefixes.
- **Phase 2 (`da2c4be`)**: consolidated 153 fragmented test files into focused
  topic suites, relocated misplaced cross-package tests and benchmarks, unified
  package test declarations, and renamed legacy terminology (`Region`, `Host`,
  `Snapshot`, `legacy`) with zero regression in coverage.
- **Phase 3 (`12c4606`)**: replaced legacy examples with the five-scenario
  matrix (`quickstart`, `app-config`, `microservices`, `managed-enrollment`,
  `observability`) and migrated isolated consumer smoke tests from Python to
  pure Go (`GOWORK=off go test -tags=smoke -v ./test/smoke`), verifying zero
  etcd transitive dependencies across all five standalone consumer modules.
- **Phase 4**: resolved remaining documentation drift across `api/README.md`,
  `docs/security.md`, `docs/review.md`, `docs/integration.md`, `docs/testing.md`,
  `README.md` and `README.zh.md`; archived completed 2026-12-02/2026-12-03 plans
  under `docs/plans/archive/`; and added `TestDocumentationNoStaleTerms` in
  `test/release/docs_test.go`.

## Deep audit and phased refactor on 2026-11-29

The review covered `master@137ff6e` (including managed HTTPS CSR enrollment and
the simplified discovery ACK state machine) and delivered Phases 0–4:

- **Correctness and security fixes**: removed the legacy `admission.claimNode`
  silent error-swallowing shim in favor of strict read-only cell validation;
  fixed listener and remote endpoint leaks during concurrent `Node.Close()`;
  prevented `controller.WithDiscovery` from clobbering `WithBuilder`; eliminated
  double authorization on idle discovery heartbeats; clamped `spiffe.X509Issuer`
  `NotBefore` to the issuing CA chain; added bounded CAS conflict retries to
  `RevokeNode`; separated `plancache` compile timing from queue wait; and moved
  plan validation ahead of body/signature cloning.
- **Performance optimizations**: pre-indexed `Catalog` grants and access rules
  by service; precomputed per-source inbound allow indexes and `hasL7` on
  `executionState`; added zero-allocation `HTTPMatch.MatchesValidated` and
  `AllowedInboundMethodPath` (reducing 1,000 services × 1,000 rules runtime
  authorization on Apple M5 Pro / Go 1.27.4 from 272.1 ns to 23.5 ns at 0 allocs);
  made `Runtime.Observer()` lock-free; added stat-based SVID caching for managed
  enrollment; and cached in-flight apply journals in `policy/state`.
- **API, naming and doc parity**: removed `Bootstrap.Objects`, `Plan.AccessSet`,
  `Plan.EndpointsSet`, `control.Config.OnContact`, and the legacy `fgjt` token
  prefix (`fmboot`); renamed the Node HTTP handler binding method to `ServeHTTP`,
  `node.Config.Controllers` to `ControllerAddrs`, and unified `HTTPClient` with
  typed `HTTPVersion` options and O(1) outbound lookup; symmetrized
  `PutBindGrant`/`PutServiceAccess` with `Name` on the model structs; and added
  automated English/Chinese README section parity checks in `test/release`.

## Follow-up validation on 2026-11-18

The review covered changes from `454b700` through `7a865f0`. The exported
source passed 691 tests and subtests in each uncached run, with and without
the race detector, on macOS arm64 with Go 1.27.4 and a dedicated etcd 3.7.3.
Both runs executed all four integration cases required by CI with zero skips.
The stale leader's direct and metered writers both rejected deletion of the
successor's object. An interrupted batch reported its confirmed count and
completed the remaining deletion on retry.

All three isolated consumer examples built and ran without etcd in their
production package graphs. The minimum Go version was raised to 1.27.4 after
the reachable vulnerability scan flagged the HTTP server in Go 1.27.3. The
new scan, vet, all six 60-second fuzz targets and pinned protobuf regeneration
passed locally. [Go vulnerability record](https://pkg.go.dev/vuln/GO-2026-6859)

In a 600-object, four-tenant etcd fixture, 30 six-range views issued 30 data
reads, down from 180, and returned 13,342,770 protobuf bytes, down from
80,056,620. At 1,000 services, ten same-toolchain trials reduced median
Catalog decode time from 4.142 to 2.943 ms and allocated bytes by 35.93%.
End-to-end latency varied by scenario. For 20 changes that forced a watch
reconnect, change-to-ACK P95 went from 49.09 to 51.67 ms.

Keep one Go module with an independently imported etcd adapter. The compile
profile supports a separate experiment with per-service grant indexes.
Hosted Linux CI, its pinned etcd 3.7.2 service and production HA rollout
remain release-environment checks. [Release criteria](release.md)

## Review on 2026-11-07

### Decisions and resolved findings

- Keep the original-byte signature and header/topology design as the single v1
  protocol. Remove dual projections, V2 names and capability downgrade. Both
  network apply and persisted recovery authenticate the same raw-byte contract.
- Remove unsigned/digest signature compatibility, including the unused bare
  FetchSnapshot signature field. `verify.Content` checks content consistency;
  asymmetric verification authenticates the sender. Protobuf field 4 is reserved.
- Use independent Endpoint records and retained generation tombstones. Remove
  Service.status migration, generation backfill and migration expiry work.
- Keep reported Node metadata in status; remove top-level status fallback.
  The bootstrap-owned SPIFFE identity remains the immutable admission binding.
- Require complete revision watches when constructing a Controller. Individual
  object events cannot establish transaction boundaries for catalog compilation.
- Remove YAML coercion, unversioned snapshot reading and file namespace migration.
  Remove now-unused YAML dependencies. Fresh state is required for this baseline.
- Replace historical package/name/API snapshots with current wire-envelope,
  rejected-input, backend-contract and documentation-link checks. Update affected
  behavior fixtures; retain security, concurrency, durability and recovery coverage.
- Remove the nonexistent cookbook requirement from smoke. Rebuild current docs
  and remove archived links and stale validation claims from active guides.

### Local results

Environment: macOS arm64, Go 1.27.3; dedicated temporary etcd 3.7.3.

| Check | Result |
| --- | --- |
| Uncached full suite | 621 tests/subtests passed; 21 etcd-dependent skips; no failures |
| Full uncached race suite | Passed |
| Dedicated etcd race integration | 99 tests/subtests passed; zero skips/failures |
| go vet | Passed |
| Isolated consumer smoke | HTTP authorization, gRPC method authorization and two-app configuration/recovery passed |
| Plan decoder fuzz | 190,382 executions over a 5-second requested run; passed |
| Protobuf regeneration | Pinned generator v1.36.12; repeated generation byte-identical |
| govulncheck v1.6.0 | Rebuilt with project toolchain; no vulnerabilities found |
| Dependency tidy / whitespace | Passed |
| Documentation links | Passed as part of release tests |

Unreachable-code analysis still reports exported SDK/host extension entry points
and their private callees, including host discovery watching and telemetry hooks.
In-repository reachability alone does not prove these public extension APIs are dead;
they remain available to external consumers. Removed orphaned test helpers.

### Publication boundary

Linux CI, its pinned etcd 3.7.2 service, and scheduled fuzz durations still need to
run on the reviewed commit. Local short fuzzing does not replace scheduled fuzzing.
No tag, remote push or release publication was performed. See
[release criteria](release.md) before creating `v0.2.0`.
