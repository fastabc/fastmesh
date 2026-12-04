# Architecture

[English](architecture.md) · [中文](../zh/architecture.md)

FastMesh has two runtime owners: an embedded Node for each application and a
Controller for coordination. The Controller is outside the application data path.

```mermaid
flowchart TB
    subgraph Control["Control Plane (off data path)"]
        Admin["Host / Operator<br/>Apply · Put* · List* · DeleteService · ExplainAccess"]
        Ctrl["Controller<br/>Election (async) · Reconciliation · Enrollment HTTP"]
        Idx["Materialized Index<br/>TenantView · Sharded CoW Deadlines · NodeObject"]
        Cache["PlanCache<br/>TopologyEpoch · O(1) Tenant Eviction · 1s Sig Cache"]
        RPC["Control-Plane gRPC<br/>Discovery · RegistrationService · EndpointRegistry"]
        Store["Store Backend<br/>memory · file · etcd (TransactionLimiter + WatchRevisions)"]
        Admin --> Ctrl
        Ctrl --> Store
        Store -- "WatchRevisions (backpressure)" --> Idx
        Idx --> Cache
        Cache --> RPC
        Ctrl --> RPC
    end

    subgraph Data["Data Plane (direct application mTLS)"]
        N1["Node A (Consumer)<br/>ApplyPipeline · Durable State · spiffe.X509Source<br/>P2C (Cell Affinity + Canary) · Outlier/Breaker · Retry/Timeout"]
        N2["Node B (Provider)<br/>mTLS Listener (transient Accept backoff)<br/>HTTP/gRPC L7 AuthZ (ALLOW/AUDIT/DENY) · Endpoint Leases"]
        N1 <-- "Direct SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    RPC -- "Signed fastmesh.plan.v1" --> N1
    RPC -- "Signed fastmesh.plan.v1" --> N2
    N2 -- "Register / Renew / SetServing" --> RPC
```

## Runtime flow

1. **Onboarding & auto-renew**: Binds a `NodeID` to the authenticated SPIFFE
   `WorkloadID`, `Tenant`, and `Cell`—either via pre-provisioned mTLS
   registration (`RegistrationService.RegisterNode` with `fmreg.*` token,
   returning `tenant` for fast-fail mismatch checks) or managed HTTPS CSR
   enrollment (`node.Enroll` / `controller.WithEnrollment` with `fmenroll.*`
   token), which issues a short-lived SVID and rotates the local P-256 private
   key on every `node.RenewEnrollment`. Applications can call `node.OpenEnrolled`
   with `node.WithAutoRenew` to enroll/reopen, start, and schedule background
   renewal in one call. Both paths persist an `OnboardingResult` record.
2. **Coherent indexing**: The Controller validates `StoreSchema` on startup,
   reads a coherent object `View`, and watches complete revision batches
   (`WatchRevisions` with blocking backpressure on etcd and coalesced batch
   application in `Index.consume`). Endpoint lease renewals update per-service
   copy-on-write `deadlineShards` without cloning the full tenant map or
   advancing `TopologyEpoch`.
3. **Compilation and caching**: `PlanCache` reads `TenantView.DecodedState()`
   and compiles recipient-specific service bindings, inbound permissions
   (`ALLOW` / `AUDIT` / `DENY`, HTTP and `GRPCMatch`), authorized owners,
   per-service/per-port `TrafficPolicy` (timeouts, idempotent retries, outlier
   detection, cell affinity, canary weights, `HeaderRoutes`, and `RateLimit`),
   least-privilege federated `TrustBundles`, and live endpoints (with `Cell` and
   `Labels`) once per `TopologyEpoch`, evicting superseded tenant epochs in
   O(1). A 1-second quantized clock reuses packed `fastmesh.plan.v1` bodies and
   DSSE signatures across concurrent streams and `FetchSnapshot` calls.
4. **Signed discovery & control-plane extension channel**: Discovery
   (`internal/controller/discovery`, configured via `controller.DiscoveryConfig`
   / `controller.WithDiscovery`) signs the exact header/topology JSON body and
   pushes complete `fastmesh.plan.v1` plans over a single full stream
   (`StreamAggregatedResources`), rejecting unsupported plan types with
   `codes.Unimplemented`. Heartbeats skip resending versions the Node has
   explicitly NACKed while still reauthorizing the session via `SessionAuth`
   (with authoritative store fallback on stale cached-node rejection) so
   revocations disconnect promptly. Host applications may also register custom
   gRPC services on the Controller via `controller.WithGRPCRegistrars` (using
   `controller.PeerIDFromContext` and `(*Controller).AuthorizeNode`) and call
   them from Nodes over the read-only, lifecycle-managed `Node.ControlConn`,
   `Node.InvokeControl`, and `Node.NewControlStream` channel.
5. **Verification and atomic publish**: The Node validates `layout.json` in its
   dedicated `StateDir` (`internal/node/state`), verifies raw signed bytes before
   decoding (`internal/plansign`), checks recipient, expiry and revision,
   persists prepare/commit decisions (`internal/node/pipeline`), updates
   federated trust bundles (`spiffe.X509Source.SetFederatedBundles`), and
   publishes a single atomic `executionState` with pre-indexed inbound rules and
   O(1) outbound endpoint lookups. One Node-owned `spiffe.X509Source` serves
   both control and data planes.
6. **Direct data plane, local TCP bridge & pluggable underlay**: TCP, HTTP
   (including `MeshHTTPClient` / `MeshRoundTripper` `*.mesh` hostname routing),
   and gRPC (including the native `fastmesh:///` resolver and unary/streaming
   governance interceptors) run over a pluggable `node.Transport`
   (`node.WithTransport`, defaulting to standard-library TCP) while always
   enforcing SPIFFE mTLS, owner verification, circuit breaking, and connection
   gating. Servers read verified caller metadata via `node.CallerFromContext`,
   consumers inspect or target local endpoints via `Endpoints` / `WatchService`
   / `DialInstance`, and legacy or non-Go TCP daemons bridge transparently via
   `ForwardInbound` and `ForwardOutbound` with `CloseWrite` half-close and
   bounded draining.

## Package ownership

The exported public Go surface is strictly guarded at 16 packages
(`test/release/packages_test.go`):

| Package | Responsibility |
| --- | --- |
| `.` (`fastmesh`) | Top-level SDK metadata (`fastmesh.Version()` backed by `runtime/debug.ReadBuildInfo`) |
| `node` | Application clients, handlers, `AuditObserver`, managed enrollment & key rotation, lifecycle, readiness, state sentinels (`ErrRecoveryRequired`, `ErrStateTooLarge`, `ErrUnsupportedStateFormat`), and bounded shutdown |
| `controller` | Async leader election, safety-ordered `commitChanges`, declarative `Apply`, `DeleteService`, `PutTrafficPolicy`/`PutTrustBundle`, follower-safe read-only queries (`ListServices`, `ListNodes`, `ListEndpoints`), `DiscoveryConfig`, onboarding APIs, reconciliation, and discovery |
| `model` | `Service` (with optional `ServicePort.Number` & `RequiresL7`), `PrincipalGroup`, `BindPolicy`, `AuthorizationPolicy` (`GRPCMatch`, `Action`), `TrafficPolicy`, `TrustBundle`, `Endpoint` (`Cell`, `Labels`), `Node` (`OnboardedAt`), and `Plan` (`fastmesh.plan.v1`) contracts |
| `identity/spiffe` & `identity/spiffe/workloadapi` | Identity source, SVID issuance (`X509Issuer`), `BundleSet`, per-domain cached federated verification (`SetFederatedBundles`), `FileSource.FederatedBundlePaths`, and `SPIRESource.FederatedTrustDomains` |
| `store` (+ `election`, `etcd`, `file`, `memory`, `storetest`) | Object CAS, `TransactionLimiter`, coherent `View`, revision watches, leases and backend contracts |
| `internal/plansign` | Detached DSSE PAE snapshot signing and raw-byte verification (internalized from `policy/{snapshot,verify}`) |
| `internal/node` | Node internals: `state` (`layout.json` + journal), `pipeline` (transactional apply), `control` (discovery/registration client), `breaker` (outlier/circuit breaker), and `dataplane` (transport, L7 authz, traffic policy, drain fallback) |
| `internal/controller` | Five-domain internals: `onboarding` (`enrollment.go` / `EnrollmentIdentity`), `registration`, `sessionauth`, `endpoint` (including `grpc.go`), `compiler` (`decode.go`), `index` (including `expiry.go`), `discovery`, `plancache`, `storeschema`, `grpcerr` |
| `internal/protocol` | Managed HTTPS enrollment (`enrollment`) and wire plan (`planwire`) codecs |
| `devmesh` | In-process controller, ephemeral CA and Node helpers for local development and tests |
| `api/{discovery,endpoint,registration}/v1` | Protobuf `Discovery`, `RegistrationService` and `EndpointRegistry` contracts |

## Persistence and failure behavior

Endpoint leases and retained generation tombstones are independent objects
(`internal/controller/endpoint` owns `Record`, `Decode`, `Deadline`, and
`grpc.go`, with no dependency on `compiler`); `Service` specs do not embed
endpoint state. `DeleteService` removes the service, its endpoints, and all
referencing `BindPolicy`, `AuthorizationPolicy`, and `TrafficPolicy` objects.
Read-only queries (`ListServices`, `ListNodes`, `ListEndpoints`) serve directly
from the local materialized index and are safe on both Leaders and Standbys. When a changeset exceeds a
backend's `TransactionLimiter` capacity (such as etcd's `--max-txn-ops`),
`Controller.commitChanges` commits in safety order (permission revocations
first, then base objects, then new policies, then retirements) so intermediate
states grant at most `old ∪ new`.

Before participating in leader election, `Controller.Serve` and `Controller.Run`
validate `StoreSchema` (`system/StoreSchema/current`), failing fast with
`controller.ErrStoreSchema` (`clean reset required`) on unversioned or
mismatched stores. Leader lease renewal runs in its own goroutine decoupled from
reconciliation so slow backend scans never starve leadership, and transient
initial election failures degrade to Standby for automatic recovery. Memory
storage loses state on restart. File storage uses exclusive locking and atomic
durable writes. Shared etcd provides Controller coordination, batched fenced
`DeleteObjects`, and backpressured revision watches. Watch loss invalidates the
index and rebuilds a baseline using watch-before-View ordering.

Node restart validates `layout.json` in `StateDir`, reauthenticates the
persisted signed body, and restores revision fences without extending signed
deadlines. Expired policy cannot authorize new connections. Hosts own product
schemas, administrative APIs and telemetry exporters.
