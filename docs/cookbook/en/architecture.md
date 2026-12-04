# Architecture

[English](architecture.md) · [中文](../zh/architecture.md)

FastMesh has two runtime owners: an embedded Node for each application and a
Controller for coordination. The Controller is outside the application data path.

```mermaid
flowchart TB
    subgraph Control["Control Plane (off data path)"]
        Admin["Host / Operator<br/>Apply · Put* · DeleteService · ExplainAccess"]
        Ctrl["Controller<br/>Election (async) · Reconciliation · Enrollment HTTP"]
        Idx["Materialized Index<br/>TenantView · Sharded CoW Deadlines · NodeObject"]
        Cache["PlanCache<br/>TopologyEpoch · O(1) Tenant Eviction · 1s Sig Cache"]
        Disc["Discovery & Catalog gRPC<br/>StreamAggregatedResources · FetchSnapshot · Catalog"]
        Store["Store Backend<br/>memory · file · etcd (TransactionLimiter + WatchRevisions)"]
        Admin --> Ctrl
        Ctrl --> Store
        Store -- "WatchRevisions (backpressure)" --> Idx
        Idx --> Cache
        Cache --> Disc
        Ctrl --> Disc
    end

    subgraph Data["Data Plane (direct application mTLS)"]
        N1["Node A (Consumer)<br/>ApplyPipeline · Durable State · spiffe.X509Source<br/>P2C + Breaker + Drain Fallback · O(1) Admission"]
        N2["Node B (Provider)<br/>mTLS Listener (transient Accept backoff)<br/>HTTP/gRPC L7 AuthZ · Independent Endpoint Leases"]
        N1 <-- "Direct SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    Disc -- "Signed fastmesh.plan.v1" --> N1
    Disc -- "Signed fastmesh.plan.v1" --> N2
    N2 -- "Register / Renew / SetServing" --> Disc
```

## Runtime flow

1. **Enrollment**: Binds a Node ID to the authenticated workload and tenant—either
   via mTLS Bootstrap for preprovisioned certificates (returning `tenant` for
   fast-fail mismatch checks) or managed HTTPS CSR enrollment (`node.Enroll` /
   `controller.WithEnrollment`), which issues a short-lived SVID and rotates the
   local P-256 private key on every `node.RenewEnrollment`.
2. **Coherent indexing**: The Controller reads a coherent object `View` and
   watches complete revision batches (`WatchRevisions` with blocking backpressure
   on etcd and coalesced batch application in `Index.consume`). Endpoint lease
   renewals update per-service copy-on-write `deadlineShards` without cloning
   the full tenant map or advancing `TopologyEpoch`.
3. **Compilation and caching**: `PlanCache` compiles recipient-specific service
   bindings, inbound permissions, authorized owners and live endpoints once per
   `TopologyEpoch`, evicting superseded tenant epochs in O(1). A 1-second
   quantized clock reuses packed plan bodies and DSSE signatures across
   concurrent streams and `FetchSnapshot` calls.
4. **Signed discovery**: Discovery signs the exact header/topology JSON body and
   pushes complete plans over a single full stream (`StreamAggregatedResources`).
   Heartbeats skip resending versions the Node has explicitly NACKed while still
   reauthorizing the session so revocations disconnect promptly.
5. **Verification and atomic publish**: The Node verifies raw signed bytes
   before decoding, checks recipient, expiry and revision, persists
   prepare/commit decisions, and publishes a single atomic `executionState` with
   pre-indexed inbound allow rules and O(1) outbound endpoint lookups. One
   Node-owned `spiffe.X509Source` serves both control and data planes.
6. **Direct data plane**: TCP, HTTP and gRPC connections authenticate peers
   directly. Inbound listeners back off on transient `Accept` errors (such as
   `EMFILE`) instead of closing permanently. Outbound dialing snapshots circuit
   breakers once per dial and falls back to draining endpoints whenever no
   attemptable non-terminating endpoint remains.

## Package ownership

| Package | Responsibility |
| --- | --- |
| `.` (`fastmesh`) | Top-level SDK metadata (`fastmesh.Version()` backed by `runtime/debug.ReadBuildInfo`) |
| `node` | Application clients, handlers, managed enrollment & key rotation, lifecycle, readiness and bounded shutdown |
| `controller` | Async leader election, safety-ordered `commitChanges`, declarative `Apply`, `DeleteService`, enrollment, reconciliation and discovery |
| `model` | Service, access, group, endpoint, Node and plan contracts |
| `identity/spiffe` | Identity source, SVID issuance (`X509Issuer`) and trust bundle validation |
| `policy` | Snapshot signatures, verification, transactional apply and durable state |
| `store` | Object CAS, `TransactionLimiter`, coherent `View`, revision watches, leases and backend contracts |
| `internal/node/dataplane` | Peer transport, L7 authorization, circuit-aware drain fallback and O(1) connection admission |
| `internal/controller` | Catalog compiler, endpoint lifecycle, sharded index, expiry and plan cache |
| `internal/protocol` | Managed HTTPS enrollment (`bootstrap`) and wire plan (`planwire`) codecs |
| `devmesh` | In-process controller, ephemeral CA and Node helpers for local development and tests |
| `api` | Protobuf Discovery, Bootstrap and Catalog contracts |

## Persistence and failure behavior

Endpoint leases and retained generation tombstones are independent objects;
`Service` specs do not embed endpoint state. `DeleteService` removes the
service, its endpoints, and all referencing `BindPolicy` and `AuthorizationPolicy`
objects. When a changeset exceeds a backend's `TransactionLimiter` capacity
(such as etcd's `--max-txn-ops`), `Controller.commitChanges` commits in safety
order (permission revocations first, then base objects, then grants/rules, then
retirements) so intermediate states grant at most `old ∪ new`.

Leader lease renewal runs in its own goroutine decoupled from reconciliation so
slow backend scans never starve leadership. Memory storage loses state on
restart. File storage uses exclusive locking and atomic durable writes. Shared
etcd provides Controller coordination, batched fenced `DeleteObjects`, and
backpressured revision watches. Watch loss invalidates the index and rebuilds a
baseline using watch-before-View ordering.

Node restart reauthenticates the persisted signed body and restores revision
fences without extending signed deadlines. Expired policy cannot admit new
connections. Hosts own product schemas, administrative APIs and telemetry
exporters.
