# FastMesh

[English](README.md) · [中文](README.zh.md)

FastMesh is an embeddable Go SDK for authenticated TCP, HTTP and gRPC between
services. Controllers distribute signed authorization and discovery plans;
application traffic travels directly between Nodes.

The current release is **v0.3.0**, with one plan contract: `fastmesh.plan.v1`.
This checkout is the source of truth. Use the Go toolchain declared in [go.mod](go.mod),
and inspect the linked SDK version at runtime with `fastmesh.Version()`.

## Architecture and scope

FastMesh fits Go services that can explicitly integrate a communication SDK.
It provides SPIFFE mTLS, service discovery, publication and consumption permissions,
and local recovery of signed policy. Applications communicate directly; the
Controller coordinates enrollment, endpoint leases and policy updates.

```mermaid
flowchart TB
    subgraph Control["Control Plane (off data path)"]
        Admin["Host / Operator<br/>Apply · Put* · DeleteService · ExplainAccess"]
        Ctrl["Controller<br/>Async Election · Reconcile · Enrollment HTTP"]
        Idx["Materialized Index<br/>TenantView · Sharded CoW Deadlines · NodeObject"]
        Cache["PlanCache<br/>TopologyEpoch · O(1) Eviction · 1s Sig Cache"]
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
        N2["Node B (Provider)<br/>mTLS Listener (transient Accept backoff)<br/>HTTP/gRPC L7 AuthZ · Endpoint Leases"]
        N1 <-- "Direct SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    Disc -- "Signed fastmesh.plan.v1" --> N1
    Disc -- "Signed fastmesh.plan.v1" --> N2
    N2 -- "Register / Renew / SetServing" --> Disc
```

Nodes verify the original signed bytes, recipient, expiry and revision before
publishing execution state. Restart recovery reauthenticates saved policy and
preserves its original deadlines. A disconnected Node can use valid last-good
policy; expired policy cannot authorize new connections or HTTP/gRPC requests.
Established raw TCP connections are not reauthorized on every read or write;
policy updates reconcile their owner permissions.

| Capability | Current behavior |
| --- | --- |
| TCP | Authenticated direct connections, P2C endpoint selection, circuit breaking and circuit-aware draining fallback |
| HTTP | Per-request method/path authorization, including segment-aware prefixes |
| gRPC | Method authorization for unary and streaming RPCs |
| Discovery | Complete signed plans, ACK/NACK (heartbeats skip NACKed versions), endpoint leases and reconnect backoff |
| Storage | Memory for volatile state; exclusively owned file store for one Controller; shared etcd for HA (`TransactionLimiter` + backpressured watches) |
| Observability | Status and observer hooks; applications supply exporters |

The mesh uses `fastmesh.plan.v1` over a single full signed discovery stream
(`StreamAggregatedResources`); `DeltaAggregatedResources` returns `Unimplemented`.
The `node` and `controller` production package dependency graphs do not include
etcd; the backend is selected by the host. The root Go module currently includes
the etcd adapter and its tests.

Enrollment commits the token use, complete Node and retry result atomically.
When enrolling with an existing certificate, Nodes persist a request ID before
registration and verify the token's returned tenant so mismatched configurations
fail fast. Managed renewal (`node.RenewEnrollment`) rotates the local P-256
private key on every renewal and enforces trust bundle overlap.
The signed plan body is limited to 3 MiB, the complete mesh protobuf response to
4 MiB, and decoded local snapshot/journal JSON to 64 MiB. Oversized plans fail
closed; existing last-good policy keeps its original expiry. Compiler cache retention
defaults to 64 MiB of serialized topology; this is not a process memory limit.

## Core concepts and objects

| Concept / Object | Scope | Role and lifecycle |
| --- | --- | --- |
| **Tenant** | Namespace | Isolates services, groups, grants, access rules, endpoints and compiled plans (`default` by default; `system` is reserved for control-plane records). |
| **Cell** | Control plane | Identifies a Controller deployment partition (`fastmesh.io/cell` label). Nodes bind to the Cell that enrolled them; mismatched Cells reject admission. |
| **JoinToken** | `system` tenant | One-time or bounded-use credential for initial enrollment: `fmboot.*` for preprovisioned mTLS Bootstrap, `fmjoin.*` for managed HTTPS CSR enrollment. |
| **Node** | `system` tenant | Registered workload agent binding `NodeID` to its authenticated SPIFFE workload ID, `Tenant`, `Cell`, `Intent` (`active`/`disabled`), and managed `EnrollmentKey` (with `PreviousEnrollmentKey` during rotation). |
| **WorkloadGroup** | Tenant | Named set of SPIFFE workload IDs referenced by `BindGrant` or `ServiceAccess` rules and expanded at compile time. |
| **Service** | Tenant | Logical service definition declaring named ports (`tcp`, `http`, `grpc`) and whether L7 inspection is required (`RequiresL7`). |
| **BindGrant** | Tenant | Authorizes a specific SPIFFE workload or `WorkloadGroup` to publish endpoints for a `Service`. Removed automatically by `DeleteService`. |
| **ServiceAccess** | Tenant | Authorizes a source workload or `WorkloadGroup` to consume a `Service` (optionally scoped by port and HTTP method/path predicates). Default is deny; removed automatically by `DeleteService`. |
| **Endpoint** | Tenant | Independent lease-backed instance registration (`Owner`, `InstanceID`, `Generation`, `Address`, `Serving`, `Terminating`, `LeaseExpiresAt`) with retained generation tombstones. Renewals do not advance `TopologyEpoch`. |
| **Plan (`fastmesh.plan.v1`)** | Per-Node | Recipient-specific signed JSON header/topology projection containing inbound allow rules, outbound owners and live endpoints, verified over raw DSSE bytes before execution. |

## Quick start

```sh
GOWORK=off go build -o /tmp/fastmesh-config ./examples/app-config
/tmp/fastmesh-config -role setup -dir /tmp/fastmesh-demo
/tmp/fastmesh-config -role controller -dir /tmp/fastmesh-demo/controller
```

After `controller-ready`, deliver the token and start the separate config server in another terminal:

```sh
cp /tmp/fastmesh-demo/controller/join-token /tmp/fastmesh-demo/config-server/join-token
cp /tmp/fastmesh-demo/controller/join-token /tmp/fastmesh-demo/app-1/join-token
cp /tmp/fastmesh-demo/controller/join-token /tmp/fastmesh-demo/app-2/join-token

/tmp/fastmesh-config -role config-server -dir /tmp/fastmesh-demo/config-server
```

Wait for `config-server-ready`, then run each app in its own terminal:

```sh
/tmp/fastmesh-config -role app -name app-1 -dir /tmp/fastmesh-demo/app-1 -http 127.0.0.1:8081
/tmp/fastmesh-config -role app -name app-2 -dir /tmp/fastmesh-demo/app-2 -http 127.0.0.1:8082
curl -fsS http://127.0.0.1:8081/config
```

Setup requires a new directory and creates four independent deployment directories with demo credentials valid for 24 hours.
See the [configuration example](examples/app-config/README.md) for updates and deployment.
After the release tag is published, applications can install it with
`go get github.com/fastabc/fastmesh@v0.3.0`.

## Integration

### Join a Node without a preinstalled certificate

1. On the Controller, enable `controller.WithEnrollment` with a trusted SVID
   issuer and mount `EnrollmentHandler()` on the host application's HTTPS server.
2. On the active Controller, call `CreateEnrollmentToken` with the Node name,
   tenant and SPIFFE workload ID. The single-use token defaults to a 15-minute
   lifetime.
3. On the new host, pass the enrollment HTTPS URL and token to `node.Join`.
   The Node generates and stores its private key locally. The Controller
   verifies the certificate signing request, registers the Node, and returns
   its SVID, mesh trust bundle and Controller settings.

```go
cfg, err := node.Join(ctx, node.EnrollmentOptions{
    URL:      "https://control.example.org/mesh/enroll",
    Token:    token,
    StateDir: stateDir,
})
if err != nil {
    return err
}
```

Use the same state directory when retrying a lost response. The original key
recovers the committed Node while the token is valid. After joining, call
`node.Join` with only `StateDir` to reload the saved configuration on restart.
The application schedules `node.RenewEnrollment` before the SVID expires.
Renewal uses the current SVID and requires no token.
[Controller and HTTPS setup](docs/cookbook/en/integration.md#managed-enrollment-for-new-nodes)

### Start the Node

For deployments with preprovisioned credentials, construct `node.Config` with
the SPIFFE identity source, Controller addresses and identity allowlist, trust
domain, tenant, join token and exclusive state directory.

Call `node.Open` with unified `node.Option` helpers (such as `node.WithController`),
or construct `node.New` followed by `Start` to connect over SPIFFE mTLS and apply
a signed plan. Bind a service with `Listen`, `ServeHTTP`, `ServeGRPC` or
`NewGRPCServer`; clients use `Dial`, `HTTPClient` or `GRPCDialOptions`. Always call `Close`.
The Controller owns Services, BindGrants, ServiceAccess rules and WorkloadGroups
(via declarative `Apply` or individual `Put*` calls) and supports `ExplainAccess`
diagnostics. Providers register independent Endpoint leases through the authenticated
Catalog API. Close client idle connections when finished, and close a shared identity
Source after the Nodes using it have stopped. Observer callbacks must return promptly.

## Documentation

| Goal | Guide |
| --- | --- |
| Example overview | [Five-scenario matrix](examples/README.md) |
| 30-second quickstart | [Quickstart](examples/quickstart/README.md) |
| Application configuration | [App configuration](examples/app-config/README.md) |
| HTTP + gRPC microservices | [Microservices](examples/microservices/README.md) |
| Managed enrollment & revocation | [Managed enrollment](examples/managed-enrollment/README.md) |
| Observer hooks | [Observability example](examples/observability/README.md) |
| SDK configuration and ownership | [Integration](docs/cookbook/en/integration.md) |
| Runtime and package boundaries | [Architecture](docs/cookbook/en/architecture.md) |
| Trust, authorization and recovery | [Security](docs/cookbook/en/security.md) |
| Wire contracts and generation | [API](api/README.md) |
| Local and CI checks | [Testing](docs/cookbook/en/testing.md) |
| Release criteria | [v0.3.0](docs/cookbook/en/release.md) |
| Review & validation log | [Review](docs/cookbook/en/review.md) |

## Boundaries

FastMesh requires explicit Go SDK integration. It provides method/path HTTP
predicates, including segment-aware prefixes; it does not provide header/query/body
predicates or transparent interception. Controller HA uses shared etcd. Memory is
volatile; file storage has a single exclusive owner. Applications own business
configuration validation, persistence and rollout acknowledgements.
SDK upgrades ship with applications. Transparent cross-language interception,
general traffic routing and header/query/body policy are outside the current scope.
Deployment checks are in the [testing guide](docs/cookbook/en/testing.md). Release criteria are in the [release guide](docs/cookbook/en/release.md).

## Development

```sh
export GOPROXY=direct
GOWORK=off go test ./...
GOWORK=off go test -race ./...
GOWORK=off go vet ./...
GOWORK=off go test -tags=smoke -v ./test/smoke
```

See [testing](docs/cookbook/en/testing.md) for the required real-etcd, benchmark and fuzz checks.

[MIT License](LICENSE).
