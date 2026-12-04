# FastMesh

[English](README.md) · [中文](README.zh.md)

FastMesh is an embeddable Go SDK for authenticated TCP, HTTP and gRPC between
services. Controllers distribute signed authorization and discovery plans;
application traffic travels directly between Nodes.

The current version is **v0.4.0**, with one plan contract: `fastmesh.plan.v1`
(capability `mesh.plan.v1`). Upgrading from `v0.3.0` requires a clean reset of
both the Controller store and Node `StateDir`s; see the
[v0.4.0 migration guide](docs/migration-v0.4.0.md). This checkout is the source
of truth. Use the Go toolchain declared in [go.mod](go.mod), and inspect the
linked SDK version at runtime with `fastmesh.Version()`.

## Architecture and scope

FastMesh fits Go services that can explicitly integrate a communication SDK.
It provides SPIFFE mTLS, service discovery, publication and consumption permissions,
and local recovery of signed policy. Applications communicate directly; the
Controller coordinates onboarding, endpoint leases and policy updates.

### Five-domain orthogonal architecture

FastMesh organizes all concepts, APIs and wire contracts into five orthogonal
domains aligned with Envoy xDS, Istio, SPIFFE / SPIRE, Consul, OpenZiti and
Kubernetes (see the [bilingual glossary](docs/glossary.md)):

```mermaid
flowchart LR
    subgraph D1["1. Identity & Onboarding"]
        E["Managed Enrollment<br/>HTTPS CSR · fmenroll.*<br/>node.Enroll / RenewEnrollment"]
        R["Node Registration<br/>gRPC mTLS · fmreg.*<br/>registration.v1.RegistrationService"]
    end

    subgraph D2["2. Session Auth"]
        SA["internal/controller/sessionauth<br/>Authenticator (mTLS SVID · Key · Tenant · Cell)"]
    end

    subgraph D3["3. Topology & Policy"]
        T["Topology<br/>Service · TrustBundle"]
        P["Policy<br/>PrincipalGroup · BindPolicy · AuthorizationPolicy · TrafficPolicy"]
    end

    subgraph D4["4. Endpoint Registry"]
        ER["endpoint.v1.EndpointRegistry<br/>Endpoint Lease & Lifecycle"]
    end

    subgraph D5["5. Compilation & Discovery"]
        C["internal/controller/compiler<br/>Plan (fastmesh.plan.v1) + DSSE Snapshot"]
        DS["discovery.v1.Discovery<br/>StreamAggregatedResources / FetchSnapshot"]
    end

    E --> SA
    R --> SA
    SA --> ER
    SA --> DS
    T --> C
    P --> C
    ER --> C
    C --> DS
```

### Runtime topology

```mermaid
flowchart LR
    subgraph Control["Control Plane (off data path)"]
        direction TB
        subgraph Write["Write & State"]
            direction LR
            Admin["Host / Operator<br/>Apply · Put* · List* · ExplainAccess"] --> Ctrl["Controller<br/>Election · Reconcile · Enroll HTTP"] --> Store["Store<br/>memory · file · etcd"]
        end
        subgraph Serve["Compile & Serve"]
            direction LR
            Idx["Index<br/>TenantView · CoW Deadlines"] --> Cache["PlanCache<br/>TopologyEpoch · 1s Sig"] --> RPC["gRPC Services<br/>Discovery · Registration · EndpointRegistry"]
        end
        Store -- "WatchRevisions" --> Idx
        Ctrl --> RPC
    end

    subgraph Data["Data Plane (direct mTLS)"]
        direction TB
        N1["Node A (Consumer)<br/>ApplyPipeline · P2C · Breaker · O(1) AuthZ"]
        N2["Node B (Provider)<br/>mTLS Listener · L7 AuthZ · Leases"]
        N1 <-- "Direct SPIFFE mTLS<br/>TCP / HTTP / gRPC" --> N2
    end

    RPC -- "Signed fastmesh.plan.v1" --> N1
    RPC -- "Signed fastmesh.plan.v1" --> N2
    N2 -- "Endpoint Leases" --> RPC
```

Nodes verify the original signed bytes, recipient, expiry and revision before
publishing execution state. Restart recovery reauthenticates saved policy and
preserves its original deadlines. A disconnected Node can use valid last-good
policy; expired policy cannot authorize new connections or HTTP/gRPC requests.
Established raw TCP connections are not reauthorized on every read or write;
policy updates reconcile their owner permissions.

| Capability | Current behavior |
| --- | --- |
| Identity & Auto-Renew | SPIFFE X.509-SVID mTLS with multi-trust-domain federation (`spiffe.BundleSet`, `FederatedBundles`, `TrustBundle` least-privilege projection) and one-call `node.OpenEnrolled` + `node.WithAutoRenew` background rotation |
| TCP & Local Bridge | Authenticated direct connections over pluggable `node.Transport` (`WithTransport`), P2C endpoint selection (cell affinity & canary weights), parameterized outlier detection / circuit breaking, connect timeouts, draining fallback, and `ForwardInbound` / `ForwardOutbound` local TCP bridge for non-Go daemons |
| HTTP | `HTTPClient` and mesh-wide `MeshHTTPClient` / `MeshRoundTripper` (`*.mesh` hostnames), per-request method/path authorization (`ALLOW` / `AUDIT` / `DENY`, segment-aware prefixes), `CallerFromContext`, `HeaderRoutes` lane routing, `RateLimit`, request/per-try timeouts, and idempotent retries |
| gRPC | Native `fastmesh:///` resolver with `round_robin` multi-SubConn sync, first-class `GRPCMatch` (`Service`/`Method`/`Methods`) authorization (`ALLOW` / `AUDIT` / `DENY`), unary/streaming governance (timeouts, idempotent retries, `RateLimit`, outlier feedback), and host control-plane extension channel (`WithGRPCRegistrars` ↔ `ControlConn` / `InvokeControl` / `NewControlStream`) |
| Discovery | Complete signed `fastmesh.plan.v1` plans, ACK/NACK (heartbeats skip NACKed versions), endpoint leases, local `Endpoints` / `WatchService` / `DialInstance`, follower-safe read-only queries (`ListServices`/`ListNodes`/`ListEndpoints`), and reconnect backoff |
| Storage | Memory for volatile state; exclusively owned file store for one Controller; shared etcd for HA (`TransactionLimiter`, backpressured watches, `StoreSchema` version guard) |
| Observability | Status, `CallerFromContext`, `AuditObserver`, and observer hooks; applications supply exporters |

The mesh uses `fastmesh.plan.v1` over a single full signed discovery stream
(`StreamAggregatedResources`) with `FetchSnapshot` as pull fallback; unsupported
plan types return `codes.Unimplemented`.
The `node` and `controller` production package dependency graphs do not include
etcd; the backend is selected by the host. The root Go module currently includes
the etcd adapter and its tests.

Onboarding commits the token use, complete Node and `OnboardingResult` retry
record atomically. When registering with a pre-provisioned certificate
(`RegistrationService`), Nodes persist a `RegistrationRequestID` before
registration and verify the returned tenant so mismatched configurations fail
fast. Managed enrollment (`node.Enroll` / `node.RenewEnrollment`) rotates the
local P-256 private key on every renewal and enforces trust bundle overlap.
Controllers validate a `StoreSchema` marker on startup and Nodes validate a
`layout.json` marker in their dedicated `StateDir`, failing closed with
`node.ErrUnsupportedStateFormat` (`clean reset required`) if unversioned or
incompatible state is present (alongside `node.ErrRecoveryRequired` and
`node.ErrStateTooLarge` for recovery and size guards).
The signed plan body is limited to 3 MiB, the complete mesh protobuf response to
4 MiB, and decoded local snapshot/journal JSON to 64 MiB. Oversized plans fail
closed; existing last-good policy keeps its original expiry. Compiler cache retention
defaults to 64 MiB of serialized topology; this is not a process memory limit.

## Core concepts and objects

| Concept / Object | Scope | Role and lifecycle |
| --- | --- | --- |
| **Tenant** | Namespace | Isolates services, principal groups, policies, endpoints and compiled plans (`default` by default; `system` is reserved for control-plane records). |
| **Cell** | Control plane | Identifies a Controller deployment partition (`fastmesh.io/cell` label). Nodes bind to the Cell that onboarded them; mismatched Cells reject session auth. |
| **EnrollmentToken (`fmenroll.*`)** | `system` tenant | Short-lived, single-use credential issued via `CreateEnrollmentToken(EnrollmentTokenRequest)` for managed HTTPS CSR enrollment (`node.Enroll`). |
| **RegistrationToken (`fmreg.*`)** | `system` tenant | One-time or bounded-use credential issued via `CreateRegistrationToken(RegistrationTokenRequest)` for pre-provisioned mTLS node registration (`RegistrationService.RegisterNode`). |
| **Node** | `system` tenant | Registered process-level mesh client binding `NodeID` to its authenticated SPIFFE `WorkloadID`, `Tenant`, `Cell`, `Intent` (`active`/`disabled`), and managed `EnrollmentKey` (with `PreviousEnrollmentKey` during rotation). |
| **Service** | Tenant | Logical service definition declaring named ports (`tcp`, `http`, `grpc`), optional logical `Number` (`omitempty`), and service- or port-level `RequiresL7`. |
| **PrincipalGroup** | Tenant | Named explicit set of SPIFFE `WorkloadID`s in the Policy domain, referenced by `BindPolicy` or `AuthorizationPolicy` rules and expanded at compile time. |
| **BindPolicy** | Tenant | Authorizes a specific SPIFFE `Principal` (single `WorkloadID` or `PrincipalGroup`) to publish endpoints for a `Service`. Removed automatically by `DeleteService`. |
| **AuthorizationPolicy** | Tenant | Authorizes or audits/denies a source `Principal` consuming a `Service` (scoped by port, HTTP method/path, or `GRPCMatch` `Service`/`Method`/`Methods`). Supports `Action` (`ALLOW` / `AUDIT` / `DENY`, default deny, explicit `DENY` > `ALLOW`, pure observation `AUDIT` via `node.AuditObserver`, fail-closed L7-DENY on raw TCP). Removed automatically by `DeleteService`. |
| **TrafficPolicy** | Tenant | Orthogonal per-service / per-port dataplane policy covering `Timeout` (`Connect`, `Request`, `PerTry`), idempotent `Retry` (`MaxAttempts`, jittered backoff, `RetryOn`, `IdempotentOnly` default true), parameterized `OutlierDetection`, `CellAffinity` (`PreferLocalCell`, `FailoverMinHealthy` P2C), canary `Weights`, `HeaderRoutes` (HTTP lane routing), and node-local `RateLimit`. |
| **TrustBundle** | Control plane | Federated remote SPIFFE trust-domain CA roots managed via `PutTrustBundle` / `DeleteTrustBundle` or `MeshSpec.TrustBundles`, projected with least privilege into `Plan.TrustBundles` with strict per-domain CA isolation. |
| **Endpoint** | Tenant | Independent lease-backed instance registration (`Owner`, `InstanceID`, `Generation`, `Address`, `Cell`, `Labels`, `Serving`, `Terminating`, `LeaseExpiresAt`) managed via `EndpointRegistry`, with retained generation tombstones. Renewals do not advance `TopologyEpoch`. |
| **Plan (`fastmesh.plan.v1`)** | Per-Node | Recipient-specific signed JSON header/topology projection containing `Cell`, least-privilege `TrustBundles`, inbound rules, outbound owners, traffic policies, and live endpoints, verified over raw DSSE bytes before execution. |

## Quick start

```sh
GOWORK=off go build -o /tmp/fastmesh-config ./examples/app-config
/tmp/fastmesh-config -role setup -dir /tmp/fastmesh-demo
/tmp/fastmesh-config -role controller -dir /tmp/fastmesh-demo/controller
```

After `controller-ready`, deliver the registration token and start the separate config server in another terminal:

```sh
cp /tmp/fastmesh-demo/controller/registration-token /tmp/fastmesh-demo/config-server/registration-token
cp /tmp/fastmesh-demo/controller/registration-token /tmp/fastmesh-demo/app-1/registration-token
cp /tmp/fastmesh-demo/controller/registration-token /tmp/fastmesh-demo/app-2/registration-token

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
`go get github.com/fastabc/fastmesh@v0.4.0`.

## Integration

### Enroll a Node without a preinstalled certificate

1. On the Controller, enable `controller.WithEnrollment` with a trusted SVID
   issuer and mount `EnrollmentHandler()` on the host application's HTTPS server.
2. On the active Controller, call `CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{...})`
   with the Node name, tenant and SPIFFE workload ID. The returned `IssuedToken`
   carries a single-use `fmenroll.*` secret defaulting to a 15-minute lifetime.
3. On the new host, pass the enrollment HTTPS URL and token to `node.Enroll`.
   The Node generates and stores its private key locally. The Controller
   verifies the certificate signing request, registers the Node, and returns
   its SVID, mesh trust bundle and Controller settings.

```go
cfg, err := node.Enroll(ctx, node.EnrollmentOptions{
    URL:      "https://control.example.org/mesh/enroll",
    Token:    token,
    StateDir: stateDir,
})
if err != nil {
    return err
}
```

Use the same state directory when retrying a lost response. The original key
recovers the committed Node while the token is valid. After enrolling, call
`node.Enroll` with only `StateDir` to reload the saved configuration on restart.
The application schedules `node.RenewEnrollment` before the SVID expires.
Renewal uses the current SVID and requires no token.
[Controller and HTTPS setup](docs/cookbook/en/integration.md#managed-enrollment-for-new-nodes)

### Start the Node

For deployments with pre-provisioned credentials, issue a `fmreg.*` token on the
leader with `CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{...})`
and construct `node.Config` with the SPIFFE identity source, Controller addresses
and identity allowlist, trust domain, tenant, registration token and exclusive
state directory.

Call `node.Open` with unified `node.Option` helpers (such as `node.WithController`
and `node.WithRegistrationToken`), or construct `node.New` followed by `Start` to
connect over SPIFFE mTLS and apply a signed plan. Bind a service with `Listen`,
`ServeHTTP`, `ServeGRPC` or `NewGRPCServer`; clients use `Dial`, `HTTPClient` or
`GRPCDialOptions`. Always call `Close`.
The Controller owns Services, `PrincipalGroup`s, `BindPolicy`, `AuthorizationPolicy`,
`TrafficPolicy`, and federated `TrustBundle` resources (via declarative `Apply` or
individual `Put*` / `Delete*` calls), provides follower-safe read-only queries
(`ListServices`, `ListNodes`, `ListEndpoints`), and supports `ExplainAccess`
diagnostics (including `Audited` and `DeniedByPolicy` / `denied_by_policy`). Providers register independent Endpoint
leases through the authenticated `EndpointRegistry` API. Close client idle
connections when finished, and close a shared identity Source after the Nodes
using it have stopped. Observer callbacks must return promptly.

## Documentation

| Goal | Guide |
| --- | --- |
| Five-domain architecture & Phase 1–3 extensions | [Architecture (overview)](docs/architecture.md) · [Cookbook Architecture](docs/cookbook/en/architecture.md) |
| Five-domain terminology & graded glossary | [Glossary](docs/glossary.md) |
| Upgrading from v0.3.0 & opt-in feature guide | [Migration guide (v0.4.0)](docs/migration-v0.4.0.md) |
| Example overview | [Seven-scenario matrix](examples/README.md) |
| 30-second quickstart (`*.mesh` + `CallerFromContext`) | [Quickstart](examples/quickstart/README.md) |
| Application configuration | [App configuration](examples/app-config/README.md) |
| HTTP + gRPC microservices | [Microservices](examples/microservices/README.md) |
| Managed enrollment, `OpenEnrolled` & revocation | [Managed enrollment](examples/managed-enrollment/README.md) |
| Observer hooks | [Observability example](examples/observability/README.md) |
| Local TCP bridge for non-Go daemons | [TCP Bridge](examples/tcp-bridge/README.md) |
| Control-plane RPC extension, `WithTransport` & traffic | [Extensions example](examples/extensions/README.md) |
| SDK configuration and ownership | [Integration](docs/cookbook/en/integration.md) |
| Trust, authorization and recovery | [Security](docs/cookbook/en/security.md) |
| Wire contracts and generation | [API](api/README.md) |
| Local and CI checks | [Testing](docs/cookbook/en/testing.md) |
| Release criteria | [v0.4.0](docs/cookbook/en/release.md) |
| Review & validation log | [Review](docs/cookbook/en/review.md) |

## Boundaries

FastMesh is an embeddable Go SDK (with explicit `ForwardInbound` /
`ForwardOutbound` local TCP bridging for non-Go daemons, rather than transparent
kernel/iptables sidecar interception). Authorization covers HTTP method/path
predicates (including segment-aware prefixes) and first-class gRPC
service/method matching (`GRPCMatch`); traffic governance covers timeouts,
idempotent retries, outlier detection, cell affinity, canary weights, HTTP
`HeaderRoutes`, and node-local `RateLimit`. Query/body authorization predicates
and transparent kernel interception remain outside the current scope.
Controller HA uses shared etcd. Memory is volatile; file storage has a single
exclusive owner. Applications own business configuration validation, persistence
and rollout acknowledgements (and may reuse the Controller's mTLS session for
custom host gRPC services via `WithGRPCRegistrars` and `Node.ControlConn`).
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
