# Integration

[English](integration.md) · [中文](../zh/integration.md)

Use the Go version in [go.mod](../../../go.mod). Full executable programs are in
[quickstart](../../../examples/quickstart/README.md), [microservices (HTTP + gRPC)](../../../examples/microservices/README.md),
[application configuration](../../../examples/app-config/README.md),
and [managed enrollment](../../../examples/managed-enrollment/README.md).
Inspect the linked SDK module version at runtime via `fastmesh.Version()`.

## Node

Supply `node.Config.Identity` with a SPIFFE Source, `ControllerAddrs` with reachable
addresses, `AllowedControllerIDs` with exact identities, and `TrustDomain` and
`Tenant` for session authentication. `RegistrationToken` or
`RegistrationTokenFile` (loaded consistently by both `node.Open` and `node.New`)
is used for initial registration (`fmreg.*`); pre-provisioned
`RegistrationService.RegisterNode` returns the token's bound tenant so a
mismatched `Tenant` configuration fails fast instead of waiting indefinitely.
Give each Node its own dedicated `StateDir` (concurrent owners and extraneous
unversioned files are rejected by `layout.json` validation with
`node.ErrUnsupportedStateFormat`; recovery and size bounds surface
`node.ErrRecoveryRequired` and `node.ErrStateTooLarge`).

Call `node.Open(ctx, identity, opts...)` (or `node.New(cfg, opts...)` followed by
`Start(ctx)`). Both share a single `node.Option` type—for example
`node.WithController(addr, allowedControllerID)`, `node.WithRegistrationTokenFile`,
`node.WithStateDir`, `node.WithObserver`, and `node.AuditObserver` for `AUDIT`
authorization telemetry. Select a `node.ServiceRef{Service: ..., Port: ...}`.
For SPIFFE multi-trust-domain federation, static bundles can be configured via
`workloadapi.FileSource.FederatedBundlePaths` and SPIRE via
`SPIRESource.FederatedTrustDomains`; control-plane `Plan.TrustBundles` are
automatically pushed into `spiffe.X509Source.SetFederatedBundles` with strict
per-domain CA isolation.
Providers use `Listen`, `ServeHTTP`, `ServeGRPC` or `NewGRPCServer`; consumers
use `Dial`, `HTTPClient` or `GRPCDialOptions`. Wait for availability with
`WaitService` where needed. Always close the Node and client idle connections.
`ConnectTimeout` bounds an attempt and endpoint deregistration; `DialTimeout`
bounds the overall dial; `DrainTimeout` bounds `Listener.Close()` and `Node.Close()`
graceful draining (including HTTP and gRPC servers bound via `ServeHTTP` and
`ServeGRPC`). `Listener.Close()` respects `SetServing(false)` and never
re-advertises a non-serving instance as serving during shutdown. `Node.Close`
keeps the Node's identity context alive throughout bindings drain (`Terminating`
broadcast, HTTP/gRPC `Shutdown`, `DeregisterEndpoint`), `runtime.Shutdown`, and
controller connection teardown, canceling it via `defer` only after drain
completes (so context-sensitive SPIRE `X509Source` implementations remain
usable during graceful shutdown). Blocking observers can still outlive drain
timeouts; honor callback cancellation. The caller owns the identity Source;
Node closes its local state after apply stops. Wildcard listener addresses
require a concrete advertised address.

## Controller

Provide `controller.Config` with ID, SPIFFE identity, trust domain, ObjectStore and
LeaseStore. Built-in backends are `store/memory`, `store/file` and `store/etcd`.
The object backend must provide coherent `View`, complete revision watches
(`RevisionWatcher`), and atomic fenced object transactions for registration;
use the shared `store/storetest` conformance helpers (including
`RunLargeTransactionConformance`) for custom backends. Run `Serve(ctx, listener)`.
`Serve` and `Run` validate the `StoreSchema` version marker before leader
election (failing with `controller.ErrStoreSchema` and `clean reset required` if
an unversioned or incompatible store is found).
Use shared etcd for multiple Controllers and assign `Cell`/`CellLabelKey` consistently.
Use the same backend for objects and leases. The etcd writer checks the leader lease
in its write transaction, including when the object store is wrapped with
`store.NewMetered`, and reports its per-transaction capacity via `TransactionLimiter`
(configurable via `etcd.Config.MaxTxnOps`, defaulting to 128). Leader lease renewal
runs asynchronously from reconciliation. Memory and file target a single Controller
owner; their generic single-object write path checks the lease before writing, and
registration uses an atomic fenced transaction.

Import the backend in the host that creates it. The root module maintains the etcd
adapter and tests together with the SDK. Applications can inspect their compiled
package dependencies with `GOWORK=off go list -deps .`.

Declare tenant services (with optional logical `ServicePort.Number` and
service- or port-level `RequiresL7`), `PrincipalGroup`s, providers (SPIFFE IDs
or `ProviderGroups` / `"group:<name>"`), authorization rules, per-service /
per-port traffic policies (`ServiceSpec.Traffic` / `PortTraffic`), and federated
trust bundles (`MeshSpec.TrustBundles`) with `Apply(ctx, spec)` on the leader
(which validates declared group and port references before writing and splits
large changesets in safety order on bounded backends such as etcd), or manage
individual objects with `PutService`, `PutPrincipalGroup`, `PutBindPolicy`,
`PutAuthorizationPolicy`, `PutTrafficPolicy` / `DeleteTrafficPolicy`,
`PutTrustBundle` / `DeleteTrustBundle`, and `DeleteService` (which cascades
endpoints, bind policies, authorization policies, and traffic policies for that
service). `BindPolicy` permits a workload or `PrincipalGroup` to publish a
service; `AuthorizationPolicy` evaluates `ALLOW` / `AUDIT` / `DENY` rules
(default deny, explicit `DENY` > `ALLOW`, pure observation `AUDIT` via
`node.AuditObserver`, fail-closed L7-DENY on raw TCP) with optional port, HTTP
method/path, or first-class `GRPCMatch` (`Service`, `Method`, `Methods`)
predicates. `TrafficPolicy` configures `Timeout` (`Connect`, `Request`,
`PerTry`), idempotent `Retry` (`MaxAttempts`, jittered backoff, `RetryOn`,
`IdempotentOnly` default true), parameterized `OutlierDetection`, `CellAffinity`
(`PreferLocalCell`, `FailoverMinHealthy`), and canary `Weights` (`Owner` /
`MatchLabels`). Use follower-safe read-only queries (`ListServices`, `ListNodes`,
`ListEndpoints`) for host UIs or gateways, and `ExplainAccess(ctx, req)` to
evaluate effective HTTP or gRPC access against an atomic `store.Viewer` snapshot
using the same rules as plan compilation (returning diagnostic reasons such as
`allowed`, `denied_by_policy`, `missing_authorization_policy`,
`missing_bind_policy`, `l7_rule_mismatch`, plus `Audited` and `DeniedByPolicy`).
Provider endpoint leases (`Endpoint.Cell`, `Labels`) bind to the onboarded Node
and authenticated workload, and renew without changing topology.

For pre-provisioned mTLS nodes, issue a `fmreg.*` token on the leader with:

```go
issued, err := mesh.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{
    Tenant: "acme",
    TTL:    time.Hour,
})
```

## Managed enrollment for new nodes

Managed enrollment lets an application start a Node with a server-authenticated
HTTPS endpoint and a short-lived `fmenroll.*` token. The Node generates its
ECDSA P-256 key locally. The Controller signs the assigned SPIFFE identity and
returns the Node ID, Controller addresses and identity allowlist, trust domain,
tenant and mesh trust bundle. Subsequent control and mesh connections use
SPIFFE mTLS.

Enable it on the Controller with
`controller.WithEnrollment(controller.EnrollmentConfig{Issuer: issuer})`.
The issuer can be a `spiffe.X509Issuer` backed by an existing CA or an
implementation of `controller.SVIDIssuer`. Its leaf certificates must chain
to the bundle of the Controller's `spiffe.Source`. In HA, configure
`EnrollmentConfig.AllowedControllerIDs` with every trusted Controller ID and
route enrollment requests to the active Controller for the token's cell.
Upgrade all Controllers serving that cell before enabling managed enrollment.
For embedded controllers, set `Config.ControllerAddrs` to advertised gRPC
addresses.

Mount `mesh.EnrollmentHandler()` on the host's HTTPS server. Configure a
server certificate that matches the enrollment URL. The handler accepts ECDSA
P-256 certificate signing requests. For renewal, configure
`tls.RequestClientCert` on that listener and pass the actual TLS connection
through to the handler. The initial POST works without a client certificate.
The handler verifies renewal certificates against the mesh trust bundle.

The host authorizes the requested tenant and workload identity before invoking
the local token creation API on the leader:

```go
issued, err := mesh.CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{
    Tenant:     "acme",
    NodeName:   "payments-01",
    WorkloadID: "spiffe://example.org/workload/payments",
})
```

Deliver `issued.Raw` securely. A zero TTL defaults to 15 minutes. The Controller
can revoke the token by ID with `RevokeEnrollmentToken` (and pre-provisioned
registration tokens with `RevokeRegistrationToken`). Revoking access for an
already onboarded node uses `DisableNode` or `RevokeNode`.

On the new host, pass the HTTPS endpoint and token to `node.Enroll`, then use
the returned configuration with `node.New`. Enrollment options can also carry
reported labels and capabilities for the embedding application.

```go
cfg, err := node.Enroll(ctx, node.EnrollmentOptions{
    URL:      "https://control.example.org/mesh/enroll",
    Token:    token,
    StateDir: stateDir,
})
if err != nil {
    return err
}
n, err := node.New(cfg)
```

The HTTPS client uses the system roots by default. Supply `ServerRoots` for
a private HTTPS CA. Use the same state directory on a retry so the Node can
prove possession of the original key. After a successful enrollment, `node.Enroll`
needs only `StateDir` and reloads the configuration offline. Use
`node.RenewEnrollment` with the endpoint and state directory before the current
SVID expires; each renewal rotates to a fresh local P-256 key and verifies
trust bundle overlap unless `AllowBundleReplacement` is set. Applications
schedule renewal. The live identity source reads the renewed material on
subsequent calls.

## Host extensions and observability

`controller.WithDiscovery(controller.DiscoveryConfig{...})` and
`controller.WithGRPCRegistrars` allow embedding applications to configure
discovery limits or mount additional gRPC services on the controller server.
Applications synchronizing custom business configuration build directly on the
mesh transport (`Node.ServeHTTP` / `Node.HTTPClient`, see the
[application configuration example](../../../examples/app-config/README.md)).
Mesh plans always use the single signed `fastmesh.plan.v1` contract.

Observer callbacks must return promptly. Hosts supply metrics exporters and
product-specific status owners; see the [observer example](../../../examples/observability/README.md).
Applications own business configuration semantics and rollout acknowledgements.
