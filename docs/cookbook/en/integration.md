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
`Tenant` for admission. `RegistrationToken` or `RegistrationTokenFile` (loaded consistently by both
`node.Open` and `node.New`) is used for initial enrollment; preprovisioned
`RegistrationService.RegisterNode` returns the token's bound tenant so a mismatched `Tenant`
configuration fails fast instead of waiting indefinitely. Give each Node its own
`StateDir`; concurrent owners are rejected.

Call `node.Open(ctx, identity, opts...)` (or `node.New(cfg, opts...)` followed by
`Start(ctx)`). Both share a single `node.Option` type—for example
`node.WithController(addr, allowedControllerID)`, `node.WithRegistrationTokenFile`,
`node.WithStateDir`, and `node.WithObserver`. Select a `node.ServiceRef{Service: ..., Port: ...}`.
Providers use `Listen`, `ServeHTTP`, `ServeGRPC` or `NewGRPCServer`; consumers
use `Dial`, `HTTPClient` or `GRPCDialOptions`. Wait for availability with
`WaitService` where needed. Always close the Node and client idle connections.
`ConnectTimeout` bounds an attempt and endpoint deregistration; `DialTimeout`
bounds the overall dial; `DrainTimeout` bounds `Listener.Close()` and `Node.Close()`
graceful draining (including HTTP and gRPC servers bound via `ServeHTTP` and
`ServeGRPC`). `Listener.Close()` respects `SetServing(false)` and never
re-advertises a non-serving instance as serving during shutdown. `Close` cancels
the Node's identity cache context and waits for control/apply work, so blocking
observers can outlive that timeout. Honor callback cancellation. The caller owns
the identity Source; Node closes its local state after apply stops. Wildcard
listener addresses require a concrete advertised address.

## Controller

Provide `controller.Config` with ID, SPIFFE identity, trust domain, ObjectStore and
LeaseStore. Built-in backends are `store/memory`, `store/file` and `store/etcd`.
The object backend must provide coherent `View`, complete revision watches
(`RevisionWatcher`), and atomic fenced object transactions for registration;
use the shared `store/storetest` conformance helpers (including
`RunLargeTransactionConformance`) for custom backends. Run `Serve(ctx, listener)`.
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

Declare tenant services, providers (SPIFFE IDs or `ProviderGroups` / `"group:<name>"`),
and access rules with `Apply(ctx, spec)` on the leader (which validates declared
group and port references before writing and splits large changesets in safety
order on bounded backends such as etcd), or manage individual objects with
`PutService`, `PutBindPolicy`, `PutAuthorizationPolicy` and `DeleteService` (which
cascades endpoints, bind grants and access rules for that service).
`BindPolicy` permits a workload or `WorkloadGroup` to publish a service;
`AuthorizationPolicy` permits a caller or group to consume it, with optional port and
HTTP method/path rules. No matching permission means deny. Use
`ExplainAccess(ctx, req)` to evaluate effective access against an atomic
`store.Viewer` snapshot using the same rules as plan compilation. Provider
endpoint leases bind to the enrolled Node and authenticated workload, and renew
without changing topology.

## Managed enrollment for new nodes

Managed enrollment lets an application start a Node with a server-authenticated
HTTPS endpoint and a short-lived token. The Node generates its ECDSA P-256 key
locally. The Controller signs the assigned SPIFFE identity and returns the Node ID,
Controller addresses and identity allowlist, trust domain, tenant and mesh
trust bundle. Subsequent control and mesh connections use SPIFFE mTLS.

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
created, err := mesh.CreateEnrollmentToken(ctx, enrollment.ManagedTokenRequest{
    Tenant:     "acme",
    NodeName:   "payments-01",
    WorkloadID: "spiffe://example.org/workload/payments",
})
```

Deliver `created.Raw` securely. A zero TTL defaults to 15 minutes. The Controller
can revoke the token by ID with `RevokeEnrollmentToken`. Revoking access for an
already enrolled node uses `DisableNode` or `RevokeNode`.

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
prove possession of the original key. After a successful join, `node.Enroll`
needs only `StateDir` and reloads the configuration offline. Use
`node.RenewEnrollment` with the endpoint and state directory before the current
SVID expires; each renewal rotates to a fresh local P-256 key and verifies
trust bundle overlap unless `AllowBundleReplacement` is set. Applications
schedule renewal. The live identity source reads the renewed material on
subsequent calls.

## Host extensions and observability

`controller.WithDiscovery` and `controller.WithGRPCRegistrars` allow embedding
applications to configure discovery limits or mount additional gRPC services on
the controller server. Applications synchronizing custom business configuration
build directly on the mesh transport (`Node.ServeHTTP` / `Node.HTTPClient`, see
the [application configuration example](../../../examples/app-config/README.md)). Mesh
plans always use the single signed v1 contract.

Observer callbacks must return promptly. Hosts supply metrics exporters and
product-specific status owners; see the [observer example](../../../examples/observability/README.md).
Applications own business configuration semantics and rollout acknowledgements.
