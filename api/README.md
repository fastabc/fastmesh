# Wire API

The API tree contains protobuf contracts and their generated Go packages.
Application entry points live in `node` and `controller`; generated
messages describe the wire protocol rather than the application's domain model.

```text
api/
  proto/fastmesh/endpoint/v1/endpoint.proto          EndpointRegistry source
  proto/fastmesh/registration/v1/registration.proto  RegistrationService source
  proto/fastmesh/discovery/v1/discovery.proto        Discovery source
  endpoint/v1/                                       generated Go package endpointv1
  registration/v1/                                   generated Go package registrationv1
  discovery/v1/                                      generated Go package discoveryv1
  third_party/                                       external protoc includes
```

The protobuf namespaces are `fastmesh.endpoint.v1`, `fastmesh.registration.v1`,
and `fastmesh.discovery.v1`. Internal implementation packages can evolve
independently of these protocol namespaces.

## Generation

Use the same versions as `.github/workflows/ci.yml`:

- protoc 36.2 (reports `libprotoc 36.2`; generated headers use `v7.36.2`).
- protoc-gen-go v1.36.12.
- protoc-gen-go-grpc v1.5.1.

With protoc available, install the plugins and generate from the repository root:

```sh
GOWORK=off go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
GOWORK=off go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
GOWORK=off go generate ./api/...
git diff --exit-code -- api
```

The plugins must be on PATH. Edit `.proto` sources and regenerate; do not edit
`*.pb.go` by hand. Generation is offline once the tools are installed: standard
protobuf imports come from protoc, and google/rpc/status.proto comes from
[third_party](third_party/README.md). CI regenerates and rejects unexpected diffs.

## Mesh plan payload

Discovery carries one complete `fastmesh.plan.v1` JSON resource with `header` and
`topology` fields. Header binds tenant, workload ID, Node ID, cell, input revision,
deadline, and topology hash. The plan capability is `mesh.plan.v1`. A detached
asymmetric signature uses DSSE PAE over the TypeURL and exact body bytes.
Verify before decoding (via `internal/plansign`). Unknown permission requirements
fail closed.

`model.WirePlan` describes the wire body; `model.Plan` is local execution state
(including `Cell`, least-privilege federated `TrustBundles`, inbound rules with
`ALLOW`/`AUDIT`/`DENY` actions and `GRPCMatch`, outbound traffic policies, and
endpoints carrying `Cell`/`Labels`). The internal `planwire` codec does not
verify signatures. Discovery streams complete signed plans exclusively over
`StreamAggregatedResources` (with `FetchSnapshot` as pull fallback); `discovery.v1.Node`
identifies workloads via `workload_id` and `DiscoveryRequest` omits unused
`resource_names`. `EndpointRegistry` messages carry serving and terminating state
plus generation fencing (`Endpoint.Cell` and `Labels` are carried in registration
metadata). `ServicePort.Number` is optional (`omitempty`) logical metadata. See
[security](../docs/cookbook/en/security.md).

## Node registration retries

`RegistrationService.RegisterNode` requires
`RegisterNodeRequest.request_id` (field 7): 16 random bytes as 32 hexadecimal
characters, persisted before sending. The server keys the result by
registration-token ID, transport-authenticated workload ID, and request ID, and
commits it with token consumption and complete Node creation. Retry while the
token remains valid; a revoked/expired token or deleted/disabled Node rejects
replay. The Node SDK includes its configured tenant in
`RegisterNodeRequest.expected_tenant` (field 8). If set, that tenant must
match the token's tenant before the Controller creates a Node or consumes a
token use. The same check applies to retries.
