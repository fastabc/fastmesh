# FastMesh Examples

[English](README.md) · [中文](README.zh.md)

These examples are ordered as a progressive learning path. All of them use only
public APIs, require no extra FastMesh daemon, and have zero etcd dependencies
in their build graph.

| Order | Example | Topology | Core APIs & Verification Goals |
| :---: | --- | --- | --- |
| 1 | [quickstart](quickstart/README.md) | Single-process zero-config (`go run`) | `devmesh.Start`, `controller.Apply` (`PrincipalGroup` + L7 prefix), `ServeHTTP`, `CallerFromContext`, `MeshHTTPClient` (`*.mesh`), 403 path denial, and `ExplainAccess` diagnostics |
| 2 | [app-config](app-config/README.md) | 4 independent processes & dirs | `store/file`, `controller.Apply`, `node.Open`, ETag 304 hot config distribution, bad-config fallback, and offline resilience |
| 3 | [microservices](microservices/README.md) | 3 independent processes & dirs | Unified HTTP (`/pay` prefix) + gRPC (`Health/Check` allowed, `Watch` denied) governance, `ServeHTTP`, `ServeGRPC`, `HTTPClient(WithHTTPVersion)`, `GRPCDialOptions` (native `fastmesh:///` resolver), `WaitService` |
| 4 | [managed-enrollment](managed-enrollment/README.md) | HTTPS enrollment + mTLS mesh | `spiffe.X509Issuer`, `controller.WithEnrollment`, `EnrollmentHandler`, `CreateEnrollmentToken`, `node.OpenEnrolled` + `WithAutoRenew`, `node.Enroll` (CSR issuance & offline reload), `node.RenewEnrollment`, `RevokeNode` live disconnect & drain |
| 5 | [observability](observability/README.md) | Host Observer adapters + `devmesh` live demo | `node.Observer`, `controller.Observer`, `node.WithObserver`, `controller.Config.Observer`, `node.Status`, `Inspect` |
| 6 | [tcp-bridge](tcp-bridge/README.md) | Single-process local TCP bridge (`go run`) | `Node.ForwardInbound`, `Node.ForwardOutbound`, `Tunnel` half-close (`CloseWrite`) and bounded drain for legacy / non-Go TCP daemons |
| 7 | [extensions](extensions/README.md) | Single-process Phase 1–3 extensions (`go run`) | `controller.WithGRPCRegistrars`, `PeerIDFromContext`, `AuthorizeNode`, `Node.ControlConn` / `InvokeControl`, `node.WithTransport`, `MeshHTTPClient`, `HeaderRoutes`, `RateLimit`, `WatchService`, `DialInstance`, `CallerFromContext` |

## Offline Identity Provisioning & Standalone Module Builds

The `setup` command in the multi-process examples (`app-config`, `microservices`)
is a local offline identity-provisioning step. The output root directory must not
exist yet, while its parent directory must exist. It creates an isolated directory
for each role containing only the shared CA certificate and that role's leaf
certificate and private key (valid for 24 hours), without saving the CA private
key. At runtime, `-dir` / `-state` points to the specific role directory.
After starting, the Controller writes a demo registration token (`registration-token`), which the examples
deliver with `cp` to simulate a trusted channel; production deployments should
use [managed-enrollment](managed-enrollment/README.md) or a Workload API identity
source.

To copy any example into a standalone Go module, copy the non-test `.go` files
from its directory:

```sh
go mod init example.org/demo
go mod edit -require=github.com/fastabc/fastmesh@v0.0.0 \
  -replace=github.com/fastabc/fastmesh=/absolute/path/to/fastmesh
GOWORK=off go mod tidy
GOWORK=off go build .
```

See the root `go.mod` for the Go toolchain version. Running
`GOWORK=off go test -tags=smoke -v ./test/smoke` from the repository root builds
all five examples in temporary standalone Go modules, verifies zero etcd
dependencies, and executes them end to end.
