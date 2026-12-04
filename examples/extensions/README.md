# Opt-in Extensions (`extensions`)

[English](README.md) · [中文](README.zh.md)

Demonstrates FastMesh's Phase 1–3 opt-in capabilities in a single runnable
process:

- **Control-plane App Extension Channel**: Registers a custom gRPC service on
  the Controller via `controller.WithGRPCRegistrars`, authenticates calling
  nodes via `controller.PeerIDFromContext` and `(*Controller).AuthorizeNode`,
  and invokes it from a Node via `Node.InvokeControl` / `Node.ControlConn()`.
- **Pluggable Underlay Transport**: Injects a custom `node.Transport` via
  `node.WithTransport` while keeping SPIFFE mTLS, owner verification, and
  circuit breaking enforced on top.
- **Traffic & Discovery Enhancements**: Uses `Node.MeshHTTPClient` (`*.mesh`
  routing), `model.HeaderRoute` (`X-Lane: canary`), `model.RateLimitPolicy`,
  `Node.WatchService`, `Node.DialInstance`, and `node.CallerFromContext`.

## Run

```sh
export GOPROXY=direct
GOWORK=off go run ./examples/extensions
```

Expected output:

```text
control-extension: canary_enabled=true caller=spiffe://example.test/workload/gateway
watch-service: discovered=2
header-route: status=200 lane=canary caller=/workload/gateway
dial-instance: instance=mesh-... peer=/workload/checkout-...
underlay-transport: listens=2 dials=2
```
