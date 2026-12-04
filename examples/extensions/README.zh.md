# 可选扩展特性综合示例（`extensions`）

[English](README.md) · [中文](README.zh.md)

在单进程内综合演示 FastMesh Phase 1–3 的按需接入扩展特性：

- **控制面 App 扩展通道**：通过 `controller.WithGRPCRegistrars` 在控制面挂载自定义 gRPC 服务，使用 `controller.PeerIDFromContext` 与 `(*Controller).AuthorizeNode` 校验调用方身份与节点状态，并在节点侧通过 `Node.InvokeControl` / `Node.ControlConn()` 复用既有 SPIFFE mTLS 会话发起调用。
- **可插拔底层传输**：通过 `node.WithTransport` 注入自定义 `node.Transport`，在底层传输之上 100% 强制执行 SPIFFE mTLS、Owner 身份校验与熔断。
- **高级发现与流量治理**：综合演示 `Node.MeshHTTPClient`（`*.mesh` 逻辑域名）、`model.HeaderRoute`（`X-Lane: canary` 泳道分流）、`model.RateLimitPolicy` 节点级限流、`Node.WatchService`、`Node.DialInstance` 与 `node.CallerFromContext`。

## 运行方式

```sh
export GOPROXY=direct
GOWORK=off go run ./examples/extensions
```

预期输出：

```text
control-extension: canary_enabled=true caller=spiffe://example.test/workload/gateway
watch-service: discovered=2
header-route: status=200 lane=canary caller=/workload/gateway
dial-instance: instance=mesh-... peer=/workload/checkout-...
underlay-transport: listens=2 dials=2
```
