# Quickstart（单进程零配置上手）

[English](README.md) · [中文](README.zh.md)

本例使用 `devmesh.Start` 在单个进程中启动内存版 FastMesh 集群（自动签发临时 SPIFFE CA、启动 Controller 与节点），用于 30 秒内直观体验 FastMesh 的核心能力：

- 通过 `controller.Apply` 声明式发布 `PrincipalGroup`（`checkout`）与 L7 路径前缀授权规则（仅允许 `GET /pay` 前缀）。
- 通过 `node.ServeHTTP` 与 `node.HTTPClient` 建立经 SPIFFE mTLS 认证的直连 HTTP 通信。
- 验证合法请求 `GET /pay/order-1` 返回 `200`，越权路径 `GET /admin` 返回 `403`。
- 通过 `Controller.ExplainAccess` 在控制面结构化诊断允许与拒绝原因及健康端点数量。

## 运行

从仓库根目录执行：

```sh
GOWORK=off go run ./examples/quickstart
```

预期输出类似：

```text
GET /pay/order-1 -> 200 paid:/pay/order-1
GET /admin -> 403
ExplainAccess(/pay/order-1): allowed=true reason=allowed healthy_endpoints=1
ExplainAccess(/admin): allowed=false reason=l7_mismatch healthy_endpoints=1
```

## 下一步

- 生产级多进程配置热分发与离线韧性：[app-config](../app-config/README.zh.md)
- HTTP + gRPC 多协议多进程微服务互联：[microservices](../microservices/README.zh.md)
- 零预置证书托管入网、续期与实时吊销：[managed-enrollment](../managed-enrollment/README.zh.md)
- 零依赖 Observer 指标采集：[observability](../observability/README.zh.md)
