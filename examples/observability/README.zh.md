# 观测适配器（Observer Adapters）

[English](README.md) · [中文](README.zh.md)

本例使用固定大小的原子计数器，不引入任何额外依赖。Node 与 Controller 适配器分别实现
公开接口 `node.Observer` 与 `controller.Observer`；回调中不执行任何 I/O，也不保留
节点 ID、端点地址或错误字符串。

运行实时演示（基于 `devmesh.Start` 产生真实 mTLS HTTP 流量，包含一次合法请求与一次
`403` 路径拒绝）：

```sh
GOWORK=off go run ./examples/observability/cmd/demo
```

可将适配器复制到宿主应用中，在构造时挂载（`node.WithObserver` 与
`controller.Config.Observer`），并由宿主自行管理的 goroutine 定期连同 `Node.Status`
/ `observability.Inspect` 一起上报快照。该示例并非稳定的公共指标 API，也不是
OTLP/Prometheus exporter。事件语义、请求层诊断及生命周期归属见
[接入与诊断指南](../../docs/cookbook/zh/integration.md)。
