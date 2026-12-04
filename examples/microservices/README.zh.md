# 多协议微服务互联（HTTP + gRPC）

[English](README.md) · [中文](README.zh.md)

本例以三个独立进程和独立部署目录演示同一份拓扑同时治理 HTTP 与 gRPC 服务：

- **controller**：使用 `store/file` 持久化存储，通过 `controller.Apply` 声明 `payments` 服务的两个端口：
  - `http`（`ProtocolHTTP`）：仅放行 `gateway` 的 `GET /pay` 段级前缀请求（拒绝 `/pay/../admin`、`/payment` 等绕过或越权路径）。
  - `grpc`（`ProtocolGRPC`）：仅放行 `gateway` 的 unary 方法 `/grpc.health.v1.Health/Check`，拒绝 streaming 方法 `/grpc.health.v1.Health/Watch`。
- **backend**：通过 `node.Open` 加入集群，在同一节点上分别用 `Node.ServeHTTP` 和 `Node.ServeGRPC` 绑定两个端口并注册独立端点租约。
- **gateway**：通过 `node.Open` 与 `Node.WaitService` 等待服务就绪，分别用 `Node.HTTPClient(..., node.WithHTTPVersion(node.HTTP1))` 和 `Node.GRPCDialOptions` 发起调用。

## 1. 构建并生成三份独立部署目录

```sh
GOWORK=off go build -o /tmp/fastmesh-microservices ./examples/microservices
/tmp/fastmesh-microservices -role setup -state /tmp/microservices-demo
```

## 2. 启动 Controller 并交付 token

终端 A：

```sh
/tmp/fastmesh-microservices -role controller -state /tmp/microservices-demo/controller
```

看到 `controller-ready` 后交付 token：

```sh
cp /tmp/microservices-demo/controller/registration-token /tmp/microservices-demo/backend/registration-token
cp /tmp/microservices-demo/controller/registration-token /tmp/microservices-demo/gateway/registration-token
```

## 3. 启动 backend 并从 gateway 发起调用

终端 B：

```sh
/tmp/fastmesh-microservices -role backend -state /tmp/microservices-demo/backend \
  -listen 0.0.0.0:0 -advertise 127.0.0.1:0
```

等待 `backend-ready` 后，在终端 C 运行：

```sh
# 同时验证 HTTP GET /pay/order-1 (200) 与 gRPC Health.Check (SERVING) / Watch (PermissionDenied)
/tmp/fastmesh-microservices -role gateway -state /tmp/microservices-demo/gateway

# 验证路径越权与目录穿越均被拒绝（返回 403）
/tmp/fastmesh-microservices -role gateway -state /tmp/microservices-demo/gateway -mode http -path /payment
/tmp/fastmesh-microservices -role gateway -state /tmp/microservices-demo/gateway -mode http -path /pay/../admin
```
