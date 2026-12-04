# 本地 TCP 桥接示例（`tcp-bridge`）

[English](README.md) · [中文](README.zh.md)

演示如何通过 `Node.ForwardInbound` 与 `Node.ForwardOutbound`，在不改造存量或非 Go TCP 服务端与客户端的前提下，将其透明接入 FastMesh 的 SPIFFE mTLS 网格。

## 核心演示内容

- **入站桥接（`Node.ForwardInbound`）**：通过 `Node.Listen` 接收经过 SPIFFE mTLS 与 L4 授权校验的入站连接，并将流量双向转发至本机明文 TCP 服务。
- **出站桥接（`Node.ForwardOutbound`）**：仅监听本机回环地址（`127.0.0.1:0`），将本地明文 TCP 客户端流量经 `Node.Dial` 通过 SPIFFE mTLS 转发至远端 Mesh 服务。
- **半关闭透传与优雅排空**：端到端透传 `CloseWrite`（TCP FIN ↔ TLS `close_notify`），并在 `Tunnel.Close()` 或 `Node.Close()` 时按 `DrainTimeout` 有界排空连接。

## 运行方式

```sh
export GOPROXY=direct
GOWORK=off go run ./examples/tcp-bridge
```

预期输出：

```text
local(127.0.0.1:...) -> mesh(127.0.0.1:...) -> backend(127.0.0.1:...) => legacy-tcp-ok:SELECT 1
```
