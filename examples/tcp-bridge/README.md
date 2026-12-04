# Local TCP Bridge (`tcp-bridge`)

[English](README.md) · [中文](README.zh.md)

Demonstrates bridging a plain TCP service (such as a legacy or non-Go daemon)
onto FastMesh without modifying the backend or client, using `Node.ForwardInbound`
and `Node.ForwardOutbound`.

## What it demonstrates

- **Inbound bridge (`Node.ForwardInbound`)**: Accepts SPIFFE mTLS connections
  through `Node.Listen` (enforcing L4 authorization and endpoint lease
  management) and forwards traffic bidirectionally to a local plain-TCP daemon.
- **Outbound bridge (`Node.ForwardOutbound`)**: Listens on a local loopback
  address (`127.0.0.1:0`) and forwards plain-TCP client traffic over SPIFFE mTLS
  via `Node.Dial`.
- **Half-close & graceful draining**: Propagates `CloseWrite` (TCP FIN ↔ TLS
  `close_notify`) end to end and drains active connections cleanly on `Close`.

## Run

```sh
export GOPROXY=direct
GOWORK=off go run ./examples/tcp-bridge
```

Expected output:

```text
local(127.0.0.1:...) -> mesh(127.0.0.1:...) -> backend(127.0.0.1:...) => legacy-tcp-ok:SELECT 1
```
