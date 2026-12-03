# Observer Adapters

[English](README.md) · [中文](README.zh.md)

This example uses fixed-size atomic counters and no extra dependencies. Node and
Controller adapters implement the public `node.Observer` and `controller.Observer`
contracts. Callbacks perform no I/O and retain no node IDs, endpoint addresses or
error strings.

Run the live demonstration (driven by `devmesh.Start` with real mTLS HTTP traffic,
including an allowed request and a 403 path denial):

```sh
GOWORK=off go run ./examples/observability/cmd/demo
```

Copy the adapters into your host, attach them at construction (`node.WithObserver`
and `controller.Config.Observer`), and report their snapshots together with
`Node.Status` / `observability.Inspect` from a host-owned goroutine. The sample is
not a stable public metrics API or an OTLP/Prometheus exporter. See
[integration and diagnosis](../../docs/cookbook/en/integration.md) for event meanings,
request-layer diagnostics and lifecycle ownership.
