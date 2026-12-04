# Quickstart (Single-Process Zero-Config)

[English](README.md) · [中文](README.zh.md)

This example uses `devmesh.Start` to launch an in-memory FastMesh cluster inside
a single process (automatically issuing an ephemeral SPIFFE CA and starting a
Controller and Nodes) so you can experience FastMesh's core capabilities in
under 30 seconds:

- Declaratively publish a `PrincipalGroup` (`checkout`) and an L7 path-prefix
  authorization rule (allowing only `GET /pay` prefixes) via `controller.Apply`.
- Establish direct SPIFFE mTLS HTTP communication with `node.ServeHTTP` and
  `node.HTTPClient`.
- Verify that an authorized request (`GET /pay/order-1`) returns `200`, while an
  unauthorized path (`GET /admin`) returns `403`.
- Diagnose allow/deny reasons and healthy endpoint counts on the control plane
  using `Controller.ExplainAccess`.

## Run

From the repository root:

```sh
GOWORK=off go run ./examples/quickstart
```

Expected output:

```text
GET /pay/order-1 -> 200 paid:/pay/order-1
GET /admin -> 403
ExplainAccess(/pay/order-1): allowed=true reason=allowed healthy_endpoints=1
ExplainAccess(/admin): allowed=false reason=l7_mismatch healthy_endpoints=1
```

## Next Steps

- Production-style multi-process hot configuration distribution and offline resilience: [app-config](../app-config/README.md)
- Multi-protocol HTTP + gRPC multi-process microservices: [microservices](../microservices/README.md)
- Zero-preinstalled-certificate managed enrollment, renewal, and live revocation: [managed-enrollment](../managed-enrollment/README.md)
- Zero-dependency Observer metrics collection: [observability](../observability/README.md)
