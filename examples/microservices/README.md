# Multi-Protocol Microservices (HTTP + gRPC)

[English](README.md) · [中文](README.zh.md)

This example runs three independent processes with separate deployment
directories to demonstrate governing both HTTP and gRPC services in one
topology:

- **controller**: persists state with `store/file` and uses `controller.Apply`
  to declare two ports on the `payments` service:
  - `http` (`ProtocolHTTP`): allows only `gateway` to issue segment-aware prefix
    requests under `GET /pay` (rejecting traversal or unauthorized paths such as
    `/pay/../admin` and `/payment`).
  - `grpc` (`ProtocolGRPC`): allows only `gateway` to call the unary method
    `/grpc.health.v1.Health/Check`, while rejecting the streaming method
    `/grpc.health.v1.Health/Watch`.
- **backend**: joins the mesh via `node.Open`, binds both ports on the same Node
  using `Node.ServeHTTP` and `Node.ServeGRPC`, and registers independent
  endpoint leases.
- **gateway**: joins via `node.Open`, waits for readiness with
  `Node.WaitService`, and sends requests using
  `Node.HTTPClient(..., node.WithHTTPVersion(node.HTTP1))` and
  `Node.GRPCDialOptions`.

## 1. Build and Generate Three Independent Deployment Directories

```sh
GOWORK=off go build -o /tmp/fastmesh-microservices ./examples/microservices
/tmp/fastmesh-microservices -role setup -state /tmp/microservices-demo
```

## 2. Start the Controller and Deliver the Token

Terminal A:

```sh
/tmp/fastmesh-microservices -role controller -state /tmp/microservices-demo/controller
```

After `controller-ready`, deliver the registration token:

```sh
cp /tmp/microservices-demo/controller/registration-token /tmp/microservices-demo/backend/registration-token
cp /tmp/microservices-demo/controller/registration-token /tmp/microservices-demo/gateway/registration-token
```

## 3. Start `backend` and Call It from `gateway`

Terminal B:

```sh
/tmp/fastmesh-microservices -role backend -state /tmp/microservices-demo/backend \
  -listen 0.0.0.0:0 -advertise 127.0.0.1:0
```

After `backend-ready`, run in Terminal C:

```sh
# Verify HTTP GET /pay/order-1 (200) and gRPC Health.Check (SERVING) / Watch (PermissionDenied)
/tmp/fastmesh-microservices -role gateway -state /tmp/microservices-demo/gateway

# Verify unauthorized prefix and path traversal are both denied (403)
/tmp/fastmesh-microservices -role gateway -state /tmp/microservices-demo/gateway -mode http -path /payment
/tmp/fastmesh-microservices -role gateway -state /tmp/microservices-demo/gateway -mode http -path /pay/../admin
```
