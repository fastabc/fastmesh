# Testing

[English](testing.md) · [中文](../zh/testing.md)

Run from the repository root with the toolchain in [go.mod](../../../go.mod).

```sh
export GOPROXY=direct
GOWORK=off go test -count=1 -timeout=180s ./...
GOWORK=off go test -race -count=1 -timeout=180s ./...
GOWORK=off go vet ./...
GOWORK=off go test -tags=smoke -v ./test/smoke
```

Package tests cover recipient/signature checks, revision fences, apply journal
recovery, endpoint generation/expiry, authorization, draining, circuit-aware
drain fallback, transient listener accept backoff, managed enrollment key
rotation and bundle continuity, Controller failover, bounded transaction
batching, cache concurrency and storage durability. Tests exercise the single
current protocol rather than snapshots of past names or package layouts.
The Go smoke suite (`test/smoke`, tagged `smoke`) builds isolated consumer
modules for all five scenarios (`quickstart`, `app-config`, `microservices`
HTTP/gRPC, `managed-enrollment`, and `observability`), asserts zero etcd
transitive dependencies in each module, and runs end-to-end authorization,
renewal/revocation, and recovery checks.

## Performance benchmarks

Key hot-path benchmarks verify scalability invariants:

```sh
GOWORK=off go test -bench=BenchmarkIndexLeaseRenewal10kEndpoints -benchmem -run='^$' ./internal/controller/index
GOWORK=off go test -bench=BenchmarkResourceSameSecond -benchmem -run='^$' ./internal/controller/plancache
GOWORK=off go test -bench=BenchmarkAdmit512Endpoints -benchmem -run='^$' ./internal/node/dataplane
```

## Real etcd

Use a dedicated disposable etcd, never production data:

```sh
FASTMESH_ETCD_ENDPOINTS=http://127.0.0.1:2379 GOWORK=off \
  go test -race -count=1 -timeout=180s ./store/etcd ./controller ./internal/controller/onboarding
```

Without the environment variable, backend integration tests skip. Release
validation must run them with no skips. CI retains JSON results and requires
the large-transaction conformance, backpressured revision-watch, batched fenced
bulk delete, registration atomicity and server lease expiry scenarios to
execute. Production dependency tests (`test/release`) also reject etcd imports from
`node`/`controller`, enforce `model` zero intra-repo imports, guard the exact
16-package exported public surface (`TestPublicPackageSurface`), and validate
documentation links, README parity, and stale-term rules.

## Fuzz and generated code

The scheduled fuzz workflow exercises plan decoding, unknown permissions,
executable plan filtering, principals, HTTP prefixes and raw-body signature
verification. For a local boundary check:

```sh
GOWORK=off go test ./internal/protocol/planwire -run '^$' -fuzz '^FuzzDecodePlan$' -fuzztime=10s
```

Generation instructions are in [API](../../../api/README.md). CI regenerates
protobufs and rejects unexpected generated changes. CI also runs `govulncheck`
and records unreachable-function analysis; exported SDK functions can have
external callers.
