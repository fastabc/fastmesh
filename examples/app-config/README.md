# Standalone Configuration Service and Two Applications

[English](README.md) · [中文](README.zh.md)

This example integrates a standalone configuration service as an ordinary Go
application on FastMesh. The Controller distributes only signed discovery and
authorization plans; `config-server` serves configuration through its Node, and
`app-1` and `app-2` pull configuration directly through their own Nodes.
The configuration service does not embed the Controller, and all four processes
use isolated deployment directories so they can run on four separate hosts.

```text
controller ──signed discovery/authz plans──→ config-server, app-1, app-2
                                                  ↑              │
                                                  └───mTLS GET───┘
```

## 1. Build and Generate Four Independent Deployment Directories

Run from the repository root (see `go.mod` for the Go version):

```sh
GOWORK=off go build -o /tmp/app-config ./examples/app-config
/tmp/app-config -role setup -dir /tmp/config-demo
```

`/tmp/config-demo` must not exist yet. The output layout is:

```text
/tmp/config-demo/
├── controller/       # ca.pem, controller.pem, controller-key.pem
├── config-server/    # ca.pem, config-server.pem, config-server-key.pem, app.json
├── app-1/            # ca.pem, app-1.pem, app-1-key.pem
└── app-2/            # ca.pem, app-2.pem, app-2-key.pem
```

Each process reads only its own directory. Once running, the Controller creates
`controller-store.json` and `registration-token` inside its directory, and the three
Nodes each create an exclusive `state/` subdirectory. Directories can be moved
to arbitrary paths and do not require a shared parent directory.

## 2. Start the Control Plane and Deliver the Registration Token

Terminal A:

```sh
/tmp/app-config -role controller -dir /tmp/config-demo/controller
```

Wait for `controller-ready`, then deliver the token in another terminal:

```sh
cp /tmp/config-demo/controller/registration-token /tmp/config-demo/config-server/registration-token
cp /tmp/config-demo/controller/registration-token /tmp/config-demo/app-1/registration-token
cp /tmp/config-demo/controller/registration-token /tmp/config-demo/app-2/registration-token
```

The token file mode is `0600` and identity directories are `0700`. The
Controller generates a fresh token on each start; if an earlier token expires
before initial registration, redeliver it. Registered Nodes retain their `state/`
directory and do not normally need to re-register, though this demo still reads
the local token file at startup.

## 3. Start the Standalone Configuration Service and Applications

Terminal B:

```sh
/tmp/app-config -role config-server -dir /tmp/config-demo/config-server
```

Wait for `config-server-ready`, then run Terminal C and Terminal D:

```sh
/tmp/app-config -role app -name app-1 -dir /tmp/config-demo/app-1 -http 127.0.0.1:8081
/tmp/app-config -role app -name app-2 -dir /tmp/config-demo/app-2 -http 127.0.0.1:8082
```

Once the first configuration is received, the logs print `config-applied ... revision=1`:

```sh
curl -fsS http://127.0.0.1:8081/config
curl -fsS http://127.0.0.1:8082/config
curl -fsS http://127.0.0.1:8081/checkout
```

`/config` shows `revision`, `greeting`, `checkout_enabled`, and `last_success`;
`/` displays the current instance and configuration. `/checkout` initially
returns `200`. Each app connects to the control plane via `node.Open` and
listens on local HTTP, returning `503` until the first valid business
configuration arrives. Port `19191` on `config-server` speaks the mesh mTLS
protocol; applications reach it through `Node.HTTPClient`, not plain `curl`.
The Controller publishes the topology via declarative `controller.Apply`: only
`app-1` and `app-2` may issue `GET /config`, and only `config-server` may
publish the service.

## 4. Update Configuration and Verify

Edit only `config-server`'s own file by writing a temporary file in the same
directory and atomically renaming it:

```sh
cat > /tmp/config-demo/config-server/app.json.next <<'JSON'
{
  "revision": 2,
  "greeting": "hello from configuration v2",
  "checkout_enabled": false
}
JSON
mv /tmp/config-demo/config-server/app.json.next /tmp/config-demo/config-server/app.json

curl -fsS http://127.0.0.1:8081/config
curl -fsS http://127.0.0.1:8082/config
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8081/checkout
```

Apps poll every 2 seconds by default with a 3-second per-request timeout. Once
both apps report `revision=2`, `/checkout` returns `503`. To re-enable it,
publish `revision=3` rather than reusing an earlier revision. All fields are
required; unknown fields, an empty `greeting`, a non-positive `revision`, or
payloads over 64 KiB are rejected.

The JSON payload's `ETag` is used for comparison and conditional `304` requests.
Business configuration travels over authenticated mTLS connections without a
separate digital signature; FastMesh signs discovery and authorization plans,
while business configuration semantics and rollout workflows remain owned by the
application.

## 5. Multi-Host Deployment

For example, with the Controller on `10.0.0.10`, `config-server` on
`10.0.0.20`, and the two apps on two additional hosts: copy each role's own
directory to `/var/lib/config-demo` on its target host (only that role's files),
build the binary for the target OS/architecture, deliver the registration token over a
trusted channel, and run:

```sh
# Controller host: 19190 must be bindable locally and reachable by all Nodes
./app-config -role controller -dir /var/lib/config-demo -controller 10.0.0.10:19190

# Configuration service host
./app-config -role config-server -dir /var/lib/config-demo \
  -controller 10.0.0.10:19190 \
  -config-listen 0.0.0.0:19191 -advertise 10.0.0.20:19191

# Two application hosts, each using its own directory and identity
./app-config -role app -name app-1 -dir /var/lib/config-demo \
  -controller 10.0.0.10:19190 -http 127.0.0.1:8081
./app-config -role app -name app-2 -dir /var/lib/config-demo \
  -controller 10.0.0.10:19190 -http 127.0.0.1:8082
```

Allow TCP `19190` from all Nodes to the Controller and TCP `19191` from the apps
to `config-server`. Run `curl` on each application host. Configuration updates
happen solely on the `config-server` host with no shared filesystem. This
example runs a single instance per role and does not demonstrate config-source
or Controller HA.

## 6. Failure Behavior and Verification

- If `config-server` stops or serves invalid JSON, apps keep their last valid
  in-memory configuration and resume syncing when `config-server` recovers
  (retries may be delayed by circuit-breaker cooldown).
- If the Controller stops, existing unexpired plans continue allowing direct
  connections; once endpoint leases or authorization plans expire, new requests
  fail. Retaining business configuration in memory does not extend mesh
  authorization.
- Each request reads a single immutable configuration snapshot; the two apps
  update independently, may skip intermediate revisions, and do not provide
  synchronized cutover or rollout acknowledgements.
- Monotonic revision checks cover only revisions seen by the current process.
  Business configuration is not persisted to disk, so restarting an app requires
  fetching again and returns `503` until the first valid config arrives.
- This example sets no TTL on the last-good business configuration and does not
  carry secrets or security policy; expiration, persistence, and approval are
  defined by the application.

Stop processes with `Ctrl-C`. The code is split into lifecycle and authorization
(`main.go`), business validation and application (`config.go`), and demo
identity provisioning (`identity.go`). Demo credentials are valid for 24 hours
and do not retain the CA private key; production deployments can substitute a
Workload API identity source.

```sh
GOWORK=off go test -race ./examples/app-config
GOWORK=off go vet ./examples/app-config
GOWORK=off go test -tags=smoke -v ./test/smoke
```

The smoke suite relocates the setup directories before launching all four
processes, verifying isolated directories, live updates, invalid-input
retention, and outage/recovery of both the configuration source and the
control plane.
