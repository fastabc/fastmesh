//go:build smoke

package smoke

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSmokeQuickstart(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "quickstart", ".")
	output := runCmd(t, dir, env, 30*time.Second, binary)
	for _, want := range []string{
		"GET /pay/order-1 -> 200 paid:/pay/order-1",
		"GET /admin -> 403",
		"ExplainAccess(/pay/order-1): allowed=true",
		"ExplainAccess(/admin): allowed=false",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("quickstart output missing %q:\n%s", want, output)
		}
	}
}

func TestSmokeAppConfig(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "app-config", ".")
	controlAddr, serviceAddr, app1Addr, app2Addr := freeAddr(t), freeAddr(t), freeAddr(t), freeAddr(t)
	provisionBundles(t, dir, env, binary, "-dir", []string{"controller", "config-server", "app-1", "app-2"})

	ctrlArgs := []string{"-controller", controlAddr, "-role", "controller", "-dir", filepath.Join(dir, "controller")}
	srvArgs := []string{"-controller", controlAddr, "-role", "config-server", "-dir", filepath.Join(dir, "config-server"),
		"-config-listen", serviceAddr, "-advertise", serviceAddr}

	ctrlProc := startProcess(t, dir, env, "controller", binary, ctrlArgs, "controller-ready")
	deliverRegistrationToken(t, dir, []string{"config-server", "app-1", "app-2"})
	srvProc := startProcess(t, dir, env, "config-server", binary, srvArgs, "config-server-ready")

	for _, app := range []struct{ name, addr string }{{"app-1", app1Addr}, {"app-2", app2Addr}} {
		startProcess(t, dir, env, app.name, binary, []string{
			"-controller", controlAddr, "-role", "app", "-name", app.name,
			"-dir", filepath.Join(dir, app.name), "-http", app.addr, "-poll", "200ms",
		}, "app-listening")
	}

	httpClient := &http.Client{Timeout: time.Second}
	revision := func(addr string) (int64, bool) {
		resp, err := httpClient.Get("http://" + addr + "/config")
		if err != nil {
			return 0, false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, false
		}
		var payload struct {
			Revision int64 `json:"revision"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			return 0, false
		}
		return payload.Revision, true
	}
	bothAt := func(want int64) bool {
		r1, ok1 := revision(app1Addr)
		r2, ok2 := revision(app2Addr)
		return ok1 && ok2 && r1 == want && r2 == want
	}

	waitUntil(t, 20*time.Second, "apps at revision 1", func() bool { return bothAt(1) })
	if _, err := os.Stat(filepath.Join(dir, "controller", "state")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("controller unexpectedly created state dir: %v", err)
	}
	for _, role := range []string{"config-server", "app-1", "app-2"} {
		info, err := os.Stat(filepath.Join(dir, role, "state"))
		if err != nil || !info.IsDir() {
			t.Fatalf("role %s missing state dir: %v", role, err)
		}
	}

	cfgPath := filepath.Join(dir, "config-server", "app.json")
	nextPath := cfgPath + ".next"
	if err := os.WriteFile(nextPath, []byte(`{"revision":2,"greeting":"updated","checkout_enabled":false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(nextPath, cfgPath); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 20*time.Second, "apps at revision 2", func() bool { return bothAt(2) })

	if err := os.WriteFile(cfgPath, []byte("{invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(800 * time.Millisecond)
	if !bothAt(2) {
		t.Fatal("invalid config overwrote last-good revision 2")
	}

	srvProc.stop()
	ctrlProc.stop()
	if !bothAt(2) {
		t.Fatal("stopped controller/config-server lost last-good revision 2")
	}

	if err := os.WriteFile(cfgPath, []byte(`{"revision":3,"greeting":"recovered","checkout_enabled":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	startProcess(t, dir, env, "controller-restarted", binary, ctrlArgs, "controller-ready")
	startProcess(t, dir, env, "config-server-restarted", binary, srvArgs, "config-server-ready")
	// Default per-endpoint circuit breaker cooldown is 30s; allow enough time
	// for half-open recovery if the 503 fault injection + server stop tripped it.
	waitUntil(t, 45*time.Second, "apps recovered to revision 3", func() bool { return bothAt(3) })
}

func TestSmokeMicroservices(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "microservices", ".")
	controlAddr := freeAddr(t)
	provisionBundles(t, dir, env, binary, "-state", []string{"controller", "backend", "gateway"})

	startProcess(t, dir, env, "controller", binary, []string{
		"-controller", controlAddr, "-role", "controller", "-state", filepath.Join(dir, "controller"),
	}, "controller-ready")
	deliverRegistrationToken(t, dir, []string{"backend", "gateway"})
	startProcess(t, dir, env, "backend", binary, []string{
		"-controller", controlAddr, "-role", "backend", "-state", filepath.Join(dir, "backend"),
		"-listen", "0.0.0.0:0", "-advertise", "127.0.0.1:0",
	}, "backend-ready")

	output := runCmd(t, dir, env, 20*time.Second, binary,
		"-controller", controlAddr, "-role", "gateway", "-state", filepath.Join(dir, "gateway"),
	)
	for _, want := range []string{"http: paid", "grpc-health: SERVING", "grpc-watch: PermissionDenied"} {
		if !strings.Contains(output, want) {
			t.Fatalf("microservices gateway output missing %q:\n%s", want, output)
		}
	}

	deniedPaths := []string{
		"/pay/" + ".." + "/admin",
		"/pay/%2e%2e/admin",
		"/pay/%2E%2e/admin",
		"/pay//x",
		"/payment",
	}
	for _, deniedPath := range deniedPaths {
		out, err := runCmdAllowFailure(dir, env, 20*time.Second, binary,
			"-controller", controlAddr, "-role", "gateway", "-state", filepath.Join(dir, "gateway"),
			"-mode", "http", "-path", deniedPath,
		)
		if err == nil || !strings.Contains(out, "payments status: 403") {
			t.Fatalf("path %q expected 403 failure, got err=%v out=%s", deniedPath, err, out)
		}
	}
}

func TestSmokeManagedEnrollment(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "managed-enrollment", ".")
	output := runCmd(t, dir, env, 30*time.Second, binary)
	for _, marker := range []string{
		"controller-ready",
		"joined workload=spiffe://example.test/workload/worker",
		"reloaded-offline workload=spiffe://example.test/workload/worker",
		"connected reply=ping",
		"renewed workload=spiffe://example.test/workload/worker",
		"revoked-disconnected",
	} {
		if !strings.Contains(output, marker) {
			t.Fatalf("managed-enrollment output missing %q:\n%s", marker, output)
		}
	}
}

func TestSmokeObservability(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "observability", "./cmd/demo")
	output := runCmd(t, dir, env, 30*time.Second, binary)

	type timing struct {
		Count uint64 `json:"count"`
	}
	type record struct {
		Msg           string `json:"msg"`
		AllowedStatus int    `json:"allowed_status"`
		DeniedStatus  int    `json:"denied_status"`
		OrdersNode    struct {
			PlanApplied uint64 `json:"plan_applied"`
		} `json:"orders_node"`
		PaymentsNode struct {
			Denied struct {
				Inbound uint64 `json:"inbound"`
			} `json:"denied"`
		} `json:"payments_node"`
		Controller struct {
			Streams int64  `json:"streams"`
			ACK     uint64 `json:"ack"`
			Compile timing `json:"compile"`
			Sign    timing `json:"sign"`
		} `json:"controller"`
		Service struct {
			State               string `json:"state"`
			SelectableEndpoints int    `json:"selectable_endpoints"`
		} `json:"service"`
	}

	var live, closed *record
	dec := json.NewDecoder(strings.NewReader(output))
	for {
		var rec record
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode observability JSON: %v\n%s", err, output)
		}
		switch rec.Msg {
		case "live fastmesh observations":
			r := rec
			live = &r
		case "cluster closed":
			r := rec
			closed = &r
		}
	}
	if live == nil || closed == nil {
		t.Fatalf("missing expected log records:\n%s", output)
	}
	if live.AllowedStatus != 200 || live.DeniedStatus != 403 {
		t.Fatalf("unexpected statuses: %+v", live)
	}
	if live.Service.State != "selectable" || live.Service.SelectableEndpoints != 1 {
		t.Fatalf("unexpected Inspect service state: %+v", live.Service)
	}
	if live.OrdersNode.PlanApplied < 1 || live.PaymentsNode.Denied.Inbound < 1 {
		t.Fatalf("missing node observer counts: orders=%+v payments=%+v", live.OrdersNode, live.PaymentsNode)
	}
	if live.Controller.Compile.Count < 1 || live.Controller.Sign.Count < 1 || live.Controller.ACK < 1 {
		t.Fatalf("missing controller observer counts: %+v", live.Controller)
	}
	if closed.Controller.Streams != 0 {
		t.Fatalf("expected 0 open streams after close, got %d", closed.Controller.Streams)
	}
}

func TestSmokeTCPBridge(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "tcp-bridge", ".")
	output := runCmd(t, dir, env, 30*time.Second, binary)
	if !strings.Contains(output, "legacy-tcp-ok:SELECT 1") {
		t.Fatalf("tcp-bridge output missing expected reply:\n%s", output)
	}
}

func TestSmokeExtensions(t *testing.T) {
	root := repoRoot(t)
	env := goEnv(t, root)
	dir, binary := buildIsolatedExample(t, root, env, "extensions", ".")
	output := runCmd(t, dir, env, 30*time.Second, binary)
	for _, want := range []string{
		"control-extension: canary_enabled=true caller=spiffe://example.test/workload/gateway",
		"watch-service: discovered=2",
		"header-route: status=200 lane=canary caller=/workload/gateway",
		"dial-instance: instance=",
		"underlay-transport: listens=2 dials=2",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("extensions output missing %q:\n%s", want, output)
		}
	}
}
