package dataplane

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestRuntimeHTTPPrefixRejectsTraversal(t *testing.T) {
	client, server, _ := lifecycleIdentities(t)
	clientID := spiffeid.RequireFromString(client.svid.ID.String())
	serverID := spiffeid.RequireFromString(server.svid.ID.String())
	_, p := runtimePlans(clientID, serverID)
	p.Inbound[0].RequiresL7 = true
	p.Inbound[0].Port.Protocol = "http"
	p.Inbound[0].Allow[0].L7 = &model.HTTPMatch{Method: "GET", PathPrefix: "/public/"}
	r := New(testX509Source(server), time.Second)
	installPlan(t, r, p)
	root := t.TempDir()
	for name, body := range map[string]string{"public/ok.txt": "public", "admin/secret.txt": "SECRET"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	lis, err := r.Listen(context.Background(), ref, "127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: r.HTTPHandler(ref, http.FileServer(http.Dir(root))), ConnContext: PeerContext}
	go func() { _ = httpServer.Serve(lis) }()
	defer httpServer.Close()
	tlsConfig, err := spiffe.ClientTLSConfig(context.Background(), client, []string{serverID.String()}, "test")
	if err != nil {
		t.Fatal(err)
	}
	for path, code := range map[string]int{
		"/public/ok.txt": http.StatusOK, "/admin/secret.txt": http.StatusForbidden,
		"/public/../admin/secret.txt":     http.StatusForbidden,
		"/public/%2e%2e/admin/secret.txt": http.StatusForbidden,
		"/public/%2E%2e/admin/secret.txt": http.StatusForbidden,
		"/public//ok.txt":                 http.StatusForbidden, "/public%2Fok.txt": http.StatusForbidden,
	} {
		t.Run(path, func(t *testing.T) {
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", lis.Addr().String(), tlsConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: mesh\r\nConnection: close\r\n\r\n", path); err != nil {
				t.Fatal(err)
			}
			response, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != code || strings.Contains(string(body), "SECRET") {
				t.Fatalf("status=%d want=%d body=%q", response.StatusCode, code, body)
			}
		})
	}
}

func TestPlanConnectionsFollowOwnersRatherThanEndpointTopology(t *testing.T) {
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientID, serverID := spiffeid.RequireFromString(clientIdentity.svid.ID.String()), spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	cp, sp := runtimePlans(clientID, serverID)
	server, client := New(testX509Source(serverIdentity), time.Second), New(testX509Source(clientIdentity), time.Second)
	ctx := context.Background()
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(ctx, 50*time.Millisecond)
		defer stop()
		_ = client.Shutdown(ctx)
		_ = server.Shutdown(ctx)
	})
	installPlan(t, server, sp)
	ref := model.ServiceRef{Service: "payments", Port: "api"}
	lis, err := server.Listen(ctx, ref, "127.0.0.1:0", false)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
		}
	}()
	e := model.Endpoint{Tenant: "default", Service: ref.Service, Port: ref.Port, InstanceID: "one", Owner: serverID, Address: netip.MustParseAddrPort(lis.Addr().String()), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	cp.Outbound = []model.OutboundService{{Service: ref.Service, Port: sp.Inbound[0].Port, Owners: []spiffeid.ID{serverID}, Endpoints: []model.Endpoint{e}}}
	installPlan(t, client, cp)
	c, err := client.Dial(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	echo := func() {
		t.Helper()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		if _, err := c.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := io.ReadFull(c, b[:]); err != nil || b[0] != 'x' {
			t.Fatalf("echo=%q err=%v", b, err)
		}
	}
	for _, change := range []string{"generation", "terminating", "expired", "deleted"} {
		t.Run(change, func(t *testing.T) {
			switch change {
			case "generation":
				cp.Outbound[0].Endpoints[0].Generation++
			case "terminating":
				cp.Outbound[0].Endpoints[0].Ready, cp.Outbound[0].Endpoints[0].Terminating = false, true
			case "expired":
				cp.Outbound[0].Endpoints[0].LeaseExpiresAt = time.Now().Add(-time.Second)
			case "deleted":
				cp.Outbound[0].Endpoints = nil
			}
			installPlan(t, client, cp)
			echo()
			if change == "terminating" {
				conn, err := client.Dial(ctx, ref)
				if err != nil {
					t.Fatalf("all-terminating serving fallback: %v", err)
				}
				_ = conn.Close()
			} else if change != "generation" {
				if conn, err := client.Dial(ctx, ref); !errors.Is(err, model.ErrDenied) {
					if conn != nil {
						_ = conn.Close()
					}
					t.Fatalf("new connection selected %s: %v", change, err)
				}
			}
		})
	}
	// Bind revocation changes Owners even when topology was already empty.
	cp.Outbound[0].Owners = nil
	start := time.Now()
	observer := &blockingRevocationObserver{entered: make(chan struct{}, 1), release: make(chan struct{})}
	client.SetObserver(observer)
	// Publish a revoked owner set, then reconcile with notification blocked.
	revoked := *client.CurrentPlan()
	revoked.Outbound = append([]model.OutboundService(nil), revoked.Outbound...)
	revoked.Outbound[0].Owners = nil
	client.plan.Store(&revoked, &revoked)
	done := make(chan error, 1)
	go func() { done <- client.Reconcile() }()
	<-observer.entered
	defer func() {
		close(observer.release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	_ = c.SetReadDeadline(start.Add(time.Second))
	var b [1]byte
	if _, err := c.Read(b[:]); err == nil || time.Since(start) >= time.Second {
		t.Fatalf("Bind revocation did not promptly close connection: %v", err)
	}
}
