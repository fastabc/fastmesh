package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
)

type blockingIdentitySource struct {
	entered chan struct{}
}

func (s *blockingIdentitySource) GetSVID(ctx context.Context) (spiffe.SVID, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return spiffe.SVID{}, ctx.Err()
}

func TestNodeCloseCancelsBlockedGetSVID(t *testing.T) {
	t.Parallel()

	src := &blockingIdentitySource{entered: make(chan struct{}, 1)}
	n, err := New(Config{
		Identity:             src,
		ControllerAddrs:      []string{"127.0.0.1:9000"},
		AllowedControllerIDs: []string{"spiffe://example.test/controller"},
		Tenant:               "default",
		StateDir:             t.TempDir(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := n.x509Source.GetX509SVID()
		errCh <- err
	}()

	select {
	case <-src.entered:
	case <-time.After(time.Second):
		t.Fatal("GetSVID did not start")
	}

	if err := n.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("GetX509SVID err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Node.Close did not cancel blocked GetSVID")
	}
}

func TestWithControllerValidationAndUnifiedOption(t *testing.T) {
	t.Parallel()

	var cfg Config
	if err := WithController("", "spiffe://example.test/controller")(&cfg); err == nil {
		t.Fatal("expected error for empty controller address")
	}
	if err := WithController("127.0.0.1:9000", "127.0.0.1:9001")(&cfg); err == nil {
		t.Fatal("expected error when non-SPIFFE ID is passed as allowedControllerID")
	}

	obs := &countingObserver{}
	identity, _, _ := lifecycleIdentities(t)
	n, err := New(Config{Identity: identity, Tenant: "default"},
		WithController("127.0.0.1:9000", "spiffe://example.test/ctrl-1"),
		WithController("127.0.0.1:9001", "spiffe://example.test/ctrl-2"),
		WithStateDir(t.TempDir()),
		WithObserver(obs),
	)
	if err != nil {
		t.Fatalf("New with unified Options: %v", err)
	}
	defer n.Close()

	if len(n.cfg.ControllerAddrs) != 2 || len(n.cfg.AllowedControllerIDs) != 2 {
		t.Fatalf("controllers = %v / %v, want 2 each", n.cfg.ControllerAddrs, n.cfg.AllowedControllerIDs)
	}
	if n.runtime.Observer() != obs {
		t.Fatal("WithObserver did not attach observer to runtime")
	}
}

func TestHTTPClientAllocatesTransportOnDemand(t *testing.T) {
	t.Parallel()

	identity, _, _ := lifecycleIdentities(t)
	n, err := New(Config{
		Identity:             identity,
		ControllerAddrs:      []string{"127.0.0.1:9000"},
		AllowedControllerIDs: []string{"spiffe://example.test/controller"},
		Tenant:               "default",
		StateDir:             t.TempDir(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer n.Close()

	ref := ServiceRef{Service: "payments", Port: "api"}

	h1Client := n.HTTPClient(ref, WithHTTPVersion(HTTP1))
	h1Tr := h1Client.Transport.(*autoTransport)
	if h1Tr.h1 == nil || h1Tr.h2 != nil {
		t.Fatalf("HTTP1 transport = (h1=%v, h2=%v), want h1 non-nil and h2 nil", h1Tr.h1 != nil, h1Tr.h2 != nil)
	}
	h1Client.CloseIdleConnections()

	h2Client := n.HTTPClient(ref, WithHTTPVersion(HTTP2))
	h2Tr := h2Client.Transport.(*autoTransport)
	if h2Tr.h1 != nil || h2Tr.h2 == nil {
		t.Fatalf("HTTP2 transport = (h1=%v, h2=%v), want h1 nil and h2 non-nil", h2Tr.h1 != nil, h2Tr.h2 != nil)
	}
	h2Client.CloseIdleConnections()

	autoClient := n.HTTPClient(ref)
	autoTr := autoClient.Transport.(*autoTransport)
	if autoTr.h1 == nil || autoTr.h2 == nil {
		t.Fatalf("HTTPAuto transport = (h1=%v, h2=%v), want both non-nil", autoTr.h1 != nil, autoTr.h2 != nil)
	}
	autoClient.CloseIdleConnections()
}

func TestNewReadsJoinTokenFile(t *testing.T) {
	t.Parallel()

	identity, _, _ := lifecycleIdentities(t)
	tokenPath := filepath.Join(t.TempDir(), "join.token")
	if err := os.WriteFile(tokenPath, []byte("  secret-token-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	n, err := New(Config{Identity: identity, Tenant: "default"},
		WithController("127.0.0.1:9000", "spiffe://example.test/controller"),
		WithStateDir(t.TempDir()),
		WithJoinTokenFile(tokenPath),
		WithTrustDomain("custom.example.test"),
	)
	if err != nil {
		t.Fatalf("New with JoinTokenFile: %v", err)
	}
	defer n.Close()
	if n.cfg.JoinToken != "secret-token-value" {
		t.Fatalf("JoinToken = %q, want %q", n.cfg.JoinToken, "secret-token-value")
	}
	if n.cfg.TrustDomain != "custom.example.test" {
		t.Fatalf("TrustDomain = %q, want %q", n.cfg.TrustDomain, "custom.example.test")
	}

	// Missing token file is tolerated so restarts after deleting one-time token files still succeed.
	n2, err := New(Config{
		Identity:             identity,
		ControllerAddrs:      []string{"127.0.0.1:9000"},
		AllowedControllerIDs: []string{"spiffe://example.test/controller"},
		Tenant:               "default",
		StateDir:             t.TempDir(),
		JoinTokenFile:        filepath.Join(t.TempDir(), "does-not-exist.token"),
	})
	if err != nil {
		t.Fatalf("New with missing JoinTokenFile: %v", err)
	}
	defer n2.Close()
	if n2.cfg.JoinToken != "" {
		t.Fatalf("JoinToken = %q, want empty", n2.cfg.JoinToken)
	}
}
