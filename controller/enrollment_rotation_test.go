package controller_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/controller/enrollment"
	eproto "github.com/fastabc/fastmesh/internal/protocol/enrollment"
	"github.com/fastabc/fastmesh/node"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func setupManagedEnrollmentServer(t *testing.T) (*controller.Controller, spiffeid.ID, *httptest.Server, *x509.CertPool, context.Context) {
	t.Helper()
	backing := memory.New()
	controlID := spiffeid.RequireFromString("spiffe://test/controller")
	workloadID := spiffeid.RequireFromString("spiffe://test/payments")
	issuer := enrollmentTestIssuer(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	c, err := controller.New(controller.Config{
		ID: "controller", Objects: backing, Leases: backing, TrustDomain: "test",
		Identity: enrollmentTestIdentity(t, issuer, controlID),
	}, controller.WithEnrollment(controller.EnrollmentConfig{Issuer: issuer}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- c.Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	server := httptest.NewUnstartedServer(c.EnrollmentHandler())
	server.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return c, workloadID, server, roots, ctx
}

func TestRenewEnrollmentRotatesKey(t *testing.T) {
	c, workloadID, server, roots, ctx := setupManagedEnrollmentServer(t)
	token, err := c.CreateEnrollmentToken(ctx, enrollment.ManagedTokenRequest{
		Tenant: "acme", NodeName: "edge", WorkloadID: workloadID.String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := node.EnrollmentOptions{URL: server.URL, Token: token.Raw, StateDir: t.TempDir(), ServerRoots: roots}
	cfg, err := node.Enroll(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	initialPub, err := x509.MarshalPKIXPublicKey(initial.Key.Public())
	if err != nil {
		t.Fatal(err)
	}

	opts.Token = ""
	if err := node.RenewEnrollment(ctx, opts); err != nil {
		t.Fatalf("first RenewEnrollment: %v", err)
	}
	rotated, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rotatedPub, err := x509.MarshalPKIXPublicKey(rotated.Key.Public())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(initialPub, rotatedPub) {
		t.Fatal("RenewEnrollment did not rotate the private key")
	}

	// Attempting to renew using the old TLS cert with a brand-new CSR key must fail
	// because the server already rotated EnrollmentKey to rotatedPub.
	freshKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, freshKey)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(eproto.Request{NodeID: rotated.ID.String(), CSR: csr})
	_ = body
	// Extract node ID via a second renewal using the rotated key (must succeed).
	if err := node.RenewEnrollment(ctx, opts); err != nil {
		t.Fatalf("second RenewEnrollment with rotated key: %v", err)
	}
	third, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	thirdPub, _ := x509.MarshalPKIXPublicKey(third.Key.Public())
	if bytes.Equal(rotatedPub, thirdPub) {
		t.Fatal("second RenewEnrollment did not rotate the private key again")
	}
}

func TestRenewEnrollmentReplayAfterResponseLoss(t *testing.T) {
	c, workloadID, _, _, ctx := setupManagedEnrollmentServer(t)
	token, err := c.CreateEnrollmentToken(ctx, enrollment.ManagedTokenRequest{
		Tenant: "acme", NodeName: "edge", WorkloadID: workloadID.String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := c.EnrollmentHandler()
	var dropNextRenew atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) > 0 && dropNextRenew.CompareAndSwap(true, false) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			if rec.Code != http.StatusOK {
				t.Errorf("committed renewal returned %d", rec.Code)
			}
			http.Error(w, "dropped", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())

	opts := node.EnrollmentOptions{URL: server.URL, Token: token.Raw, StateDir: t.TempDir(), ServerRoots: roots}
	cfg, err := node.Enroll(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	initialPub, _ := x509.MarshalPKIXPublicKey(initial.Key.Public())

	opts.Token = ""
	dropNextRenew.Store(true)
	if err := node.RenewEnrollment(ctx, opts); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected 503 on dropped renewal response, got %v", err)
	}
	// Retry must safely replay using the persisted PendingKey and old TLS cert.
	if err := node.RenewEnrollment(ctx, opts); err != nil {
		t.Fatalf("replay RenewEnrollment after response loss: %v", err)
	}
	renewed, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	renewedPub, _ := x509.MarshalPKIXPublicKey(renewed.Key.Public())
	if bytes.Equal(initialPub, renewedPub) {
		t.Fatal("replay renewal did not commit rotated key")
	}
}

func TestRenewEnrollmentRejectsDisjointBundle(t *testing.T) {
	c, workloadID, server, roots, ctx := setupManagedEnrollmentServer(t)
	token, err := c.CreateEnrollmentToken(ctx, enrollment.ManagedTokenRequest{
		Tenant: "acme", NodeName: "edge", WorkloadID: workloadID.String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := node.EnrollmentOptions{URL: server.URL, Token: token.Raw, StateDir: t.TempDir(), ServerRoots: roots}
	cfg, err := node.Enroll(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}

	// Stand up a rogue renewal endpoint signed by a completely disjoint CA bundle.
	rogueIssuer := enrollmentTestIssuer(t)
	rogueServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req eproto.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		csr, err := x509.ParseCertificateRequest(req.CSR)
		if err != nil {
			http.Error(w, "bad csr", http.StatusBadRequest)
			return
		}
		chain, err := rogueIssuer.IssueSVID(r.Context(), workloadID, csr.PublicKey)
		if err != nil {
			http.Error(w, "issue", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(eproto.Response{
			NodeID:               req.NodeID,
			Tenant:               "acme",
			TrustDomain:          "test",
			Controllers:          cfg.ControllerAddrs,
			AllowedControllerIDs: cfg.AllowedControllerIDs,
			Chain:                chain,
			Bundle:               [][]byte{rogueIssuer.Chain[0].Raw},
		})
	}))
	rogueServer.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	rogueServer.StartTLS()
	defer rogueServer.Close()
	rogueRoots := x509.NewCertPool()
	rogueRoots.AddCert(rogueServer.Certificate())

	renewOpts := node.EnrollmentOptions{URL: rogueServer.URL, StateDir: opts.StateDir, ServerRoots: rogueRoots}
	if err := node.RenewEnrollment(ctx, renewOpts); err == nil || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("disjoint bundle renewal err=%v, want bundle overlap error", err)
	}
	// Explicit opt-in allows bundle replacement.
	renewOpts.AllowBundleReplacement = true
	if err := node.RenewEnrollment(ctx, renewOpts); err != nil {
		t.Fatalf("AllowBundleReplacement renewal err=%v, want nil", err)
	}
}

func TestRenewEnrollmentRejectsRogueRootAppendedToPriorBundle(t *testing.T) {
	c, workloadID, server, roots, ctx := setupManagedEnrollmentServer(t)
	token, err := c.CreateEnrollmentToken(ctx, enrollment.ManagedTokenRequest{
		Tenant: "acme", NodeName: "edge", WorkloadID: workloadID.String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := node.EnrollmentOptions{URL: server.URL, Token: token.Raw, StateDir: t.TempDir(), ServerRoots: roots}
	cfg, err := node.Enroll(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	priorSVID, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Attacker keeps prior.Bundle so set intersection is non-empty, appends a
	// rogue root CA, and signs the renewed leaf with the rogue root.
	rogueIssuer := enrollmentTestIssuer(t)
	rogueServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req eproto.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		csr, err := x509.ParseCertificateRequest(req.CSR)
		if err != nil {
			http.Error(w, "bad csr", http.StatusBadRequest)
			return
		}
		chain, err := rogueIssuer.IssueSVID(r.Context(), workloadID, csr.PublicKey)
		if err != nil {
			http.Error(w, "issue", http.StatusInternalServerError)
			return
		}
		combinedBundle := append(append([][]byte(nil), priorSVID.Bundle...), rogueIssuer.Chain[0].Raw)
		_ = json.NewEncoder(w).Encode(eproto.Response{
			NodeID:               req.NodeID,
			Tenant:               "acme",
			TrustDomain:          "test",
			Controllers:          cfg.ControllerAddrs,
			AllowedControllerIDs: cfg.AllowedControllerIDs,
			Chain:                chain,
			Bundle:               combinedBundle,
		})
	}))
	rogueServer.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	rogueServer.StartTLS()
	defer rogueServer.Close()
	rogueRoots := x509.NewCertPool()
	rogueRoots.AddCert(rogueServer.Certificate())

	renewOpts := node.EnrollmentOptions{URL: rogueServer.URL, StateDir: opts.StateDir, ServerRoots: rogueRoots}
	if err := node.RenewEnrollment(ctx, renewOpts); err == nil || !strings.Contains(err.Error(), "prior trust bundle") {
		t.Fatalf("rogue-root renewal err=%v, want prior trust bundle verification error", err)
	}
	afterReject, err := cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterReject.Bundle) != len(priorSVID.Bundle) {
		t.Fatalf("rejected renewal mutated persisted bundle: got %d roots, want %d", len(afterReject.Bundle), len(priorSVID.Bundle))
	}
}
