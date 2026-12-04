package node

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type autoRenewStaticSource struct{ svid spiffe.SVID }

func (s *autoRenewStaticSource) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

func TestOpenEnrolledAutoRenewsInBackground(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Create root CA and short-lived SVID issuer (TTL 1.5s) to exercise auto-renewal.
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-root"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	ctrlKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ctrlIssuer := spiffe.X509Issuer{
		Chain: []*x509.Certificate{caCert},
		Key:   caKey,
		TTL:   time.Hour,
	}
	ctrlID := spiffeid.RequireFromString("spiffe://test/controller")
	ctrlChain, err := ctrlIssuer.IssueSVID(ctx, ctrlID, &ctrlKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	ctrlLeaf, err := x509.ParseCertificate(ctrlChain[0])
	if err != nil {
		t.Fatal(err)
	}
	ctrlSVID := spiffe.SVID{
		ID:        ctrlID,
		NotBefore: ctrlLeaf.NotBefore,
		NotAfter:  ctrlLeaf.NotAfter,
		Key:       ctrlKey,
		CertChain: ctrlChain,
		Bundle:    [][]byte{caDER},
	}
	shortIssuer := spiffe.X509Issuer{
		Chain: []*x509.Certificate{caCert},
		Key:   caKey,
		TTL:   2 * time.Second,
	}

	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer grpcLis.Close()

	st := memory.New()
	c, err := controller.New(controller.Config{
		ID:                "ctrl-1",
		TrustDomain:       "test",
		Objects:           st,
		Leases:            st,
		Identity:          &autoRenewStaticSource{svid: ctrlSVID},
		ControllerAddrs:   []string{grpcLis.Addr().String()},
		LeaseTTL:          time.Hour,
		EndpointTTL:       time.Hour,
		PlanValidity:      time.Hour,
		ReconcileInterval: time.Hour,
	}, controller.WithEnrollment(controller.EnrollmentConfig{Issuer: shortIssuer}))
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- c.Serve(ctx, grpcLis) }()
	defer func() { cancel(); <-serveDone }()
	waitUntil(t, ctx, c.Active)

	// Mount EnrollmentHandler on HTTPS server requesting optional client certs for renewal.
	srv := httptest.NewUnstartedServer(c.EnrollmentHandler())
	srv.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	srv.StartTLS()
	defer srv.Close()

	serverRoots := x509.NewCertPool()
	serverRoots.AddCert(srv.Certificate())

	issued, err := c.CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{
		Tenant:     "default",
		NodeName:   "auto-node",
		WorkloadID: "spiffe://test/auto-workload",
	})
	if err != nil {
		t.Fatal(err)
	}

	var renewSuccess atomic.Int32
	var renewErr atomic.Value
	stateDir := t.TempDir()
	n, err := OpenEnrolled(ctx, EnrollmentOptions{
		URL:         srv.URL,
		Token:       issued.Raw,
		StateDir:    stateDir,
		ServerRoots: serverRoots,
	}, WithAutoRenew(AutoRenewConfig{
		MinInterval:  100 * time.Millisecond,
		RetryBackoff: 100 * time.Millisecond,
		OnRenew: func(err error) {
			if err != nil {
				renewErr.Store(err)
				return
			}
			renewSuccess.Add(1)
		},
	}))
	if err != nil {
		t.Fatalf("OpenEnrolled: %v", err)
	}

	initialSVID, err := n.cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, ctx, func() bool {
		return renewSuccess.Load() >= 1
	})
	if v := renewErr.Load(); v != nil {
		t.Fatalf("unexpected renewal error: %v", v)
	}

	renewedSVID, err := n.cfg.Identity.GetSVID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(renewedSVID.CertChain[0], initialSVID.CertChain[0]) {
		t.Fatal("expected renewed leaf certificate to differ from initial certificate")
	}
	if eq, ok := renewedSVID.Key.Public().(interface{ Equal(crypto.PublicKey) bool }); !ok || eq.Equal(initialSVID.Key.Public()) {
		t.Fatal("expected background renewal to rotate the local private key")
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from StateDir without token and with auto-renew disabled.
	n2, err := OpenEnrolled(ctx, EnrollmentOptions{
		URL:         srv.URL,
		StateDir:    stateDir,
		ServerRoots: serverRoots,
	}, WithAutoRenew(AutoRenewConfig{Disabled: true}))
	if err != nil {
		t.Fatalf("OpenEnrolled restart: %v", err)
	}
	if n2.autoRenewEnabled() {
		t.Fatal("expected auto-renew to be disabled")
	}
	if err := n2.Close(); err != nil {
		t.Fatalf("Close restart: %v", err)
	}
}

func TestWithAutoRenewValidation(t *testing.T) {
	t.Parallel()
	var cfg Config
	if err := WithAutoRenew(AutoRenewConfig{RenewBeforeFraction: 0.95})(&cfg); err == nil {
		t.Fatal("expected error for fraction >= 0.9")
	}
	if err := WithAutoRenew(AutoRenewConfig{MinInterval: -time.Second})(&cfg); err == nil {
		t.Fatal("expected error for negative MinInterval")
	}
}
