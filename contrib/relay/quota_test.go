package relay

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type testIssuer struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
}

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "relay-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testIssuer{caCert: caCert, caKey: key}
}

func (i *testIssuer) issue(t *testing.T, name string, serial int64) spiffe.Source {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id := spiffeid.RequireFromString("spiffe://test/" + name)
	uri, _ := url.Parse(id.String())
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: name},
		URIs:         []*url.URL{uri},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, i.caCert, &key.PublicKey, i.caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return staticSource{svid: spiffe.SVID{
		ID:        id,
		NotBefore: leaf.NotBefore,
		NotAfter:  leaf.NotAfter,
		CertChain: [][]byte{leaf.Raw, i.caCert.Raw},
		Bundle:    [][]byte{i.caCert.Raw},
		Key:       key,
	}}
}

func TestUsageQuotaHookGlobalExhaustionCutoffUnder500ms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	iss := newTestIssuer(t)
	ctrlID := iss.issue(t, "controller", 2)
	relayNodeID := iss.issue(t, "relay-node", 3)
	providerID := iss.issue(t, "provider", 4)
	consumerID := iss.issue(t, "consumer", 5)

	backing := memory.New()
	c, err := controller.New(
		controller.Config{
			ID:                "relay-quota-ctrl",
			Cell:              "us-west",
			Objects:           backing,
			Leases:            backing,
			Identity:          ctrlID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 50 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{
			HeartbeatInterval: 200 * time.Millisecond,
			CoalesceWindow:    10 * time.Millisecond,
		}),
		controller.WithQuotaConfig(controller.QuotaConfig{
			DefaultChunk:    64 * 1024,
			MinChunk:        1024,
			DefaultLeaseTTL: 10 * time.Second,
			MinLeaseTTL:     time.Second,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	ctrlLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctrlCtx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- c.Serve(ctrlCtx, ctrlLis) }()
	t.Cleanup(func() {
		stopCtrl()
		if err := <-ctrlDone; err != nil {
			t.Errorf("controller.Serve: %v", err)
		}
	})
	for !c.Active() {
		if ctx.Err() != nil {
			t.Fatal("controller never became active")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := c.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:       "default",
		Metric:       DefaultRelayQuotaMetric,
		Limit:        1 << 20, // 1 MiB initially abundant
		DefaultChunk: 64 * 1024,
		MinChunk:     1024,
	}); err != nil {
		t.Fatalf("ApplyQuotaPolicy: %v", err)
	}

	tok, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatal(err)
	}
	ctrlSVID, _ := ctrlID.GetSVID(ctx)
	relayNode, err := node.Open(ctx, relayNodeID,
		node.WithController(ctrlLis.Addr().String(), ctrlSVID.ID.String()),
		node.WithTenant("default"),
		node.WithRegistrationToken(tok.Raw),
		node.WithStateDir(t.TempDir()),
		node.WithControlOnly(),
		node.WithTimeouts(300*time.Millisecond, 300*time.Millisecond, time.Second),
		node.WithQuotaClient(node.QuotaClientConfig{
			SyncInterval:   100 * time.Millisecond,
			RenewWatermark: 0.30,
			RPCTimeout:     time.Second,
		}),
	)
	if err != nil {
		t.Fatalf("node.Open: %v", err)
	}
	t.Cleanup(func() { _ = relayNode.Close() })

	hook, err := NewUsageQuotaHook(relayNode.Quota(), UsageQuotaHookConfig{
		Metric:        DefaultRelayQuotaMetric,
		DefaultTenant: "default",
	})
	if err != nil {
		t.Fatalf("NewUsageQuotaHook: %v", err)
	}

	srv, err := NewServer(ServerConfig{
		Identity:    relayNodeID,
		TrustDomain: "test",
		QuotaHook:   hook,
	})
	if err != nil {
		t.Fatal(err)
	}
	relayLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srvCtx, stopSrv := context.WithCancel(ctx)
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(srvCtx, relayLis) }()
	t.Cleanup(func() {
		stopSrv()
		<-srvDone
	})

	relaySVID, _ := relayNodeID.GetSVID(ctx)
	relayAddr := relayLis.Addr().String()
	provTr, err := NewTransport(TransportConfig{
		Identity:        providerID,
		TrustDomain:     "test",
		RelayAddrs:      []string{relayAddr},
		AllowedRelayIDs: []string{relaySVID.ID.String()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provTr.Close() })

	consTr, err := NewTransport(TransportConfig{
		Identity:        consumerID,
		TrustDomain:     "test",
		RelayAddrs:      []string{relayAddr},
		AllowedRelayIDs: []string{relaySVID.ID.String()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = consTr.Close() })

	slot := "default/api/inst-1"
	provLn, err := provTr.ListenSlot(ctx, slot)
	if err != nil {
		t.Fatalf("provTr.ListenSlot: %v", err)
	}
	t.Cleanup(func() { _ = provLn.Close() })

	provSVID, _ := providerID.GetSVID(ctx)
	target := "relay://" + slot + "?owner=" + url.QueryEscape(provSVID.ID.String()) + "&relay=" + url.QueryEscape(relayAddr)

	acceptedCh := make(chan net.Conn, 1)
	go func() {
		conn, err := provLn.Accept()
		if err == nil {
			acceptedCh <- conn
		}
	}()

	consConn, err := consTr.DialContext(ctx, "tcp", target)
	if err != nil {
		t.Fatalf("consTr.Dial: %v", err)
	}
	defer consConn.Close()

	var provConn net.Conn
	select {
	case provConn = <-acceptedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for provider Accept")
	}
	defer provConn.Close()

	// Verify normal forwarding works under quota.
	msg := []byte("hello-relay-quota")
	if _, err := consConn.Write(msg); err != nil {
		t.Fatalf("consConn.Write: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(provConn, buf); err != nil {
		t.Fatalf("provConn.Read: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("got %q, want %q", string(buf), string(msg))
	}

	// Trigger global exhaustion / suspension on controller; fastmesh.quota.v1 must
	// cut off BOTH sides of the active relay stream within < 500ms!
	cutoffStart := time.Now()
	if err := c.ApplyQuotaPolicy(ctx, model.QuotaPolicy{
		Tenant:    "default",
		Metric:    DefaultRelayQuotaMetric,
		Limit:     1 << 20,
		Suspended: true,
	}); err != nil {
		t.Fatalf("ApplyQuotaPolicy(Suspended): %v", err)
	}

	// Continuously push small frames until relay aborts the stream on both ends.
	provDone := make(chan error, 1)
	go func() {
		tmp := make([]byte, 1024)
		for {
			_, err := provConn.Read(tmp)
			if err != nil {
				provDone <- err
				return
			}
		}
	}()

	chunk := make([]byte, 1024)
	consDone := make(chan error, 1)
	go func() {
		for {
			if _, err := consConn.Write(chunk); err != nil {
				consDone <- err
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	select {
	case err := <-provDone:
		if err == nil {
			t.Fatal("expected provider read error on quota cutoff")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("provider side did not terminate within 500ms (elapsed %v)", time.Since(cutoffStart))
	}

	select {
	case <-consDone:
	case <-time.After(500 * time.Millisecond):
		// Also verify consumer read observes EOF/error on dual-end abort.
		_ = consConn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		_, rerr := consConn.Read(make([]byte, 16))
		if rerr == nil {
			t.Fatal("consumer side did not observe cutoff")
		}
	}

	if elapsed := time.Since(cutoffStart); elapsed > 500*time.Millisecond {
		t.Fatalf("dual-end relay cutoff took %v, want < 500ms", elapsed)
	}

	// Verify UsageQuotaHook validation errors.
	if _, err := NewUsageQuotaHook(nil, UsageQuotaHookConfig{}); err == nil {
		t.Fatal("expected error for nil consumer")
	}
	if _, err := NewUsageQuotaHook(relayNode.Quota(), UsageQuotaHookConfig{Metric: "bad metric!"}); !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("invalid metric err=%v, want model.ErrInvalid", err)
	}
}
