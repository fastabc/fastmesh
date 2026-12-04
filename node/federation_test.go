package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type testDomainCA struct {
	td   spiffeid.TrustDomain
	cert *x509.Certificate
	key  ed25519.PrivateKey
}

func newTestDomainCA(t *testing.T, trustDomain string) *testDomainCA {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testDomainCA{
		td:   spiffeid.RequireTrustDomainFromString(trustDomain),
		cert: caCert,
		key:  key,
	}
}

func (ca *testDomainCA) issue(t *testing.T, path string, serial int64, fed map[spiffeid.TrustDomain][][]byte) lifecycleIdentity {
	t.Helper()
	return ca.issueRawURI(t, "spiffe://"+ca.td.String()+"/"+path, serial, fed)
}

func (ca *testDomainCA) issueRawURI(t *testing.T, rawURI string, serial int64, fed map[spiffeid.TrustDomain][][]byte) lifecycleIdentity {
	t.Helper()
	pub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := url.Parse(rawURI)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		NotBefore:    ca.cert.NotBefore,
		NotAfter:     ca.cert.NotAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		URIs:         []*url.URL{uri},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	id := spiffeid.RequireFromString(rawURI)
	return lifecycleIdentity{
		svid: spiffe.SVID{
			ID:               id,
			NotBefore:        leaf.NotBefore,
			NotAfter:         leaf.NotAfter,
			CertChain:        [][]byte{der},
			Bundle:           [][]byte{ca.cert.Raw},
			FederatedBundles: fed,
			Key:              leafKey,
		},
	}
}

func TestE2EMultiTrustDomainFederationAndCAIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	alphaCA := newTestDomainCA(t, "alpha.test")
	betaCA := newTestDomainCA(t, "beta.test")

	// Controller lives in alpha.test and federates beta.test on its server TLS config.
	controllerIdentity := alphaCA.issue(t, "controller", 2, map[spiffeid.TrustDomain][][]byte{
		betaCA.td: {betaCA.cert.Raw},
	})
	// Node A (alpha.test) has ONLY alpha.test local bundle — NO static beta.test bundle!
	// It MUST learn beta.test solely through least-privilege signed Plan.TrustBundles projection.
	nodeAIdentity := alphaCA.issue(t, "workload/server", 3, nil)
	// Node B (beta.test) trusts alpha.test to talk to the alpha.test controller.
	nodeBIdentity := betaCA.issue(t, "workload/caller", 4, map[spiffeid.TrustDomain][][]byte{
		alphaCA.td: {alphaCA.cert.Raw},
	})
	// Node C (alpha.test) has no cross-domain policies and must NOT receive beta.test bundle.
	nodeCIdentity := alphaCA.issue(t, "workload/isolated", 5, nil)

	backing := memory.New()
	c, err := controller.New(controller.Config{
		ID:                "ctrl-alpha",
		Objects:           backing,
		Leases:            backing,
		Identity:          controllerIdentity,
		TrustDomain:       "alpha.test",
		EndpointTTL:       3 * time.Second,
		PlanValidity:      5 * time.Second,
		ReconcileInterval: 10 * time.Millisecond,
	}, controller.WithDiscovery(controller.DiscoveryConfig{HeartbeatInterval: 50 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	ctrlLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cctx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- c.Serve(cctx, ctrlLis) }()
	t.Cleanup(func() {
		stopCtrl()
		if err := <-ctrlDone; err != nil {
			t.Error(err)
		}
	})
	waitUntil(t, ctx, func() bool { return c.Active() })

	// Publish federated trust bundles + bidirectional cross-TD services and policies.
	if err := c.PutTrustBundle(ctx, model.TrustBundle{
		Tenant:      "default",
		TrustDomain: betaCA.td,
		Roots:       [][]byte{betaCA.cert.Raw},
	}); err != nil {
		t.Fatalf("PutTrustBundle(beta) failed: %v", err)
	}
	if err := c.PutTrustBundle(ctx, model.TrustBundle{
		Tenant:      "default",
		TrustDomain: alphaCA.td,
		Roots:       [][]byte{alphaCA.cert.Raw},
	}); err != nil {
		t.Fatalf("PutTrustBundle(alpha) failed: %v", err)
	}

	alphaHTTPRef := ServiceRef{Service: "alpha-svc", Port: "http"}
	alphaGRPCRef := ServiceRef{Service: "alpha-svc", Port: "grpc"}
	betaHTTPRef := ServiceRef{Service: "beta-svc", Port: "http"}

	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "alpha-svc",
		Ports: []model.ServicePort{
			{Name: "http", Protocol: model.ProtocolHTTP},
			{Name: "grpc", Protocol: model.ProtocolGRPC},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{Tenant: "default", Name: "bind-alpha", Service: "alpha-svc", Principal: model.Principal{ID: nodeAIdentity.svid.ID}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "allow-beta-to-alpha", Service: "alpha-svc", Source: model.Principal{ID: nodeBIdentity.svid.ID}}); err != nil {
		t.Fatal(err)
	}

	if err := c.PutService(ctx, model.Service{
		Tenant: "default",
		Name:   "beta-svc",
		Ports:  []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{Tenant: "default", Name: "bind-beta", Service: "beta-svc", Principal: model.Principal{ID: nodeBIdentity.svid.ID}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{Tenant: "default", Name: "allow-alpha-to-beta", Service: "beta-svc", Source: model.Principal{ID: nodeAIdentity.svid.ID}}); err != nil {
		t.Fatal(err)
	}

	startNode := func(id lifecycleIdentity) *Node {
		t.Helper()
		tok, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := New(Config{
			Identity:             id,
			ControllerAddrs:      []string{ctrlLis.Addr().String()},
			AllowedControllerIDs: []string{controllerIdentity.svid.ID.String()},
			TrustDomain:          id.svid.ID.TrustDomain().String(),
			Tenant:               "default",
			RegistrationToken:    tok.Raw,
			StateDir:             t.TempDir(),
			ConnectTimeout:       500 * time.Millisecond,
			DrainTimeout:         2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}

	nodeA := startNode(nodeAIdentity)
	nodeB := startNode(nodeBIdentity)
	nodeC := startNode(nodeCIdentity)

	// Wait until all three nodes have applied plans.
	waitUntil(t, ctx, func() bool {
		pA := nodeA.runtime.CurrentPlan()
		pB := nodeB.runtime.CurrentPlan()
		pC := nodeC.runtime.CurrentPlan()
		return pA != nil && pB != nil && pC != nil && len(pA.TrustBundles) == 1 && len(pB.TrustBundles) == 1
	})

	// Least-privilege assertion: Node C has no cross-TD rules and receives zero TrustBundles.
	if pC := nodeC.runtime.CurrentPlan(); len(pC.TrustBundles) != 0 {
		t.Fatalf("Node C (isolated) received foreign trust bundles: %+v", pC.TrustBundles)
	}

	// Start HTTP and gRPC listeners on Node A (alpha.test), and HTTP listener on Node B (beta.test).
	alphaHTTPLis, err := nodeA.ServeHTTP(ctx, alphaHTTPRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, ok := PeerFromContext(r.Context())
		if !ok || peer != nodeBIdentity.svid.ID {
			http.Error(w, "bad peer", http.StatusForbidden)
			return
		}
		_, _ = io.WriteString(w, "hello-from-alpha")
	}))
	if err != nil {
		t.Fatalf("nodeA ServeHTTP failed: %v", err)
	}
	defer alphaHTTPLis.Close()

	alphaGS, alphaGRPCLis, err := nodeA.NewGRPCServer(ctx, alphaGRPCRef)
	if err != nil {
		t.Fatalf("nodeA NewGRPCServer failed: %v", err)
	}
	defer alphaGRPCLis.Close()
	healthpb.RegisterHealthServer(alphaGS, health.NewServer())
	go func() { _ = alphaGS.Serve(alphaGRPCLis) }()
	defer alphaGS.Stop()

	betaHTTPLis, err := nodeB.ServeHTTP(ctx, betaHTTPRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, ok := PeerFromContext(r.Context())
		if !ok || peer != nodeAIdentity.svid.ID {
			http.Error(w, "bad peer", http.StatusForbidden)
			return
		}
		_, _ = io.WriteString(w, "hello-from-beta")
	}))
	if err != nil {
		t.Fatalf("nodeB ServeHTTP failed: %v", err)
	}
	defer betaHTTPLis.Close()

	waitUntil(t, ctx, func() bool {
		return nodeB.Status().Dialable[alphaHTTPRef] == 1 &&
			nodeB.Status().Dialable[alphaGRPCRef] == 1 &&
			nodeA.Status().Dialable[betaHTTPRef] == 1
	})

	// 1. Cross-TD HTTP: beta.test -> alpha.test
	hcBtoA := nodeB.HTTPClient(alphaHTTPRef)
	defer hcBtoA.CloseIdleConnections()
	resp, err := hcBtoA.Get("http://alpha-svc/ping")
	if err != nil {
		t.Fatalf("cross-TD HTTP beta->alpha failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "hello-from-alpha" {
		t.Fatalf("beta->alpha HTTP status=%d body=%q", resp.StatusCode, body)
	}

	// 2. Cross-TD HTTP reverse direction: alpha.test -> beta.test (using Plan-projected beta bundle on Node A!)
	hcAtoB := nodeA.HTTPClient(betaHTTPRef)
	defer hcAtoB.CloseIdleConnections()
	respRev, err := hcAtoB.Get("http://beta-svc/ping")
	if err != nil {
		t.Fatalf("cross-TD HTTP alpha->beta failed: %v", err)
	}
	bodyRev, _ := io.ReadAll(respRev.Body)
	_ = respRev.Body.Close()
	if respRev.StatusCode != http.StatusOK || string(bodyRev) != "hello-from-beta" {
		t.Fatalf("alpha->beta HTTP status=%d body=%q", respRev.StatusCode, bodyRev)
	}

	// 3. Cross-TD gRPC: beta.test -> alpha.test
	gConn, err := grpc.NewClient("passthrough:///alpha-svc", nodeB.GRPCDialOptions(alphaGRPCRef)...)
	if err != nil {
		t.Fatal(err)
	}
	defer gConn.Close()
	if _, err := healthpb.NewHealthClient(gConn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("cross-TD gRPC beta->alpha failed: %v", err)
	}

	// 4. Negative security test: beta.test CA forges an SVID claiming spiffe://alpha.test/workload/forged
	//    and even with an alpha-domain AuthorizationPolicy, Node A MUST reject it because betaCA is not
	//    authoritative for alpha.test!
	forgedID := spiffeid.RequireFromString("spiffe://alpha.test/workload/forged")
	if err := c.PutAuthorizationPolicy(ctx, model.AuthorizationPolicy{
		Tenant:  "default",
		Name:    "allow-forged-id",
		Service: "alpha-svc",
		Source:  model.Principal{ID: forgedID},
	}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, func() bool {
		pA := nodeA.runtime.CurrentPlan()
		in := nodeA.runtime.Inbound(pA, alphaHTTPRef)
		if in == nil {
			return false
		}
		for _, r := range in.Allow {
			if r.Source == forgedID {
				return true
			}
		}
		return false
	})

	forgedSVID := betaCA.issueRawURI(t, forgedID.String(), 99, nil)
	forgedLeaf := tls.Certificate{
		Certificate: forgedSVID.svid.CertChain,
		PrivateKey:  forgedSVID.svid.Key,
	}
	alphaPool := x509.NewCertPool()
	alphaPool.AddCert(alphaCA.cert)
	tlsConn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", alphaHTTPLis.Addr().String(), &tls.Config{
		Certificates:       []tls.Certificate{forgedLeaf},
		RootCAs:            alphaPool,
		InsecureSkipVerify: true, // client accepts server to test server's rejection of forged client SVID
	})
	if err == nil {
		defer tlsConn.Close()
		_ = tlsConn.SetDeadline(time.Now().Add(time.Second))
		// TLS 1.3 delivers client-cert rejection alerts on the first read after handshake.
		_, _ = tlsConn.Write([]byte("GET /ping HTTP/1.1\r\nHost: alpha-svc\r\n\r\n"))
		buf := make([]byte, 64)
		n, readErr := tlsConn.Read(buf)
		if readErr == nil && n > 0 {
			t.Fatalf("forged cross-CA SVID was accepted! server response: %q", string(buf[:n]))
		}
	}
}
