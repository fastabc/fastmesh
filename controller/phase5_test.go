package controller

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"math/big"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func peerContextForSVID(t *testing.T, svid spiffe.SVID) context.Context {
	t.Helper()
	certs, err := spiffe.ParseCertChain(svid.CertChain)
	if err != nil {
		t.Fatal(err)
	}
	return peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				HandshakeComplete: true,
				PeerCertificates:  certs,
				VerifiedChains:    [][]*x509.Certificate{certs},
			},
		},
	})
}

func TestAuthorizeSessionAndAuthenticatePeer(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	if err := EnsureStoreSchema(ctx, st); err != nil {
		t.Fatal(err)
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-root"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	issuer := spiffe.X509Issuer{Chain: []*x509.Certificate{caCert}, Key: caKey, TTL: time.Hour}
	nodeWorkload := spiffeid.RequireFromString("spiffe://example.org/agent/edge-1")
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	chain, err := issuer.IssueSVID(ctx, nodeWorkload, &leafKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	svid := spiffe.SVID{
		ID:        nodeWorkload,
		CertChain: chain,
		Bundle:    [][]byte{caDER},
		Key:       leafKey,
	}

	ctrl, err := New(Config{
		ID:          "ctrl-1",
		TrustDomain: "example.org",
		Objects:     st,
		Leases:      st,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}

	nodeRec := model.Node{
		ID:         "edge-1",
		Name:       "edge-1",
		Tenant:     "tenant-a",
		WorkloadID: nodeWorkload,
		Intent:     model.IntentActive,
		Ephemeral:  true,
	}
	raw, err := json.Marshal(nodeRec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutObject(ctx, store.Object{Key: storekeys.Node("edge-1"), Data: raw}); err != nil {
		t.Fatal(err)
	}

	// StrictMTLS must reject a context without mTLS peer even when DevInsecure=true.
	if _, err := ctrl.AuthorizeSession(ctx, "edge-1", AuthorizeOptions{StrictMTLS: true}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("StrictMTLS without peer = %v, want Unauthenticated", err)
	}

	mTLSCtx := peerContextForSVID(t, svid)

	// Cross-tenant check must reject tenant-b.
	if _, err := ctrl.AuthorizeSession(mTLSCtx, "edge-1", AuthorizeOptions{
		Tenant:     "tenant-b",
		StrictMTLS: true,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-tenant AuthorizeSession = %v, want PermissionDenied", err)
	}

	// Matching tenant + TouchContact succeeds and updates LastContact.
	got, err := ctrl.AuthorizeSession(mTLSCtx, "edge-1", AuthorizeOptions{
		Tenant:       "tenant-a",
		StrictMTLS:   true,
		TouchContact: true,
	})
	if err != nil || got.ID != "edge-1" {
		t.Fatalf("AuthorizeSession = %+v, %v", got, err)
	}

	// AuthenticatePeer extracts verified SPIFFE ID and cert chain.
	peerID, err := ctrl.AuthenticatePeer(mTLSCtx)
	if err != nil || peerID.ID != nodeWorkload || len(peerID.CertChain) == 0 {
		t.Fatalf("AuthenticatePeer = %+v, %v", peerID, err)
	}
}

func TestCrossTenantDualLockCompilation(t *testing.T) {
	consumerID := spiffeid.RequireFromString("spiffe://example.org/ns/tenant-a/sa/web")
	providerID := spiffeid.RequireFromString("spiffe://example.org/ns/platform/sa/auth")
	now := time.Now().UTC()

	// Tenant A has no local services.
	stateA := compiler.State{Services: map[string]compiler.CompiledService{}}

	makePlatformState := func(exportTo []string, allowConsumer bool) compiler.State {
		var authz []model.AuthorizationPolicy
		if allowConsumer {
			authz = []model.AuthorizationPolicy{
				{
					Tenant:  "platform",
					Name:    "allow-tenant-a-web",
					Service: "shared-auth",
					Port:    "grpc",
					Source:  model.Principal{ID: consumerID},
					Action:  model.ActionAllow,
				},
			}
		}
		return compiler.State{
			Services: map[string]compiler.CompiledService{
				"shared-auth": {
					Spec: model.Service{
						Tenant:          "platform",
						Name:            "shared-auth",
						Ports:           []model.ServicePort{{Name: "grpc", Protocol: model.ProtocolGRPC}},
						ExportToTenants: exportTo,
					},
					Endpoints: []model.Endpoint{
						{
							Tenant:         "platform",
							Service:        "shared-auth",
							Port:           "grpc",
							InstanceID:     "auth-1",
							Owner:          providerID,
							Address:        netip.MustParseAddrPort("10.0.1.5:9000"),
							Ready:          true,
							Serving:        true,
							LeaseExpiresAt: now.Add(time.Minute),
							Generation:     1,
						},
					},
				},
			},
			BindPolicies: []model.BindPolicy{
				{Tenant: "platform", Name: "bind-auth", Service: "shared-auth", Principal: model.Principal{ID: providerID}},
			},
			AuthorizationPolicies: authz,
		}
	}

	recipient := model.NodeIdentity{Tenant: "tenant-a", NodeID: "node-a-1", WorkloadID: consumerID}

	// Lock 1 missing (not exported to tenant-a), Lock 2 present -> must NOT project.
	p1, err := compiler.CompileWithOptions(stateA, 1, recipient, now, time.Minute, compiler.CompileOptions{
		CrossTenantExports: []compiler.CrossTenantExport{{Tenant: "platform", State: makePlatformState(nil, true)}},
	})
	if err != nil || len(p1.Outbound) != 0 {
		t.Fatalf("missing ExportToTenants should project 0 outbound, got %d (err=%v)", len(p1.Outbound), err)
	}

	// Lock 1 present, Lock 2 missing (no authz rule) -> must NOT project.
	p2, err := compiler.CompileWithOptions(stateA, 1, recipient, now, time.Minute, compiler.CompileOptions{
		CrossTenantExports: []compiler.CrossTenantExport{{Tenant: "platform", State: makePlatformState([]string{"tenant-a"}, false)}},
	})
	if err != nil || len(p2.Outbound) != 0 {
		t.Fatalf("missing Authz should project 0 outbound, got %d (err=%v)", len(p2.Outbound), err)
	}

	// Both locks satisfied -> projects cross-tenant OutboundService with Tenant="platform".
	p3, err := compiler.CompileWithOptions(stateA, 1, recipient, now, time.Minute, compiler.CompileOptions{
		CrossTenantExports: []compiler.CrossTenantExport{{Tenant: "platform", State: makePlatformState([]string{"tenant-a"}, true)}},
	})
	if err != nil {
		t.Fatalf("dual-lock compile failed: %v", err)
	}
	if len(p3.Outbound) != 1 || p3.Outbound[0].Tenant != "platform" || p3.Outbound[0].Service != "shared-auth" {
		t.Fatalf("unexpected cross-tenant outbound: %+v", p3.Outbound)
	}
}
