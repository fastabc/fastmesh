package chaos

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/election"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type staticSource struct{ svid spiffe.SVID }

func (s staticSource) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

func newRootCA(t *testing.T, cn string) (spiffe.X509Issuer, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return spiffe.X509Issuer{Chain: []*x509.Certificate{cert}, Key: key, TTL: time.Hour}, der
}

func issueWithBundle(t *testing.T, issuer spiffe.X509Issuer, id spiffeid.ID, bundle [][]byte) spiffe.Source {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	chain, err := issuer.IssueSVID(context.Background(), id, &key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		t.Fatal(err)
	}
	return staticSource{svid: spiffe.SVID{
		ID:        id,
		NotBefore: leaf.NotBefore,
		NotAfter:  leaf.NotAfter,
		CertChain: chain,
		Bundle:    bundle,
		Key:       key,
	}}
}

// TestRootCADualTrustBundleZeroDowntimeRotation verifies the 3-phase zero-downtime
// Root CA rotation:
//  1. Single root V1 active
//  2. Dual trust bundle {V1, V2} active: both V1-issued and V2-issued SVIDs verify
//  3. Single root V2 active: V2-issued SVIDs verify, stale V1-issued SVIDs are rejected
func TestRootCADualTrustBundleZeroDowntimeRotation(t *testing.T) {
	ctx := context.Background()
	caV1, rootV1 := newRootCA(t, "root-v1")
	caV2, rootV2 := newRootCA(t, "root-v2")

	ctrlID := spiffeid.RequireFromString("spiffe://example.org/controller/ctrl-1")
	nodeID := spiffeid.RequireFromString("spiffe://example.org/agent/edge-1")

	// Phase 1: V1 only.
	ctrlV1 := issueWithBundle(t, caV1, ctrlID, [][]byte{rootV1})
	nodeV1 := issueWithBundle(t, caV1, nodeID, [][]byte{rootV1})
	envV1, err := spiffe.SignEnvelope(ctx, ctrlV1, "chaos.rotation.v1", []byte("phase-1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := spiffe.VerifyEnvelope(ctx, nodeV1, envV1, spiffe.VerifyEnvelopeOptions{ExpectedPayloadType: "chaos.rotation.v1"}); err != nil {
		t.Fatalf("phase 1 verify failed: %v", err)
	}

	// Phase 2: Dual trust bundle {V1, V2} -> zero failures across mixed V1/V2 SVIDs.
	dualBundle := [][]byte{rootV1, rootV2}
	ctrlV2 := issueWithBundle(t, caV2, ctrlID, dualBundle)
	nodeDual := issueWithBundle(t, caV1, nodeID, dualBundle)
	envV2, err := spiffe.SignEnvelope(ctx, ctrlV2, "chaos.rotation.v1", []byte("phase-2"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := spiffe.VerifyEnvelope(ctx, nodeDual, envV1, spiffe.VerifyEnvelopeOptions{ExpectedPayloadType: "chaos.rotation.v1"}); err != nil {
		t.Fatalf("phase 2 verify V1 under dual bundle failed: %v", err)
	}
	if _, err := spiffe.VerifyEnvelope(ctx, nodeDual, envV2, spiffe.VerifyEnvelopeOptions{ExpectedPayloadType: "chaos.rotation.v1"}); err != nil {
		t.Fatalf("phase 2 verify V2 under dual bundle failed: %v", err)
	}

	// Phase 3: V1 retired -> V2 succeeds, stale V1 fails closed.
	nodeV2 := issueWithBundle(t, caV2, nodeID, [][]byte{rootV2})
	if _, err := spiffe.VerifyEnvelope(ctx, nodeV2, envV2, spiffe.VerifyEnvelopeOptions{ExpectedPayloadType: "chaos.rotation.v1"}); err != nil {
		t.Fatalf("phase 3 verify V2 failed: %v", err)
	}
	if _, err := spiffe.VerifyEnvelope(ctx, nodeV2, envV1, spiffe.VerifyEnvelopeOptions{ExpectedPayloadType: "chaos.rotation.v1"}); !errors.Is(err, spiffe.ErrEnvelopeVerification) {
		t.Fatalf("phase 3 stale V1 verify = %v, want ErrEnvelopeVerification", err)
	}
}

// TestLeaderFailoverAndFenceTokenSplitBrainRejection verifies that a partitioned
// stale leader's writes are strictly fenced off after a standby takes over.
func TestLeaderFailoverAndFenceTokenSplitBrainRejection(t *testing.T) {
	ctx := context.Background()
	st := memory.New()

	e1 := election.New(st, election.Config{Holder: "ctrl-1", LeaseName: "mesh-leader", TTL: 150 * time.Millisecond})
	e2 := election.New(st, election.Config{Holder: "ctrl-2", LeaseName: "mesh-leader", TTL: 150 * time.Millisecond})
	e1.SetAdvertise("10.0.0.1:9443")
	e2.SetAdvertise("10.0.0.2:9443")

	fenced1 := store.FencedFunc(st, st, func() store.FenceToken {
		return store.FenceToken{Name: e1.LeaseName(), Holder: e1.Holder(), Token: e1.Lease().Token}
	})
	fenced2 := store.FencedFunc(st, st, func() store.FenceToken {
		return store.FenceToken{Name: e2.LeaseName(), Holder: e2.Holder(), Token: e2.Lease().Token}
	})

	if _, err := e1.TryAcquire(ctx); err != nil || !e1.Active() {
		t.Fatalf("e1 TryAcquire = %v, active=%v", err, e1.Active())
	}

	key := store.ObjectKey{Tenant: "default", Kind: model.ServiceKind, Name: "payments"}
	if _, err := fenced1.PutObject(ctx, store.Object{Key: key, Data: []byte(`{"v":1}`)}); err != nil {
		t.Fatalf("leader 1 initial write failed: %v", err)
	}

	// Simulate leader 1 partition / lease loss and leader 2 failover.
	if err := e1.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := e2.TryAcquire(ctx); err != nil || !e2.Active() {
		t.Fatalf("e2 failover TryAcquire = %v, active=%v", err, e2.Active())
	}

	// Stale leader 1 write MUST fail closed with fence conflict.
	_, staleErr := fenced1.PutObject(ctx, store.Object{Key: key, Data: []byte(`{"v":999}`)})
	if !errors.Is(staleErr, store.ErrConflict) {
		t.Fatalf("stale leader write err = %v, want ErrConflict", staleErr)
	}
	if hint, ok := store.LeaderHint(staleErr); !ok || hint != "10.0.0.2:9443" {
		t.Fatalf("stale leader hint = (%q, %v), want (10.0.0.2:9443, true)", hint, ok)
	}

	// New leader 2 write succeeds cleanly.
	if _, err := fenced2.PutObject(ctx, store.Object{Key: key, Data: []byte(`{"v":2}`)}); err != nil {
		t.Fatalf("leader 2 write failed: %v", err)
	}
}

// TestHighScale1000NodeConcurrentCompileAndConvergence verifies race-free
// concurrent plan compilation across 1,000 nodes and 200 services.
func TestHighScale1000NodeConcurrentCompileAndConvergence(t *testing.T) {
	const (
		numServices = 200
		numNodes    = 1000
	)
	state := compiler.State{Services: make(map[string]compiler.CompiledService, numServices)}
	now := time.Now().UTC()

	for s := range numServices {
		svcName := fmt.Sprintf("svc-%03d", s)
		state.Services[svcName] = compiler.CompiledService{
			Spec: model.Service{
				Tenant: "default",
				Name:   svcName,
				Ports:  []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
			},
		}
		base := (s * 5) % numNodes
		providerID := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", base))
		state.BindPolicies = append(state.BindPolicies, model.BindPolicy{
			Tenant:    "default",
			Name:      "bind-" + svcName,
			Service:   svcName,
			Principal: model.Principal{ID: providerID},
		})
		for c := 1; c <= 4; c++ {
			consumerID := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", (base+c)%numNodes))
			state.AuthorizationPolicies = append(state.AuthorizationPolicies, model.AuthorizationPolicy{
				Tenant:  "default",
				Name:    fmt.Sprintf("allow-%s-%d", svcName, c),
				Service: svcName,
				Port:    "http",
				Source:  model.Principal{ID: consumerID},
				Action:  model.ActionAllow,
			})
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numNodes)
	sem := make(chan struct{}, 32)
	for i := range numNodes {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			id := spiffeid.RequireFromString(fmt.Sprintf("spiffe://example.org/ns/default/sa/node-%04d", idx))
			p, err := compiler.Compile(state, 1, model.NodeIdentity{
				Tenant:     "default",
				NodeID:     fmt.Sprintf("node-%04d", idx),
				WorkloadID: id,
			}, now, time.Minute)
			if err != nil {
				errCh <- err
				return
			}
			if !p.Valid() {
				errCh <- fmt.Errorf("invalid plan for node-%04d", idx)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
