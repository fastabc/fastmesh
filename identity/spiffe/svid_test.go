package spiffe

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type rotatingSource struct {
	mu   sync.Mutex
	svid SVID
}

func (r *rotatingSource) GetSVID(context.Context) (SVID, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.svid, nil
}

func (r *rotatingSource) set(s SVID) {
	r.mu.Lock()
	r.svid = s
	r.mu.Unlock()
}

func TestPeerIDFromTLS(t *testing.T) {
	t.Parallel()

	rootCert, rootKey := mustRoot(t)
	leafCert, _ := mustLeaf(t, rootCert, rootKey, "spiffe://example.org/workload/a")
	want := spiffeid.RequireFromString("spiffe://example.org/workload/a")

	id, cert, err := PeerIDFromTLS(tls.ConnectionState{
		VerifiedChains: [][]*x509.Certificate{{leafCert, rootCert}},
	})
	if err != nil || id != want || cert != leafCert {
		t.Fatalf("VerifiedChains: id=%v cert=%v err=%v", id, cert, err)
	}

	id, cert, err = PeerIDFromTLS(tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{leafCert},
	})
	if err != nil || id != want || cert != leafCert {
		t.Fatalf("PeerCertificates: id=%v cert=%v err=%v", id, cert, err)
	}

	if _, _, err := PeerIDFromTLS(tls.ConnectionState{}); !errors.Is(err, ErrInvalidSVID) {
		t.Fatalf("empty state err=%v want ErrInvalidSVID", err)
	}
}

func TestX509SourceCachesParsedMaterialAndObservesRotation(t *testing.T) {
	t.Parallel()

	root1, rootKey1 := mustRoot(t)
	leaf1, leafKey1 := mustLeaf(t, root1, rootKey1, "spiffe://example.org/workload/a")
	svid1, err := X509SVIDFromCertificates([]*x509.Certificate{leaf1}, leafKey1, VerifyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	svid1.Bundle = [][]byte{root1.Raw}

	src := &rotatingSource{svid: svid1}
	native := NewX509Source(context.Background(), src)

	got1, err := native.GetX509SVID()
	if err != nil {
		t.Fatal(err)
	}
	got2, err := native.GetX509SVID()
	if err != nil {
		t.Fatal(err)
	}
	if got1 != got2 {
		t.Fatal("X509Source reparsed unchanged SVID instead of hitting cache")
	}

	td := spiffeid.RequireTrustDomainFromString("example.org")
	b1, err := native.GetX509BundleForTrustDomain(td)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := native.GetX509BundleForTrustDomain(td)
	if err != nil {
		t.Fatal(err)
	}
	if b1 != b2 {
		t.Fatal("X509Source reparsed unchanged bundle instead of hitting cache")
	}

	root2, rootKey2 := mustRoot(t)
	leaf2, leafKey2 := mustLeaf(t, root2, rootKey2, "spiffe://example.org/workload/a")
	svid2, err := X509SVIDFromCertificates([]*x509.Certificate{leaf2}, leafKey2, VerifyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	svid2.Bundle = [][]byte{root2.Raw}
	src.set(svid2)

	got3, err := native.GetX509SVID()
	if err != nil {
		t.Fatal(err)
	}
	if got3 == got1 || string(got3.Certificates[0].Raw) != string(leaf2.Raw) {
		t.Fatal("X509Source failed to observe SVID rotation")
	}
	b3, err := native.GetX509BundleForTrustDomain(td)
	if err != nil {
		t.Fatal(err)
	}
	if b3 == b1 {
		t.Fatal("X509Source failed to observe bundle rotation")
	}
}

func TestServerTLSConfigCachesConfigAndObservesBundleRotation(t *testing.T) {
	t.Parallel()

	root1, rootKey1 := mustRoot(t)
	leaf1, leafKey1 := mustLeaf(t, root1, rootKey1, "spiffe://example.org/controller/a")
	svid1, err := X509SVIDFromCertificates([]*x509.Certificate{leaf1}, leafKey1, VerifyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	svid1.Bundle = [][]byte{root1.Raw}

	src := &rotatingSource{svid: svid1}
	cfg, err := ServerTLSConfig(context.Background(), src, "example.org", false)
	if err != nil {
		t.Fatal(err)
	}

	c1, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	if c1 != c2 {
		t.Fatal("ServerTLSConfig rebuilt tls.Config on unchanged bundle")
	}

	root2, rootKey2 := mustRoot(t)
	leaf2, leafKey2 := mustLeaf(t, root2, rootKey2, "spiffe://example.org/controller/a")
	svid2, err := X509SVIDFromCertificates([]*x509.Certificate{leaf2}, leafKey2, VerifyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	svid2.Bundle = [][]byte{root2.Raw}
	src.set(svid2)

	c3, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	if c3 == c1 {
		t.Fatal("ServerTLSConfig failed to observe trust bundle rotation")
	}
}

func TestVerifySVIDChainRequiredKeyUsages(t *testing.T) {
	t.Parallel()

	rootCert, rootKey := mustRoot(t)
	leafCert, _ := mustLeaf(t, rootCert, rootKey, "spiffe://example.org/workload/a")
	roots := x509.NewCertPool()
	roots.AddCert(rootCert)
	id, chains, err := VerifySVIDChain([]*x509.Certificate{leafCert}, VerifyOptions{
		TrustDomain:       spiffeid.RequireTrustDomainFromString("example.org"),
		Roots:             roots,
		CurrentTime:       time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC),
		RequiredKeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	})
	if err != nil || id.String() != "spiffe://example.org/workload/a" || len(chains) == 0 {
		t.Fatalf("VerifySVIDChain: id=%v chains=%d err=%v", id, len(chains), err)
	}
}
