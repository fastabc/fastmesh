package spiffe

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestBundlePool(t *testing.T) {
	rootCert, rootKey := mustRoot(t)
	leafCert, leafKey := mustLeaf(t, rootCert, rootKey, "spiffe://example.org/workload/client")
	svid, err := X509SVIDFromCertificates([]*x509.Certificate{leafCert}, leafKey, VerifyOptions{})
	if err != nil {
		t.Fatal(err)
	}
	svid.Bundle = [][]byte{rootCert.Raw}
	roots := x509.NewCertPool()
	roots.AddCert(rootCert)
	pool, err := BundlePool(svid)
	if err != nil || !pool.Equal(roots) {
		t.Fatalf("bundle: %v", err)
	}
	if _, err := BundlePool(SVID{}); !errors.Is(err, ErrMissingTrustBundle) {
		t.Fatalf("empty: %v", err)
	}
	svid.Bundle = append(svid.Bundle, []byte("invalid"))
	if _, err := BundlePool(svid); err == nil {
		t.Fatal("accepted partially malformed bundle")
	}
}

func TestSentinelMessagesUsePackagePrefix(t *testing.T) {
	for err, want := range map[error]string{ErrMissingTrustBundle: "spiffe: serve identity missing trust bundle"} {
		if err.Error() != want {
			t.Errorf("%q, want %q", err, want)
		}
	}
}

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
	bundleA, err := native.GetX509BundleForTrustDomain(td)
	if err != nil {
		t.Fatal(err)
	}
	bundleB, err := native.GetX509BundleForTrustDomain(td)
	if err != nil {
		t.Fatal(err)
	}
	if bundleA != bundleB {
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
	bundleC, err := native.GetX509BundleForTrustDomain(td)
	if err != nil {
		t.Fatal(err)
	}
	if bundleC == bundleA {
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

func TestX509SVIDFromCertificates(t *testing.T) {
	t.Parallel()

	rootCert, rootKey := mustRoot(t)
	leafCert, leafKey := mustLeaf(t, rootCert, rootKey, "spiffe://example.org/example/controller/a")
	roots := x509.NewCertPool()
	roots.AddCert(rootCert)

	svid, err := X509SVIDFromCertificates([]*x509.Certificate{leafCert}, leafKey, VerifyOptions{
		TrustDomain: spiffeid.RequireTrustDomainFromString("example.org"),
		Roots:       roots,
		CurrentTime: time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("X509SVIDFromCertificates returned error: %v", err)
	}
	if got, want := svid.ID.String(), "spiffe://example.org/example/controller/a"; got != want {
		t.Fatalf("SVID ID=%q want %q", got, want)
	}
	if len(svid.CertChain) != 1 {
		t.Fatalf("CertChain len=%d want 1", len(svid.CertChain))
	}
}

func TestX509SVIDFromPEM(t *testing.T) {
	t.Parallel()

	rootCert, rootKey := mustRoot(t)
	leafCert, leafKey := mustLeaf(t, rootCert, rootKey, "spiffe://example.org/example/agent/node-a")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafCert.Raw})

	svid, err := X509SVIDFromPEM(pemBytes, leafKey, VerifyOptions{})
	if err != nil {
		t.Fatalf("X509SVIDFromPEM returned error: %v", err)
	}
	if got, want := svid.ID.String(), "spiffe://example.org/example/agent/node-a"; got != want {
		t.Fatalf("SVID ID=%q want %q", got, want)
	}
}

func TestX509SVIDRejectsTrustDomainMismatch(t *testing.T) {
	t.Parallel()

	rootCert, rootKey := mustRoot(t)
	leafCert, leafKey := mustLeaf(t, rootCert, rootKey, "spiffe://example.org/example/controller/a")
	_, err := X509SVIDFromCertificates([]*x509.Certificate{leafCert}, leafKey, VerifyOptions{TrustDomain: spiffeid.RequireTrustDomainFromString("other.org")})
	if !errors.Is(err, ErrTrustDomainMismatch) {
		t.Fatalf("err=%v want ErrTrustDomainMismatch", err)
	}
}

func TestIDFromURIsRejectsMissingOrMultipleSPIFFE(t *testing.T) {
	t.Parallel()

	if _, err := IDFromURIs(nil); !errors.Is(err, ErrInvalidSVID) {
		t.Fatalf("missing URI err=%v want ErrInvalidSVID", err)
	}
	one, _ := url.Parse("spiffe://example.org/example/controller/a")
	two, _ := url.Parse("spiffe://example.org/example/controller/b")
	if _, err := IDFromURIs([]*url.URL{one, two}); !errors.Is(err, ErrInvalidSVID) {
		t.Fatalf("multiple URI err=%v want ErrInvalidSVID", err)
	}
}

func mustRoot(t *testing.T) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey root: %v", err)
	}
	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-root"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate root: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate root: %v", err)
	}
	return cert, key
}

func mustLeaf(t *testing.T, root *x509.Certificate, rootKey *rsa.PrivateKey, spiffeID string) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey leaf: %v", err)
	}
	uri, err := url.Parse(spiffeID)
	if err != nil {
		t.Fatalf("Parse URI: %v", err)
	}
	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "ignored"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		URIs:         []*url.URL{uri},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, root, &key.PublicKey, rootKey)
	if err != nil {
		t.Fatalf("CreateCertificate leaf: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate leaf: %v", err)
	}
	return cert, key
}
