package workloadapi

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	gospiffex509bundle "github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	gospiffex509svid "github.com/spiffe/go-spiffe/v2/svid/x509svid"
)

type fakeFetcher struct {
	material X509SVIDMaterial
	err      error
}

func (f fakeFetcher) FetchX509SVID(context.Context) (X509SVIDMaterial, error) {
	return f.material, f.err
}

func TestSourceGetSVID(t *testing.T) {
	t.Parallel()

	material := mustMaterial(t, "spiffe://example.org/example/controller/a")
	src := Source{
		Fetcher:     fakeFetcher{material: material},
		TrustDomain: spiffeid.RequireTrustDomainFromString("example.org"),
	}
	svid, err := src.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID returned error: %v", err)
	}
	if got, want := svid.ID.String(), "spiffe://example.org/example/controller/a"; got != want {
		t.Fatalf("SVID ID=%q want %q", got, want)
	}
}

func TestSourceRequiresFetcher(t *testing.T) {
	t.Parallel()

	if _, err := (Source{}).GetSVID(context.Background()); !errors.Is(err, ErrMissingFetcher) {
		t.Fatalf("GetSVID err=%v want ErrMissingFetcher", err)
	}
}

func TestFileSourceGetSVID(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	material := mustMaterial(t, "spiffe://example.org/example/agent/node-a")
	certPath := filepath.Join(dir, "svid.pem")
	keyPath := filepath.Join(dir, "key.pem")
	bundlePath := filepath.Join(dir, "bundle.pem")
	if err := os.WriteFile(certPath, material.CertChainPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, material.KeyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	if err := os.WriteFile(bundlePath, material.BundlePEM, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	fs := &FileSource{
		CertPath:    certPath,
		KeyPath:     keyPath,
		BundlePath:  bundlePath,
		TrustDomain: spiffeid.RequireTrustDomainFromString("example.org"),
	}
	svid, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID returned error: %v", err)
	}
	if got, want := svid.ID.String(), "spiffe://example.org/example/agent/node-a"; got != want {
		t.Fatalf("SVID ID=%q want %q", got, want)
	}
	// Second call hits the os.Stat cache and returns the same parsed key pointer.
	svid2, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("cached GetSVID returned error: %v", err)
	}
	if svid2.Key != svid.Key {
		t.Fatal("FileSource reparsed unchanged files instead of hitting stat cache")
	}
}

func TestFileSourceObservesTwoRotations(t *testing.T) {
	dir := t.TempDir()
	source := &FileSource{CertPath: filepath.Join(dir, "cert"), KeyPath: filepath.Join(dir, "key"), BundlePath: filepath.Join(dir, "bundle"), TrustDomain: spiffeid.RequireTrustDomainFromString("example.org")}
	native := spiffe.NewX509Source(context.Background(), source)
	var previous string
	for i := 0; i < 3; i++ {
		material := mustMaterial(t, "spiffe://example.org/example/agent/a")
		for path, data := range map[string][]byte{source.CertPath: material.CertChainPEM, source.KeyPath: material.KeyPEM, source.BundlePath: material.BundlePEM} {
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		svid, err := native.GetX509SVID()
		if err != nil {
			t.Fatal(err)
		}
		current := string(svid.Certificates[0].Raw)
		if current == previous {
			t.Fatal("source pinned old SVID")
		}
		previous = current
		bundle, err := native.GetX509BundleForTrustDomain(svid.ID.TrustDomain())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := gospiffex509svid.Verify(svid.Certificates, bundle); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSVIDFromMaterialRejectsTrustDomainMismatch(t *testing.T) {
	t.Parallel()

	_, err := SVIDFromMaterial(mustMaterial(t, "spiffe://example.org/example/controller/a"), spiffeid.RequireTrustDomainFromString("other.org"))
	if !errors.Is(err, spiffe.ErrTrustDomainMismatch) {
		t.Fatalf("err=%v want ErrTrustDomainMismatch", err)
	}
}

func TestSVIDFromGoSpiffe(t *testing.T) {
	t.Parallel()

	material := mustMaterial(t, "spiffe://example.org/example/controller/a")
	gosvid, err := gospiffex509svid.Parse(material.CertChainPEM, material.KeyPEM)
	if err != nil {
		t.Fatalf("go-spiffe Parse returned error: %v", err)
	}
	svid, err := SVIDFromGoSpiffe(gosvid, spiffeid.RequireTrustDomainFromString("example.org"))
	if err != nil {
		t.Fatalf("SVIDFromGoSpiffe returned error: %v", err)
	}
	if got, want := svid.ID.String(), "spiffe://example.org/example/controller/a"; got != want {
		t.Fatalf("SVID ID=%q want %q", got, want)
	}
	if svid.Key == nil {
		t.Fatal("SVID Key is nil")
	}
}

func TestSVIDFromGoSpiffeWithBundle(t *testing.T) {
	t.Parallel()

	material := mustMaterial(t, "spiffe://example.org/example/controller/a")
	gosvid, err := gospiffex509svid.Parse(material.CertChainPEM, material.KeyPEM)
	if err != nil {
		t.Fatalf("go-spiffe Parse: %v", err)
	}
	td := spiffeid.RequireTrustDomainFromString("example.org")
	bundle, err := gospiffex509bundle.Parse(td, material.BundlePEM)
	if err != nil {
		t.Fatalf("x509bundle.Parse: %v", err)
	}
	svid, err := SVIDFromGoSpiffeWithBundle(gosvid, gospiffex509bundle.NewSet(bundle), td)
	if err != nil {
		t.Fatalf("SVIDFromGoSpiffeWithBundle: %v", err)
	}
	if len(svid.Bundle) != 1 {
		t.Fatalf("Bundle len=%d, want 1", len(svid.Bundle))
	}
}

func TestParsePrivateKeyPEM(t *testing.T) {
	t.Parallel()

	// PKCS#1 RSA
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs1 := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)})
	if _, err := ParsePrivateKeyPEM(pkcs1); err != nil {
		t.Fatalf("PKCS#1 RSA: %v", err)
	}

	// SEC1 EC
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecDER, err := x509.MarshalECPrivateKey(ecKey)
	if err != nil {
		t.Fatal(err)
	}
	sec1 := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: ecDER})
	if _, err := ParsePrivateKeyPEM(sec1); err != nil {
		t.Fatalf("SEC1 EC: %v", err)
	}

	// PKCS#8 Ed25519
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edDER, err := x509.MarshalPKCS8PrivateKey(edKey)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8 := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: edDER})
	if _, err := ParsePrivateKeyPEM(pkcs8); err != nil {
		t.Fatalf("PKCS#8 Ed25519: %v", err)
	}

	if _, err := ParsePrivateKeyPEM([]byte("not pem")); !errors.Is(err, ErrInvalidKeyPEM) {
		t.Fatalf("invalid pem err=%v, want ErrInvalidKeyPEM", err)
	}
}

func mustMaterial(t *testing.T, spiffeID string) X509SVIDMaterial {
	t.Helper()

	rootCert, rootKey := mustRoot(t)
	leafCert, leafKey := mustLeaf(t, rootCert, rootKey, spiffeID)
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	return X509SVIDMaterial{
		CertChainPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafCert.Raw}),
		KeyPEM:       pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		BundlePEM:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootCert.Raw}),
	}
}

func mustRoot(t *testing.T) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey root: %v", err)
	}
	now := time.Now().UTC()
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
	now := time.Now().UTC()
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
