package workloadapi

import (
	"bytes"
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
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	gospiffex509bundle "github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	workloadpb "github.com/spiffe/go-spiffe/v2/proto/spiffe/workload"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	gospiffex509svid "github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"google.golang.org/grpc"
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

func TestSVIDFromMaterialWithFederatedBundles(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")

	material := mustMaterial(t, "spiffe://alpha.test/workload/a")
	betaRoot1, _ := mustRoot(t)
	betaRoot2, _ := mustRoot(t)
	gammaRoot, _ := mustRoot(t)
	rogueLocalRoot, _ := mustRoot(t)

	betaPEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: betaRoot1.Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: betaRoot2.Raw})...,
	)
	gammaPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: gammaRoot.Raw})
	roguePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rogueLocalRoot.Raw})

	material.FederatedBundlesPEM = map[spiffeid.TrustDomain][]byte{
		alphaTD: roguePEM, // local TD must never override Bundle or populate FederatedBundles
		betaTD:  betaPEM,
		gammaTD: gammaPEM,
	}

	svid, err := SVIDFromMaterial(material, alphaTD)
	if err != nil {
		t.Fatalf("SVIDFromMaterial: %v", err)
	}
	if len(svid.FederatedBundles) != 2 {
		t.Fatalf("FederatedBundles len=%d want 2", len(svid.FederatedBundles))
	}
	if _, hasLocal := svid.FederatedBundles[alphaTD]; hasLocal {
		t.Fatal("SVIDFromMaterial placed local trust domain in FederatedBundles")
	}
	if len(svid.FederatedBundles[betaTD]) != 2 ||
		!bytes.Equal(svid.FederatedBundles[betaTD][0], betaRoot1.Raw) ||
		!bytes.Equal(svid.FederatedBundles[betaTD][1], betaRoot2.Raw) {
		t.Fatal("beta.test federated bundle certs did not match")
	}
	if len(svid.FederatedBundles[gammaTD]) != 1 || !bytes.Equal(svid.FederatedBundles[gammaTD][0], gammaRoot.Raw) {
		t.Fatal("gamma.test federated bundle cert did not match")
	}

	// Fail-closed error cases.
	zeroTDMat := mustMaterial(t, "spiffe://alpha.test/workload/a")
	zeroTDMat.FederatedBundlesPEM = map[spiffeid.TrustDomain][]byte{{}: gammaPEM}
	if _, err := SVIDFromMaterial(zeroTDMat, alphaTD); !errors.Is(err, spiffe.ErrInvalidSVID) {
		t.Fatalf("zero TD err=%v want ErrInvalidSVID", err)
	}

	emptyPEMMat := mustMaterial(t, "spiffe://alpha.test/workload/a")
	emptyPEMMat.FederatedBundlesPEM = map[spiffeid.TrustDomain][]byte{betaTD: nil}
	if _, err := SVIDFromMaterial(emptyPEMMat, alphaTD); !errors.Is(err, spiffe.ErrMissingTrustBundle) {
		t.Fatalf("empty PEM err=%v want ErrMissingTrustBundle", err)
	}

	invalidPEMMat := mustMaterial(t, "spiffe://alpha.test/workload/a")
	invalidPEMMat.FederatedBundlesPEM = map[spiffeid.TrustDomain][]byte{betaTD: []byte("not valid pem")}
	if _, err := SVIDFromMaterial(invalidPEMMat, alphaTD); !errors.Is(err, spiffe.ErrInvalidSVID) {
		t.Fatalf("invalid PEM err=%v want ErrInvalidSVID", err)
	}

	badDERMat := mustMaterial(t, "spiffe://alpha.test/workload/a")
	badDERMat.FederatedBundlesPEM = map[spiffeid.TrustDomain][]byte{
		betaTD: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("corrupt-der")}),
	}
	if _, err := SVIDFromMaterial(badDERMat, alphaTD); !errors.Is(err, spiffe.ErrInvalidSVID) {
		t.Fatalf("bad DER err=%v want ErrInvalidSVID", err)
	}
}

func TestSVIDFromGoSpiffeWithBundleMultiDomain(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")
	emptyTD := spiffeid.RequireTrustDomainFromString("empty.test")

	material := mustMaterial(t, "spiffe://alpha.test/controller/a")
	gosvid, err := gospiffex509svid.Parse(material.CertChainPEM, material.KeyPEM)
	if err != nil {
		t.Fatalf("go-spiffe Parse: %v", err)
	}
	alphaBundle, err := gospiffex509bundle.Parse(alphaTD, material.BundlePEM)
	if err != nil {
		t.Fatalf("x509bundle.Parse(alpha): %v", err)
	}
	betaRoot1, _ := mustRoot(t)
	betaRoot2, _ := mustRoot(t)
	gammaRoot, _ := mustRoot(t)

	set := gospiffex509bundle.NewSet(
		alphaBundle,
		gospiffex509bundle.FromX509Authorities(betaTD, []*x509.Certificate{betaRoot1, betaRoot2}),
		gospiffex509bundle.FromX509Authorities(gammaTD, []*x509.Certificate{gammaRoot}),
		gospiffex509bundle.New(emptyTD),
	)

	svid, err := SVIDFromGoSpiffeWithBundle(gosvid, set, alphaTD)
	if err != nil {
		t.Fatalf("SVIDFromGoSpiffeWithBundle: %v", err)
	}
	if len(svid.Bundle) != 1 {
		t.Fatalf("local Bundle len=%d want 1", len(svid.Bundle))
	}
	if len(svid.FederatedBundles) != 2 {
		t.Fatalf("FederatedBundles len=%d want 2", len(svid.FederatedBundles))
	}
	if _, hasLocal := svid.FederatedBundles[alphaTD]; hasLocal {
		t.Fatal("local TD duplicated in FederatedBundles")
	}
	if _, hasEmpty := svid.FederatedBundles[emptyTD]; hasEmpty {
		t.Fatal("empty non-local bundle should not be populated in FederatedBundles")
	}
	if len(svid.FederatedBundles[betaTD]) != 2 {
		t.Fatalf("beta FederatedBundles len=%d want 2", len(svid.FederatedBundles[betaTD]))
	}
	if len(svid.FederatedBundles[gammaTD]) != 1 || !bytes.Equal(svid.FederatedBundles[gammaTD][0], gammaRoot.Raw) {
		t.Fatal("gamma FederatedBundles mismatch")
	}
}

func TestFileSourceFederatedBundlesCachingAndRotation(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")

	material := mustMaterial(t, "spiffe://alpha.test/agent/node-a")
	certPath := filepath.Join(dir, "svid.pem")
	keyPath := filepath.Join(dir, "key.pem")
	bundlePath := filepath.Join(dir, "bundle.pem")
	betaPath := filepath.Join(dir, "beta-bundle.pem")
	gammaPath := filepath.Join(dir, "gamma-bundle.pem")

	betaRoot1, betaKey1 := mustRoot(t)
	betaRoot2, betaKey2 := mustRoot(t)
	betaRoot3, _ := mustRoot(t)
	gammaRoot, _ := mustRoot(t)

	for path, data := range map[string][]byte{
		certPath:   material.CertChainPEM,
		keyPath:    material.KeyPEM,
		bundlePath: material.BundlePEM,
		betaPath:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: betaRoot1.Raw}),
		gammaPath:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: gammaRoot.Raw}),
	} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	fs := &FileSource{
		CertPath:   certPath,
		KeyPath:    keyPath,
		BundlePath: bundlePath,
		FederatedBundlePaths: map[spiffeid.TrustDomain]string{
			betaTD: betaPath,
		},
		TrustDomain: alphaTD,
	}

	svid1, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID 1: %v", err)
	}
	if len(svid1.FederatedBundles[betaTD]) != 1 || !bytes.Equal(svid1.FederatedBundles[betaTD][0], betaRoot1.Raw) {
		t.Fatal("initial beta federated bundle mismatch")
	}

	// Unchanged files hit the os.Stat cache (identical key pointer).
	svid2, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID 2 (cached): %v", err)
	}
	if svid2.Key != svid1.Key {
		t.Fatal("FileSource reparsed unchanged federated files instead of hitting stat cache")
	}

	// Verify live integration with spiffe.X509Source across atomic rename rotation.
	native := spiffe.NewX509Source(context.Background(), fs)
	betaLeaf1, _ := mustLeaf(t, betaRoot1, betaKey1, "spiffe://beta.test/workload/1")
	betaLeaf2, _ := mustLeaf(t, betaRoot2, betaKey2, "spiffe://beta.test/workload/2")

	b1, err := native.GetX509BundleForTrustDomain(betaTD)
	if err != nil {
		t.Fatalf("GetX509BundleForTrustDomain(beta) 1: %v", err)
	}
	if _, _, err := gospiffex509svid.Verify([]*x509.Certificate{betaLeaf1}, b1); err != nil {
		t.Fatalf("verify betaLeaf1 against initial FileSource bundle: %v", err)
	}

	// Atomic rename rotation of beta federated bundle file.
	tmpPath := filepath.Join(dir, "beta-bundle.pem.next")
	if err := os.WriteFile(tmpPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: betaRoot2.Raw}), 0o600); err != nil {
		t.Fatalf("write tmp: %v", err)
	}
	if err := os.Rename(tmpPath, betaPath); err != nil {
		t.Fatalf("rename: %v", err)
	}

	b2, err := native.GetX509BundleForTrustDomain(betaTD)
	if err != nil {
		t.Fatalf("GetX509BundleForTrustDomain(beta) 2: %v", err)
	}
	if _, _, err := gospiffex509svid.Verify([]*x509.Certificate{betaLeaf2}, b2); err != nil {
		t.Fatalf("verify betaLeaf2 after atomic rename rotation: %v", err)
	}
	if _, _, err := gospiffex509svid.Verify([]*x509.Certificate{betaLeaf1}, b2); err == nil {
		t.Fatal("old betaLeaf1 still verified after federated bundle rotation")
	}

	// In-place overwrite rotation of beta federated bundle file (advance mtime explicitly to guarantee cross-FS determinism).
	betaPEM3 := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: betaRoot3.Raw})
	if err := os.WriteFile(betaPath, betaPEM3, 0o600); err != nil {
		t.Fatalf("overwrite beta: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(betaPath, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	svid3, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID 3 (in-place rotation): %v", err)
	}
	if len(svid3.FederatedBundles[betaTD]) != 1 || !bytes.Equal(svid3.FederatedBundles[betaTD][0], betaRoot3.Raw) {
		t.Fatal("FileSource missed in-place federated bundle rotation")
	}

	// Dynamically adding and removing federated bundle path entries invalidates cache.
	fs.FederatedBundlePaths[gammaTD] = gammaPath
	svid4, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID 4 (added gamma): %v", err)
	}
	if len(svid4.FederatedBundles[gammaTD]) != 1 || !bytes.Equal(svid4.FederatedBundles[gammaTD][0], gammaRoot.Raw) {
		t.Fatal("FileSource missed newly added gamma federated bundle path")
	}

	delete(fs.FederatedBundlePaths, gammaTD)
	svid5, err := fs.GetSVID(context.Background())
	if err != nil {
		t.Fatalf("GetSVID 5 (removed gamma): %v", err)
	}
	if _, exists := svid5.FederatedBundles[gammaTD]; exists {
		t.Fatal("FileSource kept removed gamma federated bundle")
	}

	// Fail-closed error checks.
	badZero := &FileSource{
		CertPath: certPath, KeyPath: keyPath, BundlePath: bundlePath,
		FederatedBundlePaths: map[spiffeid.TrustDomain]string{{}: betaPath},
		TrustDomain:          alphaTD,
	}
	if _, err := badZero.GetSVID(context.Background()); !errors.Is(err, spiffe.ErrInvalidSVID) {
		t.Fatalf("zero TD err=%v want ErrInvalidSVID", err)
	}
	badEmptyPath := &FileSource{
		CertPath: certPath, KeyPath: keyPath, BundlePath: bundlePath,
		FederatedBundlePaths: map[spiffeid.TrustDomain]string{betaTD: ""},
		TrustDomain:          alphaTD,
	}
	if _, err := badEmptyPath.GetSVID(context.Background()); !errors.Is(err, spiffe.ErrMissingTrustBundle) {
		t.Fatalf("empty path err=%v want ErrMissingTrustBundle", err)
	}
	badMissing := &FileSource{
		CertPath: certPath, KeyPath: keyPath, BundlePath: bundlePath,
		FederatedBundlePaths: map[spiffeid.TrustDomain]string{betaTD: filepath.Join(dir, "missing.pem")},
		TrustDomain:          alphaTD,
	}
	if _, err := badMissing.GetSVID(context.Background()); err == nil {
		t.Fatal("missing federated bundle file unexpectedly succeeded")
	}
}

type fakeSPIREWorkloadAPI struct {
	workloadpb.UnimplementedSpiffeWorkloadAPIServer
	resp *workloadpb.X509SVIDResponse
}

func (f *fakeSPIREWorkloadAPI) FetchX509SVID(_ *workloadpb.X509SVIDRequest, stream grpc.ServerStreamingServer[workloadpb.X509SVIDResponse]) error {
	if err := stream.Send(f.resp); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestSPIRESourceFederatedBundles(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")
	missingTD := spiffeid.RequireTrustDomainFromString("missing.test")

	alphaRoot, alphaKey := mustRoot(t)
	alphaLeaf, leafKey := mustLeaf(t, alphaRoot, alphaKey, "spiffe://alpha.test/workload/app")
	leafKeyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	betaRoot, _ := mustRoot(t)
	gammaRoot, _ := mustRoot(t)

	// Unix socket path must remain short on macOS.
	sockDir, err := os.MkdirTemp("/tmp", "fm-spire-fed-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(sockDir)
	sockPath := filepath.Join(sockDir, "api.sock")
	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("Listen unix: %v", err)
	}

	api := &fakeSPIREWorkloadAPI{
		resp: &workloadpb.X509SVIDResponse{
			Svids: []*workloadpb.X509SVID{{
				SpiffeId:    "spiffe://alpha.test/workload/app",
				X509Svid:    alphaLeaf.Raw,
				X509SvidKey: leafKeyDER,
				Bundle:      alphaRoot.Raw,
			}},
			FederatedBundles: map[string][]byte{
				betaTD.IDString():  betaRoot.Raw,
				gammaTD.IDString(): gammaRoot.Raw,
			},
		},
	}
	gs := grpc.NewServer()
	workloadpb.RegisterSpiffeWorkloadAPIServer(gs, api)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	src := &SPIRESource{
		Addr:                  "unix://" + sockPath,
		TrustDomain:           alphaTD,
		FederatedTrustDomains: []spiffeid.TrustDomain{alphaTD, betaTD, gammaTD, betaTD},
	}
	defer src.Close()

	svid, err := src.GetSVID(ctx)
	if err != nil {
		t.Fatalf("SPIRESource.GetSVID: %v", err)
	}
	if len(svid.Bundle) != 1 || !bytes.Equal(svid.Bundle[0], alphaRoot.Raw) {
		t.Fatal("SPIRESource local bundle mismatch")
	}
	if len(svid.FederatedBundles) != 2 {
		t.Fatalf("SPIRESource FederatedBundles len=%d want 2", len(svid.FederatedBundles))
	}
	if len(svid.FederatedBundles[betaTD]) != 1 || !bytes.Equal(svid.FederatedBundles[betaTD][0], betaRoot.Raw) {
		t.Fatal("SPIRESource beta federated bundle mismatch")
	}
	if len(svid.FederatedBundles[gammaTD]) != 1 || !bytes.Equal(svid.FederatedBundles[gammaTD][0], gammaRoot.Raw) {
		t.Fatal("SPIRESource gamma federated bundle mismatch")
	}

	// Zero trust domain in FederatedTrustDomains fails closed.
	src.FederatedTrustDomains = []spiffeid.TrustDomain{{}}
	if _, err := src.GetSVID(ctx); !errors.Is(err, spiffe.ErrInvalidSVID) {
		t.Fatalf("zero federated TD err=%v want ErrInvalidSVID", err)
	}

	// Unserved trust domain fails closed.
	src.FederatedTrustDomains = []spiffeid.TrustDomain{missingTD}
	if _, err := src.GetSVID(ctx); err == nil {
		t.Fatal("SPIRESource unexpectedly succeeded for unserved federated trust domain")
	}
}
