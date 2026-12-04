package spiffe

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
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

func mustLiveRoot(t *testing.T, cn string) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey root: %v", err)
	}
	now := time.Now().UTC()
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatalf("rand serial: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial.Add(serial, big.NewInt(1)),
		Subject:               pkix.Name{CommonName: cn},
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

func mustLiveSVID(t *testing.T, root *x509.Certificate, rootKey *rsa.PrivateKey, rawID string, fed map[spiffeid.TrustDomain][][]byte) SVID {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey leaf: %v", err)
	}
	uri, err := url.Parse(rawID)
	if err != nil {
		t.Fatalf("Parse URI: %v", err)
	}
	now := time.Now().UTC()
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatalf("rand serial: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial.Add(serial, big.NewInt(1)),
		Subject:      pkix.Name{CommonName: rawID},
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
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate leaf: %v", err)
	}
	svid, err := X509SVIDFromCertificates([]*x509.Certificate{leaf}, key, VerifyOptions{})
	if err != nil {
		t.Fatalf("X509SVIDFromCertificates: %v", err)
	}
	svid.Bundle = [][]byte{append([]byte(nil), root.Raw...)}
	svid.FederatedBundles = CloneFederatedBundles(fed)
	return svid
}

func runTLSHandshake(serverCfg, clientCfg *tls.Config) (tls.ConnectionState, tls.ConnectionState, error) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	deadline := time.Now().Add(5 * time.Second)
	_ = c1.SetDeadline(deadline)
	_ = c2.SetDeadline(deadline)

	srv := tls.Server(c1, serverCfg)
	cli := tls.Client(c2, clientCfg)

	var (
		srvErr, cliErr     error
		srvState, cliState tls.ConnectionState
		wg                 sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		srvErr = srv.Handshake()
		if srvErr == nil {
			srvState = srv.ConnectionState()
			// Drain one byte so TLS 1.3 post-handshake client certificate /
			// alert errors surface deterministically on both sides.
			_, _ = srv.Write([]byte("ok"))
		} else {
			_ = srv.Close()
		}
	}()
	go func() {
		defer wg.Done()
		cliErr = cli.Handshake()
		if cliErr == nil {
			cliState = cli.ConnectionState()
			buf := make([]byte, 2)
			if _, err := cli.Read(buf); err != nil {
				cliErr = err
			}
		} else {
			_ = cli.Close()
		}
	}()
	wg.Wait()
	if srvErr != nil || cliErr != nil {
		return srvState, cliState, fmt.Errorf("handshake failed: server=%v client=%v", srvErr, cliErr)
	}
	return srvState, cliState, nil
}

func TestBundleSetAndCloneFederatedBundles(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")

	alphaRoot, alphaKey := mustLiveRoot(t, "alpha-root")
	betaRoot1, _ := mustLiveRoot(t, "beta-root-1")
	betaRoot2, _ := mustLiveRoot(t, "beta-root-2")
	gammaRoot, _ := mustLiveRoot(t, "gamma-root")
	rogueRoot, _ := mustLiveRoot(t, "rogue-alpha-root")

	svid := mustLiveSVID(t, alphaRoot, alphaKey, "spiffe://alpha.test/workload/a", map[spiffeid.TrustDomain][][]byte{
		alphaTD: {rogueRoot.Raw}, // must be ignored; local Bundle is SSOT
		betaTD:  {betaRoot1.Raw, betaRoot2.Raw},
		gammaTD: {gammaRoot.Raw},
	})

	set, err := BundleSet(svid)
	if err != nil {
		t.Fatalf("BundleSet returned error: %v", err)
	}
	if set.Len() != 3 {
		t.Fatalf("BundleSet len=%d want 3", set.Len())
	}
	localBundle, ok := set.Get(alphaTD)
	if !ok || len(localBundle.X509Authorities()) != 1 || !bytes.Equal(localBundle.X509Authorities()[0].Raw, alphaRoot.Raw) {
		t.Fatalf("local bundle overridden or wrong: ok=%v authorities=%d", ok, len(localBundle.X509Authorities()))
	}
	betaBundle, ok := set.Get(betaTD)
	if !ok || len(betaBundle.X509Authorities()) != 2 {
		t.Fatalf("beta bundle wrong: ok=%v authorities=%d", ok, len(betaBundle.X509Authorities()))
	}
	gammaBundle, ok := set.Get(gammaTD)
	if !ok || len(gammaBundle.X509Authorities()) != 1 || !bytes.Equal(gammaBundle.X509Authorities()[0].Raw, gammaRoot.Raw) {
		t.Fatalf("gamma bundle wrong: ok=%v", ok)
	}

	// Fail-closed checks.
	if _, err := BundleSet(SVID{Bundle: [][]byte{alphaRoot.Raw}}); !errors.Is(err, ErrInvalidSVID) {
		t.Fatalf("zero local TD: err=%v want ErrInvalidSVID", err)
	}
	noLocal := svid
	noLocal.Bundle = nil
	if _, err := BundleSet(noLocal); !errors.Is(err, ErrMissingTrustBundle) {
		t.Fatalf("empty local bundle: err=%v want ErrMissingTrustBundle", err)
	}
	zeroFed := svid
	zeroFed.FederatedBundles = map[spiffeid.TrustDomain][][]byte{{}: {betaRoot1.Raw}}
	if _, err := BundleSet(zeroFed); !errors.Is(err, ErrInvalidSVID) {
		t.Fatalf("zero federated TD: err=%v want ErrInvalidSVID", err)
	}
	emptyFed := svid
	emptyFed.FederatedBundles = map[spiffeid.TrustDomain][][]byte{betaTD: {}}
	if _, err := BundleSet(emptyFed); !errors.Is(err, ErrMissingTrustBundle) {
		t.Fatalf("empty federated bundle: err=%v want ErrMissingTrustBundle", err)
	}
	badFed := svid
	badFed.FederatedBundles = map[spiffeid.TrustDomain][][]byte{betaTD: {betaRoot1.Raw, []byte("not-der")}}
	if _, err := BundleSet(badFed); err == nil {
		t.Fatal("BundleSet accepted malformed DER in federated bundle")
	}

	// CloneFederatedBundles deep copy isolation.
	if got := CloneFederatedBundles(nil); got != nil {
		t.Fatalf("CloneFederatedBundles(nil) = %v want nil", got)
	}
	orig := map[spiffeid.TrustDomain][][]byte{betaTD: {append([]byte(nil), betaRoot1.Raw...)}}
	cloned := CloneFederatedBundles(orig)
	orig[betaTD][0][0] ^= 0xff
	orig[gammaTD] = [][]byte{gammaRoot.Raw}
	if !bytes.Equal(cloned[betaTD][0], betaRoot1.Raw) {
		t.Fatal("CloneFederatedBundles did not deep copy DER slice")
	}
	if _, exists := cloned[gammaTD]; exists {
		t.Fatal("CloneFederatedBundles shared outer map")
	}
}

func TestMutualTLSFederationServerAndClientTLSConfig(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")

	alphaRoot, alphaKey := mustLiveRoot(t, "alpha-root")
	betaRoot, betaKey := mustLiveRoot(t, "beta-root")
	gammaRoot, gammaKey := mustLiveRoot(t, "gamma-root")

	srvID := "spiffe://alpha.test/controller/a"
	betaClientID := "spiffe://beta.test/workload/client"
	alphaClientID := "spiffe://alpha.test/workload/local"
	gammaClientID := "spiffe://gamma.test/workload/untrusted"

	srvSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, srvID, map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot.Raw},
	})}
	betaClientSrc := &rotatingSource{svid: mustLiveSVID(t, betaRoot, betaKey, betaClientID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot.Raw},
	})}
	alphaClientSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, alphaClientID, nil)}
	gammaClientSrc := &rotatingSource{svid: mustLiveSVID(t, gammaRoot, gammaKey, gammaClientID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot.Raw},
	})}

	for _, optional := range []bool{false, true} {
		srvCfg, err := ServerTLSConfig(context.Background(), srvSrc, alphaTD.String(), optional)
		if err != nil {
			t.Fatalf("ServerTLSConfig(optional=%v): %v", optional, err)
		}
		betaCliCfg, err := ClientTLSConfig(context.Background(), betaClientSrc, []string{srvID}, betaTD.String())
		if err != nil {
			t.Fatalf("ClientTLSConfig(beta): %v", err)
		}
		srvState, cliState, err := runTLSHandshake(srvCfg, betaCliCfg)
		if err != nil {
			t.Fatalf("federated mTLS handshake(optional=%v) failed: %v", optional, err)
		}
		if len(srvState.VerifiedChains) == 0 {
			t.Fatalf("server VerifiedChains empty for federated client (optional=%v)", optional)
		}
		gotClientID, _, err := PeerIDFromTLS(srvState)
		if err != nil || gotClientID.String() != betaClientID {
			t.Fatalf("server PeerIDFromTLS: id=%v err=%v want %s", gotClientID, err, betaClientID)
		}
		gotServerID, _, err := PeerIDFromTLS(cliState)
		if err != nil || gotServerID.String() != srvID {
			t.Fatalf("client PeerIDFromTLS: id=%v err=%v want %s", gotServerID, err, srvID)
		}

		// Local trust domain client continues to succeed alongside federation.
		alphaCliCfg, err := ClientTLSConfig(context.Background(), alphaClientSrc, []string{srvID}, alphaTD.String())
		if err != nil {
			t.Fatalf("ClientTLSConfig(alpha): %v", err)
		}
		if _, _, err := runTLSHandshake(srvCfg, alphaCliCfg); err != nil {
			t.Fatalf("local mTLS handshake(optional=%v) failed: %v", optional, err)
		}

		// Unfederated trust domain gamma.test must be rejected.
		gammaCliCfg, err := ClientTLSConfig(context.Background(), gammaClientSrc, []string{srvID}, gammaTD.String())
		if err != nil {
			t.Fatalf("ClientTLSConfig(gamma): %v", err)
		}
		if _, _, err := runTLSHandshake(srvCfg, gammaCliCfg); err == nil {
			t.Fatalf("unfederated gamma.test client was unexpectedly accepted (optional=%v)", optional)
		}
	}
}

func TestMutualTLSFederationGoSpiffeMTLSWithX509Source(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")

	alphaRoot, alphaKey := mustLiveRoot(t, "alpha-root")
	betaRoot, betaKey := mustLiveRoot(t, "beta-root")

	srvID := spiffeid.RequireFromString("spiffe://alpha.test/service/api")
	cliID := spiffeid.RequireFromString("spiffe://beta.test/service/web")

	// Server receives beta.test root via both Source and SetFederatedBundles to
	// also verify deduplication and per-TD caching.
	srvSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, srvID.String(), map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot.Raw},
	})}
	srvX509 := NewX509Source(context.Background(), srvSrc)
	srvX509.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot.Raw},
	})

	b1, err := srvX509.GetX509BundleForTrustDomain(betaTD)
	if err != nil {
		t.Fatalf("GetX509BundleForTrustDomain(beta): %v", err)
	}
	if len(b1.X509Authorities()) != 1 {
		t.Fatalf("expected deduplicated beta bundle len=1, got %d", len(b1.X509Authorities()))
	}
	b2, err := srvX509.GetX509BundleForTrustDomain(betaTD)
	if err != nil {
		t.Fatalf("cached GetX509BundleForTrustDomain(beta): %v", err)
	}
	if b1 != b2 {
		t.Fatal("X509Source reparsed unchanged federated bundle instead of hitting cache")
	}

	// Client receives alpha.test root exclusively via SetFederatedBundles.
	cliSrc := &rotatingSource{svid: mustLiveSVID(t, betaRoot, betaKey, cliID.String(), nil)}
	cliX509 := NewX509Source(context.Background(), cliSrc)
	cliX509.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot.Raw},
	})

	srvCfg := tlsconfig.MTLSServerConfig(srvX509, srvX509, tlsconfig.AuthorizeID(cliID))
	cliCfg := tlsconfig.MTLSClientConfig(cliX509, cliX509, tlsconfig.AuthorizeID(srvID))

	srvState, cliState, err := runTLSHandshake(srvCfg, cliCfg)
	if err != nil {
		t.Fatalf("go-spiffe MTLS federated handshake failed: %v", err)
	}
	if got, _, err := PeerIDFromTLS(srvState); err != nil || got != cliID {
		t.Fatalf("server peer=%v err=%v want %v", got, err, cliID)
	}
	if got, _, err := PeerIDFromTLS(cliState); err != nil || got != srvID {
		t.Fatalf("client peer=%v err=%v want %v", got, err, srvID)
	}
}

func TestFederationRejectsCrossTrustDomainForgery(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")

	alphaRoot, alphaKey := mustLiveRoot(t, "alpha-root")
	betaRoot, betaKey := mustLiveRoot(t, "beta-root")

	srvID := "spiffe://alpha.test/controller/a"
	spoofedAlphaID := "spiffe://alpha.test/workload/spoofed"
	spoofedBetaID := "spiffe://beta.test/workload/spoofed"

	// Forged SVID: signed by beta.test CA, but claiming spiffe://alpha.test/workload/spoofed!
	forgedAlphaSVID := mustLiveSVID(t, betaRoot, betaKey, spoofedAlphaID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot.Raw},
	})
	forgedAlphaSVID.Bundle = [][]byte{betaRoot.Raw}

	// Reverse forged SVID: signed by alpha.test CA, claiming spiffe://beta.test/workload/spoofed!
	forgedBetaSVID := mustLiveSVID(t, alphaRoot, alphaKey, spoofedBetaID, map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot.Raw},
	})
	forgedBetaSVID.Bundle = [][]byte{alphaRoot.Raw}

	// 1. ServerTLSConfig (required and optional) MUST reject client cert claiming alpha.test signed by beta.test CA.
	alphaServerSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, srvID, map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot.Raw},
	})}
	forgedClientCert := tls.Certificate{
		Certificate: forgedAlphaSVID.CertChain,
		PrivateKey:  forgedAlphaSVID.Key,
	}
	for _, optional := range []bool{false, true} {
		srvCfg, err := ServerTLSConfig(context.Background(), alphaServerSrc, alphaTD.String(), optional)
		if err != nil {
			t.Fatalf("ServerTLSConfig(optional=%v): %v", optional, err)
		}
		rogueCliCfg := &tls.Config{
			InsecureSkipVerify: true,
			Certificates:       []tls.Certificate{forgedClientCert},
		}
		if _, _, err := runTLSHandshake(srvCfg, rogueCliCfg); err == nil {
			t.Fatalf("SECURITY FAILURE: ServerTLSConfig(optional=%v) accepted alpha.test SVID forged by beta.test CA", optional)
		}
	}

	// 2. ServerTLSConfig MUST also reject reverse forgery (beta.test SVID signed by alpha.test CA).
	srvCfg, err := ServerTLSConfig(context.Background(), alphaServerSrc, alphaTD.String(), false)
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	reverseRogueCliCfg := &tls.Config{
		InsecureSkipVerify: true,
		Certificates: []tls.Certificate{{
			Certificate: forgedBetaSVID.CertChain,
			PrivateKey:  forgedBetaSVID.Key,
		}},
	}
	if _, _, err := runTLSHandshake(srvCfg, reverseRogueCliCfg); err == nil {
		t.Fatal("SECURITY FAILURE: ServerTLSConfig accepted beta.test SVID forged by alpha.test CA")
	}

	// 3. ClientTLSConfig MUST reject server cert claiming alpha.test signed by beta.test CA,
	// even when the spoofed SPIFFE ID is explicitly in the allowed list and alpha/beta are federated.
	alphaClientSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, "spiffe://alpha.test/workload/client", map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot.Raw},
	})}
	cliCfg, err := ClientTLSConfig(context.Background(), alphaClientSrc, []string{spoofedAlphaID}, alphaTD.String())
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}
	rogueSrvCfg := &tls.Config{
		Certificates: []tls.Certificate{forgedClientCert},
	}
	if _, _, err := runTLSHandshake(rogueSrvCfg, cliCfg); err == nil {
		t.Fatal("SECURITY FAILURE: ClientTLSConfig accepted alpha.test server SVID forged by beta.test CA")
	}

	// 4. ClientTLSConfig MUST reject reverse forgery (beta.test server SVID signed by alpha.test CA).
	cliCfgBeta, err := ClientTLSConfig(context.Background(), alphaClientSrc, []string{spoofedBetaID}, alphaTD.String())
	if err != nil {
		t.Fatalf("ClientTLSConfig(beta): %v", err)
	}
	reverseRogueSrvCfg := &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: forgedBetaSVID.CertChain,
			PrivateKey:  forgedBetaSVID.Key,
		}},
	}
	if _, _, err := runTLSHandshake(reverseRogueSrvCfg, cliCfgBeta); err == nil {
		t.Fatal("SECURITY FAILURE: ClientTLSConfig accepted beta.test server SVID forged by alpha.test CA")
	}
}

func TestX509SourceLocalTrustDomainImmutable(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")

	alphaRoot, alphaKey := mustLiveRoot(t, "alpha-root")
	betaRoot, _ := mustLiveRoot(t, "beta-root")
	rogueRoot, rogueKey := mustLiveRoot(t, "rogue-local-override")

	src := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, "spiffe://alpha.test/controller/a", map[spiffeid.TrustDomain][][]byte{
		alphaTD: {rogueRoot.Raw},
	})}
	native := NewX509Source(context.Background(), src)
	native.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{
		alphaTD: {rogueRoot.Raw},
		betaTD:  {betaRoot.Raw},
	})

	localBundle, err := native.GetX509BundleForTrustDomain(alphaTD)
	if err != nil {
		t.Fatalf("GetX509BundleForTrustDomain(alpha): %v", err)
	}
	if got := localBundle.X509Authorities(); len(got) != 1 || !bytes.Equal(got[0].Raw, alphaRoot.Raw) {
		t.Fatalf("local trust domain bundle was modified: count=%d", len(got))
	}

	pool, _, err := native.BundlePool()
	if err != nil {
		t.Fatalf("BundlePool: %v", err)
	}
	wantLocalPool := x509.NewCertPool()
	wantLocalPool.AddCert(alphaRoot)
	if !pool.Equal(wantLocalPool) {
		t.Fatal("BundlePool included non-local or rogue roots")
	}

	fedTDs, err := native.FederatedTrustDomains()
	if err != nil {
		t.Fatalf("FederatedTrustDomains: %v", err)
	}
	if !slices.Equal(fedTDs, []spiffeid.TrustDomain{betaTD}) {
		t.Fatalf("FederatedTrustDomains=%v want [%v]", fedTDs, betaTD)
	}

	_, allTDs, _, err := native.AllRoots()
	if err != nil {
		t.Fatalf("AllRoots: %v", err)
	}
	if !slices.Equal(allTDs, []spiffeid.TrustDomain{alphaTD, betaTD}) {
		t.Fatalf("AllRoots trustDomains=%v want [%v %v]", allTDs, alphaTD, betaTD)
	}

	// Verify live handshake rejects a client signed by rogueRoot claiming alpha.test.
	srvCfg, err := ServerTLSConfigFromX509Source(native, alphaTD.String(), false)
	if err != nil {
		t.Fatalf("ServerTLSConfigFromX509Source: %v", err)
	}
	rogueSVID := mustLiveSVID(t, rogueRoot, rogueKey, "spiffe://alpha.test/workload/evil", nil)
	rogueCliCfg := &tls.Config{
		InsecureSkipVerify: true,
		Certificates: []tls.Certificate{{
			Certificate: rogueSVID.CertChain,
			PrivateKey:  rogueSVID.Key,
		}},
	}
	if _, _, err := runTLSHandshake(srvCfg, rogueCliCfg); err == nil {
		t.Fatal("SECURITY FAILURE: SetFederatedBundles overrode local trust domain CA")
	}
}

func TestFederationLiveRotation(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")

	alphaRoot1, alphaKey1 := mustLiveRoot(t, "alpha-root-1")
	alphaRoot2, alphaKey2 := mustLiveRoot(t, "alpha-root-2")
	betaRoot1, betaKey1 := mustLiveRoot(t, "beta-root-1")
	betaRoot2, betaKey2 := mustLiveRoot(t, "beta-root-2")

	srvID := "spiffe://alpha.test/controller/a"
	cliID := "spiffe://beta.test/workload/client"

	// Part A: Rotation via Source on ServerTLSConfig and ClientTLSConfig.
	srvSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot1, alphaKey1, srvID, map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot1.Raw},
	})}
	cliSrc := &rotatingSource{svid: mustLiveSVID(t, betaRoot1, betaKey1, cliID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot1.Raw},
	})}

	srvCfg, err := ServerTLSConfig(context.Background(), srvSrc, alphaTD.String(), false)
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	cliCfg, err := ClientTLSConfig(context.Background(), cliSrc, []string{srvID}, betaTD.String())
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}

	c1, err := srvCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient 1: %v", err)
	}
	c2, err := srvCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient 2: %v", err)
	}
	if c1 != c2 {
		t.Fatal("ServerTLSConfig rebuilt config when federated bundles were unchanged")
	}
	if _, _, err := runTLSHandshake(srvCfg, cliCfg); err != nil {
		t.Fatalf("initial federated handshake failed: %v", err)
	}

	// Rotate beta.test CA on server Source -> old betaRoot1 client must fail immediately.
	srvSrc.set(mustLiveSVID(t, alphaRoot1, alphaKey1, srvID, map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot2.Raw},
	}))
	c3, err := srvCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient 3: %v", err)
	}
	if c3 == c1 {
		t.Fatal("ServerTLSConfig failed to rebuild config after federated bundle rotation")
	}
	if _, _, err := runTLSHandshake(srvCfg, cliCfg); err == nil {
		t.Fatal("old betaRoot1 client succeeded after server rotated beta.test bundle to betaRoot2")
	}

	// Rotate client SVID to betaRoot2 -> handshake succeeds without recreating either TLS config!
	cliSrc.set(mustLiveSVID(t, betaRoot2, betaKey2, cliID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot1.Raw},
	}))
	if _, _, err := runTLSHandshake(srvCfg, cliCfg); err != nil {
		t.Fatalf("rotated betaRoot2 client handshake failed: %v", err)
	}

	// Rotate alpha.test CA on both server and client's federated bundle -> succeeds immediately!
	srvSrc.set(mustLiveSVID(t, alphaRoot2, alphaKey2, srvID, map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot2.Raw},
	}))
	cliSrc.set(mustLiveSVID(t, betaRoot2, betaKey2, cliID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot2.Raw},
	}))
	if _, _, err := runTLSHandshake(srvCfg, cliCfg); err != nil {
		t.Fatalf("rotated alphaRoot2 handshake failed: %v", err)
	}

	// Remove beta.test federation on server -> beta client immediately rejected.
	srvSrc.set(mustLiveSVID(t, alphaRoot2, alphaKey2, srvID, nil))
	c4, err := srvCfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient 4: %v", err)
	}
	if c4 == c3 {
		t.Fatal("ServerTLSConfig failed to rebuild config after removing federated bundle")
	}
	if _, _, err := runTLSHandshake(srvCfg, cliCfg); err == nil {
		t.Fatal("beta.test client succeeded after beta.test federation was removed")
	}

	// Part B: Dynamic SetFederatedBundles rotation on X509Source + ServerTLSConfigFromX509Source.
	dynSrvSrc := &rotatingSource{svid: mustLiveSVID(t, alphaRoot1, alphaKey1, srvID, nil)}
	dynSrvX509 := NewX509Source(context.Background(), dynSrvSrc)
	dynSrvCfg, err := ServerTLSConfigFromX509Source(dynSrvX509, alphaTD.String(), false)
	if err != nil {
		t.Fatalf("ServerTLSConfigFromX509Source: %v", err)
	}
	dynCliSrc := &rotatingSource{svid: mustLiveSVID(t, betaRoot1, betaKey1, cliID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot1.Raw},
	})}
	dynCliCfg, err := ClientTLSConfig(context.Background(), dynCliSrc, []string{srvID}, betaTD.String())
	if err != nil {
		t.Fatalf("ClientTLSConfig(dyn): %v", err)
	}

	// Before SetFederatedBundles: rejected.
	if _, _, err := runTLSHandshake(dynSrvCfg, dynCliCfg); err == nil {
		t.Fatal("beta.test client succeeded before SetFederatedBundles")
	}
	// Inject betaRoot1 dynamically: succeeds immediately.
	dynSrvX509.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot1.Raw},
	})
	if _, _, err := runTLSHandshake(dynSrvCfg, dynCliCfg); err != nil {
		t.Fatalf("handshake failed after SetFederatedBundles(betaRoot1): %v", err)
	}
	// Rotate dynamically to betaRoot2: old client rejected, rotated client succeeds.
	dynSrvX509.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{
		betaTD: {betaRoot2.Raw},
	})
	if _, _, err := runTLSHandshake(dynSrvCfg, dynCliCfg); err == nil {
		t.Fatal("betaRoot1 client succeeded after SetFederatedBundles rotated to betaRoot2")
	}
	dynCliSrc.set(mustLiveSVID(t, betaRoot2, betaKey2, cliID, map[spiffeid.TrustDomain][][]byte{
		alphaTD: {alphaRoot1.Raw},
	}))
	if _, _, err := runTLSHandshake(dynSrvCfg, dynCliCfg); err != nil {
		t.Fatalf("betaRoot2 client failed after dynamic rotation: %v", err)
	}
	// Clear dynamically: rejected again.
	dynSrvX509.SetFederatedBundles(nil)
	if _, _, err := runTLSHandshake(dynSrvCfg, dynCliCfg); err == nil {
		t.Fatal("betaRoot2 client succeeded after clearing SetFederatedBundles")
	}
}

func TestX509SourceConcurrentFederatedUpdates(t *testing.T) {
	t.Parallel()

	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")

	alphaRoot, alphaKey := mustLiveRoot(t, "alpha-root")
	betaRoot1, _ := mustLiveRoot(t, "beta-root-1")
	betaRoot2, _ := mustLiveRoot(t, "beta-root-2")

	src := &rotatingSource{svid: mustLiveSVID(t, alphaRoot, alphaKey, "spiffe://alpha.test/controller/a", nil)}
	native := NewX509Source(context.Background(), src)
	native.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{betaTD: {betaRoot1.Raw}})

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 50 {
			if i%2 == 0 {
				native.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{betaTD: {betaRoot1.Raw}})
			} else {
				native.SetFederatedBundles(map[spiffeid.TrustDomain][][]byte{betaTD: {betaRoot2.Raw}})
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			if _, err := native.GetX509BundleForTrustDomain(alphaTD); err != nil {
				t.Errorf("local bundle error: %v", err)
				return
			}
			if _, err := native.GetX509BundleForTrustDomain(betaTD); err != nil {
				t.Errorf("beta bundle error: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			if _, _, _, err := native.AllRoots(); err != nil {
				t.Errorf("AllRoots error: %v", err)
				return
			}
			if _, err := native.FederatedTrustDomains(); err != nil {
				t.Errorf("FederatedTrustDomains error: %v", err)
				return
			}
		}
	}()
	wg.Wait()
}
