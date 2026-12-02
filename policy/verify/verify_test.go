package verify

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestSnapshotVerifierAcceptsSVIDSignature(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	root, leaf, key := testSVIDChain(t, "spiffe://example.org/example/controller/a", time.Now().UTC())
	sig := snapshot.Signature{
		Algorithm: "spiffe-x509-ed25519",
		KeyID:     "spiffe://example.org/example/controller/a",
		Value:     ed25519.Sign(key, payload),
		CertChain: [][]byte{leaf.Raw},
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	verifier := SnapshotVerifier{
		TrustDomain:          spiffeid.RequireTrustDomainFromString("example.org"),
		Roots:                roots,
		AllowedControllerIDs: []string{"spiffe://example.org/example/controller/a"},
	}
	if err := verifier.VerifyPayload(context.Background(), payload, sig); err != nil {
		t.Fatalf("VerifyPayload signed payload: %v", err)
	}
}

func TestSnapshotVerifierRejectsTamperedSVIDPayload(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	root, leaf, key := testSVIDChain(t, "spiffe://example.org/example/controller/a", time.Now().UTC())
	sig := snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: "spiffe://example.org/example/controller/a", Value: ed25519.Sign(key, payload), CertChain: [][]byte{leaf.Raw}}

	roots := x509.NewCertPool()
	roots.AddCert(root)
	err := (SnapshotVerifier{TrustDomain: spiffeid.RequireTrustDomainFromString("example.org"), Roots: roots}).VerifyPayload(context.Background(), []byte("DSSEv1 tampered"), sig)
	if !strings.Contains(errString(err), ErrVerificationFailed.Error()) {
		t.Fatalf("VerifyPayload tampered err=%v want ErrVerificationFailed", err)
	}
}

func TestSnapshotVerifierRejectsUntrustedController(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	root, leaf, key := testSVIDChain(t, "spiffe://example.org/example/controller/a", time.Now().UTC())
	roots := x509.NewCertPool()
	roots.AddCert(root)
	sig := snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: "spiffe://example.org/example/controller/a", Value: ed25519.Sign(key, payload), CertChain: [][]byte{leaf.Raw}}
	err := (SnapshotVerifier{
		TrustDomain:          spiffeid.RequireTrustDomainFromString("example.org"),
		Roots:                roots,
		AllowedControllerIDs: []string{"spiffe://example.org/example/controller/b"},
	}).VerifyPayload(context.Background(), payload, sig)
	if !strings.Contains(errString(err), "not allowed") {
		t.Fatalf("VerifyPayload untrusted err=%v want not allowed", err)
	}
}

func testSVIDChain(t testing.TB, spiffeID string, now time.Time) (*x509.Certificate, *x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	rootPub, rootKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey root: %v", err)
	}
	rootTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "root"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, rootPub, rootKey)
	if err != nil {
		t.Fatalf("CreateCertificate root: %v", err)
	}
	root, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatalf("ParseCertificate root: %v", err)
	}

	leafPub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey leaf: %v", err)
	}
	uri, err := url.Parse(spiffeID)
	if err != nil {
		t.Fatalf("Parse URI: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "controller"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		URIs:         []*url.URL{uri},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, root, leafPub, rootKey)
	if err != nil {
		t.Fatalf("CreateCertificate leaf: %v", err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatalf("ParseCertificate leaf: %v", err)
	}
	return root, leaf, leafKey
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestSnapshotVerifierRejectsDigestSignatures(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	for _, algorithm := range []string{"", "sha256-content", "unknown"} {
		if err := (SnapshotVerifier{}).VerifyPayload(context.Background(), payload, snapshot.Signature{Algorithm: algorithm, Value: []byte("digest")}); err == nil {
			t.Fatalf("accepted %q", algorithm)
		}
	}
}
