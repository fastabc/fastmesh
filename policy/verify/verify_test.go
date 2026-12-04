package verify

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestPayloadVerifierAcceptsSVIDSignature(t *testing.T) {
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
	verifier := PayloadVerifier{
		TrustDomain:          spiffeid.RequireTrustDomainFromString("example.org"),
		Roots:                roots,
		AllowedControllerIDs: []string{"spiffe://example.org/example/controller/a"},
	}
	if err := verifier.VerifyPayload(context.Background(), payload, sig); err != nil {
		t.Fatalf("VerifyPayload signed payload: %v", err)
	}
}

func TestPayloadVerifierRejectsTamperedSVIDPayload(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	root, leaf, key := testSVIDChain(t, "spiffe://example.org/example/controller/a", time.Now().UTC())
	sig := snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: "spiffe://example.org/example/controller/a", Value: ed25519.Sign(key, payload), CertChain: [][]byte{leaf.Raw}}

	roots := x509.NewCertPool()
	roots.AddCert(root)
	err := (PayloadVerifier{TrustDomain: spiffeid.RequireTrustDomainFromString("example.org"), Roots: roots}).VerifyPayload(context.Background(), []byte("DSSEv1 tampered"), sig)
	if !strings.Contains(errString(err), ErrVerificationFailed.Error()) {
		t.Fatalf("VerifyPayload tampered err=%v want ErrVerificationFailed", err)
	}
}

func TestPayloadVerifierRejectsUntrustedController(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	root, leaf, key := testSVIDChain(t, "spiffe://example.org/example/controller/a", time.Now().UTC())
	roots := x509.NewCertPool()
	roots.AddCert(root)
	sig := snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: "spiffe://example.org/example/controller/a", Value: ed25519.Sign(key, payload), CertChain: [][]byte{leaf.Raw}}
	err := (PayloadVerifier{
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

func TestPayloadVerifierRejectsDigestSignatures(t *testing.T) {
	payload := []byte("DSSEv1 test payload")
	for _, algorithm := range []string{"", "sha256-content", "unknown"} {
		if err := (PayloadVerifier{}).VerifyPayload(context.Background(), payload, snapshot.Signature{Algorithm: algorithm, Value: []byte("digest")}); err == nil {
			t.Fatalf("accepted %q", algorithm)
		}
	}
}

// TestPlanBodySigningPayloadGolden freezes the DSSEv1 PAE byte layout for
// signed plan payloads across upcoming refactors.
func TestPlanBodySigningPayloadGolden(t *testing.T) {
	body := []byte(`{"tenant":"default","node_id":"node-1"}`)
	got, err := PlanBodySigningPayload(model.PlanTypeURL, body)
	if err != nil {
		t.Fatalf("PlanBodySigningPayload failed: %v", err)
	}
	want := []byte("DSSEv1 16 fastmesh.plan.v2 39 " + `{"tenant":"default","node_id":"node-1"}`)
	if !bytes.Equal(got, want) {
		t.Fatalf("signing payload = %q, want %q", got, want)
	}
}

func TestStoredPlanVerificationOnlyRecoversExpiredLeaf(t *testing.T) {
	for _, kind := range []string{"expired-leaf", "not-yet-valid-leaf", "expired-root", "expired-intermediate", "not-yet-valid-intermediate", "wrong-roots", "wrong-controller", "wrong-domain", "bad-signature", "bad-body", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			now := time.Now()
			pub, rootKey, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			root := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
			if kind == "expired-root" {
				root.NotAfter = now.Add(-30 * time.Second)
			}
			der, err := x509.CreateCertificate(rand.Reader, root, root, pub, rootKey)
			if err != nil {
				t.Fatal(err)
			}
			root, err = x509.ParseCertificate(der)
			if err != nil {
				t.Fatal(err)
			}
			roots := x509.NewCertPool()
			roots.AddCert(root)
			parent, parentKey := root, rootKey
			var intermediates [][]byte
			if kind == "expired-intermediate" || kind == "not-yet-valid-intermediate" {
				pub, key, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				cert := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: root.NotBefore, NotAfter: now.Add(-30 * time.Second), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
				if kind == "not-yet-valid-intermediate" {
					cert.NotBefore, cert.NotAfter = now.Add(time.Minute), root.NotAfter
				}
				der, err := x509.CreateCertificate(rand.Reader, cert, root, pub, rootKey)
				if err != nil {
					t.Fatal(err)
				}
				parent, err = x509.ParseCertificate(der)
				if err != nil {
					t.Fatal(err)
				}
				parentKey, intermediates = key, [][]byte{der}
			}
			pub, key, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			uri, err := url.Parse("spiffe://test/controller")
			if err != nil {
				t.Fatal(err)
			}
			leaf := &x509.Certificate{SerialNumber: big.NewInt(3), NotBefore: root.NotBefore, NotAfter: now.Add(-time.Minute), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, URIs: []*url.URL{uri}}
			if kind == "not-yet-valid-leaf" {
				leaf.NotBefore, leaf.NotAfter = now.Add(time.Minute), now.Add(time.Hour)
			}
			der, err = x509.CreateCertificate(rand.Reader, leaf, parent, pub, parentKey)
			if err != nil {
				t.Fatal(err)
			}
			leaf, err = x509.ParseCertificate(der)
			if err != nil {
				t.Fatal(err)
			}
			body := []byte("exact stored body")
			payload, err := PlanBodySigningPayload(model.PlanTypeURL, body)
			if err != nil {
				t.Fatal(err)
			}
			sig := snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: uri.String(), CertChain: append([][]byte{der}, intermediates...), Value: ed25519.Sign(key, payload)}
			v := PayloadVerifier{Roots: roots, TrustDomain: spiffeid.RequireTrustDomainFromString("test"), AllowedControllerIDs: []string{uri.String()}}
			ctx := context.Background()
			switch kind {
			case "wrong-roots":
				v.Roots = x509.NewCertPool()
			case "wrong-controller":
				v.AllowedControllerIDs = []string{"spiffe://test/other"}
			case "wrong-domain":
				v.TrustDomain = spiffeid.RequireTrustDomainFromString("other")
			case "bad-signature":
				sig.Value[0] ^= 1
			case "bad-body":
				body[0] ^= 1
			case "canceled":
				canceled, stop := context.WithCancel(ctx)
				stop()
				ctx = canceled
			}
			deadline, err := StoredPlanBody(ctx, model.PlanTypeURL, body, sig, v)
			if kind == "expired-leaf" {
				if err != nil || !deadline.Equal(leaf.NotAfter) {
					t.Fatalf("historical verification deadline=%v err=%v", deadline, err)
				}
				if err := PlanBody(ctx, model.PlanTypeURL, body, sig, v); !errors.Is(err, ErrVerificationFailed) {
					t.Fatalf("network verification accepted historical input: %v", err)
				}
			} else if err == nil {
				t.Fatalf("historical verification bypassed %s: deadline=%v", kind, deadline)
			}
		})
	}
}

func TestRestoreRejectsV1Envelope(t *testing.T) {
	v1TypeURL := strings.TrimSuffix(model.PlanTypeURL, ".v2") + ".v1"
	if v1TypeURL == model.PlanTypeURL {
		t.Fatalf("failed to derive legacy v1 typeURL from %q", model.PlanTypeURL)
	}
	body := []byte(`{"header":{"tenant":"default","node_id":"node-1","workload_id":"spiffe://example.org/workload/a","input_revision":1,"not_after":"2030-01-01T00:00:00Z","topology_hash":"sha256:abc"},"topology":{"inbound":[],"outbound":[]}}`)
	controllerID := "spiffe://example.org/example/controller/a"
	root, leaf, key := testSVIDChain(t, controllerID, time.Now().UTC())
	roots := x509.NewCertPool()
	roots.AddCert(root)
	v := PayloadVerifier{
		TrustDomain:          spiffeid.RequireTrustDomainFromString("example.org"),
		Roots:                roots,
		AllowedControllerIDs: []string{controllerID},
	}
	// Construct a legitimately signed v1 DSSE PAE payload so rejection is
	// strictly caused by the unsupported v1 contract typeURL.
	pae := append([]byte(fmt.Sprintf("DSSEv1 %d %s %d ", len(v1TypeURL), v1TypeURL, len(body))), body...)
	sig := snapshot.Signature{
		Algorithm: "spiffe-x509-ed25519",
		KeyID:     controllerID,
		Value:     ed25519.Sign(key, pae),
		CertChain: [][]byte{leaf.Raw},
	}
	if _, err := StoredPlanBody(context.Background(), v1TypeURL, body, sig, v); !errors.Is(err, ErrVerificationFailed) || !strings.Contains(err.Error(), "unsupported raw plan type") {
		t.Fatalf("StoredPlanBody(%q) = %v, want ErrVerificationFailed containing %q", v1TypeURL, err, "unsupported raw plan type")
	}
	if err := PlanBody(context.Background(), v1TypeURL, body, sig, v); !errors.Is(err, ErrVerificationFailed) || !strings.Contains(err.Error(), "unsupported raw plan type") {
		t.Fatalf("PlanBody(%q) = %v, want ErrVerificationFailed containing %q", v1TypeURL, err, "unsupported raw plan type")
	}
}

func TestPlanBodySizeBeforeSigningPayload(t *testing.T) {
	for _, n := range []int{model.MaxPlanBodyBytes - 1, model.MaxPlanBodyBytes, model.MaxPlanBodyBytes + 1} {
		payload, err := PlanBodySigningPayload(model.PlanTypeURL, make([]byte, n))
		if n > model.MaxPlanBodyBytes {
			if !errors.Is(err, model.ErrPlanTooLarge) || payload != nil {
				t.Fatalf("oversize: %v", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
}
