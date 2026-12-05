package spiffe

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type staticSource struct{ svid SVID }

func (s staticSource) GetSVID(context.Context) (SVID, error) { return s.svid, nil }

func testIssueSource(t *testing.T, issuer X509Issuer, id spiffeid.ID) Source {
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
	return staticSource{svid: SVID{
		ID:        id,
		NotBefore: leaf.NotBefore,
		NotAfter:  leaf.NotAfter,
		CertChain: chain,
		Bundle:    [][]byte{issuer.Chain[len(issuer.Chain)-1].Raw},
		Key:       key,
	}}
}

func newTestIssuer(t *testing.T) X509Issuer {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-root"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return X509Issuer{Chain: []*x509.Certificate{caCert}, Key: caKey, TTL: time.Hour}
}

func TestEnvelopeSignVerifyAndReplayProtection(t *testing.T) {
	ctx := context.Background()
	issuer := newTestIssuer(t)
	signerID := spiffeid.RequireFromString("spiffe://example.org/controller/ctrl-1")
	verifierID := spiffeid.RequireFromString("spiffe://example.org/agent/edge-1")

	signerSrc := testIssueSource(t, issuer, signerID)
	verifierSrc := testIssueSource(t, issuer, verifierID)

	payload := []byte(`{"snapshot_epoch":42,"routes":["a","b"]}`)
	env, err := SignEnvelope(ctx, signerSrc, "fastgate.snapshot.v1", payload)
	if err != nil {
		t.Fatalf("SignEnvelope = %v", err)
	}

	gotID, err := VerifyEnvelope(ctx, verifierSrc, env, VerifyEnvelopeOptions{
		ExpectedPayloadType: "fastgate.snapshot.v1",
		AllowedSignerIDs:    []string{signerID.String()},
	})
	if err != nil {
		t.Fatalf("VerifyEnvelope = %v", err)
	}
	if gotID != signerID {
		t.Fatalf("signer = %s, want %s", gotID, signerID)
	}

	// Cross-PayloadType replay must be rejected.
	if _, err := VerifyEnvelope(ctx, verifierSrc, env, VerifyEnvelopeOptions{
		ExpectedPayloadType: "fastmesh.plan.v1",
	}); !errors.Is(err, ErrEnvelopeVerification) {
		t.Fatalf("cross-payload-type verify = %v, want ErrEnvelopeVerification", err)
	}

	// Disallowed signer must be rejected.
	if _, err := VerifyEnvelope(ctx, verifierSrc, env, VerifyEnvelopeOptions{
		ExpectedPayloadType: "fastgate.snapshot.v1",
		AllowedSignerIDs:    []string{"spiffe://example.org/controller/other"},
	}); !errors.Is(err, ErrEnvelopeVerification) {
		t.Fatalf("disallowed signer verify = %v, want ErrEnvelopeVerification", err)
	}

	// Tampered payload must be rejected.
	tampered := env
	tampered.Payload = []byte(`{"snapshot_epoch":43}`)
	if _, err := VerifyEnvelope(ctx, verifierSrc, tampered, VerifyEnvelopeOptions{
		ExpectedPayloadType: "fastgate.snapshot.v1",
	}); !errors.Is(err, ErrEnvelopeVerification) {
		t.Fatalf("tampered payload verify = %v, want ErrEnvelopeVerification", err)
	}
}
