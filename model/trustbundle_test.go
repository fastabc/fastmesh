package model

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"math/big"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func testRootDER(t *testing.T) []byte {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func TestTrustBundleAndPlanValidation(t *testing.T) {
	t.Parallel()

	der := testRootDER(t)
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")

	valid := TrustBundle{Tenant: "acme", TrustDomain: betaTD, Roots: [][]byte{der}}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid TrustBundle, got %v", err)
	}

	for _, bad := range []TrustBundle{
		{Tenant: "", TrustDomain: betaTD, Roots: [][]byte{der}},
		{Tenant: "acme", TrustDomain: spiffeid.TrustDomain{}, Roots: [][]byte{der}},
		{Tenant: "acme", TrustDomain: betaTD, Roots: nil},
		{Tenant: "acme", TrustDomain: betaTD, Roots: [][]byte{{1, 2, 3}}},
	} {
		if err := bad.Validate(); err == nil {
			t.Fatalf("expected invalid TrustBundle %+v to fail", bad)
		}
	}

	basePlan := Plan{
		Tenant:        "acme",
		NodeID:        "n1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://alpha.test/svc"),
		InputRevision: 1,
		NotAfter:      time.Now().Add(time.Minute),
		TrustBundles:  []PlanTrustBundle{{TrustDomain: betaTD, Roots: [][]byte{der}}},
	}
	if !basePlan.Valid() {
		t.Fatal("expected Plan with valid foreign TrustBundle to be valid")
	}

	// Reject local trust domain override.
	localOverride := basePlan
	localOverride.TrustBundles = []PlanTrustBundle{{TrustDomain: alphaTD, Roots: [][]byte{der}}}
	if localOverride.Valid() {
		t.Fatal("Plan.Valid must reject local trust domain in TrustBundles")
	}

	// Reject duplicate trust domain.
	dup := basePlan
	dup.TrustBundles = []PlanTrustBundle{
		{TrustDomain: betaTD, Roots: [][]byte{der}},
		{TrustDomain: betaTD, Roots: [][]byte{der}},
	}
	if dup.Valid() {
		t.Fatal("Plan.Valid must reject duplicate TrustDomain in TrustBundles")
	}
}
