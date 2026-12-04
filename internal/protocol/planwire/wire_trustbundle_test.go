package planwire

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func testCertDER(t *testing.T) []byte {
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

func TestDecodePlanBodyTrustBundlesRoundTripAndFailClosed(t *testing.T) {
	t.Parallel()

	der := testCertDER(t)
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	p := model.Plan{
		Tenant:        "acme",
		NodeID:        "n1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://alpha.test/server"),
		InputRevision: 1,
		NotAfter:      time.Now().Add(time.Minute),
		TrustBundles:  []model.PlanTrustBundle{{TrustDomain: betaTD, Roots: [][]byte{der}}},
	}
	p.TopologyHash = compiler.ComputeTopologyHash(p)

	raw, err := json.Marshal(FromPlan(p))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodePlanBody(raw)
	if err != nil {
		t.Fatalf("DecodePlanBody failed: %v", err)
	}
	if len(decoded.TrustBundles) != 1 || decoded.TrustBundles[0].TrustDomain != betaTD {
		t.Fatalf("unexpected decoded TrustBundles: %+v", decoded.TrustBundles)
	}

	// Reject local trust domain override, duplicate TD, corrupt DER, and unknown JSON key.
	mutate := func(tb []any) []byte {
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		doc["topology"].(map[string]any)["trust_bundles"] = tb
		b, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	cases := map[string][]any{
		"local-td-override": {map[string]any{"trust_domain": "alpha.test", "roots": [][]byte{der}}},
		"duplicate-td": {
			map[string]any{"trust_domain": "beta.test", "roots": [][]byte{der}},
			map[string]any{"trust_domain": "beta.test", "roots": [][]byte{der}},
		},
		"corrupt-der": {map[string]any{"trust_domain": "beta.test", "roots": [][]byte{{9, 9, 9}}}},
		"unknown-key": {map[string]any{"trust_domain": "beta.test", "roots": [][]byte{der}, "extra": true}},
	}
	for name, tb := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodePlanBody(mutate(tb)); err == nil {
				t.Fatalf("DecodePlanBody accepted %s", name)
			}
		})
	}
}
