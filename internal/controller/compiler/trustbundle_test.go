package compiler

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"math/big"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func testCA(t *testing.T, serial int64) []byte {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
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

func TestLeastPrivilegeTrustBundleProjection(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	alphaTD := spiffeid.RequireTrustDomainFromString("alpha.test")
	betaTD := spiffeid.RequireTrustDomainFromString("beta.test")
	gammaTD := spiffeid.RequireTrustDomainFromString("gamma.test")

	alphaDER := testCA(t, 1)
	betaDER := testCA(t, 2)
	gammaDER := testCA(t, 3)

	serverAlpha := spiffeid.RequireFromString("spiffe://alpha.test/server")
	callerBeta := spiffeid.RequireFromString("spiffe://beta.test/caller")
	isolatedAlpha := spiffeid.RequireFromString("spiffe://alpha.test/isolated")

	st := State{
		Services: map[string]CompiledService{
			"api": {
				Spec: model.Service{
					Tenant: "acme",
					Name:   "api",
					Ports:  []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
				},
			},
		},
		BindPolicies: []model.BindPolicy{
			{Tenant: "acme", Name: "b1", Service: "api", Principal: model.Principal{ID: serverAlpha}},
		},
		AuthorizationPolicies: []model.AuthorizationPolicy{
			{Tenant: "acme", Name: "a1", Service: "api", Source: model.Principal{ID: callerBeta}},
		},
		TrustBundles: map[spiffeid.TrustDomain]model.TrustBundle{
			alphaTD: {Tenant: "acme", TrustDomain: alphaTD, Roots: [][]byte{alphaDER}},
			betaTD:  {Tenant: "acme", TrustDomain: betaTD, Roots: [][]byte{betaDER}},
			gammaTD: {Tenant: "acme", TrustDomain: gammaTD, Roots: [][]byte{gammaDER}},
		},
	}
	st.buildIndexes("acme")

	// Server in alpha.test receives ONLY beta.test (referenced in Inbound Allow), NEVER alpha.test or unused gamma.test.
	pServer, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n-server", WorkloadID: serverAlpha}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(pServer.TrustBundles) != 1 || pServer.TrustBundles[0].TrustDomain != betaTD {
		t.Fatalf("server TrustBundles = %+v, want only beta.test", pServer.TrustBundles)
	}

	// Caller in beta.test receives ONLY alpha.test (referenced in Outbound Owners), NEVER beta.test or unused gamma.test.
	pCaller, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n-caller", WorkloadID: callerBeta}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(pCaller.TrustBundles) != 1 || pCaller.TrustBundles[0].TrustDomain != alphaTD {
		t.Fatalf("caller TrustBundles = %+v, want only alpha.test", pCaller.TrustBundles)
	}

	// Isolated node in alpha.test receives NO foreign trust bundles.
	pIsolated, err := Compile(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n-iso", WorkloadID: isolatedAlpha}, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(pIsolated.TrustBundles) != 0 {
		t.Fatalf("isolated node TrustBundles = %+v, want empty", pIsolated.TrustBundles)
	}

	// TopologyHash includes TrustBundles and is order-independent.
	p1 := pServer
	p1.TrustBundles = []model.PlanTrustBundle{
		{TrustDomain: betaTD, Roots: [][]byte{betaDER}},
		{TrustDomain: gammaTD, Roots: [][]byte{gammaDER}},
	}
	p2 := pServer
	p2.TrustBundles = []model.PlanTrustBundle{
		{TrustDomain: gammaTD, Roots: [][]byte{gammaDER}},
		{TrustDomain: betaTD, Roots: [][]byte{betaDER}},
	}
	if ComputeTopologyHash(p1) != ComputeTopologyHash(p2) {
		t.Fatal("ComputeTopologyHash not order-independent for TrustBundles")
	}
	if ComputeTopologyHash(pServer) == ComputeTopologyHash(p1) {
		t.Fatal("ComputeTopologyHash did not change when TrustBundles changed")
	}
}
