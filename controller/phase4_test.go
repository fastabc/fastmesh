package controller

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"math/big"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func testSelfSignedCertDER(t *testing.T, cn string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func TestEnsureStoreSchemaSharedStore(t *testing.T) {
	ctx := context.Background()

	t.Run("shared-store-with-host-objects-succeeds", func(t *testing.T) {
		st := memory.New()
		if _, err := st.PutObject(ctx, store.Object{
			Key:  store.ObjectKey{Tenant: "default", Kind: "TenantMetadata", Name: "default"},
			Data: []byte(`{"name":"default"}`),
		}); err != nil {
			t.Fatal(err)
		}
		if err := EnsureStoreSchema(ctx, st); err != nil {
			t.Fatalf("EnsureStoreSchema on shared store = %v, want nil", err)
		}
		// Idempotent second call.
		if err := EnsureStoreSchema(ctx, st); err != nil {
			t.Fatalf("second EnsureStoreSchema = %v, want nil", err)
		}
	})

	t.Run("unversioned-store-with-mesh-objects-rejected", func(t *testing.T) {
		st := memory.New()
		if _, err := st.PutObject(ctx, store.Object{
			Key:  store.ObjectKey{Tenant: "default", Kind: model.ServiceKind, Name: "payments"},
			Data: []byte(`{}`),
		}); err != nil {
			t.Fatal(err)
		}
		if err := EnsureStoreSchema(ctx, st); !errors.Is(err, ErrStoreSchema) {
			t.Fatalf("EnsureStoreSchema on unversioned mesh store = %v, want ErrStoreSchema", err)
		}
	})
}

func TestListResourcesAndExportSpecIdempotency(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	if err := EnsureStoreSchema(ctx, st); err != nil {
		t.Fatal(err)
	}

	leader, err := New(Config{
		ID:          "ctrl-leader",
		TrustDomain: "example.org",
		Objects:     st,
		Leases:      st,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}

	follower, err := New(Config{
		ID:          "ctrl-follower",
		TrustDomain: "example.org",
		Objects:     st,
		Leases:      st,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if follower.Active() {
		t.Fatal("expected follower to be standby")
	}

	webID := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/web")
	apiID := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/api")
	partnerTD := spiffeid.RequireTrustDomainFromString("partner.org")
	rootDER := testSelfSignedCertDER(t, "partner-root")

	spec1 := MeshSpec{
		Tenant: "acme",
		Groups: []model.PrincipalGroup{
			{Tenant: "acme", Name: "frontends", Members: []spiffeid.ID{webID}},
		},
		TrustBundles: []model.TrustBundle{
			{Tenant: "acme", TrustDomain: partnerTD, Roots: [][]byte{rootDER}},
		},
		Services: []ServiceSpec{
			{
				Name:       "payments",
				Ports:      []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
				RequiresL7: true,
				Providers:  []string{apiID.String()},
				Allow: []AllowRule{
					{
						Name:       "allow-frontends-get",
						Group:      "frontends",
						Port:       "http",
						Action:     model.ActionAllow,
						Method:     "GET",
						PathPrefix: "/v1/payments",
					},
				},
				Traffic: &model.TrafficConfig{
					Timeout: &model.TimeoutPolicy{Connect: 2 * time.Second, Request: 5 * time.Second},
				},
				PortTraffic: map[string]*model.TrafficConfig{
					"http": {
						Retry: &model.RetryPolicy{MaxAttempts: 3, Backoff: 50 * time.Millisecond},
					},
				},
			},
		},
	}

	if err := leader.Apply(ctx, spec1); err != nil {
		t.Fatalf("Apply(spec1) = %v", err)
	}

	// Verify all 5 new List* methods work on the standby follower without leader lease.
	groups, err := follower.ListPrincipalGroups(ctx, "acme")
	if err != nil || len(groups) != 1 || groups[0].Name != "frontends" {
		t.Fatalf("ListPrincipalGroups = %v, %v", groups, err)
	}
	binds, err := follower.ListBindPolicies(ctx, "acme")
	if err != nil || len(binds) != 1 || binds[0].Service != "payments" {
		t.Fatalf("ListBindPolicies = %v, %v", binds, err)
	}
	authz, err := follower.ListAuthorizationPolicies(ctx, "acme")
	if err != nil || len(authz) != 1 || authz[0].Name != "allow-frontends-get" {
		t.Fatalf("ListAuthorizationPolicies = %v, %v", authz, err)
	}
	traffic, err := follower.ListTrafficPolicies(ctx, "acme")
	if err != nil || len(traffic) != 2 {
		t.Fatalf("ListTrafficPolicies = %v, %v", traffic, err)
	}
	bundles, err := follower.ListTrustBundles(ctx, "acme")
	if err != nil || len(bundles) != 1 || bundles[0].TrustDomain != partnerTD {
		t.Fatalf("ListTrustBundles = %v, %v", bundles, err)
	}

	// Verify ExportSpec -> DryRunApply produces ZERO diff (strict idempotency).
	exported, err := follower.ExportSpec(ctx, "acme")
	if err != nil {
		t.Fatalf("ExportSpec = %v", err)
	}
	dryRun, err := follower.DryRunApply(ctx, exported)
	if err != nil {
		t.Fatalf("DryRunApply(exported) = %v", err)
	}
	if !dryRun.Valid || len(dryRun.Changes) != 0 {
		t.Fatalf("DryRunApply(exported) = %+v, want Valid=true and 0 changes", dryRun)
	}
}

func TestOverviewDryRunWarningsAndExplainPlan(t *testing.T) {
	ctx := context.Background()
	st := memory.New()
	if err := EnsureStoreSchema(ctx, st); err != nil {
		t.Fatal(err)
	}

	leader, err := New(Config{
		ID:          "ctrl-1",
		TrustDomain: "example.org",
		Objects:     st,
		Leases:      st,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}

	follower, err := New(Config{
		ID:          "ctrl-2",
		TrustDomain: "example.org",
		Objects:     st,
		Leases:      st,
		DevInsecure: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	webID := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/web")
	apiID := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/api")

	if err := leader.Apply(ctx, MeshSpec{
		Tenant: "default",
		Services: []ServiceSpec{
			{
				Name:      "payments",
				Ports:     []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
				Providers: []string{apiID.String()},
				Allow:     []AllowRule{{Name: "allow-web", From: webID.String(), Port: "http"}},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Seed a node and a live endpoint with NodeID.
	nodeRec := model.Node{
		ID:         "node-web-1",
		Name:       "web-1",
		Tenant:     "default",
		WorkloadID: webID,
		Intent:     model.IntentActive,
		ManagedLabels: map[string]string{
			model.CellLabel: "cell-a",
		},
	}
	nodeData, err := json.Marshal(nodeRec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutObject(ctx, store.Object{Key: storekeys.Node(nodeRec.ID), Data: nodeData}); err != nil {
		t.Fatal(err)
	}

	epRec := endpoint.Record{
		NodeID: "node-api-1",
		Endpoint: model.Endpoint{
			Tenant:         "default",
			Service:        "payments",
			Port:           "http",
			InstanceID:     "inst-1",
			Owner:          apiID,
			Address:        netip.MustParseAddrPort("10.0.0.10:8080"),
			Ready:          true,
			Serving:        true,
			LeaseExpiresAt: time.Now().UTC().Add(time.Minute),
			Generation:     1,
			Cell:           "cell-a",
		},
	}
	epKey := storekeys.Endpoint("default", "payments", apiID, "inst-1")
	epData, err := json.Marshal(epRec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutObject(ctx, store.Object{Key: epKey, Data: epData}); err != nil {
		t.Fatal(err)
	}

	// Overview on follower should see cluster state including EndpointSummary.NodeID.
	ov, err := follower.Overview(ctx, "default")
	if err != nil {
		t.Fatalf("Overview = %v", err)
	}
	if ov.Counts.Services != 1 || ov.Counts.EndpointsTotal != 1 || ov.Counts.EndpointsHealthy != 1 {
		t.Fatalf("unexpected overview counts: %+v", ov.Counts)
	}
	if len(ov.Endpoints) != 1 || ov.Endpoints[0].NodeID != "node-api-1" {
		t.Fatalf("overview endpoints = %+v, want NodeID=node-api-1", ov.Endpoints)
	}
	if ov.Nodes.Total != 1 || ov.Nodes.Active != 1 {
		t.Fatalf("overview nodes = %+v, want total=1 active=1", ov.Nodes)
	}
	if ov.LocalReplica.ConnectedNodes != 0 {
		t.Fatalf("expected 0 connected nodes on local replica, got %d", ov.LocalReplica.ConnectedNodes)
	}

	// DryRunApply deleting the service should emit warnings on follower.
	dry, err := follower.DryRunApply(ctx, MeshSpec{Tenant: "default"})
	if err != nil {
		t.Fatalf("DryRunApply(empty) = %v", err)
	}
	if !dry.Valid || len(dry.Changes) != 3 {
		t.Fatalf("DryRunApply(empty) = %+v, want 3 delete changes", dry)
	}
	warningCodes := map[string]bool{}
	for _, w := range dry.Warnings {
		warningCodes[w.Code] = true
	}
	for _, want := range []string{"service_cascade_delete", "bind_policy_has_live_endpoints", "authz_policy_removed"} {
		if !warningCodes[want] {
			t.Errorf("missing warning %q in %+v", want, dry.Warnings)
		}
	}

	// ExplainPlan should compile exact plan for node-web-1.
	exp, err := follower.ExplainPlan(ctx, "node-web-1")
	if err != nil {
		t.Fatalf("ExplainPlan = %v", err)
	}
	if exp.NodeID != "node-web-1" || exp.Cell != "cell-a" || len(exp.Plan.Outbound) != 1 {
		t.Fatalf("unexpected ExplainPlan: %+v", exp)
	}
	if len(exp.Plan.Outbound[0].Endpoints) != 1 || exp.Plan.Outbound[0].Endpoints[0].InstanceID != "inst-1" {
		t.Fatalf("unexpected ExplainPlan outbound endpoints: %+v", exp.Plan.Outbound[0].Endpoints)
	}
}
