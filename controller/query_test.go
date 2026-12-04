package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func putQueryServiceObject(t *testing.T, s store.ObjectStore, key store.ObjectKey, data []byte) {
	t.Helper()
	if _, err := s.PutObject(context.Background(), store.Object{Key: key, Data: data}); err != nil {
		t.Fatalf("PutObject(%+v): %v", key, err)
	}
}

func putQueryService(t *testing.T, s store.ObjectStore, svc model.Service) {
	t.Helper()
	data, err := json.Marshal(storedSpec[model.Service]{Spec: svc})
	if err != nil {
		t.Fatal(err)
	}
	putQueryServiceObject(t, s, store.ObjectKey{
		Tenant: svc.Tenant,
		Kind:   model.ServiceKind,
		Name:   svc.Name,
	}, data)
}

func putQueryNode(t *testing.T, s store.ObjectStore, n model.Node) {
	t.Helper()
	data, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	putQueryServiceObject(t, s, storekeys.Node(n.ID), data)
}

func putQueryEndpointRecord(t *testing.T, s store.ObjectStore, rec endpoint.Record) {
	t.Helper()
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	e := rec.Endpoint
	putQueryServiceObject(t, s, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID), data)
}

type failingListStore struct {
	*memory.Store
	listErr error
}

func (s *failingListStore) ListObjects(ctx context.Context, tenant, kind string) ([]store.Object, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.Store.ListObjects(ctx, tenant, kind)
}

func TestListServices(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	c, err := New(Config{ID: "query-svc", Objects: s, Leases: s, DevInsecure: true})
	if err != nil {
		t.Fatal(err)
	}

	// Empty store returns a non-nil empty slice.
	empty, err := c.ListServices(ctx, "")
	if err != nil {
		t.Fatalf("ListServices(empty): %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("ListServices(empty) = %#v, want non-nil empty slice", empty)
	}

	// Invalid tenant names are rejected before reading store.
	for _, bad := range []string{"bad tenant", "a/b", "*", "a?b", "a\\b", "a\nb"} {
		got, err := c.ListServices(ctx, bad)
		if !errors.Is(err, model.ErrInvalid) || got != nil {
			t.Fatalf("ListServices(%q) = (%v, %v), want (nil, model.ErrInvalid)", bad, got, err)
		}
	}

	// Seed valid services across multiple tenants in unsorted insertion order.
	services := []model.Service{
		{Tenant: "zeta", Name: "z-svc", Ports: []model.ServicePort{{Name: "tcp", Number: 9000, Protocol: model.ProtocolTCP}}},
		{Tenant: "zeta", Name: "a-svc", Ports: []model.ServicePort{{Name: "grpc", Number: 50051, Protocol: model.ProtocolGRPC}}, RequiresL7: true},
		{Tenant: "alpha", Name: "payments", Ports: []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}, {Name: "metrics", Number: 9090, Protocol: model.ProtocolHTTP}}},
		{Tenant: "alpha", Name: "auth", Ports: []model.ServicePort{{Name: "grpc", Number: 443, Protocol: model.ProtocolGRPC}}},
		{Tenant: model.DefaultTenant, Name: "api", Ports: []model.ServicePort{{Name: "http", Number: 80, Protocol: model.ProtocolHTTP}}},
	}
	for _, svc := range services {
		putQueryService(t, s, svc)
	}

	// Inject malformed / invalid / mismatched objects that must be isolated and skipped.
	putQueryServiceObject(t, s, store.ObjectKey{Tenant: "alpha", Kind: model.ServiceKind, Name: "corrupt-json"}, []byte("{not-json"))
	invalidSpecBytes, _ := json.Marshal(storedSpec[model.Service]{
		Spec: model.Service{Tenant: "alpha", Name: "no-ports", Ports: nil},
	})
	putQueryServiceObject(t, s, store.ObjectKey{Tenant: "alpha", Kind: model.ServiceKind, Name: "no-ports"}, invalidSpecBytes)
	mismatchTenantBytes, _ := json.Marshal(storedSpec[model.Service]{
		Spec: model.Service{Tenant: "other", Name: "wrong-tenant", Ports: []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}}},
	})
	putQueryServiceObject(t, s, store.ObjectKey{Tenant: "alpha", Kind: model.ServiceKind, Name: "wrong-tenant"}, mismatchTenantBytes)
	mismatchNameBytes, _ := json.Marshal(storedSpec[model.Service]{
		Spec: model.Service{Tenant: "alpha", Name: "actual-name", Ports: []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}}},
	})
	putQueryServiceObject(t, s, store.ObjectKey{Tenant: "alpha", Kind: model.ServiceKind, Name: "wrong-name"}, mismatchNameBytes)

	// Single-tenant query.
	alphaGot, err := c.ListServices(ctx, "alpha")
	if err != nil {
		t.Fatalf("ListServices(alpha): %v", err)
	}
	wantAlpha := []model.Service{
		{Tenant: "alpha", Name: "auth", Ports: []model.ServicePort{{Name: "grpc", Number: 443, Protocol: model.ProtocolGRPC}}},
		{Tenant: "alpha", Name: "payments", Ports: []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}, {Name: "metrics", Number: 9090, Protocol: model.ProtocolHTTP}}},
	}
	if !reflect.DeepEqual(alphaGot, wantAlpha) {
		t.Fatalf("ListServices(alpha) = %+v, want %+v", alphaGot, wantAlpha)
	}

	// Unknown tenant returns non-nil empty slice.
	noneGot, err := c.ListServices(ctx, "unknown")
	if err != nil {
		t.Fatalf("ListServices(unknown): %v", err)
	}
	if noneGot == nil || len(noneGot) != 0 {
		t.Fatalf("ListServices(unknown) = %#v, want non-nil empty slice", noneGot)
	}

	// Empty tenant aggregates across all tenants sorted by (Tenant, Name).
	allGot, err := c.ListServices(ctx, "")
	if err != nil {
		t.Fatalf("ListServices(all): %v", err)
	}
	wantAllOrder := [][2]string{
		{"alpha", "auth"},
		{"alpha", "payments"},
		{model.DefaultTenant, "api"},
		{"zeta", "a-svc"},
		{"zeta", "z-svc"},
	}
	if len(allGot) != len(wantAllOrder) {
		t.Fatalf("ListServices(all) len = %d, want %d (%+v)", len(allGot), len(wantAllOrder), allGot)
	}
	for i, want := range wantAllOrder {
		if allGot[i].Tenant != want[0] || allGot[i].Name != want[1] {
			t.Fatalf("allGot[%d] = (%q, %q), want (%q, %q)", i, allGot[i].Tenant, allGot[i].Name, want[0], want[1])
		}
	}

	// Slice mutation isolation: mutating returned Ports must not affect subsequent reads.
	alphaGot[1].Ports[0].Name = "mutated"
	alphaGot[1].Ports[0].Number = 1
	alphaAgain, err := c.ListServices(ctx, "alpha")
	if err != nil {
		t.Fatalf("ListServices(alpha second call): %v", err)
	}
	if !reflect.DeepEqual(alphaAgain, wantAlpha) {
		t.Fatalf("ListServices after caller slice mutation = %+v, want %+v", alphaAgain, wantAlpha)
	}

	// Store read error propagation.
	boom := errors.New("store read failed")
	failCtrl := &Controller{cfg: Config{Objects: &failingListStore{Store: s, listErr: boom}}}
	if _, err := failCtrl.ListServices(ctx, ""); !errors.Is(err, boom) {
		t.Fatalf("ListServices error = %v, want %v", err, boom)
	}
}

func TestListNodes(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	c, err := New(Config{ID: "query-nodes", Objects: s, Leases: s, DevInsecure: true})
	if err != nil {
		t.Fatal(err)
	}

	// Empty store returns non-nil empty slice.
	empty, err := c.ListNodes(ctx, "")
	if err != nil {
		t.Fatalf("ListNodes(empty): %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("ListNodes(empty) = %#v, want non-nil empty slice", empty)
	}

	// Invalid tenant names rejected.
	for _, bad := range []string{"bad tenant", "a/b", "*", "a?b", "a\tb"} {
		got, err := c.ListNodes(ctx, bad)
		if !errors.Is(err, model.ErrInvalid) || got != nil {
			t.Fatalf("ListNodes(%q) = (%v, %v), want (nil, model.ErrInvalid)", bad, got, err)
		}
	}

	ownerAlpha := spiffeid.RequireFromString("spiffe://test/ns/alpha/sa/app")
	ownerDefault := spiffeid.RequireFromString("spiffe://test/ns/default/sa/web")
	ownerZeta := spiffeid.RequireFromString("spiffe://test/ns/zeta/sa/db")
	now := time.Now().UTC().Truncate(time.Second)

	// Seed valid nodes across tenants, including one with empty Tenant.
	putQueryNode(t, s, model.Node{
		ID:         "node-z2",
		Name:       "zeta-two",
		Tenant:     "zeta",
		WorkloadID: ownerZeta,
		Intent:     model.IntentActive,
		Generation: 2,
	})
	putQueryNode(t, s, model.Node{
		ID:         "node-z1",
		Name:       "zeta-one",
		Tenant:     "zeta",
		WorkloadID: ownerZeta,
		Intent:     model.IntentDisabled,
		Generation: 3,
	})
	putQueryNode(t, s, model.Node{
		ID:            "node-a2",
		Name:          "alpha-two",
		Tenant:        "alpha",
		WorkloadID:    ownerAlpha,
		Intent:        model.IntentActive,
		Generation:    1,
		ManagedLabels: map[string]string{model.CellLabel: "east", "tier": "edge"},
		Status: model.NodeStatus{
			LastContact:          now,
			ReportedLabels:       map[string]string{"zone": "us-east-1a"},
			ReportedCapabilities: []string{model.PlanCapability, "mesh.l7"},
			NodeVersion:          "0.4.0",
			Runtime:              "linux/amd64",
		},
	})
	putQueryNode(t, s, model.Node{
		ID:         "node-a1",
		Name:       "alpha-one",
		Tenant:     "alpha",
		WorkloadID: ownerAlpha,
		Intent:     model.IntentActive,
	})
	putQueryNode(t, s, model.Node{
		ID:         "legacy-node",
		Name:       "legacy",
		Tenant:     "", // Must be normalized to model.DefaultTenant.
		WorkloadID: ownerDefault,
		Intent:     model.IntentActive,
	})
	putQueryNode(t, s, model.Node{
		ID:         "default-node",
		Name:       "default-explicit",
		Tenant:     model.DefaultTenant,
		WorkloadID: ownerDefault,
		Intent:     model.IntentActive,
	})

	// Inject malformed JSON and empty-ID node records that must be skipped.
	putQueryServiceObject(t, s, storekeys.Node("corrupt"), []byte("{bad-json"))
	emptyIDBytes, _ := json.Marshal(model.Node{ID: "", Tenant: "alpha", Name: "missing-id"})
	putQueryServiceObject(t, s, storekeys.Node("empty-id"), emptyIDBytes)

	// Empty tenant lists all valid nodes sorted deterministically by (Tenant, ID).
	allGot, err := c.ListNodes(ctx, "")
	if err != nil {
		t.Fatalf("ListNodes(all): %v", err)
	}
	wantAllOrder := [][2]string{
		{"alpha", "node-a1"},
		{"alpha", "node-a2"},
		{model.DefaultTenant, "default-node"},
		{model.DefaultTenant, "legacy-node"},
		{"zeta", "node-z1"},
		{"zeta", "node-z2"},
	}
	if len(allGot) != len(wantAllOrder) {
		t.Fatalf("ListNodes(all) len = %d, want %d (%+v)", len(allGot), len(wantAllOrder), allGot)
	}
	for i, want := range wantAllOrder {
		if allGot[i].Tenant != want[0] || allGot[i].ID != want[1] {
			t.Fatalf("allGot[%d] = (%q, %q), want (%q, %q)", i, allGot[i].Tenant, allGot[i].ID, want[0], want[1])
		}
	}

	// Filtering by model.DefaultTenant includes empty-tenant nodes normalized to "default".
	defaultGot, err := c.ListNodes(ctx, model.DefaultTenant)
	if err != nil {
		t.Fatalf("ListNodes(default): %v", err)
	}
	if len(defaultGot) != 2 || defaultGot[0].ID != "default-node" || defaultGot[1].ID != "legacy-node" || defaultGot[1].Tenant != model.DefaultTenant {
		t.Fatalf("ListNodes(default) = %+v, want [default-node, legacy-node] both in default tenant", defaultGot)
	}

	// Single-tenant filter and deep-clone isolation on maps and slices.
	alphaGot, err := c.ListNodes(ctx, "alpha")
	if err != nil {
		t.Fatalf("ListNodes(alpha): %v", err)
	}
	if len(alphaGot) != 2 || alphaGot[0].ID != "node-a1" || alphaGot[1].ID != "node-a2" {
		t.Fatalf("ListNodes(alpha) = %+v, want [node-a1, node-a2]", alphaGot)
	}
	alphaGot[1].ManagedLabels["tier"] = "mutated"
	alphaGot[1].ManagedLabels["extra"] = "injected"
	alphaGot[1].Status.ReportedLabels["zone"] = "mutated"
	alphaGot[1].Status.ReportedCapabilities[0] = "mutated"

	alphaAgain, err := c.ListNodes(ctx, "alpha")
	if err != nil {
		t.Fatalf("ListNodes(alpha second call): %v", err)
	}
	if got := alphaAgain[1].ManagedLabels; !reflect.DeepEqual(got, map[string]string{model.CellLabel: "east", "tier": "edge"}) {
		t.Fatalf("ManagedLabels mutated: %+v", got)
	}
	if got := alphaAgain[1].Status.ReportedLabels; !reflect.DeepEqual(got, map[string]string{"zone": "us-east-1a"}) {
		t.Fatalf("ReportedLabels mutated: %+v", got)
	}
	if got := alphaAgain[1].Status.ReportedCapabilities; !reflect.DeepEqual(got, []string{model.PlanCapability, "mesh.l7"}) {
		t.Fatalf("ReportedCapabilities mutated: %+v", got)
	}

	// Store error propagation.
	boom := errors.New("node list failed")
	failCtrl := &Controller{cfg: Config{Objects: &failingListStore{Store: s, listErr: boom}}}
	if _, err := failCtrl.ListNodes(ctx, ""); !errors.Is(err, boom) {
		t.Fatalf("ListNodes error = %v, want %v", err, boom)
	}
}

func TestListEndpoints(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	c, err := New(Config{ID: "query-ep", Objects: s, Leases: s, DevInsecure: true})
	if err != nil {
		t.Fatal(err)
	}

	// Empty store returns non-nil empty slice.
	empty, err := c.ListEndpoints(ctx, "", "")
	if err != nil {
		t.Fatalf("ListEndpoints(empty): %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("ListEndpoints(empty) = %#v, want non-nil empty slice", empty)
	}

	// Invalid tenant or service rejected.
	invalidCases := [][2]string{
		{"bad tenant", ""},
		{"a/b", "payments"},
		{"*", ""},
		{"", "bad service"},
		{"alpha", "svc/bad"},
		{"alpha", "svc*"},
		{"bad?", "also?bad"},
	}
	for _, tc := range invalidCases {
		got, err := c.ListEndpoints(ctx, tc[0], tc[1])
		if !errors.Is(err, model.ErrInvalid) || got != nil {
			t.Fatalf("ListEndpoints(%q, %q) = (%v, %v), want (nil, model.ErrInvalid)", tc[0], tc[1], got, err)
		}
	}

	now := time.Now().UTC()
	future := now.Add(time.Minute)
	past := now.Add(-time.Second)

	ownerA := spiffeid.RequireFromString("spiffe://test/a")
	ownerB := spiffeid.RequireFromString("spiffe://test/b")

	// Live endpoints exercising every tiebreaker level of the 5-tuple sort:
	// (Tenant, Service, Port, Owner.String(), InstanceID).
	// Notice each level reverses the next level's order to prove exact precedence.
	liveRecords := []endpoint.Record{
		{
			NodeID: "n-beta-api",
			Endpoint: model.Endpoint{
				Tenant: "beta", Service: "api", Port: "grpc", Owner: ownerA, InstanceID: "inst-a",
				Address: netip.MustParseAddrPort("10.0.2.1:50051"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: future,
			},
		},
		{
			NodeID: "n-beta-pay",
			Endpoint: model.Endpoint{
				Tenant: "beta", Service: "payments", Port: "http", Owner: ownerA, InstanceID: "inst-a",
				Address: netip.MustParseAddrPort("10.0.2.2:8080"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: future,
			},
		},
		{
			NodeID: "n-alpha-pay-http-b-b",
			Endpoint: model.Endpoint{
				Tenant: "alpha", Service: "payments", Port: "http", Owner: ownerB, InstanceID: "inst-b",
				Address: netip.MustParseAddrPort("10.0.1.5:8080"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: future,
			},
		},
		{
			// Draining endpoint (Ready: false, Serving: true, Terminating: true) must be included.
			NodeID: "n-alpha-pay-http-b-a",
			Endpoint: model.Endpoint{
				Tenant: "alpha", Service: "payments", Port: "http", Owner: ownerB, InstanceID: "inst-a",
				Address: netip.MustParseAddrPort("10.0.1.4:8080"), Ready: false, Serving: true, Terminating: true, Generation: 2, LeaseExpiresAt: future,
			},
		},
		{
			NodeID: "n-alpha-pay-http-a-z",
			Endpoint: model.Endpoint{
				Tenant: "alpha", Service: "payments", Port: "http", Owner: ownerA, InstanceID: "inst-z",
				Address: netip.MustParseAddrPort("10.0.1.3:8080"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: future,
			},
		},
		{
			NodeID: "n-alpha-pay-grpc-b-z",
			Endpoint: model.Endpoint{
				Tenant: "alpha", Service: "payments", Port: "grpc", Owner: ownerB, InstanceID: "inst-z",
				Address: netip.MustParseAddrPort("10.0.1.2:50051"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: future,
			},
		},
		{
			NodeID: "n-alpha-api-http-b-z",
			Endpoint: model.Endpoint{
				Tenant: "alpha", Service: "api", Port: "http", Owner: ownerB, InstanceID: "inst-z",
				Address: netip.MustParseAddrPort("10.0.1.1:8080"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: future,
			},
		},
	}
	for _, rec := range liveRecords {
		putQueryEndpointRecord(t, s, rec)
	}

	// Tombstoned endpoint must be excluded.
	putQueryEndpointRecord(t, s, endpoint.Record{
		NodeID: "n-tombstone",
		Endpoint: model.Endpoint{
			Tenant: "alpha", Service: "payments", Port: "http", Owner: ownerA, InstanceID: "inst-tomb",
			Address: netip.MustParseAddrPort("10.0.1.9:8080"), Ready: false, Generation: 1, LeaseExpiresAt: future,
		},
		RemovedAt:   past,
		RetainUntil: future,
	})

	// Expired endpoints (LeaseExpiresAt <= now) must be excluded.
	putQueryEndpointRecord(t, s, endpoint.Record{
		NodeID: "n-expired",
		Endpoint: model.Endpoint{
			Tenant: "alpha", Service: "payments", Port: "http", Owner: ownerA, InstanceID: "inst-expired",
			Address: netip.MustParseAddrPort("10.0.1.10:8080"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: past,
		},
	})
	putQueryEndpointRecord(t, s, endpoint.Record{
		NodeID: "n-expired-edge",
		Endpoint: model.Endpoint{
			Tenant: "beta", Service: "payments", Port: "http", Owner: ownerA, InstanceID: "inst-expired-edge",
			Address: netip.MustParseAddrPort("10.0.2.10:8080"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: now.Add(-time.Millisecond),
		},
	})

	// Malformed JSON and key-mismatched records must be skipped.
	putQueryServiceObject(t, s, store.ObjectKey{Tenant: "alpha", Kind: model.EndpointKind, Name: "corrupt"}, []byte("{not-json"))
	wrongKeyBytes, _ := json.Marshal(endpoint.Record{
		NodeID: "n-wrong-key",
		Endpoint: model.Endpoint{
			Tenant: "alpha", Service: "payments", Port: "http", Owner: ownerA, InstanceID: "inst-wrong-key",
			Address: netip.MustParseAddrPort("10.0.1.11:8080"), Ready: true, Generation: 1, LeaseExpiresAt: future,
		},
	})
	putQueryServiceObject(t, s, store.ObjectKey{Tenant: "alpha", Kind: model.EndpointKind, Name: "mismatched-key"}, wrongKeyBytes)

	type epKey struct {
		tenant, service, port, owner, inst string
	}
	keysOf := func(eps []model.Endpoint) []epKey {
		res := make([]epKey, 0, len(eps))
		for _, e := range eps {
			res = append(res, epKey{e.Tenant, e.Service, e.Port, e.Owner.String(), e.InstanceID})
		}
		return res
	}

	// All endpoints across tenants and services.
	allGot, err := c.ListEndpoints(ctx, "", "")
	if err != nil {
		t.Fatalf("ListEndpoints(all): %v", err)
	}
	wantAll := []epKey{
		{"alpha", "api", "http", ownerB.String(), "inst-z"},
		{"alpha", "payments", "grpc", ownerB.String(), "inst-z"},
		{"alpha", "payments", "http", ownerA.String(), "inst-z"},
		{"alpha", "payments", "http", ownerB.String(), "inst-a"},
		{"alpha", "payments", "http", ownerB.String(), "inst-b"},
		{"beta", "api", "grpc", ownerA.String(), "inst-a"},
		{"beta", "payments", "http", ownerA.String(), "inst-a"},
	}
	if !reflect.DeepEqual(keysOf(allGot), wantAll) {
		t.Fatalf("ListEndpoints(all) = %+v, want %+v", keysOf(allGot), wantAll)
	}

	// Filtered by tenant only.
	alphaGot, err := c.ListEndpoints(ctx, "alpha", "")
	if err != nil {
		t.Fatalf("ListEndpoints(alpha, ''): %v", err)
	}
	if !reflect.DeepEqual(keysOf(alphaGot), wantAll[:5]) {
		t.Fatalf("ListEndpoints(alpha, '') = %+v, want %+v", keysOf(alphaGot), wantAll[:5])
	}

	// Filtered by service only across tenants.
	payAllGot, err := c.ListEndpoints(ctx, "", "payments")
	if err != nil {
		t.Fatalf("ListEndpoints('', payments): %v", err)
	}
	wantPayAll := []epKey{
		{"alpha", "payments", "grpc", ownerB.String(), "inst-z"},
		{"alpha", "payments", "http", ownerA.String(), "inst-z"},
		{"alpha", "payments", "http", ownerB.String(), "inst-a"},
		{"alpha", "payments", "http", ownerB.String(), "inst-b"},
		{"beta", "payments", "http", ownerA.String(), "inst-a"},
	}
	if !reflect.DeepEqual(keysOf(payAllGot), wantPayAll) {
		t.Fatalf("ListEndpoints('', payments) = %+v, want %+v", keysOf(payAllGot), wantPayAll)
	}

	// Filtered by tenant + service; verify active and draining flags are preserved.
	alphaPayGot, err := c.ListEndpoints(ctx, "alpha", "payments")
	if err != nil {
		t.Fatalf("ListEndpoints(alpha, payments): %v", err)
	}
	if !reflect.DeepEqual(keysOf(alphaPayGot), wantAll[1:5]) {
		t.Fatalf("ListEndpoints(alpha, payments) = %+v, want %+v", keysOf(alphaPayGot), wantAll[1:5])
	}
	// Index 2 is ("alpha", "payments", "http", ownerB, "inst-a") — draining.
	draining := alphaPayGot[2]
	if draining.Ready || !draining.Serving || !draining.Terminating {
		t.Fatalf("draining endpoint flags = (Ready=%v, Serving=%v, Terminating=%v), want (false, true, true)", draining.Ready, draining.Serving, draining.Terminating)
	}
	// Index 3 is ("alpha", "payments", "http", ownerB, "inst-b") — active.
	active := alphaPayGot[3]
	if !active.Ready || !active.Serving || active.Terminating {
		t.Fatalf("active endpoint flags = (Ready=%v, Serving=%v, Terminating=%v), want (true, true, false)", active.Ready, active.Serving, active.Terminating)
	}

	// Store error propagation.
	boom := errors.New("endpoint list failed")
	failCtrl := &Controller{cfg: Config{Objects: &failingListStore{Store: s, listErr: boom}}}
	if _, err := failCtrl.ListEndpoints(ctx, "", ""); !errors.Is(err, boom) {
		t.Fatalf("ListEndpoints error = %v, want %v", err, boom)
	}
}

func TestListQueriesStandbyFollowerReadSafety(t *testing.T) {
	ctx := context.Background()
	s := memory.New()

	leader, err := New(Config{ID: "ctrl-leader", Objects: s, Leases: s, DevInsecure: true, LeaseTTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	standby, err := New(Config{ID: "ctrl-standby", Objects: s, Leases: s, DevInsecure: true, LeaseTTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}

	acquired, err := leader.elector.TryAcquire(ctx)
	if err != nil || !acquired || !leader.Active() {
		t.Fatalf("leader failed to acquire lease: acquired=%v active=%v err=%v", acquired, leader.Active(), err)
	}
	standbyAcquired, err := standby.elector.TryAcquire(ctx)
	if err != nil || standbyAcquired || standby.Active() {
		t.Fatalf("standby unexpectedly acquired lease: acquired=%v active=%v err=%v", standbyAcquired, standby.Active(), err)
	}

	// Confirm standby fails leader-only checks and fenced writes.
	if err := standby.requireLeader(); status.Code(err) != codes.Unavailable {
		t.Fatalf("standby.requireLeader() = %v, want codes.Unavailable", err)
	}
	if err := standby.PutService(ctx, model.Service{
		Tenant: "acme",
		Name:   "blocked",
		Ports:  []model.ServicePort{{Name: "http", Protocol: model.ProtocolHTTP}},
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("standby.PutService() = %v, want store.ErrConflict", err)
	}

	// Leader populates service, node, and live endpoint.
	owner := spiffeid.RequireFromString("spiffe://test/ns/acme/sa/payments")
	if err := leader.PutService(ctx, model.Service{
		Tenant: "acme",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
	}); err != nil {
		t.Fatalf("leader.PutService: %v", err)
	}
	putQueryNode(t, s, model.Node{
		ID:         "node-acme-1",
		Name:       "acme-worker",
		Tenant:     "acme",
		WorkloadID: owner,
		Intent:     model.IntentActive,
	})
	putQueryEndpointRecord(t, s, endpoint.Record{
		NodeID: "node-acme-1",
		Endpoint: model.Endpoint{
			Tenant: "acme", Service: "payments", Port: "http", Owner: owner, InstanceID: "inst-1",
			Address: netip.MustParseAddrPort("10.1.0.1:8080"), Ready: true, Serving: true, Generation: 1,
			LeaseExpiresAt: time.Now().UTC().Add(time.Minute),
		},
	})

	// Replace standby.objects with a store that fails on ListObjects to prove
	// List* reads directly from standby.cfg.Objects (never leader-fenced c.objects).
	standby.objects = &failingListStore{Store: s, listErr: errors.New("must not read through fenced c.objects")}

	svcs, err := standby.ListServices(ctx, "acme")
	if err != nil {
		t.Fatalf("standby.ListServices: %v", err)
	}
	if len(svcs) != 1 || svcs[0].Name != "payments" {
		t.Fatalf("standby.ListServices = %+v, want [payments]", svcs)
	}

	nodes, err := standby.ListNodes(ctx, "acme")
	if err != nil {
		t.Fatalf("standby.ListNodes: %v", err)
	}
	if len(nodes) != 1 || nodes[0].ID != "node-acme-1" {
		t.Fatalf("standby.ListNodes = %+v, want [node-acme-1]", nodes)
	}

	eps, err := standby.ListEndpoints(ctx, "acme", "payments")
	if err != nil {
		t.Fatalf("standby.ListEndpoints: %v", err)
	}
	if len(eps) != 1 || eps[0].InstanceID != "inst-1" {
		t.Fatalf("standby.ListEndpoints = %+v, want [inst-1]", eps)
	}
}

func TestListQueriesConcurrentRace(t *testing.T) {
	ctx := context.Background()
	s := memory.New()

	leader, err := New(Config{ID: "race-leader", Objects: s, Leases: s, DevInsecure: true, LeaseTTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	standby, err := New(Config{ID: "race-standby", Objects: s, Leases: s, DevInsecure: true, LeaseTTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if acquired, err := leader.elector.TryAcquire(ctx); err != nil || !acquired {
		t.Fatalf("leader TryAcquire: acquired=%v err=%v", acquired, err)
	}

	owner := spiffeid.RequireFromString("spiffe://test/ns/acme/sa/app")
	putQueryService(t, s, model.Service{
		Tenant: "acme",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
	})
	putQueryNode(t, s, model.Node{
		ID:            "node-1",
		Tenant:        "acme",
		WorkloadID:    owner,
		ManagedLabels: map[string]string{"env": "prod"},
		Status: model.NodeStatus{
			ReportedLabels:       map[string]string{"zone": "a"},
			ReportedCapabilities: []string{model.PlanCapability},
		},
	})
	putQueryEndpointRecord(t, s, endpoint.Record{
		NodeID: "node-1",
		Endpoint: model.Endpoint{
			Tenant: "acme", Service: "payments", Port: "http", Owner: owner, InstanceID: "inst-1",
			Address: netip.MustParseAddrPort("10.0.0.1:8080"), Ready: true, Serving: true, Generation: 1,
			LeaseExpiresAt: time.Now().UTC().Add(time.Minute),
		},
	})

	const iterations = 40
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// Concurrent writer updating service, node, and endpoint records.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range iterations {
			svc := model.Service{
				Tenant: "acme",
				Name:   "payments",
				Ports:  []model.ServicePort{{Name: "http", Number: uint16(8080 + i%3), Protocol: model.ProtocolHTTP}},
			}
			if err := leader.PutService(ctx, svc); err != nil {
				errCh <- err
				return
			}
			nodeData, err := json.Marshal(model.Node{
				ID:            "node-1",
				Tenant:        "acme",
				WorkloadID:    owner,
				Generation:    uint64(i + 1),
				ManagedLabels: map[string]string{"env": "prod"},
				Status: model.NodeStatus{
					ReportedLabels:       map[string]string{"zone": "a"},
					ReportedCapabilities: []string{model.PlanCapability},
				},
			})
			if err != nil {
				errCh <- err
				return
			}
			if _, err := s.PutObject(ctx, store.Object{Key: storekeys.Node("node-1"), Data: nodeData}); err != nil {
				errCh <- err
				return
			}
			rec := endpoint.Record{
				NodeID: "node-1",
				Endpoint: model.Endpoint{
					Tenant: "acme", Service: "payments", Port: "http", Owner: owner, InstanceID: "inst-1",
					Address: netip.MustParseAddrPort("10.0.0.1:8080"), Ready: i%2 == 0, Serving: true, Terminating: i%2 == 1,
					Generation: uint64(i + 1), LeaseExpiresAt: time.Now().UTC().Add(time.Minute),
				},
			}
			epData, err := json.Marshal(rec)
			if err != nil {
				errCh <- err
				return
			}
			if _, err := s.PutObject(ctx, store.Object{Key: storekeys.Endpoint("acme", "payments", owner, "inst-1"), Data: epData}); err != nil {
				errCh <- err
				return
			}
		}
	}()

	// Concurrent standby readers mutating their returned copies to detect aliasing races.
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iterations {
				svcs, err := standby.ListServices(ctx, "")
				if err != nil {
					errCh <- err
					return
				}
				for i := range svcs {
					if len(svcs[i].Ports) > 0 {
						svcs[i].Ports[0].Name = "mutated"
					}
				}

				nodes, err := standby.ListNodes(ctx, "")
				if err != nil {
					errCh <- err
					return
				}
				for i := range nodes {
					if nodes[i].ManagedLabels != nil {
						nodes[i].ManagedLabels["env"] = "mutated"
					}
					if nodes[i].Status.ReportedLabels != nil {
						nodes[i].Status.ReportedLabels["zone"] = "mutated"
					}
					if len(nodes[i].Status.ReportedCapabilities) > 0 {
						nodes[i].Status.ReportedCapabilities[0] = "mutated"
					}
				}

				if _, err := standby.ListEndpoints(ctx, "", ""); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent query error: %v", err)
	}
}
