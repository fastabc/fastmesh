package controller

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"net/netip"
	"testing"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func endpointCatalogController(t *testing.T) (*Controller, *memory.Store, model.NodeIdentity) {
	t.Helper()
	ctx := context.Background()
	s := memory.New()

	// Exercise administration against the same object boundary without owning
	// the controller's concurrent election/index lifecycle.
	c := &Controller{objects: s}
	owner := spiffeid.RequireFromString("spiffe://test/payments")
	session := model.NodeIdentity{Tenant: "acme", NodeID: "payments", Workload: owner}
	if err := c.PutService(ctx, model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindGrant(ctx, model.BindGrant{Tenant: "acme", Name: "payments", Service: "payments", Workload: model.Principal{ID: owner}}); err != nil {
		t.Fatal(err)
	}
	return c, s, session
}

func TestPutServicePreservesDesiredPortsWithoutMutatingCaller(t *testing.T) {
	c, s, _ := endpointCatalogController(t)
	desired := model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 9090, Protocol: "http"}}, RequiresL7: true}
	if err := c.PutService(context.Background(), desired); err != nil {
		t.Fatal(err)
	}
	if desired.Ports[0].Number != 9090 || desired.Ports[0].Protocol != "http" {
		t.Fatalf("caller mutated: %+v", desired)
	}
	obj, err := s.GetObject(context.Background(), store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	var record struct {
		Spec model.Service `json:"spec"`
	}
	if err := json.Unmarshal(obj.Data, &record); err != nil {
		t.Fatal(err)
	}
	if record.Spec.Ports[0].Number != 9090 || record.Spec.Ports[0].Protocol != "http" || !record.Spec.RequiresL7 {
		t.Fatalf("desired edit lost: %+v", record.Spec)
	}
}

func TestDeleteServiceCascadesLiveEndpointsAndTombstones(t *testing.T) {
	c, s, session := endpointCatalogController(t)
	ctx := context.Background()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s)}
	req := endpoint.Registration{Service: "payments", Port: "api", InstanceID: "live", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:8080"), Ready: true}
	if _, err := m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	req.InstanceID = "removed"
	if _, err := m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	if err := m.Deregister(ctx, session, req.Service, req.InstanceID, req.Generation); err != nil {
		t.Fatal(err)
	}
	if err := c.PutService(ctx, model.Service{Tenant: "acme", Name: "other", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindGrant(ctx, model.BindGrant{Tenant: "acme", Name: "other", Service: "other", Workload: model.Principal{ID: session.Workload}}); err != nil {
		t.Fatal(err)
	}
	req.Service = "other"
	if _, err := m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteService(ctx, "acme", "payments"); err != nil {
		t.Fatal(err)
	}
	objects, err := s.ListObjects(ctx, "acme", model.EndpointKind)
	if err != nil || len(objects) != 1 {
		t.Fatalf("cascade left endpoints=%d err=%v", len(objects), err)
	}
	var remaining catalog.EndpointRecord
	if err := json.Unmarshal(objects[0].Data, &remaining); err != nil {
		t.Fatal(err)
	}
	if remaining.Endpoint.Service != "other" {
		t.Fatal("cascade removed unrelated service")
	}
	req.Service = "payments"
	if _, err := m.Register(ctx, session, req); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deleted service registered: %v", err)
	}
}

func TestDeleteServiceAndAdminDeletesRejectInvalidInputWithoutSideEffects(t *testing.T) {
	c, s, session := endpointCatalogController(t)
	ctx := context.Background()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s)}
	req := endpoint.Registration{Service: "payments", Port: "api", InstanceID: "live", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:8080"), Ready: true}
	if _, err := m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	// Also seed a same-named service in default tenant to confirm empty tenant does not touch default or acme.
	if err := c.PutService(ctx, model.Service{Tenant: model.DefaultTenant, Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		tenant string
		name   string
	}{
		{"", "payments"},
		{"acme", ""},
		{" bad", "payments"},
		{"acme", "bad name"},
	} {
		if err := c.DeleteService(ctx, tc.tenant, tc.name); !errors.Is(err, model.ErrInvalid) {
			t.Fatalf("DeleteService(%q, %q) err=%v want model.ErrInvalid", tc.tenant, tc.name, err)
		}
		if err := c.DeleteBindGrant(ctx, tc.tenant, tc.name); !errors.Is(err, model.ErrInvalid) {
			t.Fatalf("DeleteBindGrant(%q, %q) err=%v want model.ErrInvalid", tc.tenant, tc.name, err)
		}
		if err := c.DeleteServiceAccess(ctx, tc.tenant, tc.name); !errors.Is(err, model.ErrInvalid) {
			t.Fatalf("DeleteServiceAccess(%q, %q) err=%v want model.ErrInvalid", tc.tenant, tc.name, err)
		}
		if err := c.DeleteWorkloadGroup(ctx, tc.tenant, tc.name); !errors.Is(err, model.ErrInvalid) {
			t.Fatalf("DeleteWorkloadGroup(%q, %q) err=%v want model.ErrInvalid", tc.tenant, tc.name, err)
		}
	}

	// Both default and acme services and acme endpoint must remain untouched.
	if _, err := s.GetObject(ctx, store.ObjectKey{Tenant: model.DefaultTenant, Kind: model.ServiceKind, Name: "payments"}); err != nil {
		t.Fatalf("default service unexpectedly deleted: %v", err)
	}
	if objects, err := s.ListObjects(ctx, "acme", model.EndpointKind); err != nil || len(objects) != 1 {
		t.Fatalf("acme endpoints = %d err=%v, want 1 untouched", len(objects), err)
	}

	// Deleting a missing service returns ErrNotFound without deleting orphaned endpoints.
	if err := s.DeleteObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteService(ctx, "acme", "payments"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteService(missing) err=%v want store.ErrNotFound", err)
	}
	if objects, err := s.ListObjects(ctx, "acme", model.EndpointKind); err != nil || len(objects) != 1 {
		t.Fatalf("orphaned endpoint unexpectedly deleted on ErrNotFound: len=%d err=%v", len(objects), err)
	}
}

func testCanBindFromViewer(v store.Viewer) func(context.Context, string, string, spiffeid.ID) (bool, error) {
	return func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		view, err := v.View(ctx, catalog.Ranges(tenant))
		if err != nil {
			return false, err
		}
		c, err := catalog.Decode(view, tenant)
		if err != nil {
			return false, err
		}
		return c.CanBind(tenant, service, workload), nil
	}
}

type txCountingStore struct {
	*memory.Store
	applyCalls int
	failNext   error
}

func (s *txCountingStore) ApplyObjects(ctx context.Context, changes []store.ObjectChange) error {
	s.applyCalls++
	if s.failNext != nil {
		err := s.failNext
		s.failNext = nil
		return err
	}
	return s.Store.ApplyObjects(ctx, changes)
}

func TestDeleteServiceAtomicRemovesEndpointsInSingleTransaction(t *testing.T) {
	ctx := context.Background()
	backing := &txCountingStore{Store: memory.New()}
	c := &Controller{objects: backing, viewer: backing}
	owner := spiffeid.RequireFromString("spiffe://test/payments")
	session := model.NodeIdentity{Tenant: "acme", NodeID: "payments", Workload: owner}
	if err := c.PutService(ctx, model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindGrant(ctx, model.BindGrant{Tenant: "acme", Name: "payments", Service: "payments", Workload: model.Principal{ID: owner}}); err != nil {
		t.Fatal(err)
	}
	m := endpoint.Manager{Objects: backing.Store, CanBind: testCanBindFromViewer(backing.Store)}
	for _, id := range []string{"ep-1", "ep-2", "ep-3"} {
		if _, err := m.Register(ctx, session, endpoint.Registration{
			Service: "payments", Port: "api", InstanceID: id, Generation: 1,
			Address: netip.MustParseAddrPort("127.0.0.1:8080"), Ready: true,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Leader fence failure must leave both the Service and all Endpoints intact (no partial delete).
	backing.failNext = &store.NotLeaderError{Hint: "other-leader"}
	err := c.DeleteService(ctx, "acme", "payments")
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("fenced DeleteService err=%v want store.ErrConflict", err)
	}
	if hint, ok := store.LeaderHint(err); !ok || hint != "other-leader" {
		t.Fatalf("fenced DeleteService leader hint=(%q, %v), want (other-leader, true)", hint, ok)
	}
	if backing.applyCalls != 1 {
		t.Fatalf("fenced DeleteService retried unexpectedly: applyCalls=%d", backing.applyCalls)
	}
	if _, err := backing.GetObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}); err != nil {
		t.Fatalf("fenced DeleteService removed Service: %v", err)
	}
	if eps, err := backing.ListObjects(ctx, "acme", model.EndpointKind); err != nil || len(eps) != 3 {
		t.Fatalf("fenced DeleteService endpoints=%d err=%v, want 3", len(eps), err)
	}

	// Successful DeleteService must remove the Service and all 3 Endpoints in a single transaction.
	backing.applyCalls = 0
	if err := c.DeleteService(ctx, "acme", "payments"); err != nil {
		t.Fatalf("DeleteService: %v", err)
	}
	if backing.applyCalls != 1 {
		t.Fatalf("DeleteService applyCalls=%d, want 1 atomic transaction", backing.applyCalls)
	}
	if _, err := backing.GetObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Service still present after DeleteService: %v", err)
	}
	if eps, err := backing.ListObjects(ctx, "acme", model.EndpointKind); err != nil || len(eps) != 0 {
		t.Fatalf("Endpoints remaining after DeleteService=%d err=%v, want 0", len(eps), err)
	}
}
