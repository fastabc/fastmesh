package endpoint_test

import (
	"context"
	"encoding/json"
	"net/netip"
	"testing"

	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func put(t *testing.T, s store.ObjectStore, key store.ObjectKey, value any) store.Object {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	obj, err := s.PutObject(ctx, store.Object{Key: key, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

func seed(t *testing.T, s store.ObjectStore) (model.NodeIdentity, endpoint.Registration) {
	t.Helper()

	session := model.NodeIdentity{Tenant: "acme", NodeID: "node-payments", Workload: spiffeid.RequireFromString("spiffe://test/payments")}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}, map[string]any{"spec": model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}})
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.BindGrantKind, Name: "payments"}, map[string]any{"spec": model.BindGrant{Tenant: "acme", Service: "payments", Workload: model.Principal{ID: session.Workload}}})
	return session, endpoint.Registration{Service: "payments", Port: "api", InstanceID: "instance-1", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:10001"), Ready: true}
}

// expireCatalog drives the coherent-view test scenario through ExpireObject.
func expireCatalog(m *endpoint.Manager, ctx context.Context, tenant string) error {
	viewer, ok := m.Objects.(store.Viewer)
	if !ok {
		return store.ErrViewUnsupported
	}
	r := store.Range{Tenant: tenant, Kind: model.EndpointKind}
	view, err := viewer.View(ctx, []store.Range{r})
	if err != nil {
		return err
	}
	for _, obj := range view.Objects[r] {
		if _, err := catalog.DecodeEndpoint(obj); err != nil {
			continue
		}
		if err := m.ExpireObject(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

func readCatalog(viewer store.Viewer, ctx context.Context, tenant string) (catalog.Catalog, error) {
	v, err := viewer.View(ctx, catalog.Ranges(tenant))
	if err != nil {
		return catalog.Catalog{}, err
	}
	return catalog.Decode(v, tenant)
}

func testCanBindFromViewer(v store.Viewer) func(context.Context, string, string, spiffeid.ID) (bool, error) {
	return func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		c, err := readCatalog(v, ctx, tenant)
		if err != nil {
			return false, err
		}
		return c.CanBind(tenant, service, workload), nil
	}
}
