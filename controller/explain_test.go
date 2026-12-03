package controller

import (
	"encoding/json"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestExplainAccessDiagnosticReasons(t *testing.T) {
	c, backing, ctx := startTestController(t, "explain-test")
	orders := spiffeid.RequireFromString("spiffe://test/workload/orders")
	payments := spiffeid.RequireFromString("spiffe://test/workload/payments")

	check := func(wantAllowed bool, wantReason string, req ExplainRequest) {
		t.Helper()
		got, err := c.ExplainAccess(ctx, req)
		if err != nil {
			t.Fatalf("ExplainAccess: %v", err)
		}
		if got.Allowed != wantAllowed || got.Reason != wantReason {
			t.Fatalf("ExplainAccess = (allowed=%v, reason=%q), want (%v, %q); full=%+v", got.Allowed, got.Reason, wantAllowed, wantReason, got)
		}
	}

	req := ExplainRequest{Source: orders, Service: "payments", Port: "http", Method: "GET", Path: "/pay/1"}
	check(false, "service_not_found", req)

	if err := c.PutService(ctx, model.Service{
		Tenant:     model.DefaultTenant,
		Name:       "payments",
		RequiresL7: true,
		Ports:      []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
	}); err != nil {
		t.Fatal(err)
	}
	check(false, "port_not_found", ExplainRequest{Source: orders, Service: "payments", Port: "grpc"})
	check(false, "missing_service_access", req)

	if err := c.PutServiceAccess(ctx, model.ServiceAccess{
		Tenant:  model.DefaultTenant,
		Name:    "orders-pay",
		Service: "payments",
		Port:    "http",
		Source:  model.Principal{ID: orders},
		L7:      &model.HTTPMatch{Method: "GET", PathPrefix: "/pay"},
	}); err != nil {
		t.Fatal(err)
	}
	check(false, "l7_rule_mismatch", ExplainRequest{Source: orders, Service: "payments", Port: "http", Method: "POST", Path: "/other"})
	check(false, "missing_bind_grant", req)

	if err := c.PutBindGrant(ctx, model.BindGrant{
		Tenant:   model.DefaultTenant,
		Name:     "payments-owner",
		Service:  "payments",
		Workload: model.Principal{ID: payments},
	}); err != nil {
		t.Fatal(err)
	}
	check(false, "no_healthy_endpoints", req)

	ep := model.Endpoint{
		Tenant:         model.DefaultTenant,
		Service:        "payments",
		Port:           "http",
		Owner:          payments,
		InstanceID:     "inst-1",
		Generation:     1,
		Address:        netip.MustParseAddrPort("127.0.0.1:8080"),
		Ready:          true,
		Serving:        true,
		LeaseExpiresAt: time.Now().Add(time.Minute),
	}
	raw, err := json.Marshal(catalog.EndpointRecord{NodeID: "n1", Endpoint: ep})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backing.PutObject(ctx, store.Object{
		Key:  storekeys.Endpoint(ep.Tenant, ep.Service, ep.Owner, ep.InstanceID),
		Data: raw,
	}); err != nil {
		t.Fatal(err)
	}
	check(true, "allowed", req)

	// Verify 100% parity between ExplainAccess and catalog.Compile on the same atomic View.
	view, err := backing.View(ctx, catalog.Ranges(model.DefaultTenant))
	if err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Decode(view, model.DefaultTenant)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := catalog.Compile(cat, view.Revision, model.NodeIdentity{
		Tenant:   model.DefaultTenant,
		NodeID:   "orders-node",
		Workload: orders,
	}, time.Now().UTC(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	exp, err := c.ExplainAccess(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Outbound) != 1 || len(plan.Outbound[0].Endpoints) != exp.HealthyEndpoints || len(plan.Outbound[0].Owners) != len(exp.BindOwners) {
		t.Fatalf("ExplainAccess (%+v) diverged from compiled Plan (%+v)", exp, plan.Outbound)
	}
}
