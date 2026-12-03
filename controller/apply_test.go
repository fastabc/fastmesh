package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func startTestController(t *testing.T, id string) (*Controller, *memory.Store, context.Context) {
	t.Helper()
	controllerID, _, _ := lifecycleIdentities(t)
	backing := memory.New()
	c, err := New(Config{
		ID:          id,
		Objects:     backing,
		Leases:      backing,
		Identity:    controllerID,
		TrustDomain: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	for !c.Active() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	return c, backing, ctx
}

func TestApplyDeclarativeReconcileAndPrune(t *testing.T) {
	c, backing, ctx := startTestController(t, "apply-test")

	paymentsID := "spiffe://test/workload/payments"
	ordersID := "spiffe://test/workload/orders"
	billingID := "spiffe://test/workload/billing"

	spec1 := MeshSpec{
		Groups: []model.WorkloadGroup{
			{Name: "callers", Members: []spiffeid.ID{spiffeid.RequireFromString(ordersID)}},
		},
		Services: []ServiceSpec{
			{
				Name:       "payments",
				Ports:      []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
				RequiresL7: true,
				Providers:  []string{paymentsID},
				Allow: []AllowRule{
					{Name: "orders-pay", Group: "callers", Port: "http", Method: "GET", PathPrefix: "/pay"},
				},
			},
			{
				Name:      "billing",
				Ports:     []model.ServicePort{{Name: "tcp", Number: 9000, Protocol: model.ProtocolTCP}},
				Providers: []string{billingID},
				Allow: []AllowRule{
					{From: ordersID, Port: "tcp"},
				},
			},
		},
	}

	if err := c.Apply(ctx, spec1); err != nil {
		t.Fatalf("Apply(spec1): %v", err)
	}
	// Idempotent re-apply succeeds cleanly.
	if err := c.Apply(ctx, spec1); err != nil {
		t.Fatalf("re-Apply(spec1): %v", err)
	}

	svcs, err := backing.ListObjects(ctx, model.DefaultTenant, model.ServiceKind)
	if err != nil || len(svcs) != 2 {
		t.Fatalf("services = %d (%v), want 2", len(svcs), err)
	}

	// Invalid spec must fail pre-validation without modifying existing objects.
	badSpec := MeshSpec{
		Services: []ServiceSpec{
			{Name: "payments", Ports: []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}}, Providers: []string{"not-a-spiffe-id"}},
		},
	}
	if err := c.Apply(ctx, badSpec); err == nil {
		t.Fatal("Apply(badSpec) = nil, want validation error")
	}
	svcs, _ = backing.ListObjects(ctx, model.DefaultTenant, model.ServiceKind)
	if len(svcs) != 2 {
		t.Fatalf("invalid Apply mutated catalog: services = %d, want 2", len(svcs))
	}

	// Remove billing and callers group; Apply should prune both.
	spec2 := MeshSpec{
		Services: []ServiceSpec{
			{
				Name:       "payments",
				Ports:      []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
				RequiresL7: true,
				Providers:  []string{paymentsID},
				Allow: []AllowRule{
					{Name: "orders-pay", From: ordersID, Port: "http", Method: "GET", PathPrefix: "/pay"},
				},
			},
		},
	}
	if err := c.Apply(ctx, spec2); err != nil {
		t.Fatalf("Apply(spec2): %v", err)
	}
	svcs, _ = backing.ListObjects(ctx, model.DefaultTenant, model.ServiceKind)
	grants, _ := backing.ListObjects(ctx, model.DefaultTenant, model.BindGrantKind)
	access, _ := backing.ListObjects(ctx, model.DefaultTenant, model.ServiceAccessKind)
	groups, _ := backing.ListObjects(ctx, model.DefaultTenant, model.WorkloadGroupKind)
	if len(svcs) != 1 || len(grants) != 1 || len(access) != 1 || len(groups) != 0 {
		t.Fatalf("after prune: svcs=%d grants=%d access=%d groups=%d, want 1/1/1/0", len(svcs), len(grants), len(access), len(groups))
	}
}
