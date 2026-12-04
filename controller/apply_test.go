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
		Groups: []model.PrincipalGroup{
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
		t.Fatalf("invalid Apply mutated store: services = %d, want 2", len(svcs))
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
	bindPolicies, _ := backing.ListObjects(ctx, model.DefaultTenant, model.BindPolicyKind)
	authzPolicies, _ := backing.ListObjects(ctx, model.DefaultTenant, model.AuthorizationPolicyKind)
	groups, _ := backing.ListObjects(ctx, model.DefaultTenant, model.PrincipalGroupKind)
	if len(svcs) != 1 || len(bindPolicies) != 1 || len(authzPolicies) != 1 || len(groups) != 0 {
		t.Fatalf("after prune: svcs=%d bindPolicies=%d authzPolicies=%d groups=%d, want 1/1/1/0", len(svcs), len(bindPolicies), len(authzPolicies), len(groups))
	}
}

func TestApplyStableDeterministicNamesAndZeroChurnOnReorder(t *testing.T) {
	c, backing, ctx := startTestController(t, "apply-stable")
	pA := "spiffe://test/workload/provider-a"
	pB := "spiffe://test/workload/provider-b"
	caller1 := "spiffe://test/workload/caller-1"
	caller2 := "spiffe://test/workload/caller-2"

	spec1 := MeshSpec{
		Services: []ServiceSpec{{
			Name:      "payments",
			Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
			Providers: []string{pA, pB},
			Allow: []AllowRule{
				{From: caller1, Port: "http"},
				{From: caller2, Port: "http"},
			},
		}},
	}
	if err := c.Apply(ctx, spec1); err != nil {
		t.Fatalf("Apply(spec1): %v", err)
	}
	grants1, err := backing.ListObjects(ctx, model.DefaultTenant, model.BindPolicyKind)
	if err != nil || len(grants1) != 2 {
		t.Fatalf("grants1 = %d (%v), want 2", len(grants1), err)
	}
	byName1 := map[string]int64{}
	for _, g := range grants1 {
		byName1[g.Key.Name] = g.ResourceVersion
	}

	// Reorder Providers and Allow: zero objects should be recreated or modified.
	specReordered := MeshSpec{
		Services: []ServiceSpec{{
			Name:      "payments",
			Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
			Providers: []string{pB, pA},
			Allow: []AllowRule{
				{From: caller2, Port: "http"},
				{From: caller1, Port: "http"},
			},
		}},
	}
	if err := c.Apply(ctx, specReordered); err != nil {
		t.Fatalf("Apply(specReordered): %v", err)
	}
	grants2, err := backing.ListObjects(ctx, model.DefaultTenant, model.BindPolicyKind)
	if err != nil || len(grants2) != 2 {
		t.Fatalf("grants2 = %d (%v), want 2", len(grants2), err)
	}
	for _, g := range grants2 {
		if got, want := g.ResourceVersion, byName1[g.Key.Name]; got != want {
			t.Fatalf("grant %q ResourceVersion changed on reorder: %d -> %d", g.Key.Name, want, got)
		}
	}

	// Removing pA keeps pB's BindPolicy name and ResourceVersion untouched.
	specTrimmed := MeshSpec{
		Services: []ServiceSpec{{
			Name:      "payments",
			Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
			Providers: []string{pB},
			Allow:     []AllowRule{{From: caller2, Port: "http"}},
		}},
	}
	if err := c.Apply(ctx, specTrimmed); err != nil {
		t.Fatalf("Apply(specTrimmed): %v", err)
	}
	grants3, err := backing.ListObjects(ctx, model.DefaultTenant, model.BindPolicyKind)
	if err != nil || len(grants3) != 1 {
		t.Fatalf("grants3 = %d (%v), want 1", len(grants3), err)
	}
	if got, want := grants3[0].ResourceVersion, byName1[grants3[0].Key.Name]; got != want {
		t.Fatalf("surviving grant %q ResourceVersion changed on sibling removal: %d -> %d", grants3[0].Key.Name, want, got)
	}
}

func TestApplyRequiresLeaderEvenForEmptySpec(t *testing.T) {
	controllerID, _, _ := lifecycleIdentities(t)
	backing := memory.New()
	standby, err := New(Config{
		ID:          "standby-apply",
		Objects:     backing,
		Leases:      backing,
		Identity:    controllerID,
		TrustDomain: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Standby has not acquired leadership; even an empty MeshSpec must fail.
	if err := standby.Apply(context.Background(), MeshSpec{}); err == nil {
		t.Fatal("standby Apply(empty) = nil, want non-leader error")
	}
}

func TestApplySupportsProviderGroupsAndGroupPrefix(t *testing.T) {
	c, _, ctx := startTestController(t, "apply-provider-groups")
	provider1 := spiffeid.RequireFromString("spiffe://test/workload/pay-1")
	provider2 := spiffeid.RequireFromString("spiffe://test/workload/pay-2")
	caller := spiffeid.RequireFromString("spiffe://test/workload/orders")

	if err := c.Apply(ctx, MeshSpec{
		Groups: []model.PrincipalGroup{
			{Name: "pay-backends", Members: []spiffeid.ID{provider1}},
			{Name: "pay-canary", Members: []spiffeid.ID{provider2}},
		},
		Services: []ServiceSpec{{
			Name:           "payments",
			Ports:          []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
			Providers:      []string{"group:pay-canary"},
			ProviderGroups: []string{"pay-backends"},
			Allow:          []AllowRule{{From: caller.String(), Port: "http"}},
		}},
	}); err != nil {
		t.Fatalf("Apply with provider groups: %v", err)
	}

	exp, err := c.ExplainAccess(ctx, ExplainRequest{Source: caller, Service: "payments", Port: "http"})
	if err != nil {
		t.Fatalf("ExplainAccess: %v", err)
	}
	if len(exp.BindOwners) != 2 {
		t.Fatalf("BindOwners = %v, want 2 group members", exp.BindOwners)
	}
	if exp.Reason != "no_healthy_endpoints" {
		t.Fatalf("Reason = %q, want no_healthy_endpoints", exp.Reason)
	}
}

func TestApplyRejectsDanglingReferences(t *testing.T) {
	c, _, ctx := startTestController(t, "apply-refs")

	cases := []struct {
		name string
		spec MeshSpec
	}{
		{
			name: "undeclared provider_groups",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:           "payments",
					Ports:          []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					ProviderGroups: []string{"missing-group"},
				}},
			},
		},
		{
			name: "undeclared provider group prefix",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:      "payments",
					Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					Providers: []string{"group:missing-group"},
				}},
			},
		},
		{
			name: "undeclared allow group",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:      "payments",
					Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					Providers: []string{"spiffe://test/workload/payments"},
					Allow:     []AllowRule{{Group: "missing-callers", Port: "http"}},
				}},
			},
		},
		{
			name: "unknown allow port",
			spec: MeshSpec{
				Services: []ServiceSpec{{
					Name:      "payments",
					Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
					Providers: []string{"spiffe://test/workload/payments"},
					Allow:     []AllowRule{{From: "spiffe://test/workload/orders", Port: "grpc"}},
				}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := c.Apply(ctx, tc.spec); !errors.Is(err, model.ErrInvalid) {
				t.Fatalf("Apply(%s) err=%v, want model.ErrInvalid", tc.name, err)
			}
		})
	}
}
