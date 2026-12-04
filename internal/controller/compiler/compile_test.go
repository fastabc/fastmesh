package compiler_test

import (
	"context"
	"encoding/json"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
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

	session := model.NodeIdentity{Tenant: "acme", NodeID: "node-payments", WorkloadID: spiffeid.RequireFromString("spiffe://test/payments")}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}, map[string]any{"spec": model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}})
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}, map[string]any{"spec": model.BindPolicy{Tenant: "acme", Service: "payments", Principal: model.Principal{ID: session.WorkloadID}}})
	return session, endpoint.Registration{Service: "payments", Port: "api", InstanceID: "instance-1", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:10001"), Ready: true}
}

// compilePlan consumes only one previously captured coherent View. It never
// performs another store read, including for endpoint eligibility or bind policies.
func compilePlan(view store.View, recipient model.NodeIdentity, now time.Time, validity time.Duration) (model.Plan, error) {
	c, err := compiler.Decode(view, recipient.Tenant)
	if err != nil {
		return model.Plan{}, err
	}
	return compiler.Compile(c, view.Revision, recipient, now, validity)
}

func decodeTenantState(viewer store.Viewer, ctx context.Context, tenant string) (compiler.State, error) {
	v, err := viewer.View(ctx, compiler.Ranges(tenant))
	if err != nil {
		return compiler.State{}, err
	}
	return compiler.Decode(v, tenant)
}

func testCanBindFromViewer(v store.Viewer) func(context.Context, string, string, spiffeid.ID) (bool, error) {
	return func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		c, err := decodeTenantState(v, ctx, tenant)
		if err != nil {
			return false, err
		}
		return c.CanBind(tenant, service, workload), nil
	}
}

var ctx = context.Background()

func TestCompileRecipientScopeAndCoherentRevocation(t *testing.T) {
	s := memory.New()
	publisher, req := seed(t, s)
	consumer := model.NodeIdentity{Tenant: "acme", NodeID: "node-orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders")}
	key := store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: "orders-payments"}
	put(t, s, key, map[string]any{"spec": model.AuthorizationPolicy{Tenant: "acme", Source: model.Principal{ID: consumer.WorkloadID}, Service: "payments", Port: "api"}})
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s)}
	if _, err := m.Register(ctx, publisher, req); err != nil {
		t.Fatal(err)
	}
	old, err := s.View(ctx, compiler.Ranges("acme"))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := compilePlan(old, consumer, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Inbound) != 0 || len(plan.Outbound) != 1 || len(plan.Outbound[0].Endpoints) != 1 || plan.InputRevision != old.Revision {
		t.Fatalf("wrong recipient plan: %+v", plan)
	}
	bound, err := compilePlan(old, publisher, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(bound.Inbound) != 1 || len(bound.Inbound[0].Allow) != 1 || len(bound.Outbound) != 0 {
		t.Fatalf("wrong publisher plan: %+v", bound)
	}
	done := make(chan error, 1)
	go func() {
		if err := s.DeleteObject(ctx, key); err != nil {
			done <- err
			return
		}
		req.Generation++
		req.Address = netip.MustParseAddrPort("127.0.0.1:10002")
		_, err := m.Register(ctx, publisher, req)
		done <- err
	}()
	for {
		view, err := s.View(ctx, compiler.Ranges("acme"))
		if err != nil {
			t.Fatal(err)
		}
		p, err := compilePlan(view, consumer, time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range p.Outbound {
			for _, e := range o.Endpoints {
				if e.Address.Port() == 10002 {
					t.Fatal("mixed new instance with revoked permission")
				}
			}
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			goto finished
		default:
		}
	}
finished:
	// Compiling a captured view still sees the original instance, never a
	// fresh endpoint fetched from the store after its authorization was read.
	captured, err := compilePlan(old, consumer, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if captured.Outbound[0].Endpoints[0].Address.Port() != 10001 {
		t.Fatal("compiler read outside View")
	}
	fresh, _ := s.View(ctx, compiler.Ranges("acme"))
	denied, err := compilePlan(fresh, consumer, time.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(denied.Outbound) != 0 {
		t.Fatal("revocation not reflected")
	}
}

func TestCompileLeaseRenewalAndRevokedBind(t *testing.T) {
	s := memory.New()
	publisher, req := seed(t, s)
	consumer := model.NodeIdentity{Tenant: "acme", NodeID: "node-orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders")}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: "allow"}, map[string]any{"spec": model.AuthorizationPolicy{Tenant: "acme", Service: "payments", Source: model.Principal{ID: consumer.WorkloadID}}})
	now := time.Now().UTC()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s), TTL: time.Minute, Now: func() time.Time { return now }}
	if _, err := m.Register(ctx, publisher, req); err != nil {
		t.Fatal(err)
	}
	compile := func() model.Plan {
		t.Helper()
		v, err := s.View(ctx, compiler.Ranges("acme"))
		if err != nil {
			t.Fatal(err)
		}
		p, err := compilePlan(v, consumer, now, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := compile()
	now = now.Add(time.Second)
	if _, err := m.Renew(ctx, publisher, "payments", req.InstanceID, 1); err != nil {
		t.Fatal(err)
	}
	b := compile()
	if a.TopologyHash != b.TopologyHash || a.InputRevision >= b.InputRevision || !b.Outbound[0].Endpoints[0].LeaseExpiresAt.After(a.Outbound[0].Endpoints[0].LeaseExpiresAt) {
		t.Fatal("renewal lost deadline or changed topology")
	}
	if err := s.DeleteObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}); err != nil {
		t.Fatal(err)
	}
	if len(compile().Outbound[0].Endpoints) != 0 {
		t.Fatal("revoked publisher still eligible before expiry reconciliation")
	}
}

func TestCompileOwnersSurviveTerminationDeletionAndExpiry(t *testing.T) {
	s := memory.New()
	publisher, req := seed(t, s)
	consumer := model.NodeIdentity{Tenant: "acme", NodeID: "orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders")}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: "allow"}, map[string]any{"spec": model.AuthorizationPolicy{Tenant: "acme", Service: "payments", Source: model.Principal{ID: consumer.WorkloadID}}})
	now := time.Now().UTC()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s), TTL: time.Minute, Now: func() time.Time { return now }}
	compile := func() model.OutboundService {
		t.Helper()
		v, err := s.View(ctx, compiler.Ranges("acme"))
		if err != nil {
			t.Fatal(err)
		}
		p, err := compilePlan(v, consumer, now, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Outbound) != 1 {
			t.Fatalf("outbound=%+v", p.Outbound)
		}
		return p.Outbound[0]
	}
	assertOwner := func(out model.OutboundService) {
		t.Helper()
		if len(out.Owners) != 1 || out.Owners[0] != publisher.WorkloadID {
			t.Fatalf("owners=%v", out.Owners)
		}
	}
	assertOwner(compile()) // Bind authorization does not require an instance.
	e, err := m.Register(ctx, publisher, req)
	if err != nil {
		t.Fatal(err)
	}
	if !e.Serving || !e.Ready || e.Terminating {
		t.Fatalf("initial conditions=%+v", e)
	}
	req.Generation++
	req.Ready, req.Serving, req.Terminating = false, true, true
	e, err = m.Register(ctx, publisher, req)
	if err != nil {
		t.Fatal(err)
	}
	if e.Ready || !e.Serving || !e.Terminating {
		t.Fatalf("terminating conditions=%+v", e)
	}
	out := compile()
	assertOwner(out)
	if len(out.Endpoints) != 1 || out.Endpoints[0].Ready || !out.Endpoints[0].Terminating {
		t.Fatalf("termination lost: %+v", out)
	}
	if err := m.Deregister(ctx, publisher, req.Service, req.InstanceID, req.Generation); err != nil {
		t.Fatal(err)
	}
	out = compile()
	assertOwner(out)
	if len(out.Endpoints) != 0 {
		t.Fatal("deleted instance still selected")
	}
	req.Generation++
	req.Terminating = false
	if _, err := m.Register(ctx, publisher, req); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	assertOwner(compile())
	if len(compile().Endpoints) != 0 {
		t.Fatal("expired instance still selected")
	}
	if err := s.DeleteObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}); err != nil {
		t.Fatal(err)
	}
	if len(compile().Owners) != 0 {
		t.Fatal("revoked owner survived")
	}
}

func TestGroupAndExactRulesCompileEquivalent(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	publisher, req := seed(t, s)
	manager := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s)}
	if _, err := manager.Register(ctx, publisher, req); err != nil {
		t.Fatal(err)
	}
	consumer := model.NodeIdentity{Tenant: "acme", NodeID: "orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders")}
	access := model.AuthorizationPolicy{Tenant: "acme", Service: "payments", Source: model.Principal{ID: consumer.WorkloadID}, L7: &model.HTTPMatch{Methods: []string{"GET", "POST"}, PathPrefix: "/pay/"}}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: "orders"}, map[string]any{"spec": access})
	capture := func(recipient model.NodeIdentity) model.Plan {
		v, err := s.View(ctx, compiler.Ranges("acme"))
		if err != nil {
			t.Fatal(err)
		}
		p, err := compilePlan(v, recipient, time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	exact := capture(publisher)
	exactOut := capture(consumer)
	for name, id := range map[string]spiffeid.ID{"callers": consumer.WorkloadID, "owners": publisher.WorkloadID} {
		put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.PrincipalGroupKind, Name: name}, map[string]any{"spec": model.PrincipalGroup{Tenant: "acme", Name: name, Members: []spiffeid.ID{id}}})
	}
	access.Source = model.Principal{Group: "callers"}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: "orders"}, map[string]any{"spec": access})
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}, map[string]any{"spec": model.BindPolicy{Tenant: "acme", Service: "payments", Principal: model.Principal{Group: "owners"}}})
	grouped := capture(publisher)
	groupedOut := capture(consumer)
	if len(groupedOut.Outbound) != 1 || len(groupedOut.Outbound[0].Endpoints) != 1 {
		t.Fatal("group rules did not project owners/endpoints")
	}
	if !reflect.DeepEqual(exact.Inbound, grouped.Inbound) || !reflect.DeepEqual(exactOut.Outbound, groupedOut.Outbound) {
		t.Fatalf("group projection differs: %+v %+v", exact, grouped)
	}
	// Group removal must remove both bind authorization and inbound permission.
	if err := s.DeleteObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.PrincipalGroupKind, Name: "owners"}); err != nil {
		t.Fatal(err)
	}
	if len(capture(publisher).Inbound) != 0 {
		t.Fatal("missing group retained bind permission")
	}
	var initial model.AuthorizationPolicy
	if err := json.Unmarshal([]byte(`{"tenant":"acme","service":"payments","source":{"id":"spiffe://test/orders"}}`), &initial); err != nil || initial.Source.ID != consumer.WorkloadID {
		t.Fatalf("structured principal: %+v %v", initial, err)
	}
	if err := json.Unmarshal([]byte(`{"tenant":"acme","service":"payments","source":"spiffe://test/orders"}`), &initial); err == nil {
		t.Fatalf("bare-string principal accepted: %+v", initial)
	}
}

func TestCompileIsolatesUnknownFieldsAndInvalidObjects(t *testing.T) {
	for _, tc := range []struct{ name, kind, data string }{
		{"unknown-service-field", model.ServiceKind, `{"spec":{"tenant":"acme","name":"payments","future":true,"ports":[{"name":"api","number":8080,"protocol":"tcp"}]}}`},
		{"unknown-bind-field", model.BindPolicyKind, `{"spec":{"tenant":"acme","service":"payments","principal":{"id":"spiffe://test/payments"},"future":true}}`},
		{"unknown-access-field", model.AuthorizationPolicyKind, `{"spec":{"tenant":"acme","service":"payments","source":{"id":"spiffe://test/orders"},"future":true}}`},
		{"invalid-service", model.ServiceKind, `{"spec":{"tenant":"acme","name":"bad","ports":[{"name":"api","number":8080,"protocol":"future"}]}}`},
		{"malformed-service", model.ServiceKind, `{"spec":`},
		{"invalid-bind", model.BindPolicyKind, `{"spec":{"tenant":"acme","service":"*","principal":{"id":"spiffe://test/payments"}}}`},
		{"invalid-access", model.AuthorizationPolicyKind, `{"spec":{"tenant":"acme","service":"*","source":{"id":"spiffe://test/orders"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := memory.New()
			publisher, _ := seed(t, s)
			consumer := model.NodeIdentity{Tenant: "acme", NodeID: "node-orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders")}
			put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: "allow"}, map[string]any{"spec": model.AuthorizationPolicy{Tenant: "acme", Service: "payments", Source: model.Principal{ID: consumer.WorkloadID}}})
			name := "bad"
			if tc.name == "unknown-service-field" || tc.name == "unknown-bind-field" {
				name = "payments"
			}
			if tc.name == "unknown-access-field" {
				name = "allow"
			}
			if _, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: "acme", Kind: tc.kind, Name: name}, Data: []byte(tc.data)}); err != nil {
				t.Fatal(err)
			}
			v, err := s.View(ctx, compiler.Ranges("acme"))
			if err != nil {
				t.Fatal(err)
			}
			for _, recipient := range []model.NodeIdentity{consumer, publisher} {
				p, err := compilePlan(v, recipient, time.Now(), time.Minute)
				if err != nil {
					t.Fatalf("unrelated object stopped tenant compilation: %v", err)
				}
				if len(p.Inbound)+len(p.Outbound) != 1 {
					t.Fatalf("valid service missing or invalid service included: %+v", p)
				}
				if len(p.Inbound) == 1 && len(p.Inbound[0].Allow) != 1 {
					t.Fatalf("invalid policy affected valid service: %+v", p.Inbound[0])
				}
			}
		})
	}
}

func TestCompileIgnoresInlineEndpointStatus(t *testing.T) {
	type inlineEndpointServiceRecord struct {
		Spec   model.Service `json:"spec"`
		Status struct {
			Endpoints []model.Endpoint `json:"endpoints"`
		} `json:"status"`
	}
	for _, tc := range []struct {
		name    string
		corrupt func(*inlineEndpointServiceRecord)
	}{
		{"generation", func(r *inlineEndpointServiceRecord) { r.Status.Endpoints[0].Generation = 0 }},
		{"address", func(r *inlineEndpointServiceRecord) {
			r.Status.Endpoints[0].Address = netip.MustParseAddrPort("0.0.0.0:8080")
		}},
		{"duplicate", func(r *inlineEndpointServiceRecord) {
			r.Status.Endpoints = append(r.Status.Endpoints, r.Status.Endpoints[0])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := memory.New()
			publisher, _ := seed(t, s)
			consumer := model.NodeIdentity{Tenant: "acme", NodeID: "node-orders", WorkloadID: spiffeid.RequireFromString("spiffe://test/orders")}
			for _, service := range []string{"payments", "bad"} {
				put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.AuthorizationPolicyKind, Name: service}, map[string]any{"spec": model.AuthorizationPolicy{Tenant: "acme", Service: service, Source: model.Principal{ID: consumer.WorkloadID}}})
			}
			put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "bad"}, map[string]any{"spec": model.BindPolicy{Tenant: "acme", Service: "bad", Principal: model.Principal{ID: publisher.WorkloadID}}})
			record := inlineEndpointServiceRecord{
				Spec: model.Service{Tenant: "acme", Name: "bad", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}},
			}
			record.Status.Endpoints = []model.Endpoint{{Tenant: "acme", Service: "bad", Port: "api", InstanceID: "instance", Owner: publisher.WorkloadID, Address: netip.MustParseAddrPort("127.0.0.1:8080"), Ready: true, Serving: true, LeaseExpiresAt: time.Now().Add(time.Minute), Generation: 1}}
			tc.corrupt(&record)
			key := store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "bad"}
			written := put(t, s, key, record)
			v, err := s.View(ctx, compiler.Ranges("acme"))
			if err != nil {
				t.Fatal(err)
			}
			p, err := compilePlan(v, consumer, time.Now(), time.Minute)
			if err != nil {
				t.Fatalf("invalid endpoint stopped tenant compilation: %v", err)
			}
			if len(p.Outbound) != 2 || len(p.Outbound[0].Endpoints) != 0 || len(p.Outbound[1].Endpoints) != 0 {
				t.Fatalf("invalid service was not isolated: %+v", p.Outbound)
			}
			current, err := s.GetObject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if current.ResourceVersion != written.ResourceVersion {
				t.Fatal("compilation mutated invalid stored status")
			}
		})
	}
}

// TestPlanTopologyHashGolden freezes the canonical topology digest of a rich
// Plan so later refactors preserve bit-for-bit identical digests.
func TestPlanTopologyHashGolden(t *testing.T) {
	baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	p := model.Plan{
		Tenant:        "default",
		WorkloadID:    spiffeid.RequireFromString("spiffe://example.org/workload/payments"),
		NodeID:        "node-1",
		InputRevision: 42,
		NotAfter:      baseTime.Add(5 * time.Minute),
		Inbound: []model.InboundService{
			{
				Service:    "payments",
				Port:       model.ServicePort{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP},
				RequiresL7: true,
				Allow: []model.InboundAllow{
					{
						Source: spiffeid.RequireFromString("spiffe://example.org/workload/orders"),
						L7: &model.HTTPMatch{
							Methods:    []string{"GET", "POST"},
							PathPrefix: "/pay",
						},
					},
					{
						Source: spiffeid.RequireFromString("spiffe://example.org/workload/admin"),
						L7: &model.HTTPMatch{
							Method: "GET",
							Path:   "/healthz",
						},
					},
				},
			},
		},
		Outbound: []model.OutboundService{
			{
				Service: "ledger",
				Port:    model.ServicePort{Name: "grpc", Number: 9090, Protocol: model.ProtocolGRPC},
				Owners: []spiffeid.ID{
					spiffeid.RequireFromString("spiffe://example.org/workload/ledger-b"),
					spiffeid.RequireFromString("spiffe://example.org/workload/ledger-a"),
				},
				Endpoints: []model.Endpoint{
					{
						Tenant:         "default",
						Service:        "ledger",
						Port:           "grpc",
						Owner:          spiffeid.RequireFromString("spiffe://example.org/workload/ledger-b"),
						InstanceID:     "inst-2",
						Generation:     2,
						Address:        netip.MustParseAddrPort("10.0.0.2:9090"),
						Ready:          true,
						Serving:        true,
						LeaseExpiresAt: baseTime.Add(30 * time.Second),
					},
					{
						Tenant:         "default",
						Service:        "ledger",
						Port:           "grpc",
						Owner:          spiffeid.RequireFromString("spiffe://example.org/workload/ledger-a"),
						InstanceID:     "inst-1",
						Generation:     1,
						Address:        netip.MustParseAddrPort("10.0.0.1:9090"),
						Ready:          true,
						Serving:        true,
						LeaseExpiresAt: baseTime.Add(60 * time.Second),
					},
				},
			},
		},
	}

	got := compiler.ComputeTopologyHash(p)
	const want = "sha256:f686acf55f48fe62a3cb2852af5a4f9e7091cacc8fd25519baae6704da2fbd72"
	if got != want {
		t.Fatalf("topology hash = %q, want %q", got, want)
	}

	// Changing deadlines, input watermark, or slice order must not alter the digest.
	p.NotAfter = p.NotAfter.Add(10 * time.Minute)
	p.InputRevision += 100
	p.Outbound[0].Endpoints[0].LeaseExpiresAt = baseTime.Add(99 * time.Second)
	p.Outbound[0].Owners[0], p.Outbound[0].Owners[1] = p.Outbound[0].Owners[1], p.Outbound[0].Owners[0]
	p.Outbound[0].Endpoints[0], p.Outbound[0].Endpoints[1] = p.Outbound[0].Endpoints[1], p.Outbound[0].Endpoints[0]
	p.Inbound[0].Allow[0], p.Inbound[0].Allow[1] = p.Inbound[0].Allow[1], p.Inbound[0].Allow[0]
	if reordered := compiler.ComputeTopologyHash(p); reordered != want {
		t.Fatalf("reordered topology hash = %q, want %q", reordered, want)
	}
}
