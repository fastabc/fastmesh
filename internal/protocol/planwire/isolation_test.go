package planwire_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestDecodePlanBodyIsolatesUnknownL7RuleAndRejectsDuplicateServicePort(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	p := model.Plan{
		TypeURL:       model.PlanTypeURL,
		Tenant:        "acme",
		NodeID:        "node-1",
		Workload:      spiffeid.RequireFromString("spiffe://test/payments"),
		InputRevision: 10,
		NotAfter:      now.Add(time.Minute),
		Inbound: []model.InboundService{
			{
				Service: "payments",
				Port:    model.ServicePort{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP},
				Allow: []model.InboundAllow{
					{Source: spiffeid.RequireFromString("spiffe://test/orders"), L7: &model.HTTPMatch{Method: "POST", Path: "/pay"}},
				},
			},
		},
	}
	p.TopologyHash = catalog.ComputeTopologyHash(p)

	// Inject a second allow rule with an unknown future L7 field ("headers") on the same port.
	rawWire, err := json.Marshal(planwire.FromPlan(p))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(rawWire, &doc); err != nil {
		t.Fatal(err)
	}
	topo := doc["topology"].(map[string]any)
	inbound := topo["inbound"].([]any)
	first := inbound[0].(map[string]any)
	allow := first["allow"].([]any)
	allow = append(allow, map[string]any{
		"source": "spiffe://test/canary",
		"l7": map[string]any{
			"method":  "GET",
			"path":    "/pay",
			"headers": map[string]string{"x-canary": "1"},
		},
	})
	first["allow"] = allow

	// Also append a duplicate service/port entry for a second service ("dup") to verify fail-closed removal.
	dupEntry := map[string]any{
		"service": "dup",
		"port":    map[string]any{"name": "http", "number": 8081, "protocol": "http"},
		"allow":   []any{map[string]any{"source": "spiffe://test/orders"}},
	}
	inbound = append(inbound, dupEntry, dupEntry)
	topo["inbound"] = inbound

	mutated, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := planwire.DecodePlanBody(mutated)
	if err != nil {
		t.Fatalf("DecodePlanBody returned error: %v", err)
	}
	if len(decoded.Inbound) != 1 || decoded.Inbound[0].Service != "payments" {
		t.Fatalf("decoded.Inbound = %+v, want only payments (duplicate dup removed)", decoded.Inbound)
	}
	if len(decoded.Inbound[0].Allow) != 1 {
		t.Fatalf("payments.Allow len = %d, want 1 valid rule preserved", len(decoded.Inbound[0].Allow))
	}
	if decoded.Inbound[0].Allow[0].Source.String() != "spiffe://test/orders" {
		t.Fatalf("preserved source = %s, want spiffe://test/orders", decoded.Inbound[0].Allow[0].Source)
	}
}

func TestDecodePlanBodyIsolatesMalformedAllowRuleJSONTypes(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	base := model.Plan{
		TypeURL:       model.PlanTypeURL,
		Tenant:        "acme",
		NodeID:        "node-1",
		Workload:      spiffeid.RequireFromString("spiffe://test/payments"),
		InputRevision: 11,
		NotAfter:      now.Add(time.Minute),
		Inbound: []model.InboundService{
			{
				Service: "payments",
				Port:    model.ServicePort{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP},
				Allow: []model.InboundAllow{
					{Source: spiffeid.RequireFromString("spiffe://test/orders"), L7: &model.HTTPMatch{Method: "POST", Path: "/pay"}},
				},
			},
		},
	}
	base.TopologyHash = catalog.ComputeTopologyHash(base)

	cases := []struct {
		name      string
		mutate    func(first map[string]any)
		wantAllow int
	}{
		{
			name: "bad-source-type-preserves-valid-sibling",
			mutate: func(first map[string]any) {
				allow := first["allow"].([]any)
				allow = append(allow, map[string]any{"source": 12345})
				first["allow"] = allow
			},
			wantAllow: 1,
		},
		{
			name: "bad-l7-methods-type-preserves-valid-sibling",
			mutate: func(first map[string]any) {
				allow := first["allow"].([]any)
				allow = append(allow, map[string]any{
					"source": "spiffe://test/canary",
					"l7":     map[string]any{"methods": "GET"},
				})
				first["allow"] = allow
			},
			wantAllow: 1,
		},
		{
			name: "non-array-allow-fails-closed-for-port",
			mutate: func(first map[string]any) {
				first["allow"] = map[string]any{"source": "spiffe://test/orders"}
			},
			wantAllow: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawWire, err := json.Marshal(planwire.FromPlan(base))
			if err != nil {
				t.Fatal(err)
			}
			var doc map[string]any
			if err := json.Unmarshal(rawWire, &doc); err != nil {
				t.Fatal(err)
			}
			first := doc["topology"].(map[string]any)["inbound"].([]any)[0].(map[string]any)
			tc.mutate(first)
			mutated, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := planwire.DecodePlanBody(mutated)
			if err != nil {
				t.Fatalf("DecodePlanBody err=%v", err)
			}
			if len(decoded.Inbound) != 1 {
				t.Fatalf("decoded.Inbound len=%d, want 1", len(decoded.Inbound))
			}
			if len(decoded.Inbound[0].Allow) != tc.wantAllow {
				t.Fatalf("Allow len=%d, want %d", len(decoded.Inbound[0].Allow), tc.wantAllow)
			}
			if tc.wantAllow == 1 && decoded.Inbound[0].Allow[0].Source.String() != "spiffe://test/orders" {
				t.Fatalf("preserved source=%s, want spiffe://test/orders", decoded.Inbound[0].Allow[0].Source)
			}
		})
	}
}
