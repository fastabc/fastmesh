package planwire

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func packPlan(p model.Plan) (*discoveryv1.Resource, error) {
	if !p.Valid() || p.TopologyHash == "" {
		return nil, model.ErrInvalid
	}
	body, err := json.Marshal(FromPlan(p))
	if err != nil {
		return nil, err
	}
	if len(body) > model.MaxPlanBodyBytes {
		return nil, model.ErrPlanTooLarge
	}
	return &discoveryv1.Resource{Name: p.NodeID, Version: p.TopologyHash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body}}, nil
}

func TestPlanRoundTripAndEnvelopeBinding(t *testing.T) {
	p := fuzzPlan()
	resource, err := packPlan(p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePlan(resource)
	if err != nil || got.TopologyHash != p.TopologyHash || got.NodeID != p.NodeID || len(got.Inbound) != 1 {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	for _, field := range []string{"name", "version", "type"} {
		t.Run(field, func(t *testing.T) {
			changed := proto.Clone(resource).(*discoveryv1.Resource)
			switch field {
			case "name":
				changed.Name += "wrong"
			case "version":
				changed.Version += "wrong"
			case "type":
				changed.Resource.TypeUrl = "fastmesh.plan.v3"
			}
			if _, err := DecodePlan(changed); err == nil {
				t.Fatal("accepted mismatched envelope")
			}
		})
	}
}

func TestPlanRejectsUnversionedBody(t *testing.T) {
	p := fuzzPlan()
	// A flat execution model is never a supported wire body.
	flat, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range [][]byte{flat, []byte("null"), []byte(`{}`), []byte(`{"header":null,"topology":{}}`)} {
		if _, err := DecodePlanBody(raw); err == nil {
			t.Fatalf("accepted body: %s", raw)
		}
	}
	if model.PlanTypeURL != "fastmesh.plan.v2" || model.PlanCapability != "mesh.plan.v2" {
		t.Fatal("unexpected protocol identity")
	}
}

func TestDecodePlanBodyRejectsV03Header(t *testing.T) {
	body := []byte(`{"header":{"tenant":"default","node_id":"node-1","workload":"spiffe://test/payments","input_revision":1,"not_after":"2030-01-01T00:00:00Z","topology_hash":"sha256:abc"},"topology":{"inbound":[],"outbound":[]}}`)
	if _, err := DecodePlanBody(body); !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("DecodePlanBody(v0.3 header) err = %v, want %v", err, model.ErrInvalid)
	}
}

func TestDecodePlanBodyIsolatesUnknownL7RuleAndRejectsDuplicateServicePort(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	p := model.Plan{
		Tenant:        "acme",
		NodeID:        "node-1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://test/payments"),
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
	p.TopologyHash = compiler.ComputeTopologyHash(p)

	// Inject a second allow rule with an unknown future L7 field ("headers") on the same port.
	rawWire, err := json.Marshal(FromPlan(p))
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

	decoded, err := DecodePlanBody(mutated)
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
		Tenant:        "acme",
		NodeID:        "node-1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://test/payments"),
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
	base.TopologyHash = compiler.ComputeTopologyHash(base)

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
			rawWire, err := json.Marshal(FromPlan(base))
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
			decoded, err := DecodePlanBody(mutated)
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
