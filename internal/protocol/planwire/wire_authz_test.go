package planwire

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestDecodePlanBodyGRPCAndActionWhitelist(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	caller := spiffeid.RequireFromString("spiffe://test/orders")
	p := model.Plan{
		Tenant:        "acme",
		NodeID:        "node-1",
		WorkloadID:    spiffeid.RequireFromString("spiffe://test/payments"),
		InputRevision: 1,
		NotAfter:      now.Add(time.Minute),
		Inbound: []model.InboundService{
			{
				Service:    "payments",
				Port:       model.ServicePort{Name: "rpc", Protocol: model.ProtocolGRPC, RequiresL7: true},
				RequiresL7: true,
				Allow: []model.InboundAllow{
					{Source: caller, Action: model.ActionAllow, GRPC: &model.GRPCMatch{Service: "acme.pay.v1.Pay", Methods: []string{"Charge", "Refund"}}},
					{Source: caller, Action: model.ActionAudit, GRPC: &model.GRPCMatch{Service: "acme.pay.v1.Pay", Method: "Refund"}},
					{Source: caller, Action: model.ActionDeny, GRPC: &model.GRPCMatch{Service: "acme.pay.v1.Pay", Method: "Void"}},
				},
			},
		},
	}
	p.TopologyHash = compiler.ComputeTopologyHash(p)

	rawWire, err := json.Marshal(FromPlan(p))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodePlanBody(rawWire)
	if err != nil {
		t.Fatalf("DecodePlanBody roundtrip failed: %v", err)
	}
	if len(decoded.Inbound) != 1 || !decoded.Inbound[0].Port.RequiresL7 || len(decoded.Inbound[0].Allow) != 3 {
		t.Fatalf("unexpected decoded inbound: %+v", decoded.Inbound)
	}
	if decoded.Inbound[0].Allow[2].Action != model.ActionDeny || decoded.Inbound[0].Allow[2].GRPC.Method != "Void" {
		t.Fatalf("unexpected decoded GRPC DENY rule: %+v", decoded.Inbound[0].Allow[2])
	}

	// Inject invalid rules with unknown grpc field, bad action, and L7+GRPC coexistence.
	var doc map[string]any
	if err := json.Unmarshal(rawWire, &doc); err != nil {
		t.Fatal(err)
	}
	first := doc["topology"].(map[string]any)["inbound"].([]any)[0].(map[string]any)
	allow := first["allow"].([]any)
	allow = append(allow,
		map[string]any{
			"source": "spiffe://test/bad1",
			"grpc":   map[string]any{"service": "acme.pay.v1.Pay", "headers": map[string]string{"x": "1"}},
		},
		map[string]any{
			"source": "spiffe://test/bad2",
			"action": "BOGUS",
		},
		map[string]any{
			"source": "spiffe://test/bad3",
			"l7":     map[string]any{"method": "POST"},
			"grpc":   map[string]any{"service": "acme.pay.v1.Pay"},
		},
	)
	first["allow"] = allow
	mutated, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	decoded2, err := DecodePlanBody(mutated)
	if err != nil {
		t.Fatalf("DecodePlanBody failed on mutated payload: %v", err)
	}
	if len(decoded2.Inbound) != 1 || len(decoded2.Inbound[0].Allow) != 3 {
		t.Fatalf("expected exactly 3 valid rules preserved, got %+v", decoded2.Inbound)
	}
}
