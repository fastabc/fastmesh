package model

import (
	"testing"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestServicePortRequiresL7Validation(t *testing.T) {
	t.Parallel()

	mixed := Service{
		Tenant: "acme",
		Name:   "orders",
		Ports: []ServicePort{
			{Name: "raw", Protocol: ProtocolTCP},
			{Name: "api", Protocol: ProtocolHTTP, RequiresL7: true},
			{Name: "rpc", Protocol: ProtocolGRPC, RequiresL7: true},
		},
	}
	if err := mixed.Validate(); err != nil {
		t.Fatalf("mixed service with port-level RequiresL7 should be valid: %v", err)
	}

	badTCPPort := Service{
		Tenant: "acme",
		Name:   "orders",
		Ports: []ServicePort{
			{Name: "raw", Protocol: ProtocolTCP, RequiresL7: true},
		},
	}
	if err := badTCPPort.Validate(); err == nil {
		t.Fatal("expected TCP port with RequiresL7=true to fail validation")
	}

	badServiceL7 := Service{
		Tenant:     "acme",
		Name:       "orders",
		RequiresL7: true,
		Ports: []ServicePort{
			{Name: "raw", Protocol: ProtocolTCP},
			{Name: "api", Protocol: ProtocolHTTP},
		},
	}
	if err := badServiceL7.Validate(); err == nil {
		t.Fatal("expected service-level RequiresL7=true with TCP port to fail validation")
	}
}

func TestPolicyActionAndGRPCMatch(t *testing.T) {
	t.Parallel()

	if PolicyAction("").Effective() != ActionAllow || ActionAllow.Effective() != ActionAllow || ActionAudit.Effective() != ActionAudit || ActionDeny.Effective() != ActionDeny {
		t.Fatal("unexpected PolicyAction.Effective()")
	}
	for _, a := range []PolicyAction{"", ActionAllow, ActionAudit, ActionDeny} {
		if !a.Valid() {
			t.Fatalf("expected action %q to be valid", a)
		}
	}
	for _, a := range []PolicyAction{"allow", "DROP", "REJECT"} {
		if a.Valid() {
			t.Fatalf("expected action %q to be invalid", a)
		}
	}

	validMatches := []GRPCMatch{
		{},
		{Service: "acme.orders.v1.OrderService"},
		{Service: "acme.orders.v1.OrderService", Method: "GetOrder"},
		{Service: "acme.orders.v1.OrderService", Methods: []string{"GetOrder", "ListOrders"}},
		{Method: "Check"},
	}
	for _, m := range validMatches {
		if !m.Valid() {
			t.Fatalf("expected GRPCMatch %+v to be valid", m)
		}
	}

	invalidMatches := []GRPCMatch{
		{Method: "Get", Methods: []string{"List"}},
		{Service: ".acme.OrderService"},
		{Service: "acme.OrderService."},
		{Service: "acme..OrderService"},
		{Service: "acme/*"},
		{Service: "acme OrderService"},
		{Method: "Get*"},
		{Method: "Get/Order"},
		{Methods: []string{""}},
		{Methods: []string{"GetOrder", "Bad Method"}},
	}
	for _, m := range invalidMatches {
		if m.Valid() {
			t.Fatalf("expected GRPCMatch %+v to be invalid", m)
		}
	}

	m := GRPCMatch{Service: "acme.orders.v1.OrderService", Methods: []string{"GetOrder", "ListOrders"}}
	if !m.Matches("/acme.orders.v1.OrderService/GetOrder") || !m.Matches("/acme.orders.v1.OrderService/ListOrders") {
		t.Fatal("expected valid gRPC fullMethods to match")
	}
	for _, bad := range []string{
		"/acme.orders.v1.OrderService/DeleteOrder",
		"/acme.other.v1.OrderService/GetOrder",
		"acme.orders.v1.OrderService/GetOrder",
		"/acme.orders.v1.OrderService/",
		"//GetOrder",
		"/acme.orders.v1.OrderService/GetOrder/extra",
		"/acme..v1.OrderService/GetOrder",
		"/acme.orders.v1.OrderService/Get Order",
	} {
		if m.Matches(bad) {
			t.Fatalf("expected %q not to match", bad)
		}
	}

	id := spiffeid.RequireFromString("spiffe://test/caller")
	both := AuthorizationPolicy{
		Tenant:  "acme",
		Service: "orders",
		Source:  Principal{ID: id},
		L7:      &HTTPMatch{Method: "POST"},
		GRPC:    &GRPCMatch{Service: "acme.orders.v1.OrderService"},
	}
	if err := both.Validate(); err == nil {
		t.Fatal("expected L7 and GRPC coexistence to fail validation")
	}
	in := InboundService{Service: "orders", Port: ServicePort{Name: "rpc", Protocol: ProtocolGRPC}}
	allow := InboundAllow{Source: id, Action: ActionDeny, GRPC: &GRPCMatch{Service: "acme.orders.v1.OrderService", Method: "DeleteOrder"}}
	if !allow.ValidFor("acme", in) {
		t.Fatal("expected valid GRPC DENY InboundAllow")
	}
	badAllow := InboundAllow{Source: id, Action: "INVALID"}
	if badAllow.ValidFor("acme", in) {
		t.Fatal("expected invalid Action InboundAllow to fail ValidFor")
	}
}
