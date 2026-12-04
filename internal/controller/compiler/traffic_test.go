package compiler

import (
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestCompileTrafficPolicyOverlayAndHash(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	owner := spiffeid.RequireFromString("spiffe://test/payments")
	caller := spiffeid.RequireFromString("spiffe://test/orders")

	st := State{
		Services: map[string]CompiledService{
			"payments": {
				Spec: model.Service{
					Tenant: "acme",
					Name:   "payments",
					Ports: []model.ServicePort{
						{Name: "http", Protocol: model.ProtocolHTTP},
						{Name: "grpc", Protocol: model.ProtocolGRPC},
					},
				},
			},
		},
		BindPolicies: []model.BindPolicy{
			{Tenant: "acme", Name: "b1", Service: "payments", Principal: model.Principal{ID: owner}},
		},
		AuthorizationPolicies: []model.AuthorizationPolicy{
			{Tenant: "acme", Name: "a1", Service: "payments", Source: model.Principal{ID: caller}},
		},
		TrafficPolicies: []model.TrafficPolicy{
			{
				Tenant:  "acme",
				Name:    "z-port-grpc",
				Service: "payments",
				Port:    "grpc",
				TrafficConfig: model.TrafficConfig{
					Timeout: &model.TimeoutPolicy{Request: 5 * time.Second},
				},
			},
			{
				Tenant:  "acme",
				Name:    "a-service-wide",
				Service: "payments",
				TrafficConfig: model.TrafficConfig{
					Timeout:      &model.TimeoutPolicy{Connect: 200 * time.Millisecond, Request: 2 * time.Second},
					Retry:        &model.RetryPolicy{MaxAttempts: 3, RetryOn: []string{"503", "connect-failure"}},
					CellAffinity: &model.CellAffinityPolicy{PreferLocalCell: true, FailoverMinHealthy: 1},
				},
			},
		},
	}
	st.buildIndexes("acme")

	p, err := CompileWithOptions(st, 1, model.NodeIdentity{Tenant: "acme", NodeID: "n1", WorkloadID: caller}, now, time.Minute, CompileOptions{Cell: "us-east-1"})
	if err != nil {
		t.Fatalf("CompileWithOptions failed: %v", err)
	}
	if p.Cell != "us-east-1" {
		t.Fatalf("Plan.Cell = %q, want us-east-1", p.Cell)
	}
	if len(p.Outbound) != 2 {
		t.Fatalf("Outbound len=%d, want 2", len(p.Outbound))
	}
	// http port inherits service-wide policy untouched.
	httpOut := p.Outbound[0]
	if httpOut.Port.Name != "http" || httpOut.Traffic == nil || httpOut.Traffic.Timeout.Request != 2*time.Second || httpOut.Traffic.Retry.MaxAttempts != 3 {
		t.Fatalf("unexpected http traffic: %+v", httpOut.Traffic)
	}
	// grpc port overrides Timeout while inheriting Retry & CellAffinity from service-wide.
	grpcOut := p.Outbound[1]
	if grpcOut.Port.Name != "grpc" || grpcOut.Traffic == nil || grpcOut.Traffic.Timeout.Request != 5*time.Second || grpcOut.Traffic.Retry.MaxAttempts != 3 || !grpcOut.Traffic.CellAffinity.PreferLocalCell {
		t.Fatalf("unexpected grpc traffic overlay: %+v", grpcOut.Traffic)
	}

	// Topology hash is canonical across RetryOn ordering and sensitive to Plan.Cell.
	pReordered := p
	pReordered.Outbound = append([]model.OutboundService(nil), p.Outbound...)
	pReordered.Outbound[0].Traffic = p.Outbound[0].Traffic.Clone()
	pReordered.Outbound[0].Traffic.Retry.RetryOn = []string{"connect-failure", "503"}
	if ComputeTopologyHash(p) != ComputeTopologyHash(pReordered) {
		t.Fatal("ComputeTopologyHash not order-independent for RetryOn")
	}
	pOtherCell := p
	pOtherCell.Cell = "us-west-2"
	if ComputeTopologyHash(p) == ComputeTopologyHash(pOtherCell) {
		t.Fatal("ComputeTopologyHash did not distinguish Plan.Cell")
	}
}
