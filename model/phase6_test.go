package model

import (
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestEndpointMultiPathAndRelayOnlyValidation(t *testing.T) {
	owner := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/api")
	now := time.Now().UTC()

	// Pure NAT-behind relay-only endpoint (zero Address) must be valid in Plan.
	ep := Endpoint{
		Tenant:         "default",
		Service:        "edge-api",
		Port:           "http",
		InstanceID:     "edge-1",
		Owner:          owner,
		RelayAddrs:     []string{"gw-us-1.example.com:443", "gw-us-2.example.com:443"},
		RelaySlot:      "edge-api/http/edge-1",
		Ready:          true,
		Serving:        true,
		LeaseExpiresAt: now.Add(time.Minute),
		Generation:     1,
	}
	if ep.HasDirectAddr() {
		t.Fatal("expected HasDirectAddr=false for zero Address")
	}
	if !ep.HasRelayPath() {
		t.Fatal("expected HasRelayPath=true")
	}
	p := Plan{
		Tenant:        "default",
		NodeID:        "node-web",
		WorkloadID:    spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/web"),
		InputRevision: 1,
		NotAfter:      now.Add(time.Minute),
		Outbound: []OutboundService{
			{
				Service:   "edge-api",
				Port:      ServicePort{Name: "http", Protocol: ProtocolHTTP},
				Owners:    []spiffeid.ID{owner},
				Endpoints: []Endpoint{ep},
			},
		},
	}
	if !p.Valid() {
		t.Fatal("Plan with relay-only endpoint should be valid")
	}

	if ValidRelaySlot("INVALID_UPPER") || ValidRelaySlot("") {
		t.Fatal("ValidRelaySlot accepted invalid slot")
	}
}

func TestTrafficConfigPhase6Extensions(t *testing.T) {
	tc := &TrafficConfig{
		SlowStart: &SlowStartPolicy{Window: 30 * time.Second, MinWeightPercent: 10},
		Mirror:    &MirrorPolicy{Service: ServiceRef{Service: "payments-shadow", Port: "http"}, Percentage: 25, Timeout: 2 * time.Second},
		Fault:     &FaultInjectionPolicy{Delay: 50 * time.Millisecond, AbortCode: 503, Percentage: 5},
	}
	if err := tc.Validate(); err != nil {
		t.Fatalf("TrafficConfig.Validate = %v, want nil", err)
	}
	cloned := tc.Clone()
	if cloned.SlowStart.Window != 30*time.Second || cloned.Mirror.Percentage != 25 || cloned.Fault.AbortCode != 503 {
		t.Fatalf("Clone did not preserve Phase 6 fields: %+v", cloned)
	}
}
