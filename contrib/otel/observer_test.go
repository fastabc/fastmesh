package otel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

func TestNodeAndControllerObservers(t *testing.T) {
	cfg := Config{
		MeterProvider:  metricnoop.NewMeterProvider(),
		TracerProvider: tracenoop.NewTracerProvider(),
	}

	nodeObs, err := NewNodeObserver(cfg)
	if err != nil {
		t.Fatalf("NewNodeObserver = %v", err)
	}
	nodeObs.ObserveTraffic(context.Background(), node.TrafficEvent{
		Direction:   node.Outbound,
		Protocol:    model.ProtocolHTTP,
		Service:     node.ServiceRef{Service: "payments", Port: "http"},
		EndpointID:  "inst-1",
		HeaderRoute: "X-Canary",
		Attempts:    2,
		Duration:    15 * time.Millisecond,
		Err:         errors.New("transient"),
		RateLimited: true,
		Ejected:     true,
		ViaRelay:    false,
	})
	peer := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/web")
	nodeObs.PolicyAudited(node.Inbound, node.ServiceRef{Service: "payments", Port: "http"}, peer, true, "GET /v1")
	snap := nodeObs.AuditSnapshot()
	key := AuditCountKey{Service: "payments", Port: "http", Action: "AUDIT", Allowed: true}
	if snap[key] != 1 {
		t.Fatalf("AuditSnapshot[%+v] = %d, want 1", key, snap[key])
	}

	ctrlObs, err := NewControllerObserver(cfg)
	if err != nil {
		t.Fatalf("NewControllerObserver = %v", err)
	}
	done := ctrlObs.DiscoveryStreamOpened()
	ctrlObs.RecordDiscoveryPush("full", nil, 5*time.Millisecond)
	ctrlObs.RecordDiscoveryAck(true)
	ctrlObs.RecordPlanCompile(3*time.Millisecond, nil)
	ctrlObs.RecordPlanSignature(2*time.Millisecond, nil)
	ctrlObs.RecordPlanApplied("node-1", 42)
	done()
}
