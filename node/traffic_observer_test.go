package node

import (
	"context"
	"net/http"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type recordingTrafficObserver struct {
	mu     sync.Mutex
	events []TrafficEvent
}

func (o *recordingTrafficObserver) ObserveTraffic(_ context.Context, ev TrafficEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, ev)
}

func (o *recordingTrafficObserver) snapshot() []TrafficEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]TrafficEvent, len(o.events))
	copy(out, o.events)
	return out
}

func TestTrafficObserverOptionAndRateLimitTelemetry(t *testing.T) {
	obs := &recordingTrafficObserver{}
	var cfg Config
	if err := WithTrafficObserver(obs)(&cfg); err != nil {
		t.Fatalf("WithTrafficObserver = %v", err)
	}
	if cfg.TrafficObserver != obs {
		t.Fatal("WithTrafficObserver did not set TrafficObserver")
	}

	rt := dataplane.New(nil, time.Second)
	rt.SetTrafficObserver(obs)

	ref := ServiceRef{Service: "payments", Port: "http"}
	providerID := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/api")
	consumerID := spiffeid.RequireFromString("spiffe://example.org/ns/default/sa/web")
	plan := &model.Plan{
		Tenant:        "default",
		NodeID:        "node-web",
		WorkloadID:    consumerID,
		InputRevision: 1,
		TopologyHash:  "hash-1",
		NotAfter:      time.Now().Add(time.Minute),
		Outbound: []model.OutboundService{
			{
				Service: "payments",
				Port:    model.ServicePort{Name: "http", Protocol: model.ProtocolHTTP},
				Owners:  []spiffeid.ID{providerID},
				Endpoints: []model.Endpoint{
					{
						Tenant:         "default",
						Service:        "payments",
						Port:           "http",
						InstanceID:     "inst-1",
						Owner:          providerID,
						Address:        netip.MustParseAddrPort("127.0.0.1:9999"),
						Ready:          true,
						Serving:        true,
						LeaseExpiresAt: time.Now().Add(time.Minute),
						Generation:     1,
					},
				},
				Traffic: &model.TrafficConfig{
					RateLimit: &model.RateLimitPolicy{RequestsPerSecond: 1, Burst: 1},
				},
			},
		},
	}
	if err := rt.Publish(context.Background(), nil, plan, time.Time{}); err != nil {
		t.Fatalf("Publish = %v", err)
	}

	n := &Node{
		cfg:     Config{ConnectTimeout: time.Second, DialTimeout: time.Second, TrafficObserver: obs},
		runtime: rt,
	}
	client := n.HTTPClient(ref)

	// Consume the single burst token via AllowRequest directly so the HTTP call hits ErrRateLimited cleanly.
	if !rt.AllowRequest(ref, plan.Outbound[0].Traffic.RateLimit) {
		t.Fatal("expected first rate-limit token to succeed")
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://payments.mesh/v1/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Do(req)
	if err == nil {
		t.Fatal("expected rate-limit error")
	}

	events := obs.snapshot()
	if len(events) != 1 {
		t.Fatalf("observed %d traffic events, want 1: %+v", len(events), events)
	}
	ev := events[0]
	if !ev.RateLimited || ev.Direction != Outbound || ev.Protocol != model.ProtocolHTTP || ev.Service != ref {
		t.Fatalf("unexpected TrafficEvent: %+v", ev)
	}
}
