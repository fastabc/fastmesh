package catalog

import (
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// TestPlanTopologyHashGolden freezes the canonical topology digest of a rich
// Plan so later refactors preserve bit-for-bit identical digests.
func TestPlanTopologyHashGolden(t *testing.T) {
	baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	p := model.Plan{
		TypeURL:       model.PlanTypeURL,
		Tenant:        "default",
		Workload:      spiffeid.RequireFromString("spiffe://example.org/workload/payments"),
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

	got := ComputeTopologyHash(p)
	const want = "sha256:a82361758653b436b9d9a037fe90012be56538aa01af5c845bae5ee1a3cc5397"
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
	if reordered := ComputeTopologyHash(p); reordered != want {
		t.Fatalf("reordered topology hash = %q, want %q", reordered, want)
	}
}
