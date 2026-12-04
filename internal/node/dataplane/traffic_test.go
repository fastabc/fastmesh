package dataplane

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/breaker"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestOrderCandidateTiersCellAffinityAndCanaryWeights(t *testing.T) {
	t.Parallel()

	ownerV1 := spiffeid.RequireFromString("spiffe://test/v1")
	ownerV2 := spiffeid.RequireFromString("spiffe://test/v2")
	mk := func(inst string, owner spiffeid.ID, cell string, labels map[string]string) dialCandidate {
		return dialCandidate{
			Endpoint: model.Endpoint{
				Tenant: "default", Service: "svc", Port: "http", InstanceID: inst,
				Owner: owner, Address: netip.MustParseAddrPort("127.0.0.1:8080"),
				Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute),
				Cell: cell, Labels: labels,
			},
			Circuit: breaker.New(breaker.Config{}),
		}
	}

	// 1. Cell affinity with sufficient local endpoints splits into [local, remote] tiers.
	cands := []dialCandidate{
		mk("east-1", ownerV1, "east", nil),
		mk("east-2", ownerV1, "east", nil),
		mk("west-1", ownerV1, "west", nil),
	}
	tiers := orderCandidateTiers(cands, "east", &model.TrafficConfig{
		CellAffinity: &model.CellAffinityPolicy{PreferLocalCell: true, FailoverMinHealthy: 2},
	})
	if len(tiers) != 2 || len(tiers[0]) != 2 || len(tiers[1]) != 1 {
		t.Fatalf("unexpected cell-affinity tiers: %d (%d, %d)", len(tiers), len(tiers[0]), len(tiers[1]))
	}
	if tiers[1][0].Endpoint.Cell != "west" {
		t.Fatalf("expected remote tier to hold west endpoint, got %q", tiers[1][0].Endpoint.Cell)
	}

	// 2. When local healthy < FailoverMinHealthy, pool local+remote into one tier.
	tiersPooled := orderCandidateTiers(cands, "west", &model.TrafficConfig{
		CellAffinity: &model.CellAffinityPolicy{PreferLocalCell: true, FailoverMinHealthy: 2},
	})
	if len(tiersPooled) != 1 || len(tiersPooled[0]) != 3 {
		t.Fatalf("expected single pooled tier when local < minHealthy, got %d tiers", len(tiersPooled))
	}

	// 3. Canary weights distribute proportionally (~80/20) and keep unmatched last.
	weightedCands := []dialCandidate{
		mk("v1", ownerV1, "east", map[string]string{"track": "stable"}),
		mk("v2", ownerV2, "east", map[string]string{"track": "canary"}),
		mk("unmatched", spiffeid.RequireFromString("spiffe://test/other"), "east", nil),
	}
	tc := &model.TrafficConfig{
		Weights: []model.WeightedTarget{
			{MatchLabels: map[string]string{"track": "stable"}, Weight: 80},
			{Owner: ownerV2, Weight: 20},
		},
	}
	stableFirst := 0
	const trials = 1000
	for range trials {
		wt := orderCandidateTiers(weightedCands, "east", tc)
		if len(wt) != 3 {
			t.Fatalf("expected 3 tiers (2 weighted + 1 unmatched), got %d", len(wt))
		}
		if wt[2][0].Endpoint.InstanceID != "unmatched" {
			t.Fatalf("unmatched endpoint must always be last fallback, got %s", wt[2][0].Endpoint.InstanceID)
		}
		if wt[0][0].Endpoint.InstanceID == "v1" {
			stableFirst++
		}
	}
	if stableFirst < 700 || stableFirst > 900 {
		t.Fatalf("stable bucket picked first %d/%d times, want ~800", stableFirst, trials)
	}
}

func TestRecordEndpointResultEnforcesMaxEjectionPercentAndConnectTimeout(t *testing.T) {
	t.Parallel()

	clientID := spiffeid.RequireFromString("spiffe://test/client")
	serverID := spiffeid.RequireFromString("spiffe://test/server")
	ref := model.ServiceRef{Service: "payments", Port: "http"}

	ep1 := model.Endpoint{Tenant: "default", Service: "payments", Port: "http", InstanceID: "i1", Owner: serverID, Address: netip.MustParseAddrPort("127.0.0.1:10001"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	ep2 := model.Endpoint{Tenant: "default", Service: "payments", Port: "http", InstanceID: "i2", Owner: serverID, Address: netip.MustParseAddrPort("127.0.0.1:10002"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	p := &model.Plan{
		Tenant: "default", NodeID: "n1", WorkloadID: clientID, InputRevision: 1,
		NotAfter: time.Now().Add(time.Minute), TopologyHash: "sha256:t1",
		Outbound: []model.OutboundService{{
			Service: "payments", Port: model.ServicePort{Name: "http", Protocol: model.ProtocolHTTP},
			Owners:    []spiffeid.ID{serverID},
			Endpoints: []model.Endpoint{ep1, ep2},
			Traffic: &model.TrafficConfig{
				OutlierDetection: &model.OutlierDetection{
					ConsecutiveErrors:  2,
					BaseEjectionTime:   time.Minute,
					MaxEjectionPercent: 50, // max 1 of 2 endpoints ejected
				},
			},
		}},
	}
	r := New(nil, time.Second)
	installPlan(t, r, *p)

	// Eject ep1 after 2 failures.
	r.RecordEndpointResult(ref, ep1, false)
	r.RecordEndpointResult(ref, ep1, false)
	if r.Circuit(ep1).State() != breaker.StateOpen {
		t.Fatalf("ep1 breaker state = %v, want open", r.Circuit(ep1).State())
	}

	// ep2 hits 2 failures, but MaxEjectionPercent=50% caps ejection at 1/2 endpoints!
	r.RecordEndpointResult(ref, ep2, false)
	r.RecordEndpointResult(ref, ep2, false)
	if r.Circuit(ep2).State() != breaker.StateClosed {
		t.Fatalf("ep2 breaker state = %v, want closed due to MaxEjectionPercent=50%%", r.Circuit(ep2).State())
	}
	// Repeated plan heartbeats (Reconcile) must NOT bypass MaxEjectionPercent and open ep2.
	if err := r.Reconcile(); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if r.Circuit(ep2).State() != breaker.StateClosed {
		t.Fatalf("ep2 breaker opened after Reconcile heartbeat, bypassing MaxEjectionPercent=50%%")
	}
	if got := r.DialableCounts(p, time.Now())[ref]; got != 1 {
		t.Fatalf("DialableCounts = %d, want 1", got)
	}

	// Verify panic bypass if both endpoints were already opened before cap lowered,
	// and verify DialableCounts excludes terminating endpoints during panic bypass.
	r.Circuit(ep2).OnFailure()
	if r.Circuit(ep2).State() != breaker.StateOpen {
		t.Fatal("expected manual OnFailure to open ep2")
	}
	epTerm := model.Endpoint{Tenant: "default", Service: "payments", Port: "http", InstanceID: "i3", Owner: serverID, Address: netip.MustParseAddrPort("127.0.0.1:10003"), Ready: false, Serving: true, Terminating: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	pWithTerm := *p
	pWithTerm.Outbound = []model.OutboundService{p.Outbound[0]}
	pWithTerm.Outbound[0].Endpoints = []model.Endpoint{ep1, ep2, epTerm}
	if got := r.DialableCounts(&pWithTerm, time.Now())[ref]; got != 2 {
		t.Fatalf("DialableCounts under panic bypass with terminating endpoint = %d, want 2", got)
	}

	// Removing OutlierDetection resets existing breaker thresholds back to defaults (5 failures).
	ep3 := model.Endpoint{Tenant: "default", Service: "payments", Port: "http", InstanceID: "i-reset", Owner: serverID, Address: netip.MustParseAddrPort("127.0.0.1:10004"), Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute)}
	pReset := *p
	pReset.Outbound = []model.OutboundService{p.Outbound[0]}
	pReset.Outbound[0].Endpoints = []model.Endpoint{ep3}
	installPlan(t, r, pReset)
	pReset.Outbound[0].Traffic = nil
	pReset.InputRevision = 2
	installPlan(t, r, pReset)
	r.RecordEndpointResult(ref, ep3, false)
	r.RecordEndpointResult(ref, ep3, false)
	if r.Circuit(ep3).State() != breaker.StateClosed {
		t.Fatalf("ep3 opened after 2 failures despite OutlierDetection removal; stale threshold retained")
	}

	// Verify Timeout.Connect bounds a stalled TCP accept/handshake.
	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	stalledLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stalledLis.Close()
	go func() {
		conn, err := stalledLis.Accept()
		if err == nil {
			defer conn.Close()
			time.Sleep(500 * time.Millisecond)
		}
	}()
	pTimeout := &model.Plan{
		Tenant: "default", NodeID: "n1", WorkloadID: spiffeid.RequireFromString(clientIdentity.svid.ID.String()), InputRevision: 1,
		NotAfter: time.Now().Add(time.Minute), TopologyHash: "sha256:t2",
		Outbound: []model.OutboundService{{
			Service: "payments", Port: model.ServicePort{Name: "http", Protocol: model.ProtocolHTTP},
			Owners: []spiffeid.ID{spiffeid.RequireFromString(serverIdentity.svid.ID.String())},
			Endpoints: []model.Endpoint{{
				Tenant: "default", Service: "payments", Port: "http", InstanceID: "slow",
				Owner: spiffeid.RequireFromString(serverIdentity.svid.ID.String()),
				Address: netip.MustParseAddrPort(stalledLis.Addr().String()),
				Ready: true, Serving: true, Generation: 1, LeaseExpiresAt: time.Now().Add(time.Minute),
			}},
			Traffic: &model.TrafficConfig{
				Timeout: &model.TimeoutPolicy{Connect: 60 * time.Millisecond},
			},
		}},
	}
	r2 := New(testX509Source(clientIdentity), 5*time.Second)
	installPlan(t, r2, *pTimeout)
	start := time.Now()
	if c, err := r2.Dial(context.Background(), ref); err == nil {
		_ = c.Close()
		t.Fatal("expected stalled handshake to time out")
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("Connect timeout took %v, want ~60ms", elapsed)
	}
}
