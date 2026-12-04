package plancache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// TestLeaseRenewal100Endpoints50RoundsZeroMissesAfterWarmup verifies BUG-02:
// across 50 consecutive rounds of 100 endpoint lease renewals, TopologyEpoch
// remains stable, plancache Hits grow linearly, and Misses stay 0 after round 0.
func TestLeaseRenewal100Endpoints50RoundsZeroMissesAfterWarmup(t *testing.T) {
	const (
		endpointsCount = 100
		rounds         = 50
		recipients     = 4
	)
	f, views := newCacheFixture(t, 1, endpointsCount)
	tenant := views[0].Tenant
	initialEpoch := views[0].TopologyEpoch

	var cache Cache
	var compiles int
	record := func(time.Duration, error) { compiles++ }
	sessions := make([]model.NodeIdentity, recipients)
	for i := range sessions {
		sessions[i] = model.NodeIdentity{Tenant: tenant, NodeID: fmt.Sprintf("node-%d", i), WorkloadID: f.owner}
	}

	// Round 0: warm up cache for all recipients.
	for _, s := range sessions {
		if _, _, err := cache.Resource(context.Background(), views[0], s, model.PlanTypeURL, f.now, time.Minute, record); err != nil {
			t.Fatal(err)
		}
	}
	warmStats := cache.Stats()
	if warmStats.Misses != recipients || warmStats.Hits != 0 || compiles != recipients {
		t.Fatalf("warmup stats unexpected: %+v compiles=%d", warmStats, compiles)
	}

	prevRev := views[0].Revision
	for round := 1; round <= rounds; round++ {
		deadline := f.now.Add(time.Hour + time.Duration(round)*10*time.Second)
		var lastRev int64
		for i := range endpointsCount {
			svc := fmt.Sprintf("service-%d", i)
			e := f.endpoint(tenant, svc)
			e.LeaseExpiresAt = deadline
			lastRev = f.put(tenant, model.EndpointKind, storekeys.Endpoint(tenant, svc, f.owner, e.InstanceID).Name, endpoint.Record{Endpoint: e})
			if (i+1)%8 == 0 {
				_ = f.capture(tenant, lastRev)
			}
		}
		view := f.capture(tenant, lastRev)
		if view.TopologyEpoch != initialEpoch {
			t.Fatalf("round %d: lease-only renewal incremented TopologyEpoch %d -> %d", round, initialEpoch, view.TopologyEpoch)
		}
		if view.Revision <= prevRev {
			t.Fatalf("round %d: revision did not advance (%d <= %d)", round, view.Revision, prevRev)
		}
		prevRev = view.Revision

		now := f.now.Add(time.Duration(round) * time.Second)
		for _, s := range sessions {
			res, p, err := cache.Resource(context.Background(), view, s, model.PlanTypeURL, now, time.Minute, record)
			if err != nil {
				t.Fatalf("round %d: Resource: %v", round, err)
			}
			if p.InputRevision != view.Revision {
				t.Fatalf("round %d: InputRevision=%d want %d", round, p.InputRevision, view.Revision)
			}
			if len(p.Outbound) != endpointsCount || len(p.Outbound[0].Endpoints) != 1 {
				t.Fatalf("round %d: unexpected outbound count %d", round, len(p.Outbound))
			}
			if !p.Outbound[0].Endpoints[0].LeaseExpiresAt.Equal(deadline) {
				t.Fatalf("round %d: endpoint deadline=%v want %v", round, p.Outbound[0].Endpoints[0].LeaseExpiresAt, deadline)
			}
			if len(res.Resource.Value) == 0 {
				t.Fatalf("round %d: empty wire body", round)
			}
		}

		st := cache.Stats()
		wantHits := uint64(round * recipients)
		if st.Hits != wantHits {
			t.Fatalf("round %d: Hits=%d want %d", round, st.Hits, wantHits)
		}
		if st.Misses-warmStats.Misses != 0 {
			t.Fatalf("round %d: post-warmup Misses=%d want 0", round, st.Misses-warmStats.Misses)
		}
	}
	if compiles != recipients {
		t.Fatalf("expected %d total compiles, got %d", recipients, compiles)
	}
}

// TestPlanCacheMatchesFullRecompileUnderMixedMutations verifies that cached
// projections produce byte-identical wire bodies to fresh full catalog decodes
// across a randomized sequence of lease renewals and topology mutations.
func TestPlanCacheMatchesFullRecompileUnderMixedMutations(t *testing.T) {
	f, views := newCacheFixture(t, 1, 8)
	tenant := views[0].Tenant
	recipient := model.NodeIdentity{Tenant: tenant, NodeID: "node-prop", WorkloadID: f.owner}
	var cache Cache
	rng := rand.New(rand.NewPCG(42, 99))

	verifyExact := func(step int, rev int64) {
		t.Helper()
		view := f.capture(tenant, rev)
		res, gotPlan, err := cache.Resource(context.Background(), view, recipient, model.PlanTypeURL, f.now, time.Minute, nil)
		if err != nil {
			t.Fatalf("step %d: cache.Resource: %v", step, err)
		}
		storeView, err := f.objects.View(context.Background(), compiler.Ranges(tenant))
		if err != nil {
			t.Fatalf("step %d: store.View: %v", step, err)
		}
		freshCat, err := compiler.Decode(storeView, tenant)
		if err != nil {
			t.Fatalf("step %d: compiler.Decode: %v", step, err)
		}
		wantPlan, err := compiler.Compile(freshCat, view.Revision, recipient, f.now, time.Minute)
		if err != nil {
			t.Fatalf("step %d: compiler.Compile: %v", step, err)
		}
		wantBody, err := json.Marshal(planwire.FromPlan(wantPlan))
		if err != nil {
			t.Fatalf("step %d: marshal want: %v", step, err)
		}
		if !bytes.Equal(res.Resource.Value, wantBody) {
			t.Fatalf("step %d: wire body mismatch\ngot:  %s\nwant: %s", step, res.Resource.Value, wantBody)
		}
		if gotPlan.TopologyHash != wantPlan.TopologyHash || gotPlan.InputRevision != wantPlan.InputRevision {
			t.Fatalf("step %d: plan metadata mismatch got=%+v want=%+v", step, gotPlan, wantPlan)
		}
	}

	verifyExact(0, views[0].Revision)
	serving := make([]bool, 8)
	for i := range serving {
		serving[i] = true
	}
	deadlines := make([]time.Time, 8)
	for i := range deadlines {
		deadlines[i] = f.now.Add(time.Hour)
	}

	var lastRev int64
	for step := 1; step <= 40; step++ {
		idx := rng.IntN(8)
		svc := fmt.Sprintf("service-%d", idx)
		keyName := storekeys.Endpoint(tenant, svc, f.owner, "one").Name
		switch rng.IntN(4) {
		case 0, 1: // Pure lease renewal
			deadlines[idx] = deadlines[idx].Add(15 * time.Second)
			e := f.endpoint(tenant, svc)
			e.Serving = serving[idx]
			e.Ready = serving[idx]
			e.LeaseExpiresAt = deadlines[idx]
			lastRev = f.put(tenant, model.EndpointKind, keyName, endpoint.Record{Endpoint: e})
		case 2: // Serving state toggle (topology change)
			serving[idx] = !serving[idx]
			e := f.endpoint(tenant, svc)
			e.Serving = serving[idx]
			e.Ready = serving[idx]
			e.LeaseExpiresAt = deadlines[idx]
			lastRev = f.put(tenant, model.EndpointKind, keyName, endpoint.Record{Endpoint: e})
		case 3: // AuthorizationPolicy toggle (topology change)
			accessKey := store.ObjectKey{Tenant: tenant, Kind: model.AuthorizationPolicyKind, Name: svc}
			if _, err := f.objects.GetObject(context.Background(), accessKey); err == nil {
				if err := f.objects.DeleteObject(context.Background(), accessKey); err != nil {
					t.Fatal(err)
				}
				lastRev++
			} else {
				lastRev = f.put(tenant, model.AuthorizationPolicyKind, svc, map[string]any{"spec": model.AuthorizationPolicy{Tenant: tenant, Service: svc, Source: model.Principal{ID: f.owner}}})
			}
		}
		verifyExact(step, lastRev)
	}
}

func BenchmarkLeaseRenewal100Endpoints50Rounds(b *testing.B) {
	const (
		endpointsCount = 100
		rounds         = 50
	)
	f, views := newCacheFixture(b, 1, endpointsCount)
	tenant := views[0].Tenant
	recipient := model.NodeIdentity{Tenant: tenant, NodeID: "bench-node", WorkloadID: f.owner}

	roundViews := make([]*index.TenantView, rounds)
	for r := range rounds {
		deadline := f.now.Add(time.Hour + time.Duration(r+1)*10*time.Second)
		var lastRev int64
		for i := range endpointsCount {
			svc := fmt.Sprintf("service-%d", i)
			e := f.endpoint(tenant, svc)
			e.LeaseExpiresAt = deadline
			lastRev = f.put(tenant, model.EndpointKind, storekeys.Endpoint(tenant, svc, f.owner, e.InstanceID).Name, endpoint.Record{Endpoint: e})
			if (i+1)%8 == 0 {
				_ = f.capture(tenant, lastRev)
			}
		}
		roundViews[r] = f.capture(tenant, lastRev)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var cache Cache
		if _, _, err := cache.Resource(context.Background(), views[0], recipient, model.PlanTypeURL, f.now, time.Minute, nil); err != nil {
			b.Fatal(err)
		}
		for r, v := range roundViews {
			if _, _, err := cache.Resource(context.Background(), v, recipient, model.PlanTypeURL, f.now.Add(time.Duration(r+1)*time.Second), time.Minute, nil); err != nil {
				b.Fatal(err)
			}
		}
		st := cache.Stats()
		if st.Misses != 1 || st.Hits != rounds {
			b.Fatalf("unexpected stats: %+v", st)
		}
	}
}
