package index

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestIndexDeadlineImmutabilityOnRenewal(t *testing.T) {
	s := memory.New()
	idx := New(s, s)
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	t0 := time.Now().UTC().Truncate(time.Second)
	ep := model.Endpoint{
		Tenant: "default", Service: "payments", Port: "http", Owner: owner,
		InstanceID: "inst-1", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:8080"),
		Ready: true, Serving: true, LeaseExpiresAt: t0.Add(30 * time.Second),
	}
	raw1, _ := json.Marshal(compiler.EndpointRecord{NodeID: "n1", Endpoint: ep})
	key := storekeys.Endpoint(ep.Tenant, ep.Service, ep.Owner, ep.InstanceID)
	obj1 := store.Object{Key: key, ResourceVersion: 1, Data: raw1}

	idx.reset(store.View{
		Revision: 1,
		Objects: map[store.Range][]store.Object{
			{Tenant: "default", Kind: model.EndpointKind}: {obj1},
		},
	})
	v1, err := idx.TenantView(context.Background(), "default")
	if err != nil {
		t.Fatal(err)
	}
	d1, ok := v1.EndpointDeadline("payments", key)
	if !ok || !d1.Equal(ep.LeaseExpiresAt) {
		t.Fatalf("v1 deadline = (%v, %v), want %v", d1, ok, ep.LeaseExpiresAt)
	}

	ep.LeaseExpiresAt = t0.Add(60 * time.Second)
	raw2, _ := json.Marshal(compiler.EndpointRecord{NodeID: "n1", Endpoint: ep})
	idx.apply(store.RevisionBatch{
		Revision: 2,
		Events:   []store.Event{{Type: store.EventPut, Object: store.Object{Key: key, ResourceVersion: 2, Data: raw2}}},
	})
	v2, err := idx.TenantView(context.Background(), "default")
	if err != nil {
		t.Fatal(err)
	}
	if v2.TopologyEpoch != v1.TopologyEpoch {
		t.Fatalf("pure renewal changed TopologyEpoch: %d -> %d", v1.TopologyEpoch, v2.TopologyEpoch)
	}
	d1After, _ := v1.EndpointDeadline("payments", key)
	d2, _ := v2.EndpointDeadline("payments", key)
	if !d1After.Equal(t0.Add(30 * time.Second)) {
		t.Fatalf("old TenantView deadline mutated: %v", d1After)
	}
	if !d2.Equal(t0.Add(60 * time.Second)) {
		t.Fatalf("new TenantView deadline = %v, want %v", d2, t0.Add(60*time.Second))
	}
}

func TestIndexSurvivesRevisionBurst(t *testing.T) {
	s := memory.New()
	idx := New(s, s)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- idx.Run(ctx) }()

	if _, err := idx.TenantView(ctx, "default"); err != nil {
		t.Fatal(err)
	}
	if got := idx.ResetCount(); got != 1 {
		t.Fatalf("initial ResetCount = %d, want 1", got)
	}

	owner := spiffeid.RequireFromString("spiffe://test/owner")
	t0 := time.Now().UTC().Truncate(time.Second)
	const burst = 2000
	var lastRev int64
	for i := range burst {
		ep := model.Endpoint{
			Tenant: "default", Service: fmt.Sprintf("svc-%02d", i%20), Port: "http", Owner: owner,
			InstanceID: fmt.Sprintf("inst-%02d", i%10), Generation: 1,
			Address: netip.MustParseAddrPort("127.0.0.1:8080"),
			Ready:   true, Serving: true, LeaseExpiresAt: t0.Add(time.Duration(30+i) * time.Second),
		}
		raw, _ := json.Marshal(compiler.EndpointRecord{NodeID: "n1", Endpoint: ep})
		saved, err := s.PutObject(ctx, store.Object{
			Key:  storekeys.Endpoint(ep.Tenant, ep.Service, ep.Owner, ep.InstanceID),
			Data: raw,
		})
		if err != nil {
			t.Fatal(err)
		}
		lastRev = saved.ResourceVersion
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		v, err := idx.TenantView(ctx, "default")
		if err != nil {
			t.Fatal(err)
		}
		if v.Revision >= lastRev {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("index stuck at rev %d < %d", v.Revision, lastRev)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if got := idx.ResetCount(); got != 1 {
		t.Fatalf("ResetCount after %d-revision burst = %d (dropped=%d), want 1 (no rebuild)", burst, got, s.DroppedWatchEvents())
	}
	cancel()
	<-done
}

func BenchmarkIndexLeaseRenewal10kEndpoints(b *testing.B) {
	const (
		numServices = 200
		epsPerSvc   = 50
		totalEPs    = numServices * epsPerSvc
	)
	s := memory.New()
	idx := New(s, s)
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	t0 := time.Now().UTC().Truncate(time.Second)

	objs := make([]store.Object, 0, totalEPs)
	for svcIdx := range numServices {
		svcName := fmt.Sprintf("svc-%03d", svcIdx)
		for epIdx := range epsPerSvc {
			ep := model.Endpoint{
				Tenant: "default", Service: svcName, Port: "http", Owner: owner,
				InstanceID: fmt.Sprintf("inst-%02d", epIdx), Generation: 1,
				Address: netip.MustParseAddrPort("127.0.0.1:8080"),
				Ready:   true, Serving: true, LeaseExpiresAt: t0.Add(30 * time.Second),
			}
			raw, _ := json.Marshal(compiler.EndpointRecord{NodeID: "n1", Endpoint: ep})
			objs = append(objs, store.Object{
				Key:             storekeys.Endpoint(ep.Tenant, ep.Service, ep.Owner, ep.InstanceID),
				ResourceVersion: 1,
				Data:            raw,
			})
		}
	}
	idx.reset(store.View{
		Revision: 1,
		Objects: map[store.Range][]store.Object{
			{Tenant: "default", Kind: model.EndpointKind}: objs,
		},
	})

	renewEP := model.Endpoint{
		Tenant: "default", Service: "svc-000", Port: "http", Owner: owner,
		InstanceID: "inst-00", Generation: 1,
		Address: netip.MustParseAddrPort("127.0.0.1:8080"),
		Ready:   true, Serving: true, LeaseExpiresAt: t0.Add(60 * time.Second),
	}
	renewRaw, _ := json.Marshal(compiler.EndpointRecord{NodeID: "n1", Endpoint: renewEP})
	renewKey := storekeys.Endpoint(renewEP.Tenant, renewEP.Service, renewEP.Owner, renewEP.InstanceID)

	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		rev := int64(n + 2)
		idx.apply(store.RevisionBatch{
			Revision: rev,
			Events: []store.Event{{
				Type: store.EventPut,
				Object: store.Object{
					Key:             renewKey,
					ResourceVersion: rev,
					Data:            renewRaw,
				},
			}},
		})
	}
}
