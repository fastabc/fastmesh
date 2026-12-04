package plancache

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func seedBenchIndex(tb testing.TB) (*index.TenantView, model.NodeIdentity) {
	tb.Helper()
	ctx := context.Background()
	s := memory.New()
	svc := model.Service{
		Tenant: "default",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
	}
	svcData, _ := json.Marshal(struct {
		Spec model.Service `json:"spec"`
	}{Spec: svc})
	if _, err := s.PutObject(ctx, store.Object{
		Key:  store.ObjectKey{Tenant: "default", Kind: model.ServiceKind, Name: "payments"},
		Data: svcData,
	}); err != nil {
		tb.Fatal(err)
	}
	idx := index.New(s, s)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- idx.Run(runCtx) }()
	tb.Cleanup(func() { cancel(); <-done })
	view, err := idx.TenantView(ctx, "default")
	if err != nil {
		tb.Fatal(err)
	}
	recipient := model.NodeIdentity{
		Tenant:     "default",
		NodeID:     "node-1",
		WorkloadID: spiffeid.RequireFromString("spiffe://test/orders"),
	}
	return view, recipient
}

func TestResourceSignatureCacheHit(t *testing.T) {
	view, recipient := seedBenchIndex(t)
	var cache Cache
	now := time.Now().UTC().Truncate(time.Second)
	res1, _, sig1, err := cache.ResourceWithSignature(context.Background(), view, recipient, model.PlanTypeURL, now, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantSig := &discoveryv1.SnapshotSignature{Algorithm: "ES256", KeyId: "k1", Value: []byte("sig")}
	sig1.Store(wantSig)

	res2, _, sig2, err := cache.ResourceWithSignature(context.Background(), view, recipient, model.PlanTypeURL, now, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res1 != res2 || sig2.Load() != wantSig {
		t.Fatalf("same-second hit did not reuse resource and signature")
	}
}

func BenchmarkResourceSameSecond(b *testing.B) {
	view, recipient := seedBenchIndex(b)
	var cache Cache
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, _, err := cache.Resource(ctx, view, recipient, model.PlanTypeURL, now, time.Minute, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, _, err := cache.Resource(ctx, view, recipient, model.PlanTypeURL, now, time.Minute, nil); err != nil {
			b.Fatal(err)
		}
	}
}
