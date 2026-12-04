package node

import (
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestObserverAndStatusTrackAppliedPolicyAndRenewal(t *testing.T) {
	old, server, _, ctx := startNodePair(t, false)
	cfg := old.cfg
	_ = old.Close()
	observer := &countingObserver{}
	client, err := New(cfg, WithObserver(observer))
	if err != nil {
		t.Fatal(err)
	}
	observer.inspect = func() { _ = client.Status() }
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ref := ServiceRef{Service: "payments", Port: "api"}
	lis, err := server.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "paid") }))
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	waitUntil(t, ctx, func() bool { return client.Status().Dialable[ref] == 1 })
	s := client.Status()
	if s.NodeID == "" || s.WorkloadID.IsZero() || s.TopologyHash == "" || s.InputRevision == 0 {
		t.Fatalf("incomplete status %+v", s)
	}
	if len(server.Status().Bound) != 1 {
		t.Fatal("bound service absent from status")
	}
	before := observer.applied.Load()
	waitUntil(t, ctx, func() bool {
		return observer.applied.Load() > before && !client.Status().LastControllerContact.IsZero()
	})
	if state := client.Status(); state.ControlState != "connected" || state.LastApplyFailure != "ok" {
		t.Fatalf("control status=%+v", state)
	}
	if observer.changed.Load() >= observer.applied.Load() {
		t.Fatal("deadline renewal reported topology change")
	}
	if _, err := client.Dial(ctx, ServiceRef{Service: "denied", Port: "api"}); err == nil {
		t.Fatal("denied dial succeeded")
	}
	if observer.denied.Load() != 0 || observer.contacts.Load() == 0 {
		t.Fatal("missing contact or unavailable service misclassified as policy denial")
	}
	// Returned status is a copy; callers cannot mutate live maps/slices.
	s.Dialable[ref] = 100
	if client.Status().Dialable[ref] != 1 {
		t.Fatal("status leaked live state")
	}
}

type countingControllerObserver struct {
	streams, compiles, signatures, applied atomic.Int32
	watermark                              atomic.Int64
}

func (o *countingControllerObserver) DiscoveryStreamOpened() func() {
	o.streams.Add(1)
	return func() { o.streams.Add(-1) }
}
func (*countingControllerObserver) RecordDiscoveryPush(string, error, time.Duration) {}
func (*countingControllerObserver) RecordDiscoveryAck(bool)                          {}
func (o *countingControllerObserver) RecordPlanCompile(_ time.Duration, err error) {
	if err == nil {
		o.compiles.Add(1)
	}
}
func (o *countingControllerObserver) RecordPlanSignature(_ time.Duration, err error) {
	if err == nil {
		o.signatures.Add(1)
	}
}
func (o *countingControllerObserver) RecordPlanApplied(id string, revision int64) {
	if id != "" && revision > 0 {
		o.applied.Add(1)
		o.watermark.Store(revision)
	}
}
func TestControllerObserverRecordsSignedPlansAndAuthenticatedACKs(t *testing.T) {
	observer := &countingControllerObserver{}
	_, _, _, ctx := startNodePairWithObserver(t, false, observer)
	waitUntil(t, ctx, func() bool { return observer.applied.Load() >= 2 })
	if observer.streams.Load() != 2 || observer.compiles.Load() < 2 || observer.signatures.Load() < 2 || observer.watermark.Load() == 0 {
		t.Fatalf("observer streams=%d compiles=%d signatures=%d applied=%d", observer.streams.Load(), observer.compiles.Load(), observer.signatures.Load(), observer.applied.Load())
	}
}

func TestStatusConcurrentWithPlanPublication(t *testing.T) {
	id := spiffeid.RequireFromString("spiffe://test/client")
	_, p := runtimePlans(id, spiffeid.RequireFromString("spiffe://test/server"))
	n := &Node{runtime: dataplane.New(nil, time.Second)}
	installPlan(t, n.runtime, p)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			_ = n.Status()
		}
	})
	for range 100 {
		p.InputRevision++
		installPlan(t, n.runtime, p)
	}
	wg.Wait()
	if got := n.Status(); got.InputRevision != p.InputRevision {
		t.Fatalf("revision=%d want=%d", got.InputRevision, p.InputRevision)
	}
}
