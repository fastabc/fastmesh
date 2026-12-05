package telemetry

import (
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
)

func TestMemoryStoreRingBufferAndTTL(t *testing.T) {
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	s := NewMemoryStore(Config{
		TTL:          5 * time.Minute,
		RingCapacity: 3,
		MaxNodes:     2,
		Now:          clock,
	})

	base := now
	for i := range 5 {
		snapTime := base.Add(time.Duration(i) * time.Minute)
		now = snapTime
		s.Record("acme", "node-1", model.HostResourceSnapshot{
			CapturedAt: snapTime,
			CPUPercent: float64(10 * (i + 1)),
		})
	}

	hist, ok := s.Get("node-1")
	if !ok {
		t.Fatal("expected node-1 history")
	}
	if len(hist.History) != 3 {
		t.Fatalf("expected ring capacity 3, got %d", len(hist.History))
	}
	if hist.History[0].CPUPercent != 30 || hist.Latest.CPUPercent != 50 {
		t.Fatalf("unexpected ring order: first=%v latest=%v", hist.History[0].CPUPercent, hist.Latest.CPUPercent)
	}
	if hist.Latest.NodeID != "node-1" || hist.Latest.Tenant != "acme" {
		t.Fatalf("expected normalized node/tenant, got %q/%q", hist.Latest.NodeID, hist.Latest.Tenant)
	}

	// Add second and third nodes to trigger MaxNodes eviction (oldest node-1 evicted).
	now = now.Add(10 * time.Second)
	s.Record("acme", "node-2", model.HostResourceSnapshot{CapturedAt: now, CPUPercent: 20})
	now = now.Add(10 * time.Second)
	s.Record("acme", "node-3", model.HostResourceSnapshot{CapturedAt: now, CPUPercent: 30})
	if s.Len() != 2 {
		t.Fatalf("expected MaxNodes cap 2, got %d", s.Len())
	}
	if _, ok := s.Get("node-1"); ok {
		t.Fatal("expected oldest node-1 to be evicted under MaxNodes=2")
	}

	// ListTenant returns sorted active nodes.
	list := s.ListTenant("acme")
	if len(list) != 2 || list[0].NodeID != "node-2" || list[1].NodeID != "node-3" {
		t.Fatalf("unexpected ListTenant result: %+v", list)
	}

	// Advance past TTL and prune.
	now = now.Add(6 * time.Minute)
	if _, ok := s.Get("node-2"); ok {
		t.Fatal("expected expired node-2 to be hidden on Get")
	}
	if got := s.ListTenant("acme"); len(got) != 0 {
		t.Fatalf("expected empty ListTenant after TTL, got %d", len(got))
	}
	if removed := s.Prune(now); removed != 2 {
		t.Fatalf("expected Prune to remove 2 expired nodes, removed %d", removed)
	}
	if s.Len() != 0 {
		t.Fatalf("expected 0 nodes after Prune, got %d", s.Len())
	}
}
