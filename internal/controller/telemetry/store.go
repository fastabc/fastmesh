package telemetry

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/model"
)

const (
	defaultTTL          = 5 * time.Minute
	defaultRingCapacity = 32
	defaultMaxNodes     = 10_000
)

// Config tunes the pure in-memory host resource ring-buffer store.
type Config struct {
	TTL          time.Duration
	RingCapacity int
	MaxNodes     int
	Now          func() time.Time
}

// NodeHistory holds the latest snapshot and non-expired chronological history
// for a single node.
type NodeHistory struct {
	NodeID    string
	Tenant    string
	Latest    model.HostResourceSnapshot
	History   []model.HostResourceSnapshot
	UpdatedAt time.Time
}

type nodeRing struct {
	nodeID   string
	tenant   string
	buf      []model.HostResourceSnapshot
	head     int
	count    int
	lastSeen time.Time
}

func (r *nodeRing) push(snap model.HostResourceSnapshot, now time.Time) {
	r.buf[r.head] = snap
	r.head = (r.head + 1) % len(r.buf)
	if r.count < len(r.buf) {
		r.count++
	}
	r.lastSeen = now
}

func (r *nodeRing) historyWithin(cutoff time.Time) []model.HostResourceSnapshot {
	if r.count == 0 {
		return nil
	}
	start := (r.head - r.count + len(r.buf)) % len(r.buf)
	out := make([]model.HostResourceSnapshot, 0, r.count)
	for i := range r.count {
		snap := r.buf[(start+i)%len(r.buf)]
		if !snap.CapturedAt.Before(cutoff) {
			out = append(out, snap)
		}
	}
	return out
}

func (r *nodeRing) latestWithin(cutoff time.Time) (model.HostResourceSnapshot, bool) {
	if r.count == 0 {
		return model.HostResourceSnapshot{}, false
	}
	idx := (r.head - 1 + len(r.buf)) % len(r.buf)
	snap := r.buf[idx]
	if snap.CapturedAt.Before(cutoff) {
		return model.HostResourceSnapshot{}, false
	}
	return snap, true
}

// MemoryStore retains recent host resource snapshots strictly in memory using
// per-node fixed-capacity ring buffers with TTL eviction. It never writes to
// store.ObjectStore.
type MemoryStore struct {
	ttl          time.Duration
	ringCapacity int
	maxNodes     int
	nowFn        func() time.Time

	mu       sync.RWMutex
	byNode   map[string]*nodeRing
	byTenant map[string]map[string]*nodeRing
}

// NewMemoryStore constructs an in-memory TTL ring-buffer store.
func NewMemoryStore(cfg Config) *MemoryStore {
	if cfg.TTL <= 0 {
		cfg.TTL = defaultTTL
	}
	if cfg.RingCapacity <= 0 {
		cfg.RingCapacity = defaultRingCapacity
	}
	if cfg.MaxNodes <= 0 {
		cfg.MaxNodes = defaultMaxNodes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &MemoryStore{
		ttl:          cfg.TTL,
		ringCapacity: cfg.RingCapacity,
		maxNodes:     cfg.MaxNodes,
		nowFn:        cfg.Now,
		byNode:       make(map[string]*nodeRing),
		byTenant:     make(map[string]map[string]*nodeRing),
	}
}

// Record stores a snapshot for (tenant, nodeID) in its fixed-capacity ring buffer.
func (s *MemoryStore) Record(tenant, nodeID string, snap model.HostResourceSnapshot) {
	if nodeID == "" {
		return
	}
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	now := s.nowFn().UTC()
	snap.NodeID = nodeID
	snap.Tenant = tenant
	if snap.CapturedAt.IsZero() {
		snap.CapturedAt = now
	} else {
		snap.CapturedAt = snap.CapturedAt.UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	ring, exists := s.byNode[nodeID]
	if !exists {
		if len(s.byNode) >= s.maxNodes {
			s.pruneLocked(now)
		}
		if len(s.byNode) >= s.maxNodes {
			s.evictOldestLocked()
		}
		ring = &nodeRing{
			nodeID: nodeID,
			tenant: tenant,
			buf:    make([]model.HostResourceSnapshot, s.ringCapacity),
		}
		s.byNode[nodeID] = ring
		s.indexTenantLocked(tenant, nodeID, ring)
	} else if ring.tenant != tenant {
		s.unindexTenantLocked(ring.tenant, nodeID)
		ring.tenant = tenant
		s.indexTenantLocked(tenant, nodeID, ring)
	}
	ring.push(snap, now)
}

// Get returns the latest snapshot and non-expired history for nodeID.
func (s *MemoryStore) Get(nodeID string) (NodeHistory, bool) {
	now := s.nowFn().UTC()
	cutoff := now.Add(-s.ttl)

	s.mu.RLock()
	ring, ok := s.byNode[nodeID]
	if !ok || ring.lastSeen.Before(cutoff) {
		s.mu.RUnlock()
		return NodeHistory{}, false
	}
	history := ring.historyWithin(cutoff)
	tenant := ring.tenant
	updatedAt := ring.lastSeen
	s.mu.RUnlock()

	if len(history) == 0 {
		return NodeHistory{}, false
	}
	return NodeHistory{
		NodeID:    nodeID,
		Tenant:    tenant,
		Latest:    history[len(history)-1],
		History:   history,
		UpdatedAt: updatedAt,
	}, true
}

// ListTenant returns the latest non-expired snapshot for every active node in
// tenant, sorted deterministically by NodeID.
func (s *MemoryStore) ListTenant(tenant string) []model.HostResourceSnapshot {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	now := s.nowFn().UTC()
	cutoff := now.Add(-s.ttl)

	s.mu.RLock()
	nodes := s.byTenant[tenant]
	if len(nodes) == 0 {
		s.mu.RUnlock()
		return nil
	}
	out := make([]model.HostResourceSnapshot, 0, len(nodes))
	for _, ring := range nodes {
		if ring.lastSeen.Before(cutoff) {
			continue
		}
		if latest, ok := ring.latestWithin(cutoff); ok {
			out = append(out, latest)
		}
	}
	s.mu.RUnlock()

	slices.SortFunc(out, func(a, b model.HostResourceSnapshot) int {
		return cmp.Compare(a.NodeID, b.NodeID)
	})
	return out
}

// Prune removes all nodes whose lastSeen timestamp has expired past TTL.
// Returns the number of evicted nodes.
func (s *MemoryStore) Prune(now time.Time) int {
	if now.IsZero() {
		now = s.nowFn()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pruneLocked(now.UTC())
}

// Len returns the current number of tracked nodes in memory.
func (s *MemoryStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byNode)
}

func (s *MemoryStore) pruneLocked(now time.Time) int {
	cutoff := now.Add(-s.ttl)
	removed := 0
	for nodeID, ring := range s.byNode {
		if ring.lastSeen.Before(cutoff) {
			delete(s.byNode, nodeID)
			s.unindexTenantLocked(ring.tenant, nodeID)
			removed++
		}
	}
	return removed
}

func (s *MemoryStore) evictOldestLocked() {
	var oldestID string
	var oldestTime time.Time
	first := true
	for nodeID, ring := range s.byNode {
		if first || ring.lastSeen.Before(oldestTime) {
			oldestID = nodeID
			oldestTime = ring.lastSeen
			first = false
		}
	}
	if oldestID != "" {
		ring := s.byNode[oldestID]
		delete(s.byNode, oldestID)
		s.unindexTenantLocked(ring.tenant, oldestID)
	}
}

func (s *MemoryStore) indexTenantLocked(tenant, nodeID string, ring *nodeRing) {
	m := s.byTenant[tenant]
	if m == nil {
		m = make(map[string]*nodeRing)
		s.byTenant[tenant] = m
	}
	m[nodeID] = ring
}

func (s *MemoryStore) unindexTenantLocked(tenant, nodeID string) {
	m := s.byTenant[tenant]
	if m == nil {
		return
	}
	delete(m, nodeID)
	if len(m) == 0 {
		delete(s.byTenant, tenant)
	}
}
