package plancache

import (
	"container/list"
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
)

type projection struct {
	plan     model.Plan
	topology []byte
}

// ErrCapacity reports that all cold-build concurrency slots are occupied.
var ErrCapacity = errors.New("plancache: pending capacity reached")

type recipientKey struct {
	tenant    string
	recipient model.NodeIdentity
	cell      string
}

type recipientVersion struct {
	topologyEpoch uint64
	exportEpoch   uint64
}

func (v recipientVersion) before(other recipientVersion) bool {
	if v.topologyEpoch != other.topologyEpoch {
		return v.topologyEpoch < other.topologyEpoch
	}
	return v.exportEpoch < other.exportEpoch
}

type cacheKey struct {
	tenant         string
	effectiveEpoch uint64
	exportEpoch    uint64
	recipient      model.NodeIdentity
	cell           string
}

func (k cacheKey) recipientKey() recipientKey {
	return recipientKey{tenant: k.tenant, recipient: k.recipient, cell: k.cell}
}

// ResourceOptions supplies optional cell and cross-tenant export views for
// compiling or reusing a recipient plan projection.
type ResourceOptions struct {
	Cell         string
	CrossExports []*index.TenantView
	ExportEpoch  uint64
}

type cachedResource struct {
	typeURL       string
	inputRevision int64
	notAfter      time.Time
	res           *discoveryv1.Resource
	plan          model.Plan
	signature     atomic.Pointer[discoveryv1.SnapshotSignature]
}

type pendingProjection struct {
	ready, observed chan struct{}
	value           projection
	err             error
	cancel          context.CancelFunc
	waiters         int
	complete        bool
	retained        *list.Element
	lastResource    atomic.Pointer[cachedResource]
}

// Cache has bounded completed and pending entries. Configure limits before use;
// zero values select 1024 results, 64 MiB of serialized topology, 128 pending
// builds and GOMAXPROCS workers. The byte limit excludes decoded plans, retained
// views and in-flight builds; it is not a process memory limit.
type Cache struct {
	MaxEntries, MaxPending, Parallelism int
	MaxTopologyBytes                    int
	mu                                  sync.Mutex
	entries                             map[cacheKey]*pendingProjection
	lru                                 list.List
	latestVersion                       map[recipientKey]recipientVersion
	byRecipient                         map[recipientKey]*list.Element
	slots                               chan struct{}
	pending, running                    int
	hits, misses, evictions             uint64
	rejected                            uint64
	queueWait                           time.Duration
	topologyBytes                       int
}

type Stats struct {
	Entries, Pending, Running int
	Hits, Misses, Evictions   uint64
	Rejected                  uint64
	QueueWait                 time.Duration
	TopologyBytes             int
}

func (c *Cache) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{Entries: c.lru.Len(), Pending: c.pending, Running: c.running,
		Hits: c.hits, Misses: c.misses, Evictions: c.evictions, Rejected: c.rejected,
		QueueWait: c.queueWait, TopologyBytes: c.topologyBytes}
}

// Resource reuses compiled projections across heartbeats, lease-only renewals,
// and unrelated single-service topology updates via DepGraph-scoped effective epochs.
func (c *Cache) Resource(ctx context.Context, s *index.TenantView, recipient model.NodeIdentity, typeURL string, now time.Time, validity time.Duration, record func(time.Duration, error)) (*discoveryv1.Resource, model.Plan, error) {
	res, plan, _, err := c.ResourceWithSignature(ctx, s, recipient, typeURL, now, validity, record)
	return res, plan, err
}

// ResourceWithSignature behaves like Resource and also returns a per-resource
// signature cache slot shared across callers hitting the same quantized second.
func (c *Cache) ResourceWithSignature(ctx context.Context, s *index.TenantView, recipient model.NodeIdentity, typeURL string, now time.Time, validity time.Duration, record func(time.Duration, error)) (*discoveryv1.Resource, model.Plan, *atomic.Pointer[discoveryv1.SnapshotSignature], error) {
	return c.ResourceWithCellAndSignature(ctx, s, recipient, "", typeURL, now, validity, record)
}

// ResourceWithCellAndSignature compiles or reuses a plan projection scoped to
// recipient and its authoritative control-plane cell.
func (c *Cache) ResourceWithCellAndSignature(ctx context.Context, s *index.TenantView, recipient model.NodeIdentity, cell string, typeURL string, now time.Time, validity time.Duration, record func(time.Duration, error)) (*discoveryv1.Resource, model.Plan, *atomic.Pointer[discoveryv1.SnapshotSignature], error) {
	return c.ResourceWithOptions(ctx, s, recipient, typeURL, now, validity, ResourceOptions{Cell: cell}, record)
}

// ResourceWithOptions compiles or reuses a plan projection scoped to recipient,
// cell, and any foreign cross-tenant exported service views.
func (c *Cache) ResourceWithOptions(ctx context.Context, s *index.TenantView, recipient model.NodeIdentity, typeURL string, now time.Time, validity time.Duration, opts ResourceOptions, record func(time.Duration, error)) (*discoveryv1.Resource, model.Plan, *atomic.Pointer[discoveryv1.SnapshotSignature], error) {
	if err := ctx.Err(); err != nil {
		return nil, model.Plan{}, nil, err
	}
	exportEpoch := uint64(0)
	if len(opts.CrossExports) > 0 {
		exportEpoch = opts.ExportEpoch
	}
	key := cacheKey{
		tenant:         s.Tenant,
		effectiveEpoch: s.EffectiveEpochFor(recipient.WorkloadID),
		exportEpoch:    exportEpoch,
		recipient:      recipient,
		cell:           opts.Cell,
	}
	ver := recipientVersion{topologyEpoch: s.TopologyEpoch, exportEpoch: exportEpoch}
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[cacheKey]*pendingProjection)
		c.latestVersion = make(map[recipientKey]recipientVersion)
		c.byRecipient = make(map[recipientKey]*list.Element)
		if c.MaxEntries <= 0 {
			c.MaxEntries = 1024
		}
		if c.MaxPending <= 0 {
			c.MaxPending = 128
		}
		if c.MaxTopologyBytes <= 0 {
			c.MaxTopologyBytes = 64 << 20
		}
		if c.Parallelism <= 0 {
			c.Parallelism = runtime.GOMAXPROCS(0)
		}
		c.slots = make(chan struct{}, c.Parallelism)
	}
	pending, exists := c.entries[key]
	if !exists {
		if c.pending >= c.MaxPending {
			c.rejected++
			c.mu.Unlock()
			return nil, model.Plan{}, nil, ErrCapacity
		}
		workCtx, cancel := context.WithCancel(context.Background())
		pending = &pendingProjection{ready: make(chan struct{}), observed: make(chan struct{}), cancel: cancel}
		c.entries[key] = pending
		c.pending++
		c.misses++
		go c.build(workCtx, key, ver, s, opts.CrossExports, pending, now, validity, record)
	} else {
		c.hits++
		if pending.retained != nil {
			c.lru.MoveToFront(pending.retained)
		}
	}
	pending.waiters++
	c.mu.Unlock()
	defer c.release(key, pending)
	select {
	case <-ctx.Done():
		return nil, model.Plan{}, nil, ctx.Err()
	case <-pending.ready:
	}
	// Preserve synchronous observer completion for the initiating call, without
	// making cache hits or other waiters depend on it (including reentrant calls).
	if !exists {
		select {
		case <-ctx.Done():
			return nil, model.Plan{}, nil, ctx.Err()
		case <-pending.observed:
		}
	}
	if pending.err != nil {
		return nil, model.Plan{}, nil, pending.err
	}
	targetRev := pending.value.plan.InputRevision
	if s != nil {
		targetRev = s.Revision
	}
	for _, ext := range opts.CrossExports {
		if ext != nil && ext.Revision > targetRev {
			targetRev = ext.Revision
		}
	}
	targetNotAfter := now.Add(validity).UTC()
	if cached := pending.lastResource.Load(); cached != nil && cached.typeURL == typeURL && cached.inputRevision == targetRev && cached.notAfter.Equal(targetNotAfter) {
		return cached.res, cached.plan, &cached.signature, nil
	}
	res, plan, err := resource(pending.value, s, opts.CrossExports, targetRev, typeURL, now, validity)
	if err != nil {
		return nil, plan, nil, err
	}
	entry := &cachedResource{
		typeURL:       typeURL,
		inputRevision: targetRev,
		notAfter:      targetNotAfter,
		res:           res,
		plan:          plan,
	}
	pending.lastResource.Store(entry)
	return res, plan, &entry.signature, nil
}

func (c *Cache) release(key cacheKey, p *pendingProjection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p.waiters--
	if p.waiters == 0 && !p.complete {
		p.cancel()
		if c.entries[key] == p {
			delete(c.entries, key)
		}
	}
}

func (c *Cache) build(ctx context.Context, key cacheKey, ver recipientVersion, view *index.TenantView, crossViews []*index.TenantView, pending *pendingProjection, now time.Time, validity time.Duration, record func(time.Duration, error)) {
	started := time.Now()
	var compileElapsed time.Duration
	var p projection
	compiled := false
	err := ctx.Err()
	if err == nil {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case c.slots <- struct{}{}:
			c.mu.Lock()
			c.running++
			c.queueWait += time.Since(started)
			c.mu.Unlock()
			err = ctx.Err()
			if err == nil {
				compileStarted := time.Now()
				compiled = true
				var decoded compiler.State
				decoded, err = view.DecodedState()
				var crossExports []compiler.CrossTenantExport
				if err == nil && len(crossViews) > 0 {
					crossExports = make([]compiler.CrossTenantExport, 0, len(crossViews))
					for _, extView := range crossViews {
						if extView == nil || extView.Tenant == view.Tenant {
							continue
						}
						extState, extErr := extView.DecodedState()
						if extErr != nil {
							err = extErr
							break
						}
						crossExports = append(crossExports, compiler.CrossTenantExport{
							Tenant:   extView.Tenant,
							State:    extState,
							Deadline: extView.EndpointDeadline,
						})
					}
				}
				if err == nil {
					rev := view.Revision
					for _, extView := range crossViews {
						if extView != nil && extView.Revision > rev {
							rev = extView.Revision
						}
					}
					p.plan, err = compiler.CompileWithOptions(decoded, rev, key.recipient, now, validity, compiler.CompileOptions{
						Cell:               key.cell,
						Deadline:           view.EndpointDeadline,
						CrossTenantExports: crossExports,
					})
				}
				if err == nil {
					p.topology, err = planwire.MarshalTopology(p.plan)
				}
				compileElapsed = time.Since(compileStarted)
			}
			<-c.slots
			c.mu.Lock()
			c.running--
			c.mu.Unlock()
		}
	}
	c.mu.Lock()
	c.pending--
	pending.value, pending.err, pending.complete = p, err, true
	pending.cancel()
	if c.entries[key] == pending {
		if err != nil || pending.waiters == 0 {
			delete(c.entries, key)
		} else {
			// Retain only the newest projection per (tenant, recipient, cell),
			// leaving unaffected nodes in the same tenant cached across
			// single-service topology updates.
			rkey := key.recipientKey()
			latest := c.latestVersion[rkey]
			if ver.before(latest) {
				delete(c.entries, key)
			} else {
				if prevElem := c.byRecipient[rkey]; prevElem != nil {
					c.evict(prevElem)
				}
				c.latestVersion[rkey] = ver
				pending.retained = c.lru.PushFront(key)
				c.byRecipient[rkey] = pending.retained
				c.topologyBytes += len(p.topology)
			}
			for c.lru.Len() > c.MaxEntries || c.topologyBytes > c.MaxTopologyBytes {
				c.evict(c.lru.Back())
			}
		}
	}
	close(pending.ready)
	c.mu.Unlock()
	if compiled && record != nil {
		record(compileElapsed, err)
	}
	close(pending.observed)
}

// evict runs under mu; existing waiters keep their completed projection.
func (c *Cache) evict(e *list.Element) {
	key := e.Value.(cacheKey)
	p := c.entries[key]
	c.topologyBytes -= len(p.value.topology)
	p.retained = nil
	delete(c.entries, key)
	rkey := key.recipientKey()
	if c.byRecipient[rkey] == e {
		delete(c.byRecipient, rkey)
	}
	c.lru.Remove(e)
	c.evictions++
}
