// Package index materializes complete store revisions for the mesh compiler.
package index

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/internal/storeutil"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

type Index struct {
	objects        store.RevisionWatcher
	viewer         store.Viewer
	mu             sync.Mutex
	views          map[string]*TenantView
	topologyEpochs map[string]uint64
	exportEpoch    uint64
	exportTargets  map[string]map[string]struct{}
	nodes          map[store.ObjectKey]store.Object
	revision       int64
	available      bool
	changed        chan struct{}
	subscribers    map[string]map[chan struct{}]struct{}
	resetCount     atomic.Int64
	Expiry         ExpirySchedule
}

func New(objects store.RevisionWatcher, viewer store.Viewer) *Index {
	return &Index{
		objects:        objects,
		viewer:         viewer,
		views:          map[string]*TenantView{},
		topologyEpochs: map[string]uint64{},
		exportTargets:  map[string]map[string]struct{}{},
		changed:        make(chan struct{}),
		subscribers:    map[string]map[chan struct{}]struct{}{},
	}
}

// CrossTenantExportsFor returns all foreign TenantViews that export at least
// one service to tenant (including "*" wildcard exports) along with the
// current global export epoch.
func (i *Index) CrossTenantExportsFor(tenant string) ([]*TenantView, uint64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.available || len(i.exportTargets) == 0 {
		return nil, i.exportEpoch
	}
	var views []*TenantView
	for srcTenant, targets := range i.exportTargets {
		if srcTenant == tenant {
			continue
		}
		_, exact := targets[tenant]
		_, wildcard := targets["*"]
		if !exact && !wildcard {
			continue
		}
		if v := i.views[srcTenant]; v != nil {
			views = append(views, v)
		}
	}
	return views, i.exportEpoch
}

// ResetCount returns the number of full index resets completed so far.
func (i *Index) ResetCount() int64 { return i.resetCount.Load() }

// NodeObject returns a copy of the indexed Node object when the index is
// available and has materialized nodeID.
func (i *Index) NodeObject(nodeID string) (store.Object, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.available {
		return store.Object{}, false
	}
	obj, ok := i.nodes[storekeys.Node(nodeID)]
	if !ok {
		return store.Object{}, false
	}
	return storeutil.CloneObject(obj), true
}

// CachedTenantView returns the materialized TenantView without blocking when
// the index is already available, or (nil, false) if Run has not initialized it.
func (i *Index) CachedTenantView(tenant string) (*TenantView, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.available {
		return nil, false
	}
	s := i.views[tenant]
	if s == nil {
		epoch := i.nextEpochLocked(tenant)
		s = &TenantView{
			Tenant:        tenant,
			Revision:      i.revision,
			TopologyEpoch: epoch,
			GlobalEpoch:   epoch,
			objects:       map[store.ObjectKey]store.Object{},
			deadlines:     deadlineShards{},
			state:         &sharedState{},
		}
		s.loadGroups()
		i.views[tenant] = s
	}
	return s, true
}

func (i *Index) nextEpochLocked(tenant string) uint64 {
	i.topologyEpochs[tenant]++
	return i.topologyEpochs[tenant]
}

func (i *Index) TenantView(ctx context.Context, tenant string) (*TenantView, error) {
	for {
		i.mu.Lock()
		if i.available {
			s := i.views[tenant]
			if s == nil {
				epoch := i.nextEpochLocked(tenant)
				s = &TenantView{
					Tenant:        tenant,
					Revision:      i.revision,
					TopologyEpoch: epoch,
					GlobalEpoch:   epoch,
					objects:       map[store.ObjectKey]store.Object{},
					deadlines:     deadlineShards{},
					state:         &sharedState{},
				}
				s.loadGroups()
				i.views[tenant] = s
			}
			i.mu.Unlock()
			return s, nil
		}
		changed := i.changed
		i.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (i *Index) Subscribe(ctx context.Context, tenant string) (<-chan struct{}, error) {
	if _, err := i.TenantView(ctx, tenant); err != nil {
		return nil, err
	}
	out := make(chan struct{}, 1)
	i.mu.Lock()
	if i.subscribers[tenant] == nil {
		i.subscribers[tenant] = map[chan struct{}]struct{}{}
	}
	i.subscribers[tenant][out] = struct{}{}
	i.mu.Unlock()
	go func() {
		<-ctx.Done()
		i.mu.Lock()
		if _, ok := i.subscribers[tenant][out]; ok {
			delete(i.subscribers[tenant], out)
			close(out)
		}
		i.mu.Unlock()
	}()
	return out, nil
}

func (i *Index) closeSubscribers() {
	i.mu.Lock()
	defer i.mu.Unlock()
	for tenant, subs := range i.subscribers {
		for ch := range subs {
			delete(subs, ch)
			close(ch)
		}
		delete(i.subscribers, tenant)
	}
}

func (i *Index) notify(tenant string) {
	for ch := range i.subscribers[tenant] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (i *Index) signal() { close(i.changed); i.changed = make(chan struct{}) }

func (i *Index) invalidate() { i.mu.Lock(); i.available = false; i.signal(); i.mu.Unlock() }

func (i *Index) Run(ctx context.Context) error {
	defer i.closeSubscribers()
	kinds := []string{}
	for _, r := range compiler.Ranges("") {
		kinds = append(kinds, r.Kind)
	}
	kinds = append(kinds, model.NodeKind)
	retryBackoff := backoff.Jittered{Base: 10 * time.Millisecond, Max: time.Second}
	for ctx.Err() == nil {
		watchCtx, cancel := context.WithCancel(ctx)
		var batches <-chan store.RevisionBatch
		var err error
		batches, err = i.objects.WatchRevisions(watchCtx, "", kinds...)
		if err == nil {
			var v store.View
			ranges := compiler.Ranges("")
			ranges = append(ranges, store.Range{Kind: model.NodeKind})
			v, err = i.viewer.View(watchCtx, ranges)
			if err == nil {
				i.reset(v)
				retryBackoff.Reset()
				err = i.consume(watchCtx, batches)
			}
		}
		cancel()
		i.invalidate()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := retryBackoff.Wait(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

const maxBatchesPerApply = 64

func (i *Index) consume(ctx context.Context, batches <-chan store.RevisionBatch) error {
	pending := make([]store.RevisionBatch, 0, maxBatchesPerApply)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-batches:
			if !ok {
				return errors.New("index: revision watch closed")
			}
			pending = append(pending[:0], batch)
		drain:
			for len(pending) < maxBatchesPerApply {
				select {
				case next, ok := <-batches:
					if !ok {
						i.applyAll(pending)
						return errors.New("index: revision watch closed")
					}
					pending = append(pending, next)
				default:
					break drain
				}
			}
			i.applyAll(pending)
		}
	}
}
