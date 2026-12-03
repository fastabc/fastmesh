// Package index materializes complete store revisions for the mesh compiler.
package index

import (
	"context"
	"errors"
	"maps"
	"sort"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/internal/storekeys"

	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/controller/expiry"
	"github.com/fastabc/fastmesh/internal/storeutil"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type sharedCatalog struct {
	once    sync.Once
	decoded catalog.Catalog
	err     error
}

const maxExpandedBindEntries = 65536

type groupBindIndex struct {
	direct  map[string]map[spiffeid.ID]struct{}
	groups  map[string]map[string]struct{}
	members map[string]map[spiffeid.ID]struct{}
}

func (g *groupBindIndex) matches(service string, workload spiffeid.ID) bool {
	if g == nil {
		return false
	}
	if _, ok := g.direct[service][workload]; ok {
		return true
	}
	for groupName := range g.groups[service] {
		if _, ok := g.members[groupName][workload]; ok {
			return true
		}
	}
	return false
}

// BindOwners is an immutable per-revision binding index shared across endpoint
// lease renewals without re-decoding the catalog or converting SPIFFE IDs to strings.
// When expanded membership exceeds maxExpandedBindEntries, BindOwners uses the
// compact grouped index to bound memory usage.
type BindOwners struct {
	expanded map[string]map[spiffeid.ID]struct{}
	grouped  *groupBindIndex
}

// CanBind reports whether workload is permitted to bind service at this revision.
func (b *BindOwners) CanBind(service string, workload spiffeid.ID) bool {
	if b == nil || workload.IsZero() {
		return false
	}
	if b.expanded != nil {
		_, ok := b.expanded[service][workload]
		return ok
	}
	return b.grouped.matches(service, workload)
}

func buildBindOwners(grants map[store.ObjectKey]model.BindGrant, groups map[string]model.WorkloadGroup) *BindOwners {
	if len(grants) == 0 {
		return &BindOwners{}
	}
	estimated := 0
	for _, g := range grants {
		if !g.Workload.ID.IsZero() {
			estimated++
		} else if g.Workload.Group != "" {
			estimated += len(groups[g.Workload.Group].Members)
		}
		if estimated > maxExpandedBindEntries {
			break
		}
	}
	if estimated <= maxExpandedBindEntries {
		expanded := make(map[string]map[spiffeid.ID]struct{})
		for _, g := range grants {
			set := expanded[g.Service]
			if set == nil {
				set = make(map[spiffeid.ID]struct{})
				expanded[g.Service] = set
			}
			if !g.Workload.ID.IsZero() {
				set[g.Workload.ID] = struct{}{}
			} else if g.Workload.Group != "" {
				for _, id := range groups[g.Workload.Group].Members {
					set[id] = struct{}{}
				}
			}
		}
		return &BindOwners{expanded: expanded}
	}
	fb := &groupBindIndex{
		direct:  make(map[string]map[spiffeid.ID]struct{}),
		groups:  make(map[string]map[string]struct{}),
		members: make(map[string]map[spiffeid.ID]struct{}, len(groups)),
	}
	for name, grp := range groups {
		m := make(map[spiffeid.ID]struct{}, len(grp.Members))
		for _, id := range grp.Members {
			m[id] = struct{}{}
		}
		fb.members[name] = m
	}
	for _, g := range grants {
		if !g.Workload.ID.IsZero() {
			if fb.direct[g.Service] == nil {
				fb.direct[g.Service] = make(map[spiffeid.ID]struct{})
			}
			fb.direct[g.Service][g.Workload.ID] = struct{}{}
		} else if g.Workload.Group != "" {
			if fb.groups[g.Service] == nil {
				fb.groups[g.Service] = make(map[string]struct{})
			}
			fb.groups[g.Service][g.Workload.Group] = struct{}{}
		}
	}
	return &BindOwners{grouped: fb}
}

// TenantView is an immutable per-tenant snapshot of the control-plane index.
// Revision tracks the store revision watermark (including lease-only renewals),
// while TopologyEpoch advances only when services, grants, access rules,
// workload groups, or endpoint membership/serving state change.
type TenantView struct {
	Revision      int64
	TopologyEpoch uint64
	Tenant        string
	objects       map[store.ObjectKey]store.Object
	grants        map[store.ObjectKey]model.BindGrant
	groups        map[string]model.WorkloadGroup
	bindOwners    *BindOwners
	deadlines     map[store.ObjectKey]time.Time
	cat           *sharedCatalog
}

// BindOwners returns the immutable binding ownership index for this revision.
func (s *TenantView) BindOwners() *BindOwners {
	if s == nil {
		return nil
	}
	return s.bindOwners
}

// CanBind uses the immutable BindOwners index built at publication,
// independently of lease revisions. Renewal never decodes services or endpoints.
func (s *TenantView) CanBind(service string, workload spiffeid.ID) bool {
	if s == nil {
		return false
	}
	return s.bindOwners.CanBind(service, workload)
}

// EndpointDeadline returns the active endpoint lease expiration recorded at
// this view's Revision, if any.
func (s *TenantView) EndpointDeadline(key store.ObjectKey) (time.Time, bool) {
	if s == nil || len(s.deadlines) == 0 {
		return time.Time{}, false
	}
	t, ok := s.deadlines[key]
	return t, ok
}

// Catalog decodes the tenant catalog once per TopologyEpoch and shares the
// decoded structure across lease-only renewals.
func (s *TenantView) Catalog() (catalog.Catalog, error) {
	if s.cat == nil {
		s.cat = &sharedCatalog{}
	}
	s.cat.once.Do(func() {
		decoded, err := catalog.Decode(s.View(), s.Tenant)
		if err == nil && len(s.deadlines) > 0 {
			for name, svc := range decoded.Services {
				for idx, e := range svc.Endpoints {
					key := storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)
					if d, ok := s.deadlines[key]; ok {
						svc.Endpoints[idx].LeaseExpiresAt = d
					}
				}
				decoded.Services[name] = svc
			}
		}
		s.cat.decoded, s.cat.err = decoded, err
	})
	return s.cat.decoded, s.cat.err
}

func (s *TenantView) View() store.View {
	v := store.View{Revision: s.Revision, Objects: map[store.Range][]store.Object{}}
	for _, r := range catalog.Ranges(s.Tenant) {
		v.Objects[r] = []store.Object{}
	}
	for _, obj := range s.objects {
		r := store.Range{Tenant: s.Tenant, Kind: obj.Key.Kind}
		if _, ok := v.Objects[r]; ok {
			v.Objects[r] = append(v.Objects[r], storeutil.CloneObject(obj))
		}
	}
	for r := range v.Objects {
		sort.Slice(v.Objects[r], func(i, j int) bool { return v.Objects[r][i].Key.Name < v.Objects[r][j].Key.Name })
	}
	return v
}

type Index struct {
	objects        store.RevisionWatcher
	viewer         store.Viewer
	mu             sync.Mutex
	views          map[string]*TenantView
	topologyEpochs map[string]uint64
	nodes          map[store.ObjectKey]store.Object
	revision       int64
	available      bool
	changed        chan struct{}
	subscribers    map[string]map[chan struct{}]struct{}
	Expiry         expiry.Schedule
}

func New(objects store.RevisionWatcher, viewer store.Viewer) *Index {
	return &Index{
		objects:        objects,
		viewer:         viewer,
		views:          map[string]*TenantView{},
		topologyEpochs: map[string]uint64{},
		changed:        make(chan struct{}),
		subscribers:    map[string]map[chan struct{}]struct{}{},
	}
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
				s = &TenantView{
					Tenant:        tenant,
					Revision:      i.revision,
					TopologyEpoch: i.nextEpochLocked(tenant),
					objects:       map[store.ObjectKey]store.Object{},
					deadlines:     map[store.ObjectKey]time.Time{},
					cat:           &sharedCatalog{},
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

func (i *Index) reset(v store.View) {
	i.mu.Lock()
	defer i.mu.Unlock()
	next := map[string]*TenantView{}
	var all []store.Object
	i.nodes = map[store.ObjectKey]store.Object{}
	for r, objects := range v.Objects {
		if r.Kind == model.NodeKind {
			for _, obj := range objects {
				i.nodes[obj.Key] = storeutil.CloneObject(obj)
			}
			all = append(all, objects...)
			continue
		}
		for _, obj := range objects {
			s := next[obj.Key.Tenant]
			if s == nil {
				s = &TenantView{
					Tenant:        obj.Key.Tenant,
					Revision:      v.Revision,
					TopologyEpoch: i.nextEpochLocked(obj.Key.Tenant),
					objects:       map[store.ObjectKey]store.Object{},
					grants:        map[store.ObjectKey]model.BindGrant{},
					deadlines:     map[store.ObjectKey]time.Time{},
					cat:           &sharedCatalog{},
				}
				next[obj.Key.Tenant] = s
			}
			obj = storeutil.CloneObject(obj)
			s.objects[obj.Key] = obj
			switch obj.Key.Kind {
			case model.BindGrantKind:
				if grant, err := catalog.DecodeBindGrant(obj); err == nil {
					s.grants[obj.Key] = grant
				}
			case model.EndpointKind:
				if rec, err := catalog.DecodeEndpoint(obj); err == nil && rec.RemovedAt.IsZero() {
					s.deadlines[obj.Key] = rec.Endpoint.LeaseExpiresAt
				}
			}
			all = append(all, obj)
		}
	}
	for _, s := range next {
		s.loadGroups()
		s.bindOwners = buildBindOwners(s.grants, s.groups)
	}
	i.views = next
	i.revision = v.Revision
	i.available = true
	i.Expiry.Reset(all)
	i.signal()
	for tenant := range i.subscribers {
		i.notify(tenant)
	}
}

func (i *Index) apply(batch store.RevisionBatch) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if batch.Revision <= i.revision {
		return
	}
	notify := map[string]bool{}
	tenantEvents := map[string][]store.Event{}
	for _, e := range batch.Events {
		if e.Object.Key.Kind == model.NodeKind {
			previous := i.nodes[e.Object.Key]
			object := e.Object
			if e.Type == store.EventDelete {
				object = previous
				delete(i.nodes, e.Object.Key)
			} else {
				if i.nodes == nil {
					i.nodes = map[store.ObjectKey]store.Object{}
				}
				i.nodes[e.Object.Key] = storeutil.CloneObject(object)
			}
			tenant, changed := nodeNotify(previous, object)
			if changed || e.Type == store.EventDelete {
				if tenant == "" {
					for name := range i.subscribers {
						notify[name] = true
					}
				} else {
					notify[tenant] = true
					if oldTenant, _ := nodeNotify(store.Object{}, previous); oldTenant != "" {
						notify[oldTenant] = true
					}
				}
			}
			continue
		}
		tenant := e.Object.Key.Tenant
		tenantEvents[tenant] = append(tenantEvents[tenant], e)
	}

	for tenant, events := range tenantEvents {
		old := i.views[tenant]
		topologyChanged := old == nil
		if !topologyChanged {
			// Check whether every event in this tenant batch is a pure lease
			// renewal or tombstone retention update.
			for _, e := range events {
				prev := old.objects[e.Object.Key]
				if e.Type == store.EventDelete || catalog.TopologyChanged(prev, e.Object) {
					topologyChanged = true
					break
				}
			}
		}

		if !topologyChanged {
			// Pure lease renewal: preserve TopologyEpoch, share decoded Catalog,
			// objects, grants, and groups, and only update active endpoint deadlines.
			deadlines := old.deadlines
			copiedDeadlines := false
			for _, e := range events {
				if e.Object.Key.Kind != model.EndpointKind || e.Type == store.EventDelete {
					continue
				}
				rec, err := catalog.DecodeEndpoint(e.Object)
				if err != nil || !rec.RemovedAt.IsZero() {
					continue
				}
				if !copiedDeadlines {
					deadlines = maps.Clone(old.deadlines)
					if deadlines == nil {
						deadlines = make(map[store.ObjectKey]time.Time)
					}
					copiedDeadlines = true
				}
				deadlines[e.Object.Key] = rec.Endpoint.LeaseExpiresAt
			}
			i.views[tenant] = &TenantView{
				Tenant:        tenant,
				Revision:      batch.Revision,
				TopologyEpoch: old.TopologyEpoch,
				objects:       old.objects,
				grants:        old.grants,
				groups:        old.groups,
				bindOwners:    old.bindOwners,
				deadlines:     deadlines,
				cat:           old.cat,
			}
			continue
		}

		s := &TenantView{
			Tenant:        tenant,
			Revision:      batch.Revision,
			TopologyEpoch: i.nextEpochLocked(tenant),
			objects:       make(map[store.ObjectKey]store.Object),
			deadlines:     make(map[store.ObjectKey]time.Time),
			cat:           &sharedCatalog{},
		}
		if old != nil {
			s.grants = old.grants
			s.groups = old.groups
			s.bindOwners = old.bindOwners
			s.objects = make(map[store.ObjectKey]store.Object, len(old.objects)+len(events))
			for key, obj := range old.objects {
				s.objects[key] = obj
			}
			if len(old.deadlines) > 0 {
				s.deadlines = maps.Clone(old.deadlines)
			}
		}
		grantsCopied := false
		for _, e := range events {
			if e.Object.Key.Kind == model.BindGrantKind {
				if !grantsCopied {
					grants := make(map[store.ObjectKey]model.BindGrant, len(s.grants))
					for key, grant := range s.grants {
						grants[key] = grant
					}
					s.grants = grants
					grantsCopied = true
				}
				delete(s.grants, e.Object.Key)
				if e.Type != store.EventDelete {
					if grant, err := catalog.DecodeBindGrant(e.Object); err == nil {
						s.grants[e.Object.Key] = grant
					}
				}
			}
			if e.Type == store.EventDelete {
				delete(s.objects, e.Object.Key)
				if e.Object.Key.Kind == model.EndpointKind {
					delete(s.deadlines, e.Object.Key)
				}
			} else {
				cloned := storeutil.CloneObject(e.Object)
				s.objects[e.Object.Key] = cloned
				if e.Object.Key.Kind == model.EndpointKind {
					if rec, err := catalog.DecodeEndpoint(cloned); err == nil && rec.RemovedAt.IsZero() {
						s.deadlines[e.Object.Key] = rec.Endpoint.LeaseExpiresAt
					} else {
						delete(s.deadlines, e.Object.Key)
					}
				}
			}
		}
		groupsUpdated := s.groups == nil || groupChanged(events, tenant)
		if groupsUpdated {
			s.loadGroups()
		}
		if grantsCopied || groupsUpdated || s.bindOwners == nil {
			s.bindOwners = buildBindOwners(s.grants, s.groups)
		}
		i.views[tenant] = s
		notify[tenant] = true
	}

	i.revision = batch.Revision
	i.Expiry.Apply(batch.Events)
	for tenant := range notify {
		i.notify(tenant)
	}
}

func (i *Index) invalidate() { i.mu.Lock(); i.available = false; i.signal(); i.mu.Unlock() }

func (i *Index) Run(ctx context.Context) error {
	defer i.closeSubscribers()
	kinds := []string{}
	for _, r := range catalog.Ranges("") {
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
			ranges := catalog.Ranges("")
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

func (i *Index) consume(ctx context.Context, batches <-chan store.RevisionBatch) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-batches:
			if !ok {
				return errors.New("index: revision watch closed")
			}
			i.apply(batch)
		}
	}
}

func (s *TenantView) loadGroups() {
	s.groups = map[string]model.WorkloadGroup{}
	for _, obj := range s.objects {
		if obj.Key.Kind == model.WorkloadGroupKind {
			if g, err := catalog.DecodeWorkloadGroup(obj); err == nil {
				s.groups[g.Name] = g
			}
		}
	}
}

func groupChanged(events []store.Event, tenant string) bool {
	for _, e := range events {
		if e.Object.Key.Tenant == tenant && e.Object.Key.Kind == model.WorkloadGroupKind {
			return true
		}
	}
	return false
}
