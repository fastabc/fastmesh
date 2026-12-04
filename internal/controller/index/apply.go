package index

import (
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/storeutil"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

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
					bindPolicies:  map[store.ObjectKey]model.BindPolicy{},
					deadlines:     deadlineShards{},
					state:         &sharedState{},
				}
				next[obj.Key.Tenant] = s
			}
			obj = storeutil.CloneObject(obj)
			s.objects[obj.Key] = obj
			switch obj.Key.Kind {
			case model.BindPolicyKind:
				if policy, err := compiler.DecodeBindPolicy(obj); err == nil {
					s.bindPolicies[obj.Key] = policy
				}
			case model.EndpointKind:
				if rec, err := endpoint.Decode(obj); err == nil && rec.RemovedAt.IsZero() {
					shard := s.deadlines[rec.Endpoint.Service]
					if shard == nil {
						shard = map[store.ObjectKey]time.Time{}
						s.deadlines[rec.Endpoint.Service] = shard
					}
					shard[obj.Key] = rec.Endpoint.LeaseExpiresAt
				}
			}
			all = append(all, obj)
		}
	}
	for _, s := range next {
		s.loadGroups()
		s.bindOwners = buildBindOwners(s.bindPolicies, s.groups)
	}
	i.views = next
	i.revision = v.Revision
	i.available = true
	i.resetCount.Add(1)
	i.Expiry.Reset(all)
	i.signal()
	for tenant := range i.subscribers {
		i.notify(tenant)
	}
}

func (i *Index) apply(batch store.RevisionBatch) {
	i.applyAll([]store.RevisionBatch{batch})
}

func (i *Index) applyAll(batches []store.RevisionBatch) {
	i.mu.Lock()
	defer i.mu.Unlock()
	var merged store.RevisionBatch
	for _, batch := range batches {
		if batch.Revision <= i.revision || batch.Revision <= merged.Revision {
			continue
		}
		merged.Revision = batch.Revision
		merged.Events = append(merged.Events, batch.Events...)
	}
	if merged.Revision <= i.revision {
		return
	}
	notify := map[string]bool{}
	i.applyLocked(merged, notify)
	for tenant := range notify {
		i.notify(tenant)
	}
}

func (i *Index) applyLocked(batch store.RevisionBatch, notify map[string]bool) {
	if batch.Revision <= i.revision {
		return
	}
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
				if e.Type == store.EventDelete || compiler.TopologyChanged(prev, e.Object) {
					topologyChanged = true
					break
				}
			}
		}

		if !topologyChanged {
			// Pure lease renewal: preserve TopologyEpoch, share decoded State,
			// objects, bind policies, groups, and untouched service deadline shards.
			var updates map[string]map[store.ObjectKey]time.Time
			for _, e := range events {
				if e.Object.Key.Kind != model.EndpointKind || e.Type == store.EventDelete {
					continue
				}
				rec, err := endpoint.Decode(e.Object)
				if err != nil || !rec.RemovedAt.IsZero() {
					continue
				}
				if updates == nil {
					updates = map[string]map[store.ObjectKey]time.Time{}
				}
				shard := updates[rec.Endpoint.Service]
				if shard == nil {
					shard = map[store.ObjectKey]time.Time{}
					updates[rec.Endpoint.Service] = shard
				}
				shard[e.Object.Key] = rec.Endpoint.LeaseExpiresAt
			}
			i.views[tenant] = &TenantView{
				Tenant:        tenant,
				Revision:      batch.Revision,
				TopologyEpoch: old.TopologyEpoch,
				objects:       old.objects,
				bindPolicies:  old.bindPolicies,
				groups:        old.groups,
				bindOwners:    old.bindOwners,
				deadlines:     old.deadlines.withUpdates(updates),
				state:         old.state,
			}
			continue
		}

		s := &TenantView{
			Tenant:        tenant,
			Revision:      batch.Revision,
			TopologyEpoch: i.nextEpochLocked(tenant),
			objects:       make(map[store.ObjectKey]store.Object),
			deadlines:     deadlineShards{},
			state:         &sharedState{},
		}
		if old != nil {
			s.bindPolicies = old.bindPolicies
			s.groups = old.groups
			s.bindOwners = old.bindOwners
			s.deadlines = old.deadlines
			s.objects = make(map[store.ObjectKey]store.Object, len(old.objects)+len(events))
			for key, obj := range old.objects {
				s.objects[key] = obj
			}
		}
		bindPoliciesCopied := false
		var deadlineChanges map[string]map[store.ObjectKey]time.Time
		setDeadline := func(service string, key store.ObjectKey, deadline time.Time) {
			if service == "" {
				return
			}
			if deadlineChanges == nil {
				deadlineChanges = map[string]map[store.ObjectKey]time.Time{}
			}
			shard := deadlineChanges[service]
			if shard == nil {
				shard = map[store.ObjectKey]time.Time{}
				deadlineChanges[service] = shard
			}
			shard[key] = deadline
		}
		recordDelete := func(prev store.Object) {
			if prev.Key.Kind != model.EndpointKind || len(prev.Data) == 0 {
				return
			}
			if rec, err := endpoint.Decode(prev); err == nil && rec.Endpoint.Service != "" {
				setDeadline(rec.Endpoint.Service, prev.Key, time.Time{})
			}
		}
		for _, e := range events {
			if e.Object.Key.Kind == model.BindPolicyKind {
				if !bindPoliciesCopied {
					bindPolicies := make(map[store.ObjectKey]model.BindPolicy, len(s.bindPolicies))
					for key, policy := range s.bindPolicies {
						bindPolicies[key] = policy
					}
					s.bindPolicies = bindPolicies
					bindPoliciesCopied = true
				}
				delete(s.bindPolicies, e.Object.Key)
				if e.Type != store.EventDelete {
					if policy, err := compiler.DecodeBindPolicy(e.Object); err == nil {
						s.bindPolicies[e.Object.Key] = policy
					}
				}
			}
			if e.Type == store.EventDelete {
				prev := s.objects[e.Object.Key]
				delete(s.objects, e.Object.Key)
				recordDelete(prev)
			} else {
				prev := s.objects[e.Object.Key]
				cloned := storeutil.CloneObject(e.Object)
				s.objects[e.Object.Key] = cloned
				if e.Object.Key.Kind == model.EndpointKind {
					if rec, err := endpoint.Decode(cloned); err == nil && rec.RemovedAt.IsZero() {
						if prevRec, prevErr := endpoint.Decode(prev); prevErr == nil && prevRec.Endpoint.Service != "" && prevRec.Endpoint.Service != rec.Endpoint.Service {
							setDeadline(prevRec.Endpoint.Service, prev.Key, time.Time{})
						}
						setDeadline(rec.Endpoint.Service, e.Object.Key, rec.Endpoint.LeaseExpiresAt)
					} else {
						recordDelete(prev)
					}
				}
			}
		}
		s.deadlines = s.deadlines.withChanges(deadlineChanges)
		groupsUpdated := s.groups == nil || groupChanged(events, tenant)
		if groupsUpdated {
			s.loadGroups()
		}
		if bindPoliciesCopied || groupsUpdated || s.bindOwners == nil {
			s.bindOwners = buildBindOwners(s.bindPolicies, s.groups)
		}
		i.views[tenant] = s
		notify[tenant] = true
	}

	i.revision = batch.Revision
	i.Expiry.Apply(batch.Events)
}

func groupChanged(events []store.Event, tenant string) bool {
	for _, e := range events {
		if e.Object.Key.Tenant == tenant && e.Object.Key.Kind == model.PrincipalGroupKind {
			return true
		}
	}
	return false
}
