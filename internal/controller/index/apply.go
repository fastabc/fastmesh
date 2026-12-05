package index

import (
	"encoding/json"
	"maps"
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
	nextExports := map[string]map[string]struct{}{}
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
				epoch := i.nextEpochLocked(obj.Key.Tenant)
				s = &TenantView{
					Tenant:        obj.Key.Tenant,
					Revision:      v.Revision,
					TopologyEpoch: epoch,
					GlobalEpoch:   epoch,
					ServiceEpochs: map[string]uint64{},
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
	for tenant, s := range next {
		s.loadGroups()
		s.bindOwners = buildBindOwners(s.bindPolicies, s.groups)
		if targets := s.ExportTargets(); len(targets) > 0 {
			nextExports[tenant] = targets
		}
	}
	i.views = next
	i.exportTargets = nextExports
	i.exportEpoch++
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
			// Pure lease renewal: preserve TopologyEpoch, GlobalEpoch,
			// ServiceEpochs, share decoded State, objects, bind policies,
			// groups, and untouched service deadline shards.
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
				GlobalEpoch:   old.GlobalEpoch,
				ServiceEpochs: old.ServiceEpochs,
				objects:       old.objects,
				bindPolicies:  old.bindPolicies,
				groups:        old.groups,
				bindOwners:    old.bindOwners,
				deadlines:     old.deadlines.withUpdates(updates),
				state:         old.state,
			}
			continue
		}

		nextEpoch := i.nextEpochLocked(tenant)
		s := &TenantView{
			Tenant:        tenant,
			Revision:      batch.Revision,
			TopologyEpoch: nextEpoch,
			objects:       make(map[store.ObjectKey]store.Object),
			deadlines:     deadlineShards{},
			state:         &sharedState{},
		}
		if old != nil {
			s.GlobalEpoch = old.GlobalEpoch
			s.ServiceEpochs = maps.Clone(old.ServiceEpochs)
			s.bindPolicies = old.bindPolicies
			s.groups = old.groups
			s.bindOwners = old.bindOwners
			s.deadlines = old.deadlines
			s.objects = make(map[store.ObjectKey]store.Object, len(old.objects)+len(events))
			for key, obj := range old.objects {
				s.objects[key] = obj
			}
		} else {
			s.GlobalEpoch = nextEpoch
			s.ServiceEpochs = map[string]uint64{}
		}
		if s.ServiceEpochs == nil {
			s.ServiceEpochs = map[string]uint64{}
		}

		globalChanged := old == nil
		changedServices := map[string]struct{}{}
		markService := func(svc string) {
			if svc != "" {
				changedServices[svc] = struct{}{}
			} else {
				globalChanged = true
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
			prev := s.objects[e.Object.Key]
			if svcs, isGlobal := eventAffectedServices(prev, e); isGlobal {
				globalChanged = true
			} else {
				for _, svc := range svcs {
					markService(svc)
				}
			}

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
				delete(s.objects, e.Object.Key)
				recordDelete(prev)
			} else {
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
		if globalChanged {
			s.GlobalEpoch = nextEpoch
		} else {
			for svc := range changedServices {
				s.ServiceEpochs[svc] = nextEpoch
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

		// Update cross-tenant export tracking and notify dependent tenants.
		prevTargets := i.exportTargets[tenant]
		newTargets := s.ExportTargets()
		if len(newTargets) > 0 {
			i.exportTargets[tenant] = newTargets
		} else {
			delete(i.exportTargets, tenant)
		}
		if len(prevTargets) > 0 || len(newTargets) > 0 {
			i.exportEpoch++
			notifyTargets := func(targets map[string]struct{}) {
				for target := range targets {
					if target == "*" {
						for sub := range i.subscribers {
							if sub != tenant {
								notify[sub] = true
							}
						}
					} else if target != tenant {
						notify[target] = true
					}
				}
			}
			notifyTargets(prevTargets)
			notifyTargets(newTargets)
		}
	}

	i.revision = batch.Revision
	i.Expiry.Apply(batch.Events)
}

func eventAffectedServices(prev store.Object, e store.Event) (services []string, global bool) {
	switch e.Object.Key.Kind {
	case model.ServiceKind:
		return []string{e.Object.Key.Name}, false
	case model.EndpointKind:
		if len(prev.Data) > 0 {
			if rec, err := endpoint.Decode(prev); err == nil && rec.Endpoint.Service != "" {
				services = append(services, rec.Endpoint.Service)
			}
		}
		if e.Type != store.EventDelete && len(e.Object.Data) > 0 {
			if rec, err := endpoint.Decode(e.Object); err == nil && rec.Endpoint.Service != "" {
				services = append(services, rec.Endpoint.Service)
			}
		}
		if len(services) == 0 {
			return nil, true
		}
		return services, false
	case model.BindPolicyKind:
		if len(prev.Data) > 0 {
			if bp, err := compiler.DecodeBindPolicy(prev); err == nil && bp.Service != "" {
				services = append(services, bp.Service)
			}
		}
		if e.Type != store.EventDelete && len(e.Object.Data) > 0 {
			if bp, err := compiler.DecodeBindPolicy(e.Object); err == nil && bp.Service != "" {
				services = append(services, bp.Service)
			}
		}
		if len(services) == 0 {
			return nil, true
		}
		return services, false
	case model.AuthorizationPolicyKind, model.TrafficPolicyKind:
		extract := func(obj store.Object) string {
			if len(obj.Data) == 0 {
				return ""
			}
			var envelope struct {
				Spec struct {
					Service string `json:"service"`
				} `json:"spec"`
			}
			if json.Unmarshal(obj.Data, &envelope) == nil {
				return envelope.Spec.Service
			}
			return ""
		}
		if svc := extract(prev); svc != "" {
			services = append(services, svc)
		}
		if e.Type != store.EventDelete {
			if svc := extract(e.Object); svc != "" {
				services = append(services, svc)
			}
		}
		if len(services) == 0 {
			return nil, true
		}
		return services, false
	default:
		// PrincipalGroupKind, TrustBundleKind, etc. can affect any workload.
		return nil, true
	}
}

func groupChanged(events []store.Event, tenant string) bool {
	for _, e := range events {
		if e.Object.Key.Tenant == tenant && e.Object.Key.Kind == model.PrincipalGroupKind {
			return true
		}
	}
	return false
}
