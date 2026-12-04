package compiler

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func Ranges(tenant string) []store.Range {
	return []store.Range{
		{Tenant: tenant, Kind: model.ServiceKind},
		{Tenant: tenant, Kind: model.BindPolicyKind},
		{Tenant: tenant, Kind: model.AuthorizationPolicyKind},
		{Tenant: tenant, Kind: model.TrafficPolicyKind},
		{Tenant: tenant, Kind: model.TrustBundleKind},
		{Tenant: tenant, Kind: model.EndpointKind},
		{Tenant: tenant, Kind: model.PrincipalGroupKind},
	}
}

type CompiledService struct {
	Spec      model.Service
	Endpoints []model.Endpoint
}

type State struct {
	Services              map[string]CompiledService
	BindPolicies          []model.BindPolicy
	AuthorizationPolicies []model.AuthorizationPolicy
	TrafficPolicies       []model.TrafficPolicy
	TrustBundles          map[spiffeid.TrustDomain]model.TrustBundle
	Groups                map[string]model.PrincipalGroup
	accessByService       map[string][]model.AuthorizationPolicy
	trafficByService      map[string][]model.TrafficPolicy
	ownersByService       map[string][]spiffeid.ID
	ownerSet              map[string]map[spiffeid.ID]struct{}
}

// Decode requires all topology, policy, and endpoint ranges from the same View,
// including loaded-empty ranges. Missing ranges must not be mistaken for an
// empty policy set. Unknown fields are ignored; malformed or invalid objects
// are isolated so they cannot prevent unrelated services and policies from
// being compiled.
func Decode(view store.View, tenant string) (State, error) {
	c := State{
		Services:     map[string]CompiledService{},
		Groups:       map[string]model.PrincipalGroup{},
		TrustBundles: map[spiffeid.TrustDomain]model.TrustBundle{},
	}
	endpoints := make(map[store.ObjectKey]model.Endpoint)
	for _, r := range Ranges(tenant) {
		objects, ok := view.Objects[r]
		if !ok {
			return c, fmt.Errorf("compiler: missing range %s", r.Kind)
		}
		for _, obj := range objects {
			if obj.Key.Tenant != tenant || obj.Key.Kind != r.Kind {
				slog.Warn("compiler: ignoring object outside its range", "key", obj.Key)
				continue
			}
			switch r.Kind {
			case model.PrincipalGroupKind:
				group, err := DecodePrincipalGroup(obj)
				if err != nil {
					slog.Warn("compiler: ignoring invalid principal group", "key", obj.Key, "error", err)
					continue
				}
				c.Groups[group.Name] = group
			case model.EndpointKind:
				record, err := endpoint.Decode(obj)
				if err != nil {
					slog.Warn("compiler: ignoring invalid endpoint", "key", obj.Key, "error", err)
					continue
				}
				if record.RemovedAt.IsZero() {
					endpoints[obj.Key] = record.Endpoint
				} else {
					delete(endpoints, obj.Key)
				}
			case model.ServiceKind:
				var record struct {
					Spec model.Service `json:"spec"`
				}
				if err := json.Unmarshal(obj.Data, &record); err != nil {
					slog.Warn("compiler: ignoring malformed service", "key", obj.Key, "error", err)
					continue
				}
				if err := record.Spec.Validate(); err != nil {
					slog.Warn("compiler: ignoring invalid service", "key", obj.Key, "error", err)
					continue
				}
				if record.Spec.Tenant != tenant || record.Spec.Name != obj.Key.Name {
					slog.Warn("compiler: ignoring service with mismatched key", "key", obj.Key)
					continue
				}
				c.Services[obj.Key.Name] = CompiledService{Spec: record.Spec}
			case model.BindPolicyKind:
				policy, err := DecodeBindPolicy(obj)
				if err != nil {
					slog.Warn("compiler: ignoring invalid bind policy", "key", obj.Key, "error", err)
					continue
				}
				c.BindPolicies = append(c.BindPolicies, policy)
			case model.AuthorizationPolicyKind:
				var record struct {
					Spec model.AuthorizationPolicy `json:"spec"`
				}
				if err := json.Unmarshal(obj.Data, &record); err != nil {
					slog.Warn("compiler: ignoring malformed authorization policy", "key", obj.Key, "error", err)
					continue
				}
				if err := record.Spec.Validate(); err != nil {
					slog.Warn("compiler: ignoring invalid authorization policy", "key", obj.Key, "error", err)
					continue
				}
				if record.Spec.Tenant != tenant {
					slog.Warn("compiler: ignoring authorization policy with mismatched tenant", "key", obj.Key)
					continue
				}
				c.AuthorizationPolicies = append(c.AuthorizationPolicies, record.Spec)
			case model.TrafficPolicyKind:
				var record struct {
					Spec model.TrafficPolicy `json:"spec"`
				}
				if err := json.Unmarshal(obj.Data, &record); err != nil {
					slog.Warn("compiler: ignoring malformed traffic policy", "key", obj.Key, "error", err)
					continue
				}
				if err := record.Spec.Validate(); err != nil {
					slog.Warn("compiler: ignoring invalid traffic policy", "key", obj.Key, "error", err)
					continue
				}
				if record.Spec.Tenant != tenant {
					slog.Warn("compiler: ignoring traffic policy with mismatched tenant", "key", obj.Key)
					continue
				}
				if record.Spec.Name == "" {
					record.Spec.Name = obj.Key.Name
				}
				c.TrafficPolicies = append(c.TrafficPolicies, record.Spec)
			case model.TrustBundleKind:
				var record struct {
					Spec model.TrustBundle `json:"spec"`
				}
				if err := json.Unmarshal(obj.Data, &record); err != nil {
					slog.Warn("compiler: ignoring malformed trust bundle", "key", obj.Key, "error", err)
					continue
				}
				if err := record.Spec.Validate(); err != nil {
					slog.Warn("compiler: ignoring invalid trust bundle", "key", obj.Key, "error", err)
					continue
				}
				if record.Spec.Tenant != tenant || record.Spec.TrustDomain.String() != obj.Key.Name {
					slog.Warn("compiler: ignoring trust bundle with mismatched key", "key", obj.Key)
					continue
				}
				c.TrustBundles[record.Spec.TrustDomain] = record.Spec
			}
		}
	}
	// Assemble endpoints from independent instance records.
	for _, e := range endpoints {
		service, ok := c.Services[e.Service]
		if !ok {
			continue
		}
		if _, exists := service.Spec.Port(e.Port); exists {
			service.Endpoints = append(service.Endpoints, e)
			c.Services[e.Service] = service
		}
	}
	for name, service := range c.Services {
		sort.Slice(service.Endpoints, func(i, j int) bool {
			a, b := service.Endpoints[i], service.Endpoints[j]
			return a.Owner.String()+"\n"+a.InstanceID < b.Owner.String()+"\n"+b.InstanceID
		})
		c.Services[name] = service
	}
	c.buildIndexes(tenant)
	return c, nil
}

func (c *State) buildIndexes(tenant string) {
	if len(c.AuthorizationPolicies) > 0 {
		c.accessByService = make(map[string][]model.AuthorizationPolicy, len(c.Services))
		for _, rule := range c.AuthorizationPolicies {
			if rule.Tenant == tenant {
				c.accessByService[rule.Service] = append(c.accessByService[rule.Service], rule)
			}
		}
	}
	if len(c.TrafficPolicies) > 0 {
		c.trafficByService = make(map[string][]model.TrafficPolicy, len(c.Services))
		for _, tp := range c.TrafficPolicies {
			if tp.Tenant == tenant {
				c.trafficByService[tp.Service] = append(c.trafficByService[tp.Service], tp)
			}
		}
		for service, list := range c.trafficByService {
			sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
			c.trafficByService[service] = list
		}
	}
	if len(c.BindPolicies) > 0 {
		c.ownerSet = make(map[string]map[spiffeid.ID]struct{}, len(c.Services))
		c.ownersByService = make(map[string][]spiffeid.ID, len(c.Services))
		for _, policy := range c.BindPolicies {
			if policy.Tenant != tenant {
				continue
			}
			set := c.ownerSet[policy.Service]
			if set == nil {
				set = make(map[spiffeid.ID]struct{})
				c.ownerSet[policy.Service] = set
			}
			for _, owner := range c.members(policy.Principal) {
				if _, exists := set[owner]; !exists {
					set[owner] = struct{}{}
					c.ownersByService[policy.Service] = append(c.ownersByService[policy.Service], owner)
				}
			}
		}
		for service, owners := range c.ownersByService {
			sort.Slice(owners, func(i, j int) bool { return owners[i].String() < owners[j].String() })
			c.ownersByService[service] = owners
		}
	}
}

// DecodeBindPolicy is shared by the full compiler and the endpoint bind index.
func DecodeBindPolicy(obj store.Object) (model.BindPolicy, error) {
	var record struct {
		Spec model.BindPolicy `json:"spec"`
	}
	if err := json.Unmarshal(obj.Data, &record); err != nil {
		return record.Spec, err
	}
	if obj.Key.Kind != model.BindPolicyKind || record.Spec.Tenant != obj.Key.Tenant || record.Spec.Validate() != nil {
		return record.Spec, model.ErrInvalid
	}
	return record.Spec, nil
}

func (c State) CanBind(tenant, service string, workload spiffeid.ID) bool {
	if workload.IsZero() {
		return false
	}
	if c.ownerSet != nil {
		_, ok := c.ownerSet[service][workload]
		return ok
	}
	for _, policy := range c.BindPolicies {
		if policy.Tenant == tenant && policy.Service == service && c.matchesID(policy.Principal, workload) {
			return true
		}
	}
	return false
}

func (c State) matchesID(p model.Principal, workload spiffeid.ID) bool {
	for _, id := range c.members(p) {
		if id == workload {
			return true
		}
	}
	return false
}

// TopologyChanged excludes lease-only renewal and generation tombstones. A
// signed plan renewal can refresh deadlines without rebuilding its topology.
func TopologyChanged(before, after store.Object) bool {
	if before.Key != after.Key {
		return true
	}
	if before.Key.Kind == model.EndpointKind {
		a, aerr := endpoint.Decode(before)
		b, berr := endpoint.Decode(after)
		if aerr != nil || berr != nil {
			return true
		}
		if !a.RemovedAt.IsZero() && !b.RemovedAt.IsZero() {
			return false
		}
		a.Endpoint.LeaseExpiresAt, b.Endpoint.LeaseExpiresAt = time.Time{}, time.Time{}
		a.RetainUntil, b.RetainUntil = time.Time{}, time.Time{}
		return !reflect.DeepEqual(a, b)
	}
	return !bytes.Equal(before.Data, after.Data)
}

func DecodePrincipalGroup(obj store.Object) (model.PrincipalGroup, error) {
	var r struct {
		Spec model.PrincipalGroup `json:"spec"`
	}
	if err := json.Unmarshal(obj.Data, &r); err != nil {
		return r.Spec, err
	}
	if r.Spec.Tenant != obj.Key.Tenant || r.Spec.Name != obj.Key.Name || r.Spec.Validate() != nil {
		return r.Spec, model.ErrInvalid
	}
	return r.Spec, nil
}
func (c State) members(p model.Principal) []spiffeid.ID {
	if !p.ID.IsZero() {
		return []spiffeid.ID{p.ID}
	}
	return c.Groups[p.Group].Members
}

type canonicalPlanForHash struct {
	TypeURL       string                  `json:"wire_type,omitempty"`
	Tenant        string                  `json:"tenant"`
	WorkloadID    spiffeid.ID             `json:"workload_id"`
	NodeID        string                  `json:"node_id"`
	Cell          string                  `json:"cell,omitempty"`
	InputRevision int64                   `json:"input_revision"`
	NotAfter      time.Time               `json:"not_after"`
	Inbound       []model.InboundService  `json:"inbound"`
	Outbound      []model.OutboundService `json:"outbound"`
	TrustBundles  []model.PlanTrustBundle `json:"trust_bundles,omitempty"`
	Hash          string                  `json:"hash"`
}

// ComputeTopologyHash computes the canonical SHA-256 topology digest of p,
// excluding deadlines, endpoint lease expirations, and the input watermark.
func ComputeTopologyHash(p model.Plan) string {
	c := canonicalPlanForHash{
		TypeURL:      model.PlanTypeURL,
		Tenant:       p.Tenant,
		WorkloadID:   p.WorkloadID,
		NodeID:       p.NodeID,
		Cell:         p.Cell,
		Inbound:      append([]model.InboundService(nil), p.Inbound...),
		Outbound:     append([]model.OutboundService(nil), p.Outbound...),
		TrustBundles: append([]model.PlanTrustBundle(nil), p.TrustBundles...),
	}
	if p.Inbound != nil && len(p.Inbound) == 0 {
		c.Inbound = []model.InboundService{}
	}
	if p.Outbound != nil && len(p.Outbound) == 0 {
		c.Outbound = []model.OutboundService{}
	}
	for i := range c.Inbound {
		c.Inbound[i].Allow = append([]model.InboundAllow(nil), c.Inbound[i].Allow...)
		if p.Inbound[i].Allow != nil && len(p.Inbound[i].Allow) == 0 {
			c.Inbound[i].Allow = []model.InboundAllow{}
		}
		for j := range c.Inbound[i].Allow {
			if l7 := c.Inbound[i].Allow[j].L7; l7 != nil && len(l7.Methods) > 1 {
				cp := *l7
				cp.Methods = append([]string(nil), l7.Methods...)
				sort.Strings(cp.Methods)
				c.Inbound[i].Allow[j].L7 = &cp
			}
			if g := c.Inbound[i].Allow[j].GRPC; g != nil && len(g.Methods) > 1 {
				cp := *g
				cp.Methods = append([]string(nil), g.Methods...)
				sort.Strings(cp.Methods)
				c.Inbound[i].Allow[j].GRPC = &cp
			}
		}
		sort.Slice(c.Inbound[i].Allow, func(a, b int) bool {
			return allowKey(c.Inbound[i].Allow[a]) < allowKey(c.Inbound[i].Allow[b])
		})
	}
	for i := range c.Outbound {
		c.Outbound[i].Owners = append([]spiffeid.ID(nil), c.Outbound[i].Owners...)
		sort.Slice(c.Outbound[i].Owners, func(a, b int) bool {
			return c.Outbound[i].Owners[a].String() < c.Outbound[i].Owners[b].String()
		})
		c.Outbound[i].Endpoints = append([]model.Endpoint(nil), c.Outbound[i].Endpoints...)
		if p.Outbound[i].Endpoints != nil && len(p.Outbound[i].Endpoints) == 0 {
			c.Outbound[i].Endpoints = []model.Endpoint{}
		}
		for j := range c.Outbound[i].Endpoints {
			c.Outbound[i].Endpoints[j].LeaseExpiresAt = time.Time{}
		}
		sort.Slice(c.Outbound[i].Endpoints, func(a, b int) bool {
			x, y := c.Outbound[i].Endpoints[a], c.Outbound[i].Endpoints[b]
			return x.Owner.String()+"/"+x.InstanceID < y.Owner.String()+"/"+y.InstanceID
		})
		if c.Outbound[i].Traffic != nil {
			tc := c.Outbound[i].Traffic.Clone()
			if tc.Retry != nil && len(tc.Retry.RetryOn) > 1 {
				sort.Strings(tc.Retry.RetryOn)
			}
			c.Outbound[i].Traffic = tc
		}
	}
	sort.Slice(c.Inbound, func(i, j int) bool {
		return c.Inbound[i].Service+"/"+c.Inbound[i].Port.Name < c.Inbound[j].Service+"/"+c.Inbound[j].Port.Name
	})
	sort.Slice(c.Outbound, func(i, j int) bool {
		return c.Outbound[i].Service+"/"+c.Outbound[i].Port.Name < c.Outbound[j].Service+"/"+c.Outbound[j].Port.Name
	})
	if len(c.TrustBundles) > 1 {
		sort.Slice(c.TrustBundles, func(i, j int) bool {
			return c.TrustBundles[i].TrustDomain.String() < c.TrustBundles[j].TrustDomain.String()
		})
	}
	data, _ := json.Marshal(c)
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func allowKey(a model.InboundAllow) string {
	key := a.Source.String() + "\n" + string(a.Action.Effective()) + "\n" + string(a.Action)
	if a.L7 != nil {
		key += "\nl7:" + a.L7.Method + "\n" + a.L7.Path
		if len(a.L7.Methods) > 0 || a.L7.PathPrefix != "" {
			cp := *a.L7
			if len(cp.Methods) > 1 {
				cp.Methods = append([]string(nil), cp.Methods...)
				sort.Strings(cp.Methods)
			}
			b, _ := json.Marshal(cp)
			key += "\n" + string(b)
		}
	}
	if a.GRPC != nil {
		cp := *a.GRPC
		if len(cp.Methods) > 1 {
			cp.Methods = append([]string(nil), cp.Methods...)
			sort.Strings(cp.Methods)
		}
		b, _ := json.Marshal(cp)
		key += "\ngrpc:" + string(b)
	}
	return key
}
