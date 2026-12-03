package catalog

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

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// EndpointRecord owns one instance's lease and generation fence. A tombstone
// retains a generation fence until its retention expires.
type EndpointRecord struct {
	NodeID      string         `json:"node_id,omitempty"`
	Endpoint    model.Endpoint `json:"endpoint"`
	RemovedAt   time.Time      `json:"removed_at,omitempty"`
	RetainUntil time.Time      `json:"retain_until,omitempty"`
}

func Ranges(tenant string) []store.Range {
	return []store.Range{{Tenant: tenant, Kind: model.ServiceKind}, {Tenant: tenant, Kind: model.BindGrantKind}, {Tenant: tenant, Kind: model.ServiceAccessKind}, {Tenant: tenant, Kind: model.EndpointKind}, {Tenant: tenant, Kind: model.WorkloadGroupKind}}
}

type CompiledService struct {
	Spec      model.Service
	Endpoints []model.Endpoint
}

type Catalog struct {
	Services        map[string]CompiledService
	Grants          []model.BindGrant
	Access          []model.ServiceAccess
	Groups          map[string]model.WorkloadGroup
	accessByService map[string][]model.ServiceAccess
	ownersByService map[string][]spiffeid.ID
	ownerSet        map[string]map[spiffeid.ID]struct{}
}

// Decode requires all catalog ranges from the same View, including loaded-empty
// ranges. Missing ranges must not be mistaken for an empty policy set.
// Unknown fields are ignored; malformed or invalid objects are isolated so
// they cannot prevent unrelated services and policies from being compiled.
func Decode(view store.View, tenant string) (Catalog, error) {
	c := Catalog{Services: map[string]CompiledService{}, Groups: map[string]model.WorkloadGroup{}}
	endpoints := make(map[store.ObjectKey]model.Endpoint)
	for _, r := range Ranges(tenant) {
		objects, ok := view.Objects[r]
		if !ok {
			return c, fmt.Errorf("catalog: missing range %s", r.Kind)
		}
		for _, obj := range objects {
			if obj.Key.Tenant != tenant || obj.Key.Kind != r.Kind {
				slog.Warn("catalog: ignoring object outside its range", "key", obj.Key)
				continue
			}
			switch r.Kind {
			case model.WorkloadGroupKind:
				group, err := DecodeWorkloadGroup(obj)
				if err != nil {
					slog.Warn("catalog: ignoring invalid group", "key", obj.Key, "error", err)
					continue
				}
				c.Groups[group.Name] = group
			case model.EndpointKind:
				record, err := DecodeEndpoint(obj)
				if err != nil {
					slog.Warn("catalog: ignoring invalid endpoint", "key", obj.Key, "error", err)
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
					slog.Warn("catalog: ignoring malformed service", "key", obj.Key, "error", err)
					continue
				}
				if err := record.Spec.Validate(); err != nil {
					slog.Warn("catalog: ignoring invalid service", "key", obj.Key, "error", err)
					continue
				}
				if record.Spec.Tenant != tenant || record.Spec.Name != obj.Key.Name {
					slog.Warn("catalog: ignoring service with mismatched key", "key", obj.Key)
					continue
				}
				c.Services[obj.Key.Name] = CompiledService{Spec: record.Spec}
			case model.BindGrantKind:
				grant, err := DecodeBindGrant(obj)
				if err != nil {
					slog.Warn("catalog: ignoring invalid bind grant", "key", obj.Key, "error", err)
					continue
				}
				c.Grants = append(c.Grants, grant)
			case model.ServiceAccessKind:
				var record struct {
					Spec model.ServiceAccess `json:"spec"`
				}
				if err := json.Unmarshal(obj.Data, &record); err != nil {
					slog.Warn("catalog: ignoring malformed service access", "key", obj.Key, "error", err)
					continue
				}
				if err := record.Spec.Validate(); err != nil {
					slog.Warn("catalog: ignoring invalid service access", "key", obj.Key, "error", err)
					continue
				}
				if record.Spec.Tenant != tenant {
					slog.Warn("catalog: ignoring service access with mismatched tenant", "key", obj.Key)
					continue
				}
				c.Access = append(c.Access, record.Spec)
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

func (c *Catalog) buildIndexes(tenant string) {
	if len(c.Access) > 0 {
		c.accessByService = make(map[string][]model.ServiceAccess, len(c.Services))
		for _, rule := range c.Access {
			if rule.Tenant == tenant {
				c.accessByService[rule.Service] = append(c.accessByService[rule.Service], rule)
			}
		}
	}
	if len(c.Grants) > 0 {
		c.ownerSet = make(map[string]map[spiffeid.ID]struct{}, len(c.Services))
		c.ownersByService = make(map[string][]spiffeid.ID, len(c.Services))
		for _, g := range c.Grants {
			if g.Tenant != tenant {
				continue
			}
			set := c.ownerSet[g.Service]
			if set == nil {
				set = make(map[spiffeid.ID]struct{})
				c.ownerSet[g.Service] = set
			}
			for _, owner := range c.members(g.Workload) {
				if _, exists := set[owner]; !exists {
					set[owner] = struct{}{}
					c.ownersByService[g.Service] = append(c.ownersByService[g.Service], owner)
				}
			}
		}
		for service, owners := range c.ownersByService {
			sort.Slice(owners, func(i, j int) bool { return owners[i].String() < owners[j].String() })
			c.ownersByService[service] = owners
		}
	}
}

// DecodeBindGrant is shared by the full compiler and the lease admission index.
func DecodeBindGrant(obj store.Object) (model.BindGrant, error) {
	var record struct {
		Spec model.BindGrant `json:"spec"`
	}
	if err := json.Unmarshal(obj.Data, &record); err != nil {
		return record.Spec, err
	}
	if obj.Key.Kind != model.BindGrantKind || record.Spec.Tenant != obj.Key.Tenant || record.Spec.Validate() != nil {
		return record.Spec, model.ErrInvalid
	}
	return record.Spec, nil
}

func DecodeEndpoint(obj store.Object) (EndpointRecord, error) {
	var record EndpointRecord
	if err := json.Unmarshal(obj.Data, &record); err != nil {
		return record, err
	}
	e := record.Endpoint
	if !model.ExactName(e.Tenant) || !model.ExactName(e.Service) || !model.ExactName(e.InstanceID) || e.Owner.IsZero() || e.Generation == 0 || obj.Key != storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID) {
		return record, model.ErrInvalid
	}
	if !record.RemovedAt.IsZero() {
		if !record.RetainUntil.After(record.RemovedAt) {
			return record, model.ErrInvalid
		}
	} else if !model.ExactName(e.Port) || !e.Address.IsValid() || e.Address.Port() == 0 || e.Address.Addr().IsUnspecified() || e.Address.Addr().IsMulticast() || e.LeaseExpiresAt.IsZero() {
		return record, model.ErrInvalid
	}
	return record, nil
}

func (c Catalog) CanBind(tenant, service string, workload spiffeid.ID) bool {
	if workload.IsZero() {
		return false
	}
	if c.ownerSet != nil {
		_, ok := c.ownerSet[service][workload]
		return ok
	}
	for _, g := range c.Grants {
		if g.Tenant == tenant && g.Service == service && c.matchesID(g.Workload, workload) {
			return true
		}
	}
	return false
}

func (c Catalog) matchesID(p model.Principal, workload spiffeid.ID) bool {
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
		a, aerr := DecodeEndpoint(before)
		b, berr := DecodeEndpoint(after)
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

func DecodeWorkloadGroup(obj store.Object) (model.WorkloadGroup, error) {
	var r struct {
		Spec model.WorkloadGroup `json:"spec"`
	}
	if err := json.Unmarshal(obj.Data, &r); err != nil {
		return r.Spec, err
	}
	if r.Spec.Tenant != obj.Key.Tenant || r.Spec.Name != obj.Key.Name || r.Spec.Validate() != nil {
		return r.Spec, model.ErrInvalid
	}
	return r.Spec, nil
}
func (c Catalog) members(p model.Principal) []spiffeid.ID {
	if !p.ID.IsZero() {
		return []spiffeid.ID{p.ID}
	}
	return c.Groups[p.Group].Members
}
func (c Catalog) matches(p model.Principal, workload string) bool {
	for _, id := range c.members(p) {
		if id.String() == workload {
			return true
		}
	}
	return false
}

type canonicalPlanForHash struct {
	TypeURL       string                  `json:"wire_type,omitempty"`
	Tenant        string                  `json:"tenant"`
	Workload      spiffeid.ID             `json:"workload"`
	NodeID        string                  `json:"node_id"`
	InputRevision int64                   `json:"input_revision"`
	NotAfter      time.Time               `json:"not_after"`
	Inbound       []model.InboundService  `json:"inbound"`
	Outbound      []model.OutboundService `json:"outbound"`
	Hash          string                  `json:"hash"`
}

// ComputeTopologyHash computes the canonical SHA-256 topology digest of p,
// excluding deadlines, endpoint lease expirations, and the input watermark.
func ComputeTopologyHash(p model.Plan) string {
	c := canonicalPlanForHash{
		TypeURL:  model.PlanTypeURL,
		Tenant:   p.Tenant,
		Workload: p.Workload,
		NodeID:   p.NodeID,
		Inbound:  append([]model.InboundService(nil), p.Inbound...),
		Outbound: append([]model.OutboundService(nil), p.Outbound...),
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
	}
	sort.Slice(c.Inbound, func(i, j int) bool {
		return c.Inbound[i].Service+"/"+c.Inbound[i].Port.Name < c.Inbound[j].Service+"/"+c.Inbound[j].Port.Name
	})
	sort.Slice(c.Outbound, func(i, j int) bool {
		return c.Outbound[i].Service+"/"+c.Outbound[i].Port.Name < c.Outbound[j].Service+"/"+c.Outbound[j].Port.Name
	})
	data, _ := json.Marshal(c)
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func allowKey(a model.InboundAllow) string {
	if a.L7 == nil {
		return a.Source.String()
	}
	key := a.Source.String() + "\n" + a.L7.Method + "\n" + a.L7.Path
	if len(a.L7.Methods) > 0 || a.L7.PathPrefix != "" {
		b, _ := json.Marshal(a.L7)
		key += "\n" + string(b)
	}
	return key
}
