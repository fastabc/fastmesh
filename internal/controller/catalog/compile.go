package catalog

import (
	"github.com/fastabc/fastmesh/internal/nodesession"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"sort"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Compile projects an already decoded immutable tenant catalog.
func Compile(c Catalog, revision int64, recipient nodesession.Session, now time.Time, validity time.Duration) (model.Plan, error) {
	return CompileWithDeadlines(c, revision, recipient, now, validity, nil)
}

// CompileWithDeadlines projects an immutable tenant catalog while overriding
// endpoint lease deadlines from an optional lightweight deadline view.
func CompileWithDeadlines(c Catalog, revision int64, recipient nodesession.Session, now time.Time, validity time.Duration, deadline func(store.ObjectKey) (time.Time, bool)) (model.Plan, error) {
	p := model.Plan{TypeURL: model.PlanTypeURL, Tenant: recipient.Tenant, NodeID: recipient.NodeID, Workload: recipient.Workload, InputRevision: revision, NotAfter: now.Add(validity).UTC(), Inbound: []model.InboundService{}, Outbound: []model.OutboundService{}}
	if recipient.Workload.IsZero() || recipient.NodeID == "" || validity <= 0 {
		return p, model.ErrInvalid
	}
	names := make([]string, 0, len(c.Services))
	for name := range c.Services {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		record := c.Services[name]
		rules := c.accessRulesFor(recipient.Tenant, name)
		owners, ownerSet := c.ownersFor(recipient.Tenant, name)
		_, canBind := ownerSet[recipient.Workload]
		for _, port := range record.Spec.Ports {
			in := model.InboundService{Service: name, Port: port, RequiresL7: record.Spec.RequiresL7, Allow: []model.InboundAllow{}}
			allowed := false
			for _, rule := range rules {
				if rule.Port != "" && rule.Port != port.Name {
					continue
				}
				for _, source := range c.members(rule.Source) {
					if canBind {
						in.Allow = append(in.Allow, model.InboundAllow{Source: source, L7: rule.L7})
					}
					if source == recipient.Workload {
						allowed = true
					}
				}
			}
			if canBind {
				p.Inbound = append(p.Inbound, in)
			}
			if !allowed {
				continue
			}
			out := model.OutboundService{Service: name, Port: port, RequiresL7: record.Spec.RequiresL7, Owners: owners, Endpoints: []model.Endpoint{}}
			for _, e := range record.Endpoints {
				if deadline != nil {
					if updated, ok := deadline(storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)); ok {
						e.LeaseExpiresAt = updated
					}
				}
				if e.Tenant == recipient.Tenant && e.Service == name && e.Port == port.Name && e.Serving && now.Before(e.LeaseExpiresAt) {
					if _, ok := ownerSet[e.Owner]; ok {
						out.Endpoints = append(out.Endpoints, e)
					}
				}
			}
			p.Outbound = append(p.Outbound, out)
		}
	}
	if !p.Valid() {
		return p, model.ErrInvalid
	}
	p.Hash = p.ContentHash()
	return p, nil
}

func (c Catalog) accessRulesFor(tenant, service string) []model.ServiceAccess {
	if c.accessByService != nil {
		return c.accessByService[service]
	}
	var out []model.ServiceAccess
	for _, rule := range c.Access {
		if rule.Tenant == tenant && rule.Service == service {
			out = append(out, rule)
		}
	}
	return out
}

func (c Catalog) ownersFor(tenant, service string) ([]spiffeid.ID, map[spiffeid.ID]struct{}) {
	if c.ownerSet != nil {
		return c.ownersByService[service], c.ownerSet[service]
	}
	set := map[spiffeid.ID]struct{}{}
	var owners []spiffeid.ID
	for _, grant := range c.Grants {
		if grant.Tenant == tenant && grant.Service == service {
			for _, owner := range c.members(grant.Workload) {
				if _, exists := set[owner]; !exists {
					set[owner] = struct{}{}
					owners = append(owners, owner)
				}
			}
		}
	}
	sort.Slice(owners, func(i, j int) bool { return owners[i].String() < owners[j].String() })
	return owners, set
}
