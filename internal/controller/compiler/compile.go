package compiler

import (
	"sort"
	"time"

	"github.com/fastabc/fastmesh/internal/storekeys"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Compile projects an already decoded immutable tenant state.
func Compile(c State, revision int64, recipient model.NodeIdentity, now time.Time, validity time.Duration) (model.Plan, error) {
	return CompileWithDeadlines(c, revision, recipient, now, validity, nil)
}

// CompileWithDeadlines projects an immutable tenant state while overriding
// endpoint lease deadlines from an optional lightweight deadline view.
func CompileWithDeadlines(c State, revision int64, recipient model.NodeIdentity, now time.Time, validity time.Duration, deadline func(service string, key store.ObjectKey) (time.Time, bool)) (model.Plan, error) {
	p := model.Plan{Tenant: recipient.Tenant, NodeID: recipient.NodeID, WorkloadID: recipient.WorkloadID, InputRevision: revision, NotAfter: now.Add(validity).UTC(), Inbound: []model.InboundService{}, Outbound: []model.OutboundService{}}
	if recipient.WorkloadID.IsZero() || recipient.NodeID == "" || validity <= 0 {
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
		_, canBind := ownerSet[recipient.WorkloadID]
		for _, port := range record.Spec.Ports {
			effectiveRequiresL7 := record.Spec.RequiresL7 || port.RequiresL7
			in := model.InboundService{Service: name, Port: port, RequiresL7: effectiveRequiresL7, Allow: []model.InboundAllow{}}
			hasAllow := false
			hasUnconditionalDeny := false
			for _, rule := range rules {
				if rule.Port != "" && rule.Port != port.Name {
					continue
				}
				action := rule.Action.Effective()
				for _, source := range c.members(rule.Source) {
					if canBind {
						in.Allow = append(in.Allow, model.InboundAllow{
							Source: source,
							Action: rule.Action,
							L7:     rule.L7,
							GRPC:   rule.GRPC,
						})
					}
					if source == recipient.WorkloadID {
						switch action {
						case model.ActionAllow:
							hasAllow = true
						case model.ActionDeny:
							if rule.L7 == nil && rule.GRPC == nil {
								hasUnconditionalDeny = true
							}
						}
					}
				}
			}
			if canBind {
				p.Inbound = append(p.Inbound, in)
			}
			if !hasAllow || hasUnconditionalDeny {
				continue
			}
			out := model.OutboundService{Service: name, Port: port, RequiresL7: effectiveRequiresL7, Owners: owners, Endpoints: []model.Endpoint{}}
			for _, e := range record.Endpoints {
				if deadline != nil {
					if updated, ok := deadline(e.Service, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)); ok {
						e.LeaseExpiresAt = updated
					}
				}
				if isEndpointActive(e, recipient.Tenant, name, port.Name, ownerSet, now) {
					out.Endpoints = append(out.Endpoints, e)
				}
			}
			p.Outbound = append(p.Outbound, out)
		}
	}
	if !p.Valid() {
		return p, model.ErrInvalid
	}
	p.TopologyHash = ComputeTopologyHash(p)
	return p, nil
}

func (c State) accessRulesFor(tenant, service string) []model.AuthorizationPolicy {
	if c.accessByService != nil {
		return c.accessByService[service]
	}
	var out []model.AuthorizationPolicy
	for _, rule := range c.AuthorizationPolicies {
		if rule.Tenant == tenant && rule.Service == service {
			out = append(out, rule)
		}
	}
	return out
}

func (c State) ownersFor(tenant, service string) ([]spiffeid.ID, map[spiffeid.ID]struct{}) {
	if c.ownerSet != nil {
		return c.ownersByService[service], c.ownerSet[service]
	}
	set := map[spiffeid.ID]struct{}{}
	var owners []spiffeid.ID
	for _, policy := range c.BindPolicies {
		if policy.Tenant == tenant && policy.Service == service {
			for _, owner := range c.members(policy.Principal) {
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
