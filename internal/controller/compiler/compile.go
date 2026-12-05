package compiler

import (
	"sort"
	"time"

	"github.com/fastabc/fastmesh/internal/storekeys"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// CrossTenantExport supplies an already-decoded foreign tenant state and
// optional live deadline lookup for dual-lock cross-tenant service projection.
type CrossTenantExport struct {
	Tenant   string
	State    State
	Deadline func(service string, key store.ObjectKey) (time.Time, bool)
}

// CompileOptions configures optional per-recipient plan compilation inputs.
type CompileOptions struct {
	Cell               string
	Deadline           func(service string, key store.ObjectKey) (time.Time, bool)
	CrossTenantExports []CrossTenantExport
}

// Compile projects an already decoded immutable tenant state.
func Compile(c State, revision int64, recipient model.NodeIdentity, now time.Time, validity time.Duration) (model.Plan, error) {
	return CompileWithOptions(c, revision, recipient, now, validity, CompileOptions{})
}

// CompileWithDeadlines projects an immutable tenant state while overriding
// endpoint lease deadlines from an optional lightweight deadline view.
func CompileWithDeadlines(c State, revision int64, recipient model.NodeIdentity, now time.Time, validity time.Duration, deadline func(service string, key store.ObjectKey) (time.Time, bool)) (model.Plan, error) {
	return CompileWithOptions(c, revision, recipient, now, validity, CompileOptions{Deadline: deadline})
}

// CompileWithOptions projects an immutable tenant state for recipient with
// optional cell metadata, lightweight endpoint lease deadline overrides, and
// dual-lock cross-tenant exported services.
func CompileWithOptions(c State, revision int64, recipient model.NodeIdentity, now time.Time, validity time.Duration, opts CompileOptions) (model.Plan, error) {
	p := model.Plan{Tenant: recipient.Tenant, NodeID: recipient.NodeID, WorkloadID: recipient.WorkloadID, Cell: opts.Cell, InputRevision: revision, NotAfter: now.Add(validity).UTC(), Inbound: []model.InboundService{}, Outbound: []model.OutboundService{}}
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
			out := model.OutboundService{
				Service:    name,
				Port:       port,
				RequiresL7: effectiveRequiresL7,
				Owners:     owners,
				Endpoints:  []model.Endpoint{},
				Traffic:    c.trafficFor(recipient.Tenant, name, port.Name),
			}
			for _, e := range record.Endpoints {
				if opts.Deadline != nil {
					if updated, ok := opts.Deadline(e.Service, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)); ok {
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

	// Dual-lock cross-tenant projection:
	// Lock 1: foreign service must explicitly list recipient.Tenant (or "*") in ExportToTenants.
	// Lock 2: foreign tenant AuthorizationPolicy must explicitly allow recipient.WorkloadID.
	if len(opts.CrossTenantExports) > 0 {
		exports := append([]CrossTenantExport(nil), opts.CrossTenantExports...)
		sort.Slice(exports, func(i, j int) bool { return exports[i].Tenant < exports[j].Tenant })
		for _, ext := range exports {
			if ext.Tenant == "" || ext.Tenant == recipient.Tenant {
				continue
			}
			extNames := make([]string, 0, len(ext.State.Services))
			for name := range ext.State.Services {
				extNames = append(extNames, name)
			}
			sort.Strings(extNames)
			for _, name := range extNames {
				record := ext.State.Services[name]
				if !record.Spec.IsExportedTo(recipient.Tenant) {
					continue
				}
				rules := ext.State.accessRulesFor(ext.Tenant, name)
				owners, ownerSet := ext.State.ownersFor(ext.Tenant, name)
				for _, port := range record.Spec.Ports {
					hasAllow := false
					hasUnconditionalDeny := false
					for _, rule := range rules {
						if rule.Port != "" && rule.Port != port.Name {
							continue
						}
						action := rule.Action.Effective()
						for _, source := range ext.State.members(rule.Source) {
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
					if !hasAllow || hasUnconditionalDeny {
						continue
					}
					effectiveRequiresL7 := record.Spec.RequiresL7 || port.RequiresL7
					out := model.OutboundService{
						Tenant:     ext.Tenant,
						Service:    name,
						Port:       port,
						RequiresL7: effectiveRequiresL7,
						Owners:     owners,
						Endpoints:  []model.Endpoint{},
						Traffic:    ext.State.trafficFor(ext.Tenant, name, port.Name),
					}
					for _, e := range record.Endpoints {
						if ext.Deadline != nil {
							if updated, ok := ext.Deadline(e.Service, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)); ok {
								e.LeaseExpiresAt = updated
							}
						}
						if isEndpointActive(e, ext.Tenant, name, port.Name, ownerSet, now) {
							out.Endpoints = append(out.Endpoints, e)
						}
					}
					p.Outbound = append(p.Outbound, out)
				}
			}
		}
	}

	p.TrustBundles = projectTrustBundles(c.TrustBundles, recipient.WorkloadID.TrustDomain(), p.Inbound, p.Outbound)
	if !p.Valid() {
		return p, model.ErrInvalid
	}
	p.TopologyHash = ComputeTopologyHash(p)
	return p, nil
}

func projectTrustBundles(bundles map[spiffeid.TrustDomain]model.TrustBundle, localTD spiffeid.TrustDomain, inbound []model.InboundService, outbound []model.OutboundService) []model.PlanTrustBundle {
	if len(bundles) == 0 {
		return nil
	}
	needed := map[spiffeid.TrustDomain]struct{}{}
	addForeign := func(id spiffeid.ID) {
		td := id.TrustDomain()
		if !td.IsZero() && td != localTD {
			needed[td] = struct{}{}
		}
	}
	for _, in := range inbound {
		for _, rule := range in.Allow {
			addForeign(rule.Source)
		}
	}
	for _, out := range outbound {
		for _, owner := range out.Owners {
			addForeign(owner)
		}
	}
	if len(needed) == 0 {
		return nil
	}
	var projected []model.PlanTrustBundle
	for td := range needed {
		tb, ok := bundles[td]
		if !ok || len(tb.Roots) == 0 {
			continue
		}
		roots := make([][]byte, len(tb.Roots))
		for i, der := range tb.Roots {
			roots[i] = append([]byte(nil), der...)
		}
		projected = append(projected, model.PlanTrustBundle{
			TrustDomain: td,
			Roots:       roots,
		})
	}
	if len(projected) == 0 {
		return nil
	}
	sort.Slice(projected, func(i, j int) bool {
		return projected[i].TrustDomain.String() < projected[j].TrustDomain.String()
	})
	return projected
}

func (c State) trafficPoliciesFor(tenant, service string) []model.TrafficPolicy {
	if c.trafficByService != nil {
		return c.trafficByService[service]
	}
	var out []model.TrafficPolicy
	for _, tp := range c.TrafficPolicies {
		if tp.Tenant == tenant && tp.Service == service {
			out = append(out, tp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (c State) trafficFor(tenant, service, port string) *model.TrafficConfig {
	policies := c.trafficPoliciesFor(tenant, service)
	if len(policies) == 0 {
		return nil
	}
	var merged *model.TrafficConfig
	overlay := func(src model.TrafficConfig) {
		cloned := src.Clone()
		if merged == nil {
			merged = &model.TrafficConfig{}
		}
		if cloned.Timeout != nil {
			merged.Timeout = cloned.Timeout
		}
		if cloned.Retry != nil {
			merged.Retry = cloned.Retry
		}
		if cloned.OutlierDetection != nil {
			merged.OutlierDetection = cloned.OutlierDetection
		}
		if cloned.CellAffinity != nil {
			merged.CellAffinity = cloned.CellAffinity
		}
		if len(cloned.Weights) > 0 {
			merged.Weights = cloned.Weights
		}
		if len(cloned.HeaderRoutes) > 0 {
			merged.HeaderRoutes = cloned.HeaderRoutes
		}
		if cloned.RateLimit != nil {
			merged.RateLimit = cloned.RateLimit
		}
		if cloned.SlowStart != nil {
			merged.SlowStart = cloned.SlowStart
		}
		if cloned.Mirror != nil {
			merged.Mirror = cloned.Mirror
		}
		if cloned.Fault != nil {
			merged.Fault = cloned.Fault
		}
	}
	for _, tp := range policies {
		if tp.Port == "" {
			overlay(tp.TrafficConfig)
		}
	}
	for _, tp := range policies {
		if tp.Port != "" && tp.Port == port {
			overlay(tp.TrafficConfig)
		}
	}
	return merged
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
