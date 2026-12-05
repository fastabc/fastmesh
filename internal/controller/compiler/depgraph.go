package compiler

import (
	"slices"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// ServiceDeps records the set of provider and consumer workload SPIFFE IDs
// whose compiled Plan depends on a specific service.
type ServiceDeps struct {
	Providers map[spiffeid.ID]struct{}
	Consumers map[spiffeid.ID]struct{}
}

// DepGraph maintains an incremental reverse dependency index mapping each
// service name in a tenant to the exact provider and consumer workloads that
// depend on it. On single-service topology/policy/endpoint changes, callers
// only need to invalidate and recompile plans for AffectedWorkloads.
type DepGraph struct {
	Tenant   string
	Services map[string]ServiceDeps
}

// BuildDepGraph constructs a reverse dependency graph from a decoded tenant
// State in O(BindPolicies + AuthorizationPolicies).
func BuildDepGraph(tenant string, s State) DepGraph {
	g := DepGraph{
		Tenant:   tenant,
		Services: make(map[string]ServiceDeps, len(s.Services)),
	}
	ensure := func(svc string) ServiceDeps {
		d, ok := g.Services[svc]
		if !ok {
			d = ServiceDeps{
				Providers: make(map[spiffeid.ID]struct{}),
				Consumers: make(map[spiffeid.ID]struct{}),
			}
			g.Services[svc] = d
		}
		return d
	}

	for _, bp := range s.BindPolicies {
		if bp.Tenant != tenant {
			continue
		}
		d := ensure(bp.Service)
		for _, id := range s.members(bp.Principal) {
			d.Providers[id] = struct{}{}
		}
	}

	for _, ap := range s.AuthorizationPolicies {
		if ap.Tenant != tenant {
			continue
		}
		d := ensure(ap.Service)
		for _, id := range s.members(ap.Source) {
			d.Consumers[id] = struct{}{}
		}
	}
	return g
}

// AffectedWorkloads returns the deduplicated, deterministically sorted list of
// workload SPIFFE IDs (both providers and consumers) impacted by changes to any
// service in changedServices.
func (g DepGraph) AffectedWorkloads(changedServices []string) []spiffeid.ID {
	if len(changedServices) == 0 {
		return nil
	}
	seen := make(map[spiffeid.ID]struct{})
	for _, svc := range changedServices {
		deps, ok := g.Services[svc]
		if !ok {
			continue
		}
		for id := range deps.Providers {
			seen[id] = struct{}{}
		}
		for id := range deps.Consumers {
			seen[id] = struct{}{}
		}
	}
	out := make([]spiffeid.ID, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	slices.SortFunc(out, func(a, b spiffeid.ID) int {
		as, bs := a.String(), b.String()
		switch {
		case as < bs:
			return -1
		case as > bs:
			return 1
		default:
			return 0
		}
	})
	return out
}
