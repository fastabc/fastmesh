package index

import (
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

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
// lease renewals without re-decoding tenant state or converting SPIFFE IDs to strings.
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

func buildBindOwners(bindPolicies map[store.ObjectKey]model.BindPolicy, groups map[string]model.PrincipalGroup) *BindOwners {
	if len(bindPolicies) == 0 {
		return &BindOwners{}
	}
	estimated := 0
	for _, bp := range bindPolicies {
		if !bp.Principal.ID.IsZero() {
			estimated++
		} else if bp.Principal.Group != "" {
			estimated += len(groups[bp.Principal.Group].Members)
		}
		if estimated > maxExpandedBindEntries {
			break
		}
	}
	if estimated <= maxExpandedBindEntries {
		expanded := make(map[string]map[spiffeid.ID]struct{})
		for _, bp := range bindPolicies {
			set := expanded[bp.Service]
			if set == nil {
				set = make(map[spiffeid.ID]struct{})
				expanded[bp.Service] = set
			}
			if !bp.Principal.ID.IsZero() {
				set[bp.Principal.ID] = struct{}{}
			} else if bp.Principal.Group != "" {
				for _, id := range groups[bp.Principal.Group].Members {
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
	for _, bp := range bindPolicies {
		if !bp.Principal.ID.IsZero() {
			if fb.direct[bp.Service] == nil {
				fb.direct[bp.Service] = make(map[spiffeid.ID]struct{})
			}
			fb.direct[bp.Service][bp.Principal.ID] = struct{}{}
		} else if bp.Principal.Group != "" {
			if fb.groups[bp.Service] == nil {
				fb.groups[bp.Service] = make(map[string]struct{})
			}
			fb.groups[bp.Service][bp.Principal.Group] = struct{}{}
		}
	}
	return &BindOwners{grouped: fb}
}
