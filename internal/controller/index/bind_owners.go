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

func buildBindOwners(grants map[store.ObjectKey]model.BindPolicy, groups map[string]model.PrincipalGroup) *BindOwners {
	if len(grants) == 0 {
		return &BindOwners{}
	}
	estimated := 0
	for _, g := range grants {
		if !g.Principal.ID.IsZero() {
			estimated++
		} else if g.Principal.Group != "" {
			estimated += len(groups[g.Principal.Group].Members)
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
			if !g.Principal.ID.IsZero() {
				set[g.Principal.ID] = struct{}{}
			} else if g.Principal.Group != "" {
				for _, id := range groups[g.Principal.Group].Members {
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
		if !g.Principal.ID.IsZero() {
			if fb.direct[g.Service] == nil {
				fb.direct[g.Service] = make(map[spiffeid.ID]struct{})
			}
			fb.direct[g.Service][g.Principal.ID] = struct{}{}
		} else if g.Principal.Group != "" {
			if fb.groups[g.Service] == nil {
				fb.groups[g.Service] = make(map[string]struct{})
			}
			fb.groups[g.Service][g.Principal.Group] = struct{}{}
		}
	}
	return &BindOwners{grouped: fb}
}
