package model

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const PrincipalGroupKind = "mesh.PrincipalGroup"

// Principal is exactly one authenticated SPIFFE ID or an administrator-owned group.
type Principal struct {
	ID    spiffeid.ID `json:"id,omitzero"`
	Group string      `json:"group,omitempty"`
}

func (p Principal) Valid() bool {
	return (!p.ID.IsZero() && p.Group == "" && !strings.ContainsAny(p.ID.String(), "*?")) || (p.ID.IsZero() && ExactName(p.Group))
}

func (p *Principal) UnmarshalJSON(b []byte) error {
	*p = Principal{}
	type plain Principal
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	return decoder.Decode((*plain)(p))
}

func (p Principal) String() string {
	if p.Group != "" {
		return "group:" + p.Group
	}
	return p.ID.String()
}

// PrincipalGroup is an administrator-owned named set of SPIFFE workload IDs
// referenced by BindPolicy and AuthorizationPolicy rules.
type PrincipalGroup struct {
	Tenant  string        `json:"tenant"`
	Name    string        `json:"name"`
	Members []spiffeid.ID `json:"members"`
}

func (g PrincipalGroup) Validate() error {
	if !ExactName(g.Tenant) || !ExactName(g.Name) {
		return ErrInvalid
	}
	seen := map[spiffeid.ID]bool{}
	for _, id := range g.Members {
		if id.IsZero() || strings.ContainsAny(id.String(), "*?") || seen[id] {
			return ErrInvalid
		}
		seen[id] = true
	}
	return nil
}
