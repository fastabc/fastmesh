package model

import (
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const PlanTypeURL = "fastmesh.plan.v1"
const PlanCapability = "mesh.plan.v1"

type InboundAllow struct {
	Source spiffeid.ID `json:"source"`
	L7     *HTTPMatch  `json:"l7,omitempty"`
}

// An inbound entry also records permission to bind, including an empty allow
// set. An empty set means deny every caller, not missing policy.
type InboundService struct {
	Service    string         `json:"service"`
	Port       ServicePort    `json:"port"`
	RequiresL7 bool           `json:"requires_l7,omitempty"`
	Allow      []InboundAllow `json:"allow"`
}

type OutboundService struct {
	Service    string        `json:"service"`
	Port       ServicePort   `json:"port"`
	RequiresL7 bool          `json:"requires_l7,omitempty"`
	Owners     []spiffeid.ID `json:"owners,omitempty"`
	Endpoints  []Endpoint    `json:"endpoints"`
}

type Plan struct {
	// TypeURL records the authenticated wire contract for local persistence.
	// Only the current wire contract is accepted.
	TypeURL string `json:"wire_type,omitempty"`
	// RestoreNotAfter bounds execution recovered from a historical signer.
	// The authenticated body and its original deadline remain unchanged.
	RestoreNotAfter time.Time         `json:"-"`
	Tenant          string            `json:"tenant"`
	Workload        spiffeid.ID       `json:"workload"`
	NodeID          string            `json:"node_id"`
	InputRevision   int64             `json:"input_revision"`
	NotAfter        time.Time         `json:"not_after"`
	Inbound         []InboundService  `json:"inbound"`
	Outbound        []OutboundService `json:"outbound"`
	TopologyHash    string            `json:"topology_hash"`
}

func (p Plan) IsCurrent() bool { return p.TypeURL == PlanTypeURL }

// InputValid validates local signed input. Topology hashes are opaque declarations
// authenticated with the original body and must never be reconstructed.
func (p Plan) InputValid() bool {
	return p.EnvelopeValid() && p.IsCurrent() && p.TopologyHash != ""
}

// EnvelopeValid checks the authenticated plan header. Execution entries are
// checked independently after verification so future protocols fail closed.
func (p Plan) EnvelopeValid() bool {
	return ExactName(p.Tenant) && p.NodeID != "" && !p.Workload.IsZero() && p.InputRevision >= 0 && !p.NotAfter.IsZero()
}

// ValidPort validates the service and port header of an inbound entry.
func (in InboundService) ValidPort(tenant string) bool {
	return (Service{
		Tenant:     tenant,
		Name:       in.Service,
		Ports:      []ServicePort{in.Port},
		RequiresL7: in.RequiresL7,
	}).Validate() == nil
}

// ValidFor validates a single inbound allow rule for the given tenant and inbound service.
func (a InboundAllow) ValidFor(tenant string, in InboundService) bool {
	return (ServiceAccess{
		Tenant:  tenant,
		Service: in.Service,
		Port:    in.Port.Name,
		Source:  Principal{ID: a.Source},
		L7:      a.L7,
	}).Validate() == nil
}

// ValidFor validates an outbound service entry, its owners, and its endpoints.
func (out OutboundService) ValidFor(tenant string) bool {
	if (Service{
		Tenant:     tenant,
		Name:       out.Service,
		Ports:      []ServicePort{out.Port},
		RequiresL7: out.RequiresL7,
	}).Validate() != nil {
		return false
	}
	for _, owner := range out.Owners {
		if owner.IsZero() {
			return false
		}
	}
	instances := make(map[string]bool, len(out.Endpoints))
	for _, e := range out.Endpoints {
		instance := e.Owner.String() + "/" + e.InstanceID
		if instances[instance] || e.Tenant != tenant || e.Service != out.Service || e.Port != out.Port.Name || e.Owner.IsZero() || !ExactName(e.InstanceID) || e.Generation == 0 || !(e.Ready || e.Serving) || !e.Address.IsValid() || e.Address.Port() == 0 || e.Address.Addr().IsUnspecified() || e.Address.Addr().IsMulticast() || e.LeaseExpiresAt.IsZero() {
			return false
		}
		instances[instance] = true
	}
	return true
}

func (p Plan) Valid() bool {
	if !p.EnvelopeValid() {
		return false
	}
	seen := make(map[string]bool, len(p.Inbound))
	for _, in := range p.Inbound {
		key := in.Service + "/" + in.Port.Name
		if seen[key] || !in.ValidPort(p.Tenant) {
			return false
		}
		seen[key] = true
		for _, a := range in.Allow {
			if !a.ValidFor(p.Tenant, in) {
				return false
			}
		}
	}
	seen = make(map[string]bool, len(p.Outbound))
	for _, out := range p.Outbound {
		key := out.Service + "/" + out.Port.Name
		if seen[key] || !out.ValidFor(p.Tenant) {
			return false
		}
		seen[key] = true
	}
	return true
}
