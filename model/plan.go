package model

import (
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const PlanTypeURL = "fastmesh.plan.v1"
const PlanCapability = "mesh.plan.v1"

type InboundAllow struct {
	Source spiffeid.ID  `json:"source"`
	Action PolicyAction `json:"action,omitempty"`
	L7     *HTTPMatch   `json:"l7,omitempty"`
	GRPC   *GRPCMatch   `json:"grpc,omitempty"`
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
	Tenant     string         `json:"tenant,omitempty"`
	Service    string         `json:"service"`
	Port       ServicePort    `json:"port"`
	RequiresL7 bool           `json:"requires_l7,omitempty"`
	Owners     []spiffeid.ID  `json:"owners,omitempty"`
	Endpoints  []Endpoint     `json:"endpoints"`
	Traffic    *TrafficConfig `json:"traffic,omitempty"`
}

type Plan struct {
	Tenant        string            `json:"tenant"`
	WorkloadID    spiffeid.ID       `json:"workload_id"`
	NodeID        string            `json:"node_id"`
	Cell          string            `json:"cell,omitempty"`
	InputRevision int64             `json:"input_revision"`
	NotAfter      time.Time         `json:"not_after"`
	Inbound       []InboundService  `json:"inbound"`
	Outbound      []OutboundService `json:"outbound"`
	TrustBundles  []PlanTrustBundle `json:"trust_bundles,omitempty"`
	TopologyHash  string            `json:"topology_hash"`
}

// InputValid validates local signed input. Topology hashes are opaque declarations
// authenticated with the original body and must never be reconstructed.
func (p Plan) InputValid() bool {
	return p.EnvelopeValid() && p.TopologyHash != ""
}

// EnvelopeValid checks the authenticated plan header. Execution entries are
// checked independently after verification so future protocols fail closed.
func (p Plan) EnvelopeValid() bool {
	return ExactName(p.Tenant) && p.NodeID != "" && !p.WorkloadID.IsZero() && p.InputRevision >= 0 && !p.NotAfter.IsZero()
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
	return (AuthorizationPolicy{
		Tenant:  tenant,
		Service: in.Service,
		Port:    in.Port.Name,
		Source:  Principal{ID: a.Source},
		Action:  a.Action,
		L7:      a.L7,
		GRPC:    a.GRPC,
	}).Validate() == nil
}

// ValidFor validates an outbound service entry, its owners, and its endpoints.
func (out OutboundService) ValidFor(tenant string) bool {
	effectiveTenant := out.Tenant
	if effectiveTenant == "" {
		effectiveTenant = tenant
	}
	if (Service{
		Tenant:     effectiveTenant,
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
		if instances[instance] || e.Tenant != effectiveTenant || e.Service != out.Service || e.Port != out.Port.Name || e.Owner.IsZero() || !ExactName(e.InstanceID) || e.Generation == 0 || !(e.Ready || e.Serving) || !e.Address.IsValid() || e.Address.Port() == 0 || e.Address.Addr().IsUnspecified() || e.Address.Addr().IsMulticast() || e.LeaseExpiresAt.IsZero() {
			return false
		}
		instances[instance] = true
	}
	if out.Traffic != nil && out.Traffic.Validate() != nil {
		return false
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
		effectiveTenant := out.Tenant
		if effectiveTenant == "" {
			effectiveTenant = p.Tenant
		}
		key := effectiveTenant + "/" + out.Service + "/" + out.Port.Name
		if seen[key] || !out.ValidFor(p.Tenant) {
			return false
		}
		seen[key] = true
	}
	seenTD := make(map[spiffeid.TrustDomain]bool, len(p.TrustBundles))
	localTD := p.WorkloadID.TrustDomain()
	for _, tb := range p.TrustBundles {
		if tb.TrustDomain == localTD || seenTD[tb.TrustDomain] || tb.Validate() != nil {
			return false
		}
		seenTD[tb.TrustDomain] = true
	}
	return true
}
