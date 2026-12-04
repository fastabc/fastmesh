package planwire

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Header is the authenticated plan header on the wire.
type Header struct {
	Tenant        string      `json:"tenant"`
	NodeID        string      `json:"node_id"`
	WorkloadID    spiffeid.ID `json:"workload_id"`
	Cell          string      `json:"cell,omitempty"`
	InputRevision int64       `json:"input_revision"`
	NotAfter      time.Time   `json:"not_after"`
	TopologyHash  string      `json:"topology_hash"`
}

// Topology is the inbound/outbound graph payload on the wire.
type Topology struct {
	Inbound      []model.InboundService  `json:"inbound"`
	Outbound     []model.OutboundService `json:"outbound"`
	TrustBundles []model.PlanTrustBundle `json:"trust_bundles,omitempty"`
}

// WirePlan is the raw-body wire contract; model.Plan remains the execution model.
type WirePlan struct {
	Header   Header   `json:"header"`
	Topology Topology `json:"topology"`
}

// FromPlan converts an execution Plan into its wire representation.
func FromPlan(p model.Plan) WirePlan {
	return WirePlan{
		Header: Header{
			Tenant:        p.Tenant,
			NodeID:        p.NodeID,
			WorkloadID:    p.WorkloadID,
			Cell:          p.Cell,
			InputRevision: p.InputRevision,
			NotAfter:      p.NotAfter,
			TopologyHash:  p.TopologyHash,
		},
		Topology: Topology{
			Inbound:      p.Inbound,
			Outbound:     p.Outbound,
			TrustBundles: p.TrustBundles,
		},
	}
}

// Plan converts a WirePlan into its execution model.
func (w WirePlan) Plan() model.Plan {
	return model.Plan{
		Tenant:        w.Header.Tenant,
		NodeID:        w.Header.NodeID,
		WorkloadID:    w.Header.WorkloadID,
		Cell:          w.Header.Cell,
		InputRevision: w.Header.InputRevision,
		NotAfter:      w.Header.NotAfter,
		TopologyHash:  w.Header.TopologyHash,
		Inbound:       w.Topology.Inbound,
		Outbound:      w.Topology.Outbound,
		TrustBundles:  w.Topology.TrustBundles,
	}
}

// MarshalTopology encodes the topology segment and enforces the plan body limit.
func MarshalTopology(p model.Plan) ([]byte, error) {
	b, err := json.Marshal(Topology{Inbound: p.Inbound, Outbound: p.Outbound, TrustBundles: p.TrustBundles})
	if err != nil {
		return nil, err
	}
	if len(b) > model.MaxPlanBodyBytes {
		return nil, model.ErrPlanTooLarge
	}
	return b, nil
}

// PackCachedBody assembles the raw wire body from a plan header and pre-marshaled
// topology JSON while enforcing model.MaxPlanBodyBytes.
func PackCachedBody(p model.Plan, topologyJSON []byte) ([]byte, error) {
	hdr, err := json.Marshal(FromPlan(p).Header)
	if err != nil {
		return nil, err
	}
	const envelopeOverhead = len(`{"header":,"topology":}`)
	total := len(hdr) + len(topologyJSON) + envelopeOverhead
	if total > model.MaxPlanBodyBytes {
		return nil, model.ErrPlanTooLarge
	}
	body := make([]byte, 0, total)
	body = append(body, `{"header":`...)
	body = append(body, hdr...)
	body = append(body, `,"topology":`...)
	body = append(body, topologyJSON...)
	body = append(body, '}')
	return body, nil
}

// DecodePlanBody must only receive bytes already authenticated by the caller.
// The topology hash is opaque; unknown JSON fields do not invalidate it.
func DecodePlanBody(body []byte) (model.Plan, error) {
	if len(body) > model.MaxPlanBodyBytes {
		return model.Plan{}, model.ErrPlanTooLarge
	}
	var wire struct {
		Header   Header `json:"header"`
		Topology struct {
			Inbound      []json.RawMessage `json:"inbound"`
			Outbound     []json.RawMessage `json:"outbound"`
			TrustBundles []json.RawMessage `json:"trust_bundles"`
		} `json:"topology"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return model.Plan{}, err
	}
	p := (WirePlan{Header: wire.Header}).Plan()
	if !p.InputValid() {
		return p, model.ErrInvalid
	}
	seenInbound := make(map[model.ServiceRef]bool, len(wire.Topology.Inbound))
	for _, raw := range wire.Topology.Inbound {
		var item struct {
			Service    string            `json:"service"`
			Port       model.ServicePort `json:"port"`
			RequiresL7 bool              `json:"requires_l7"`
			Allow      json.RawMessage   `json:"allow"`
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		in := model.InboundService{
			Service:    item.Service,
			Port:       item.Port,
			RequiresL7: item.RequiresL7,
		}
		ref := model.ServiceRef{Service: in.Service, Port: in.Port.Name}
		if seenInbound[ref] {
			p.Inbound = slices.DeleteFunc(p.Inbound, func(x model.InboundService) bool {
				return x.Service == ref.Service && x.Port.Name == ref.Port
			})
			continue
		}
		seenInbound[ref] = true
		if !in.ValidPort(p.Tenant) {
			continue
		}
		var rawRules []json.RawMessage
		if len(item.Allow) > 0 && json.Unmarshal(item.Allow, &rawRules) == nil {
			filtered := make([]model.InboundAllow, 0, len(rawRules))
			for _, rawAllow := range rawRules {
				if rule, ok := decodeValidInboundAllow(p.Tenant, in, rawAllow); ok {
					filtered = append(filtered, rule)
				}
			}
			in.Allow = filtered
		}
		p.Inbound = append(p.Inbound, in)
	}
	seenOutbound := make(map[model.ServiceRef]bool, len(wire.Topology.Outbound))
	for _, raw := range wire.Topology.Outbound {
		var out model.OutboundService
		if json.Unmarshal(raw, &out) != nil {
			continue
		}
		ref := model.ServiceRef{Service: out.Service, Port: out.Port.Name}
		if seenOutbound[ref] {
			p.Outbound = slices.DeleteFunc(p.Outbound, func(x model.OutboundService) bool {
				return x.Service == ref.Service && x.Port.Name == ref.Port
			})
			continue
		}
		seenOutbound[ref] = true
		if out.ValidFor(p.Tenant) {
			p.Outbound = append(p.Outbound, out)
		}
	}
	if len(wire.Topology.TrustBundles) > 0 {
		seenTD := make(map[spiffeid.TrustDomain]bool, len(wire.Topology.TrustBundles))
		localTD := p.WorkloadID.TrustDomain()
		bundles := make([]model.PlanTrustBundle, 0, len(wire.Topology.TrustBundles))
		for _, raw := range wire.Topology.TrustBundles {
			var fields map[string]json.RawMessage
			if json.Unmarshal(raw, &fields) != nil {
				return p, model.ErrInvalid
			}
			for key := range fields {
				if key != "trust_domain" && key != "roots" {
					return p, model.ErrInvalid
				}
			}
			var tb model.PlanTrustBundle
			if json.Unmarshal(raw, &tb) != nil {
				return p, model.ErrInvalid
			}
			if tb.TrustDomain == localTD || seenTD[tb.TrustDomain] || tb.Validate() != nil {
				return p, model.ErrInvalid
			}
			seenTD[tb.TrustDomain] = true
			bundles = append(bundles, tb)
		}
		p.TrustBundles = bundles
	}
	return p, nil
}

func decodeValidInboundAllow(tenant string, in model.InboundService, raw json.RawMessage) (model.InboundAllow, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return model.InboundAllow{}, false
	}
	for key := range fields {
		if key != "source" && key != "action" && key != "l7" && key != "grpc" {
			return model.InboundAllow{}, false
		}
	}
	if l7Raw, ok := fields["l7"]; ok && len(l7Raw) > 0 && string(l7Raw) != "null" {
		var l7 map[string]json.RawMessage
		if json.Unmarshal(l7Raw, &l7) != nil {
			return model.InboundAllow{}, false
		}
		for key := range l7 {
			if key != "method" && key != "path" && key != "methods" && key != "path_prefix" {
				return model.InboundAllow{}, false
			}
		}
	}
	if grpcRaw, ok := fields["grpc"]; ok && len(grpcRaw) > 0 && string(grpcRaw) != "null" {
		var grpcFields map[string]json.RawMessage
		if json.Unmarshal(grpcRaw, &grpcFields) != nil {
			return model.InboundAllow{}, false
		}
		for key := range grpcFields {
			if key != "service" && key != "method" && key != "methods" {
				return model.InboundAllow{}, false
			}
		}
	}
	var rule model.InboundAllow
	if json.Unmarshal(raw, &rule) != nil {
		return model.InboundAllow{}, false
	}
	if !rule.ValidFor(tenant, in) {
		return model.InboundAllow{}, false
	}
	return rule, true
}

func DecodePlan(r *discoveryv1.Resource) (model.Plan, error) {
	if r.GetResource().GetTypeUrl() != model.PlanTypeURL {
		return model.Plan{}, errors.New("mesh: unsupported plan envelope type")
	}
	p, err := DecodePlanBody(r.GetResource().GetValue())
	if err != nil {
		return p, err
	}
	if r.GetName() != p.NodeID || r.GetVersion() != p.TopologyHash {
		return p, model.ErrInvalid
	}
	return p, nil
}
