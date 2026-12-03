package planwire

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/protobuf/types/known/anypb"
)

// Header is the authenticated plan header on the wire.
type Header struct {
	Tenant        string      `json:"tenant"`
	NodeID        string      `json:"node_id"`
	Workload      spiffeid.ID `json:"workload"`
	InputRevision int64       `json:"input_revision"`
	NotAfter      time.Time   `json:"not_after"`
	TopologyHash  string      `json:"topology_hash"`
}

// Topology is the inbound/outbound graph payload on the wire.
type Topology struct {
	Inbound  []model.InboundService  `json:"inbound"`
	Outbound []model.OutboundService `json:"outbound"`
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
			Workload:      p.Workload,
			InputRevision: p.InputRevision,
			NotAfter:      p.NotAfter,
			TopologyHash:  p.Hash,
		},
		Topology: Topology{
			Inbound:  p.Inbound,
			Outbound: p.Outbound,
		},
	}
}

// Plan converts a WirePlan into its execution model.
func (w WirePlan) Plan() model.Plan {
	return model.Plan{
		TypeURL:       model.PlanTypeURL,
		Tenant:        w.Header.Tenant,
		NodeID:        w.Header.NodeID,
		Workload:      w.Header.Workload,
		InputRevision: w.Header.InputRevision,
		NotAfter:      w.Header.NotAfter,
		Hash:          w.Header.TopologyHash,
		Inbound:       w.Topology.Inbound,
		Outbound:      w.Topology.Outbound,
	}
}

// MarshalTopology encodes the topology segment and enforces the plan body limit.
func MarshalTopology(p model.Plan) ([]byte, error) {
	b, err := json.Marshal(Topology{Inbound: p.Inbound, Outbound: p.Outbound})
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

func PackPlan(p model.Plan) (*discoveryv1.Resource, error) {
	p.TypeURL = model.PlanTypeURL
	if !p.Valid() || p.Hash == "" {
		return nil, model.ErrInvalid
	}
	body, err := json.Marshal(FromPlan(p))
	if err != nil {
		return nil, err
	}
	if len(body) > model.MaxPlanBodyBytes {
		return nil, model.ErrPlanTooLarge
	}
	return &discoveryv1.Resource{Name: p.NodeID, Version: p.Hash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body}}, nil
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
			Inbound  []json.RawMessage `json:"inbound"`
			Outbound []json.RawMessage `json:"outbound"`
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
		headerCheck := p
		headerCheck.Inbound = []model.InboundService{in}
		headerCheck.Outbound = nil
		if !headerCheck.Valid() {
			continue
		}
		var rawRules []json.RawMessage
		if len(item.Allow) > 0 && json.Unmarshal(item.Allow, &rawRules) == nil {
			filtered := make([]model.InboundAllow, 0, len(rawRules))
			for _, rawAllow := range rawRules {
				if rule, ok := decodeValidInboundAllow(p, in, rawAllow); ok {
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
		single := p
		single.Inbound = nil
		single.Outbound = []model.OutboundService{out}
		if single.Valid() {
			p.Outbound = append(p.Outbound, out)
		}
	}
	return p, nil
}

func decodeValidInboundAllow(base model.Plan, in model.InboundService, raw json.RawMessage) (model.InboundAllow, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return model.InboundAllow{}, false
	}
	for key := range fields {
		if key != "source" && key != "l7" {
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
	var rule model.InboundAllow
	if json.Unmarshal(raw, &rule) != nil {
		return model.InboundAllow{}, false
	}
	single := base
	single.Inbound = []model.InboundService{{
		Service:    in.Service,
		Port:       in.Port,
		RequiresL7: in.RequiresL7,
		Allow:      []model.InboundAllow{rule},
	}}
	single.Outbound = nil
	if !single.Valid() {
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
	if r.GetName() != p.NodeID || r.GetVersion() != p.Hash {
		return p, model.ErrInvalid
	}
	return p, nil
}
