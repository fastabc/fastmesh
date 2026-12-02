package planwire

import (
	"encoding/json"
	"errors"
	"slices"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/protobuf/types/known/anypb"
)

func PackPlan(p model.Plan) (*discoveryv1.Resource, error) {
	p.TypeURL = model.PlanTypeURL
	if !p.Valid() || p.Hash == "" {
		return nil, model.ErrInvalid
	}
	body, err := json.Marshal(p.Wire())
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
		Header   model.PlanHeader `json:"header"`
		Topology struct {
			Inbound  []json.RawMessage `json:"inbound"`
			Outbound []json.RawMessage `json:"outbound"`
		} `json:"topology"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return model.Plan{}, err
	}
	p := (model.WirePlan{Header: wire.Header}).Plan()
	if !p.InputValid() {
		return p, model.ErrInvalid
	}
	seenInbound := make(map[model.ServiceRef]bool, len(wire.Topology.Inbound))
	for _, raw := range wire.Topology.Inbound {
		var in model.InboundService
		if json.Unmarshal(raw, &in) != nil {
			continue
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
		headerCheck.Inbound = []model.InboundService{{Service: in.Service, Port: in.Port, RequiresL7: in.RequiresL7}}
		headerCheck.Outbound = nil
		if !headerCheck.Valid() {
			continue
		}
		var rawFields struct {
			Allow []json.RawMessage `json:"allow"`
		}
		if json.Unmarshal(raw, &rawFields) != nil {
			in.Allow = nil
		} else {
			filtered := make([]model.InboundAllow, 0, len(rawFields.Allow))
			for _, rawAllow := range rawFields.Allow {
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
