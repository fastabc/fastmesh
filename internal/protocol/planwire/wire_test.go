package planwire

import (
	"encoding/json"
	"testing"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func packPlan(p model.Plan) (*discoveryv1.Resource, error) {
	if !p.Valid() || p.TopologyHash == "" {
		return nil, model.ErrInvalid
	}
	body, err := json.Marshal(FromPlan(p))
	if err != nil {
		return nil, err
	}
	if len(body) > model.MaxPlanBodyBytes {
		return nil, model.ErrPlanTooLarge
	}
	return &discoveryv1.Resource{Name: p.NodeID, Version: p.TopologyHash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body}}, nil
}

func TestPlanRoundTripAndEnvelopeBinding(t *testing.T) {
	p := fuzzPlan()
	resource, err := packPlan(p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePlan(resource)
	if err != nil || got.TopologyHash != p.TopologyHash || got.NodeID != p.NodeID || len(got.Inbound) != 1 {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	for _, field := range []string{"name", "version", "type"} {
		t.Run(field, func(t *testing.T) {
			changed := proto.Clone(resource).(*discoveryv1.Resource)
			switch field {
			case "name":
				changed.Name += "wrong"
			case "version":
				changed.Version += "wrong"
			case "type":
				changed.Resource.TypeUrl = "fastmesh.plan.v2"
			}
			if _, err := DecodePlan(changed); err == nil {
				t.Fatal("accepted mismatched envelope")
			}
		})
	}
}

func TestPlanRejectsUnversionedBody(t *testing.T) {
	p := fuzzPlan()
	// A flat execution model is never a supported wire body.
	flat, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range [][]byte{flat, []byte("null"), []byte(`{}`), []byte(`{"header":null,"topology":{}}`)} {
		if _, err := DecodePlanBody(raw); err == nil {
			t.Fatalf("accepted body: %s", raw)
		}
	}
	if model.PlanTypeURL != "fastmesh.plan.v1" || model.PlanCapability != "mesh.plan.v1" {
		t.Fatal("unexpected protocol identity")
	}
}
