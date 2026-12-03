package fixture

import (
	"encoding/json"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/protobuf/types/known/anypb"
)

// PackPlan encodes a validated model.Plan into a discovery Resource for tests.
func PackPlan(p model.Plan) (*discoveryv1.Resource, error) {
	if !p.Valid() || p.TopologyHash == "" {
		return nil, model.ErrInvalid
	}
	body, err := json.Marshal(planwire.FromPlan(p))
	if err != nil {
		return nil, err
	}
	if len(body) > model.MaxPlanBodyBytes {
		return nil, model.ErrPlanTooLarge
	}
	return &discoveryv1.Resource{
		Name:     p.NodeID,
		Version:  p.TopologyHash,
		Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body},
	}, nil
}
