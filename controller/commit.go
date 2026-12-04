package controller

import (
	"context"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// commitChanges keeps one atomic transaction whenever the backend allows it.
// Otherwise it commits in safety order: permission-reducing deletes first,
// then principal groups/services, then bind/authorization policies, then
// endpoint/service/group deletes. Every intermediate state allows at most
// old ∪ new permissions.
func (c *Controller) commitChanges(ctx context.Context, changes []store.ObjectChange) error {
	if len(changes) == 0 {
		return nil
	}
	limit := store.MaxTransactionChanges(c.objects)
	if limit <= 0 || len(changes) <= limit {
		return store.ApplyObjects(ctx, c.objects, changes)
	}
	for _, phase := range orderBySafety(changes) {
		for start := 0; start < len(phase); start += limit {
			end := min(start+limit, len(phase))
			if err := store.ApplyObjects(ctx, c.objects, phase[start:end]); err != nil {
				return err
			}
		}
	}
	return nil
}

func orderBySafety(changes []store.ObjectChange) [][]store.ObjectChange {
	var revoke, base, grant, retireEndpoints, retireServices, retireRest []store.ObjectChange
	for _, ch := range changes {
		kind := ch.Object.Key.Kind
		switch {
		case ch.Delete && (kind == model.AuthorizationPolicyKind || kind == model.BindPolicyKind):
			revoke = append(revoke, ch)
		case !ch.Delete && (kind == model.PrincipalGroupKind || kind == model.ServiceKind || kind == model.TrustBundleKind):
			base = append(base, ch)
		case !ch.Delete:
			grant = append(grant, ch)
		case kind == model.EndpointKind || kind == model.TrafficPolicyKind:
			// Keep the Service until its endpoints and traffic policies are
			// removed so a retry can still identify the cascade after an
			// interrupted commit.
			retireEndpoints = append(retireEndpoints, ch)
		case kind == model.ServiceKind:
			retireServices = append(retireServices, ch)
		default:
			retireRest = append(retireRest, ch)
		}
	}
	return [][]store.ObjectChange{revoke, base, grant, retireEndpoints, retireServices, retireRest}
}
