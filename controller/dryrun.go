package controller

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// ChangeAction describes the mutation a declarative Apply would perform.
type ChangeAction string

const (
	ChangeCreate ChangeAction = "create"
	ChangeUpdate ChangeAction = "update"
	ChangeDelete ChangeAction = "delete"
)

// ObjectChange describes one object-level change computed by DryRunApply.
type ObjectChange struct {
	Kind   string       `json:"kind"`
	Name   string       `json:"name"`
	Action ChangeAction `json:"action"`
}

// ApplyWarning reports an operational safety warning for a planned Apply.
type ApplyWarning struct {
	Code    string `json:"code"`
	Service string `json:"service,omitempty"`
	Message string `json:"message"`
}

// DryRunResult summarizes the validated diff and impact of applying a MeshSpec
// without writing to the store.
type DryRunResult struct {
	Valid            bool           `json:"valid"`
	Changes          []ObjectChange `json:"changes"`
	AffectedServices []string       `json:"affected_services"`
	AffectedNodes    []string       `json:"affected_nodes,omitempty"`
	Warnings         []ApplyWarning `json:"warnings,omitempty"`
}

// DryRunApply validates spec and computes the exact object-level diff, affected
// services/nodes, and safety warnings without mutating the store or requiring
// leader fencing.
func (c *Controller) DryRunApply(ctx context.Context, spec MeshSpec) (DryRunResult, error) {
	tenant, desiredBytes, err := compileApplySpec(spec)
	if err != nil {
		return DryRunResult{Valid: false}, err
	}
	viewer, ok := c.storeViewer()
	if !ok {
		return DryRunResult{}, store.ErrViewUnsupported
	}
	view, err := viewer.View(ctx, compiler.Ranges(tenant))
	if err != nil {
		return DryRunResult{}, err
	}

	managedKinds := []string{
		model.PrincipalGroupKind,
		model.TrustBundleKind,
		model.ServiceKind,
		model.BindPolicyKind,
		model.AuthorizationPolicyKind,
		model.TrafficPolicyKind,
	}
	existing := make(map[store.ObjectKey]store.Object)
	for _, kind := range managedKinds {
		for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: kind}] {
			existing[obj.Key] = obj
		}
	}

	now := time.Now().UTC()
	liveEndpointsByService := make(map[string]int)
	for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.EndpointKind}] {
		rec, err := endpoint.Decode(obj)
		if err != nil || !rec.RemovedAt.IsZero() || !now.Before(rec.Endpoint.LeaseExpiresAt) {
			continue
		}
		liveEndpointsByService[rec.Endpoint.Service]++
	}

	result := DryRunResult{
		Valid:            true,
		Changes:          []ObjectChange{},
		AffectedServices: []string{},
	}
	affectedSvcSet := make(map[string]struct{})
	addAffectedService := func(objKind, objName string, data []byte) {
		switch objKind {
		case model.ServiceKind:
			affectedSvcSet[objName] = struct{}{}
		case model.BindPolicyKind:
			var rec storedSpec[model.BindPolicy]
			if json.Unmarshal(data, &rec) == nil && rec.Spec.Service != "" {
				affectedSvcSet[rec.Spec.Service] = struct{}{}
			}
		case model.AuthorizationPolicyKind:
			var rec storedSpec[model.AuthorizationPolicy]
			if json.Unmarshal(data, &rec) == nil && rec.Spec.Service != "" {
				affectedSvcSet[rec.Spec.Service] = struct{}{}
			}
		case model.TrafficPolicyKind:
			var rec storedSpec[model.TrafficPolicy]
			if json.Unmarshal(data, &rec) == nil && rec.Spec.Service != "" {
				affectedSvcSet[rec.Spec.Service] = struct{}{}
			}
		}
	}

	for key, data := range desiredBytes {
		if cur, exists := existing[key]; exists {
			if bytes.Equal(cur.Data, data) {
				continue
			}
			result.Changes = append(result.Changes, ObjectChange{
				Kind:   key.Kind,
				Name:   key.Name,
				Action: ChangeUpdate,
			})
			addAffectedService(key.Kind, key.Name, data)
		} else {
			result.Changes = append(result.Changes, ObjectChange{
				Kind:   key.Kind,
				Name:   key.Name,
				Action: ChangeCreate,
			})
			addAffectedService(key.Kind, key.Name, data)
		}
	}

	for key, cur := range existing {
		if _, keep := desiredBytes[key]; keep {
			continue
		}
		result.Changes = append(result.Changes, ObjectChange{
			Kind:   key.Kind,
			Name:   key.Name,
			Action: ChangeDelete,
		})
		addAffectedService(key.Kind, key.Name, cur.Data)

		switch key.Kind {
		case model.ServiceKind:
			if count := liveEndpointsByService[key.Name]; count > 0 {
				result.Warnings = append(result.Warnings, ApplyWarning{
					Code:    "service_cascade_delete",
					Service: key.Name,
					Message: fmt.Sprintf("deleting service %q will cascade-delete %d live endpoint(s)", key.Name, count),
				})
			}
		case model.BindPolicyKind:
			var rec storedSpec[model.BindPolicy]
			if json.Unmarshal(cur.Data, &rec) == nil && rec.Spec.Service != "" {
				if count := liveEndpointsByService[rec.Spec.Service]; count > 0 {
					result.Warnings = append(result.Warnings, ApplyWarning{
						Code:    "bind_policy_has_live_endpoints",
						Service: rec.Spec.Service,
						Message: fmt.Sprintf("deleting bind policy %q while service %q has %d live endpoint(s)", key.Name, rec.Spec.Service, count),
					})
				}
			}
		case model.AuthorizationPolicyKind:
			var rec storedSpec[model.AuthorizationPolicy]
			if json.Unmarshal(cur.Data, &rec) == nil && rec.Spec.Service != "" {
				result.Warnings = append(result.Warnings, ApplyWarning{
					Code:    "authz_policy_removed",
					Service: rec.Spec.Service,
					Message: fmt.Sprintf("removing authorization policy %q on service %q", key.Name, rec.Spec.Service),
				})
			}
		}
	}

	slices.SortFunc(result.Changes, func(a, b ObjectChange) int {
		if d := cmp.Compare(a.Kind, b.Kind); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	for svc := range affectedSvcSet {
		result.AffectedServices = append(result.AffectedServices, svc)
	}
	slices.Sort(result.AffectedServices)
	slices.SortFunc(result.Warnings, func(a, b ApplyWarning) int {
		if d := cmp.Compare(a.Code, b.Code); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Service, b.Service); d != 0 {
			return d
		}
		return cmp.Compare(a.Message, b.Message)
	})

	if len(result.Changes) > 0 {
		nodes, err := c.ListNodes(ctx, tenant)
		if err != nil {
			return DryRunResult{}, err
		}
		hasGlobalChange := false
		for _, ch := range result.Changes {
			if ch.Kind == model.PrincipalGroupKind || ch.Kind == model.TrustBundleKind {
				hasGlobalChange = true
				break
			}
		}
		if hasGlobalChange || len(result.AffectedServices) == 0 {
			for _, n := range nodes {
				if n.Intent != model.IntentDisabled {
					result.AffectedNodes = append(result.AffectedNodes, n.ID)
				}
			}
		} else if decoded, decErr := compiler.Decode(view, tenant); decErr == nil {
			depGraph := compiler.BuildDepGraph(tenant, decoded)
			impacted := depGraph.AffectedWorkloads(result.AffectedServices)
			impactedSet := make(map[string]struct{}, len(impacted))
			for _, id := range impacted {
				impactedSet[id.String()] = struct{}{}
			}
			for _, n := range nodes {
				if n.Intent == model.IntentDisabled {
					continue
				}
				if _, ok := impactedSet[n.WorkloadID.String()]; ok {
					result.AffectedNodes = append(result.AffectedNodes, n.ID)
				}
			}
		}
	}

	return result, nil
}
