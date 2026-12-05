package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/plancache"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// HostConfigDryRunNode previews the merged HostConfig result for one affected node.
type HostConfigDryRunNode struct {
	NodeID         string   `json:"node_id"`
	OldRevision    string   `json:"old_revision"`
	NewRevision    string   `json:"new_revision"`
	MatchedConfigs []string `json:"matched_configs,omitempty"`
}

// HostConfigDryRunResult summarizes the impact of applying a HostConfig without
// mutating the store.
type HostConfigDryRunResult struct {
	Valid         bool                   `json:"valid"`
	Namespace     string                 `json:"namespace"`
	AffectedNodes []HostConfigDryRunNode `json:"affected_nodes,omitempty"`
}

// ApplyHostConfig validates and idempotently upserts a scoped HostConfig object.
// HostConfig mutations are isolated from fastmesh.plan.v1 and only notify
// subscribers of the affected (tenant, namespace).
func (c *Controller) ApplyHostConfig(ctx context.Context, cfg model.HostConfig) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	if cfg.Tenant == "" {
		cfg.Tenant = model.DefaultTenant
	}
	return putSpec(ctx, c.objects, cfg.Tenant, model.HostConfigKind, cfg.Name, cfg)
}

// DeleteHostConfig deletes a HostConfig object by tenant and name.
func (c *Controller) DeleteHostConfig(ctx context.Context, tenant, name string) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) || !model.ExactName(name) {
		return model.ErrInvalid
	}
	return c.objects.DeleteObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.HostConfigKind, Name: name})
}

// ListHostConfigs returns all HostConfig objects in tenant, optionally filtered
// by namespace, sorted deterministically by (Namespace, ScopeRank, Priority, Name).
func (c *Controller) ListHostConfigs(ctx context.Context, tenant, namespace string) ([]model.HostConfig, error) {
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return nil, model.ErrInvalid
	}
	if namespace != "" && !model.ExactName(namespace) {
		return nil, model.ErrInvalid
	}
	objs, err := c.objects.ListObjects(ctx, tenant, model.HostConfigKind)
	if err != nil {
		return nil, err
	}
	out := make([]model.HostConfig, 0, len(objs))
	for _, obj := range objs {
		var rec storedSpec[model.HostConfig]
		if err := json.Unmarshal(obj.Data, &rec); err != nil {
			continue
		}
		if namespace != "" && rec.Spec.Namespace != namespace {
			continue
		}
		out = append(out, rec.Spec.Clone())
	}
	slices.SortFunc(out, func(a, b model.HostConfig) int {
		if d := cmp.Compare(a.Namespace, b.Namespace); d != 0 {
			return d
		}
		if d := cmp.Compare(a.ScopeRank(), b.ScopeRank()); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Priority, b.Priority); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

// DryRunHostConfig validates cfg and previews which active nodes in the tenant
// would receive a new merged HostConfig revision, without writing to the store.
func (c *Controller) DryRunHostConfig(ctx context.Context, cfg model.HostConfig) (HostConfigDryRunResult, error) {
	if cfg.Tenant == "" {
		cfg.Tenant = model.DefaultTenant
	}
	if err := cfg.Validate(); err != nil {
		return HostConfigDryRunResult{Valid: false, Namespace: cfg.Namespace}, err
	}
	current, err := c.ListHostConfigs(ctx, cfg.Tenant, cfg.Namespace)
	if err != nil {
		return HostConfigDryRunResult{}, err
	}
	next := make([]model.HostConfig, 0, len(current)+1)
	replaced := false
	for _, item := range current {
		if item.Name == cfg.Name {
			next = append(next, cfg.Clone())
			replaced = true
			continue
		}
		next = append(next, item)
	}
	if !replaced {
		next = append(next, cfg.Clone())
	}

	nodes, err := c.ListNodes(ctx, cfg.Tenant)
	if err != nil {
		return HostConfigDryRunResult{}, err
	}
	now := time.Now().UTC()
	cellKey := c.enrollmentCellLabel()
	res := HostConfigDryRunResult{
		Valid:     true,
		Namespace: cfg.Namespace,
	}
	for _, n := range nodes {
		if n.Intent == model.IntentDisabled {
			continue
		}
		cell := n.ManagedLabels[cellKey]
		labels := make(map[string]string, len(n.Status.ReportedLabels)+len(n.ManagedLabels))
		maps.Copy(labels, n.Status.ReportedLabels)
		maps.Copy(labels, n.ManagedLabels)
		id := model.NodeIdentity{Tenant: n.Tenant, NodeID: n.ID, WorkloadID: n.WorkloadID}

		oldSnap, err := plancache.CompileHostConfigSnapshot(current, id, cell, labels, cfg.Namespace, 0, now)
		if err != nil {
			return HostConfigDryRunResult{}, err
		}
		newSnap, err := plancache.CompileHostConfigSnapshot(next, id, cell, labels, cfg.Namespace, 0, now)
		if err != nil {
			return HostConfigDryRunResult{}, err
		}
		if oldSnap.Revision != newSnap.Revision {
			res.AffectedNodes = append(res.AffectedNodes, HostConfigDryRunNode{
				NodeID:         n.ID,
				OldRevision:    oldSnap.Revision,
				NewRevision:    newSnap.Revision,
				MatchedConfigs: newSnap.MatchedConfigs,
			})
		}
	}
	return res, nil
}
