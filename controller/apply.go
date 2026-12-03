package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// MeshSpec is a declarative, service-centric topology specification for one tenant.
// Calling Controller.Apply idempotently reconciles services, bind grants,
// service access rules, and workload groups for the target tenant and prunes
// objects of those kinds omitted from the spec.
type MeshSpec struct {
	Tenant   string                `json:"tenant,omitempty" yaml:"tenant,omitempty"`
	Groups   []model.WorkloadGroup `json:"groups,omitempty" yaml:"groups,omitempty"`
	Services []ServiceSpec         `json:"services,omitempty" yaml:"services,omitempty"`
}

// ServiceSpec declares a service, its bind providers, and its inbound allow rules.
type ServiceSpec struct {
	Name           string              `json:"name" yaml:"name"`
	Ports          []model.ServicePort `json:"ports" yaml:"ports"`
	RequiresL7     bool                `json:"requires_l7,omitempty" yaml:"requires_l7,omitempty"`
	Providers      []string            `json:"providers,omitempty" yaml:"providers,omitempty"`
	ProviderGroups []string            `json:"provider_groups,omitempty" yaml:"provider_groups,omitempty"`
	Allow          []AllowRule         `json:"allow,omitempty" yaml:"allow,omitempty"`
}

// AllowRule grants a workload SPIFFE ID or workload group access to a service.
type AllowRule struct {
	Name       string   `json:"name,omitempty" yaml:"name,omitempty"`
	From       string   `json:"from,omitempty" yaml:"from,omitempty"`
	Group      string   `json:"group,omitempty" yaml:"group,omitempty"`
	Port       string   `json:"port,omitempty" yaml:"port,omitempty"`
	Method     string   `json:"method,omitempty" yaml:"method,omitempty"`
	Path       string   `json:"path,omitempty" yaml:"path,omitempty"`
	Methods    []string `json:"methods,omitempty" yaml:"methods,omitempty"`
	PathPrefix string   `json:"path_prefix,omitempty" yaml:"path_prefix,omitempty"`
}

// Apply idempotently reconciles the tenant's catalog to match spec, validating
// every object before writing, computing a minimal diff, and committing all
// changes in a single atomic transaction when supported by the backing store.
func (c *Controller) Apply(ctx context.Context, spec MeshSpec) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	tenant := spec.Tenant
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return model.ErrInvalid
	}

	desiredGroups := make(map[string]model.WorkloadGroup, len(spec.Groups))
	for _, g := range spec.Groups {
		if g.Tenant == "" {
			g.Tenant = tenant
		}
		if g.Tenant != tenant {
			return fmt.Errorf("apply: group %q tenant mismatch: %w", g.Name, model.ErrInvalid)
		}
		if err := g.Validate(); err != nil {
			return fmt.Errorf("apply: invalid group %q: %w", g.Name, err)
		}
		if _, dup := desiredGroups[g.Name]; dup {
			return fmt.Errorf("apply: duplicate group %q: %w", g.Name, model.ErrInvalid)
		}
		desiredGroups[g.Name] = g
	}

	desiredServices := make(map[string]model.Service, len(spec.Services))
	desiredGrants := make(map[string]model.BindGrant)
	desiredAccess := make(map[string]model.ServiceAccess)

	for _, svcSpec := range spec.Services {
		svc := model.Service{
			Tenant:     tenant,
			Name:       svcSpec.Name,
			Ports:      svcSpec.Ports,
			RequiresL7: svcSpec.RequiresL7,
		}
		if err := svc.Validate(); err != nil {
			return fmt.Errorf("apply: invalid service %q: %w", svcSpec.Name, err)
		}
		if _, dup := desiredServices[svc.Name]; dup {
			return fmt.Errorf("apply: duplicate service %q: %w", svc.Name, model.ErrInvalid)
		}
		desiredServices[svc.Name] = svc

		addGrant := func(principal model.Principal) error {
			grantName := deterministicName(svc.Name, "grant", principal.String())
			grant := model.BindGrant{
				Tenant:   tenant,
				Name:     grantName,
				Service:  svc.Name,
				Workload: principal,
			}
			if err := grant.Validate(); err != nil {
				return fmt.Errorf("apply: service %q grant %q: %w", svc.Name, grantName, err)
			}
			desiredGrants[grantName] = grant
			return nil
		}

		for i, provider := range svcSpec.Providers {
			principal, err := parseProvider(provider)
			if err != nil {
				return fmt.Errorf("apply: service %q provider[%d]: %w", svc.Name, i, err)
			}
			if err := addGrant(principal); err != nil {
				return err
			}
		}
		for i, group := range svcSpec.ProviderGroups {
			principal, err := parsePrincipal("", group)
			if err != nil {
				return fmt.Errorf("apply: service %q provider_groups[%d]: %w", svc.Name, i, err)
			}
			if err := addGrant(principal); err != nil {
				return err
			}
		}

		for i, rule := range svcSpec.Allow {
			principal, err := parsePrincipal(rule.From, rule.Group)
			if err != nil {
				return fmt.Errorf("apply: service %q allow[%d]: %w", svc.Name, i, err)
			}
			var l7 *model.HTTPMatch
			if rule.Method != "" || rule.Path != "" || len(rule.Methods) > 0 || rule.PathPrefix != "" {
				l7 = &model.HTTPMatch{
					Method:     rule.Method,
					Path:       rule.Path,
					Methods:    rule.Methods,
					PathPrefix: rule.PathPrefix,
				}
			}
			accessName := rule.Name
			if accessName == "" {
				methods := append([]string(nil), rule.Methods...)
				slices.Sort(methods)
				accessName = deterministicName(
					svc.Name,
					"allow",
					principal.String(),
					rule.Port,
					rule.Method,
					rule.Path,
					rule.PathPrefix,
					strings.Join(methods, ","),
				)
			}
			acc := model.ServiceAccess{
				Tenant:  tenant,
				Name:    accessName,
				Service: svc.Name,
				Port:    rule.Port,
				Source:  principal,
				L7:      l7,
			}
			if err := acc.Validate(); err != nil {
				return fmt.Errorf("apply: service %q allow %q: %w", svc.Name, accessName, err)
			}
			if _, dup := desiredAccess[accessName]; dup {
				return fmt.Errorf("apply: duplicate allow rule %q: %w", accessName, model.ErrInvalid)
			}
			desiredAccess[accessName] = acc
		}
	}

	desiredBytes, err := marshalDesiredCatalog(tenant, desiredGroups, desiredServices, desiredGrants, desiredAccess)
	if err != nil {
		return err
	}

	if viewer, ok := c.storeViewer(); ok {
		err = c.applyAtomic(ctx, viewer, tenant, desiredBytes)
		if err == nil || !errors.Is(err, store.ErrTransactionUnsupported) {
			return err
		}
	}

	return c.applySequential(ctx, tenant, desiredGroups, desiredServices, desiredGrants, desiredAccess)
}

func marshalDesiredCatalog(
	tenant string,
	groups map[string]model.WorkloadGroup,
	services map[string]model.Service,
	grants map[string]model.BindGrant,
	access map[string]model.ServiceAccess,
) (map[store.ObjectKey][]byte, error) {
	out := make(map[store.ObjectKey][]byte, len(groups)+len(services)+len(grants)+len(access))
	for name, g := range groups {
		data, err := json.Marshal(storedSpec[model.WorkloadGroup]{Spec: g})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.WorkloadGroupKind, Name: name}] = data
	}
	for name, svc := range services {
		data, err := json.Marshal(storedSpec[model.Service]{Spec: svc})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.ServiceKind, Name: name}] = data
	}
	for name, grant := range grants {
		data, err := json.Marshal(storedSpec[model.BindGrant]{Spec: grant})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.BindGrantKind, Name: name}] = data
	}
	for name, acc := range access {
		data, err := json.Marshal(storedSpec[model.ServiceAccess]{Spec: acc})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.ServiceAccessKind, Name: name}] = data
	}
	return out, nil
}

func (c *Controller) applyAtomic(ctx context.Context, viewer store.Viewer, tenant string, desired map[store.ObjectKey][]byte) error {
	ranges := catalog.Ranges(tenant)
	managedKinds := []string{
		model.WorkloadGroupKind,
		model.ServiceKind,
		model.BindGrantKind,
		model.ServiceAccessKind,
	}
	for range 8 {
		view, err := viewer.View(ctx, ranges)
		if err != nil {
			return err
		}
		existing := make(map[store.ObjectKey]store.Object)
		for _, kind := range managedKinds {
			for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: kind}] {
				existing[obj.Key] = obj
			}
		}

		var changes []store.ObjectChange
		for key, data := range desired {
			if cur, exists := existing[key]; exists {
				if bytes.Equal(cur.Data, data) {
					continue
				}
				changes = append(changes, store.ObjectChange{
					Object: store.Object{
						Key:             key,
						ResourceVersion: cur.ResourceVersion,
						Data:            data,
					},
				})
			} else {
				changes = append(changes, store.ObjectChange{
					Object: store.Object{
						Key:             key,
						ResourceVersion: 0,
						Data:            data,
					},
				})
			}
		}

		deletedServices := make(map[string]struct{})
		for key, cur := range existing {
			if _, keep := desired[key]; keep {
				continue
			}
			changes = append(changes, store.ObjectChange{
				Object: cur,
				Delete: true,
			})
			if key.Kind == model.ServiceKind {
				deletedServices[key.Name] = struct{}{}
			}
		}

		if len(deletedServices) > 0 {
			for _, obj := range view.Objects[store.Range{Tenant: tenant, Kind: model.EndpointKind}] {
				var rec catalog.EndpointRecord
				if json.Unmarshal(obj.Data, &rec) == nil {
					if _, removed := deletedServices[rec.Endpoint.Service]; removed {
						changes = append(changes, store.ObjectChange{
							Object: obj,
							Delete: true,
						})
					}
				}
			}
		}

		if len(changes) == 0 {
			return nil
		}

		err = store.ApplyObjects(ctx, c.objects, changes)
		if err == nil {
			return nil
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
		if _, fenced := store.LeaderHint(err); fenced {
			return err
		}
	}
	return store.ErrConflict
}

func (c *Controller) applySequential(
	ctx context.Context,
	tenant string,
	desiredGroups map[string]model.WorkloadGroup,
	desiredServices map[string]model.Service,
	desiredGrants map[string]model.BindGrant,
	desiredAccess map[string]model.ServiceAccess,
) error {
	// Write all validated objects first so active traffic is never disrupted
	// before new replacements are in place.
	for _, g := range desiredGroups {
		if err := c.PutWorkloadGroup(ctx, g); err != nil {
			return err
		}
	}
	for _, svc := range desiredServices {
		if err := c.PutService(ctx, svc); err != nil {
			return err
		}
	}
	for _, grant := range desiredGrants {
		if err := c.PutBindGrant(ctx, grant); err != nil {
			return err
		}
	}
	for _, acc := range desiredAccess {
		if err := c.PutServiceAccess(ctx, acc); err != nil {
			return err
		}
	}

	// Prune stale objects of managed kinds in this tenant.
	if err := c.pruneKind(ctx, tenant, model.ServiceAccessKind, func(name string) bool { _, ok := desiredAccess[name]; return ok }, c.DeleteServiceAccess); err != nil {
		return err
	}
	if err := c.pruneKind(ctx, tenant, model.BindGrantKind, func(name string) bool { _, ok := desiredGrants[name]; return ok }, c.DeleteBindGrant); err != nil {
		return err
	}
	if err := c.pruneKind(ctx, tenant, model.ServiceKind, func(name string) bool { _, ok := desiredServices[name]; return ok }, c.DeleteService); err != nil {
		return err
	}
	if err := c.pruneKind(ctx, tenant, model.WorkloadGroupKind, func(name string) bool { _, ok := desiredGroups[name]; return ok }, c.DeleteWorkloadGroup); err != nil {
		return err
	}
	return nil
}

func (c *Controller) pruneKind(ctx context.Context, tenant, kind string, keep func(string) bool, del func(context.Context, string, string) error) error {
	objs, err := c.objects.ListObjects(ctx, tenant, kind)
	if err != nil {
		return err
	}
	for _, obj := range objs {
		if obj.Key.Tenant != tenant || obj.Key.Kind != kind || keep(obj.Key.Name) {
			continue
		}
		if err := del(ctx, tenant, obj.Key.Name); err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	return nil
}

func deterministicName(service, kind string, parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	sum := h.Sum(nil)
	return fmt.Sprintf("%s-%s-%x", service, kind, sum[:8])
}

func parseProvider(raw string) (model.Principal, error) {
	if group, ok := strings.CutPrefix(raw, "group:"); ok {
		if !model.ExactName(group) {
			return model.Principal{}, model.ErrInvalid
		}
		return model.Principal{Group: group}, nil
	}
	return parsePrincipal(raw, "")
}

func parsePrincipal(idStr, group string) (model.Principal, error) {
	if idStr != "" && group != "" {
		return model.Principal{}, model.ErrInvalid
	}
	if group != "" {
		return model.Principal{Group: group}, nil
	}
	if idStr == "" {
		return model.Principal{}, model.ErrInvalid
	}
	id, err := spiffeid.FromString(idStr)
	if err != nil {
		return model.Principal{}, fmt.Errorf("%w: %v", model.ErrInvalid, err)
	}
	return model.Principal{ID: id}, nil
}
