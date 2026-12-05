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

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// MeshSpec is a declarative, service-centric topology specification for one tenant.
// Calling Controller.Apply idempotently reconciles services, bind policies,
// authorization policies, and principal groups for the target tenant and prunes
// objects of those kinds omitted from the spec.
type MeshSpec struct {
	Tenant       string                 `json:"tenant,omitempty" yaml:"tenant,omitempty"`
	Groups       []model.PrincipalGroup `json:"groups,omitempty" yaml:"groups,omitempty"`
	TrustBundles []model.TrustBundle    `json:"trust_bundles,omitempty" yaml:"trust_bundles,omitempty"`
	Services     []ServiceSpec          `json:"services,omitempty" yaml:"services,omitempty"`
}

// ServiceSpec declares a service, its bind providers (compiled to model.BindPolicy),
// and its inbound allow rules (compiled to model.AuthorizationPolicy).
type ServiceSpec struct {
	Name            string                          `json:"name" yaml:"name"`
	Ports           []model.ServicePort             `json:"ports" yaml:"ports"`
	RequiresL7      bool                            `json:"requires_l7,omitempty" yaml:"requires_l7,omitempty"`
	ExportToTenants []string                        `json:"export_to_tenants,omitempty" yaml:"export_to_tenants,omitempty"`
	Providers       []string                        `json:"providers,omitempty" yaml:"providers,omitempty"`
	ProviderGroups  []string                        `json:"provider_groups,omitempty" yaml:"provider_groups,omitempty"`
	Allow           []AllowRule                     `json:"allow,omitempty" yaml:"allow,omitempty"`
	Traffic         *model.TrafficConfig            `json:"traffic,omitempty" yaml:"traffic,omitempty"`
	PortTraffic     map[string]*model.TrafficConfig `json:"port_traffic,omitempty" yaml:"port_traffic,omitempty"`
}

// AllowRule authorizes a workload SPIFFE ID or principal group to call a service.
type AllowRule struct {
	Name        string             `json:"name,omitempty" yaml:"name,omitempty"`
	From        string             `json:"from,omitempty" yaml:"from,omitempty"`
	Group       string             `json:"group,omitempty" yaml:"group,omitempty"`
	Port        string             `json:"port,omitempty" yaml:"port,omitempty"`
	Action      model.PolicyAction `json:"action,omitempty" yaml:"action,omitempty"`
	Method      string             `json:"method,omitempty" yaml:"method,omitempty"`
	Path        string             `json:"path,omitempty" yaml:"path,omitempty"`
	Methods     []string           `json:"methods,omitempty" yaml:"methods,omitempty"`
	PathPrefix  string             `json:"path_prefix,omitempty" yaml:"path_prefix,omitempty"`
	GRPCService string             `json:"grpc_service,omitempty" yaml:"grpc_service,omitempty"`
	GRPCMethod  string             `json:"grpc_method,omitempty" yaml:"grpc_method,omitempty"`
	GRPCMethods []string           `json:"grpc_methods,omitempty" yaml:"grpc_methods,omitempty"`
}

// Apply idempotently reconciles the tenant's topology and policy to match spec,
// validating every object before writing, computing a minimal diff, and
// committing all changes in a single atomic transaction.
func (c *Controller) Apply(ctx context.Context, spec MeshSpec) error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	tenant, desiredBytes, err := compileApplySpec(spec)
	if err != nil {
		return err
	}
	viewer, ok := c.storeViewer()
	if !ok {
		return store.ErrViewUnsupported
	}
	return c.applyAtomic(ctx, viewer, tenant, desiredBytes)
}

func compileApplySpec(spec MeshSpec) (string, map[store.ObjectKey][]byte, error) {
	tenant := spec.Tenant
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) {
		return "", nil, model.ErrInvalid
	}

	desiredGroups := make(map[string]model.PrincipalGroup, len(spec.Groups))
	for _, g := range spec.Groups {
		if g.Tenant == "" {
			g.Tenant = tenant
		}
		if g.Tenant != tenant {
			return "", nil, fmt.Errorf("controller: apply: group %q tenant mismatch: %w", g.Name, model.ErrInvalid)
		}
		if err := g.Validate(); err != nil {
			return "", nil, fmt.Errorf("controller: apply: invalid group %q: %w", g.Name, err)
		}
		if _, dup := desiredGroups[g.Name]; dup {
			return "", nil, fmt.Errorf("controller: apply: duplicate group %q: %w", g.Name, model.ErrInvalid)
		}
		desiredGroups[g.Name] = g
	}

	desiredTrustBundles := make(map[string]model.TrustBundle, len(spec.TrustBundles))
	for _, tb := range spec.TrustBundles {
		if tb.Tenant == "" {
			tb.Tenant = tenant
		}
		if tb.Tenant != tenant {
			return "", nil, fmt.Errorf("controller: apply: trust bundle %q tenant mismatch: %w", tb.TrustDomain, model.ErrInvalid)
		}
		if err := tb.Validate(); err != nil {
			return "", nil, fmt.Errorf("controller: apply: invalid trust bundle %q: %w", tb.TrustDomain, err)
		}
		tdName := tb.TrustDomain.String()
		if _, dup := desiredTrustBundles[tdName]; dup {
			return "", nil, fmt.Errorf("controller: apply: duplicate trust bundle %q: %w", tdName, model.ErrInvalid)
		}
		desiredTrustBundles[tdName] = tb
	}

	desiredServices := make(map[string]model.Service, len(spec.Services))
	desiredBindPolicies := make(map[string]model.BindPolicy)
	desiredAuthzPolicies := make(map[string]model.AuthorizationPolicy)
	desiredTrafficPolicies := make(map[string]model.TrafficPolicy)

	for _, svcSpec := range spec.Services {
		svc := model.Service{
			Tenant:          tenant,
			Name:            svcSpec.Name,
			Ports:           svcSpec.Ports,
			RequiresL7:      svcSpec.RequiresL7,
			ExportToTenants: svcSpec.ExportToTenants,
		}
		if err := svc.Validate(); err != nil {
			return "", nil, fmt.Errorf("controller: apply: invalid service %q: %w", svcSpec.Name, err)
		}
		if _, dup := desiredServices[svc.Name]; dup {
			return "", nil, fmt.Errorf("controller: apply: duplicate service %q: %w", svc.Name, model.ErrInvalid)
		}
		desiredServices[svc.Name] = svc

		addBindPolicy := func(principal model.Principal) error {
			bindPolicyName := deterministicName(svc.Name, "bind", principal.String())
			bindPolicy := model.BindPolicy{
				Tenant:    tenant,
				Name:      bindPolicyName,
				Service:   svc.Name,
				Principal: principal,
			}
			if err := bindPolicy.Validate(); err != nil {
				return fmt.Errorf("controller: apply: service %q bind policy %q: %w", svc.Name, bindPolicyName, err)
			}
			desiredBindPolicies[bindPolicyName] = bindPolicy
			return nil
		}

		for i, provider := range svcSpec.Providers {
			principal, err := parseProvider(provider)
			if err != nil {
				return "", nil, fmt.Errorf("controller: apply: service %q provider[%d]: %w", svc.Name, i, err)
			}
			if err := addBindPolicy(principal); err != nil {
				return "", nil, err
			}
		}
		for i, group := range svcSpec.ProviderGroups {
			principal, err := parsePrincipal("", group)
			if err != nil {
				return "", nil, fmt.Errorf("controller: apply: service %q provider_groups[%d]: %w", svc.Name, i, err)
			}
			if err := addBindPolicy(principal); err != nil {
				return "", nil, err
			}
		}

		for i, rule := range svcSpec.Allow {
			principal, err := parsePrincipal(rule.From, rule.Group)
			if err != nil {
				return "", nil, fmt.Errorf("controller: apply: service %q allow[%d]: %w", svc.Name, i, err)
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
			var grpcMatch *model.GRPCMatch
			if rule.GRPCService != "" || rule.GRPCMethod != "" || len(rule.GRPCMethods) > 0 {
				grpcMatch = &model.GRPCMatch{
					Service: rule.GRPCService,
					Method:  rule.GRPCMethod,
					Methods: rule.GRPCMethods,
				}
			}
			authzName := rule.Name
			if authzName == "" {
				methods := append([]string(nil), rule.Methods...)
				slices.Sort(methods)
				grpcMethods := append([]string(nil), rule.GRPCMethods...)
				slices.Sort(grpcMethods)
				authzName = deterministicName(
					svc.Name,
					"allow",
					principal.String(),
					rule.Port,
					string(rule.Action),
					rule.Method,
					rule.Path,
					rule.PathPrefix,
					strings.Join(methods, ","),
					rule.GRPCService,
					rule.GRPCMethod,
					strings.Join(grpcMethods, ","),
				)
			}
			authzPolicy := model.AuthorizationPolicy{
				Tenant:  tenant,
				Name:    authzName,
				Service: svc.Name,
				Port:    rule.Port,
				Source:  principal,
				Action:  rule.Action,
				L7:      l7,
				GRPC:    grpcMatch,
			}
			if err := authzPolicy.Validate(); err != nil {
				return "", nil, fmt.Errorf("controller: apply: service %q allow %q: %w", svc.Name, authzName, err)
			}
			if _, dup := desiredAuthzPolicies[authzName]; dup {
				return "", nil, fmt.Errorf("controller: apply: duplicate allow rule %q: %w", authzName, model.ErrInvalid)
			}
			desiredAuthzPolicies[authzName] = authzPolicy
		}

		if svcSpec.Traffic != nil {
			tpName := deterministicName(svc.Name, "traffic")
			tp := model.TrafficPolicy{
				Tenant:        tenant,
				Name:          tpName,
				Service:       svc.Name,
				TrafficConfig: *svcSpec.Traffic.Clone(),
			}
			if err := tp.Validate(); err != nil {
				return "", nil, fmt.Errorf("controller: apply: service %q traffic policy: %w", svc.Name, err)
			}
			desiredTrafficPolicies[tpName] = tp
		}
		for portName, cfg := range svcSpec.PortTraffic {
			if cfg == nil {
				return "", nil, fmt.Errorf("controller: apply: service %q port_traffic %q: %w", svc.Name, portName, model.ErrInvalid)
			}
			if _, ok := svc.Port(portName); !ok {
				return "", nil, fmt.Errorf("controller: apply: service %q port_traffic references unknown port %q: %w", svc.Name, portName, model.ErrInvalid)
			}
			tpName := deterministicName(svc.Name, "traffic", portName)
			tp := model.TrafficPolicy{
				Tenant:        tenant,
				Name:          tpName,
				Service:       svc.Name,
				Port:          portName,
				TrafficConfig: *cfg.Clone(),
			}
			if err := tp.Validate(); err != nil {
				return "", nil, fmt.Errorf("controller: apply: service %q port_traffic %q: %w", svc.Name, portName, err)
			}
			desiredTrafficPolicies[tpName] = tp
		}
	}

	if err := validateReferences(desiredGroups, desiredServices, desiredBindPolicies, desiredAuthzPolicies); err != nil {
		return "", nil, err
	}

	desiredBytes, err := marshalDesiredObjects(tenant, desiredGroups, desiredTrustBundles, desiredServices, desiredBindPolicies, desiredAuthzPolicies, desiredTrafficPolicies)
	if err != nil {
		return "", nil, err
	}
	return tenant, desiredBytes, nil
}

func validateReferences(
	groups map[string]model.PrincipalGroup,
	services map[string]model.Service,
	bindPolicies map[string]model.BindPolicy,
	authzPolicies map[string]model.AuthorizationPolicy,
) error {
	groupOK := func(p model.Principal) bool {
		if p.Group == "" {
			return true
		}
		_, ok := groups[p.Group]
		return ok
	}
	for name, bp := range bindPolicies {
		if !groupOK(bp.Principal) {
			return fmt.Errorf("controller: apply: bind policy %q references undeclared group %q: %w", name, bp.Principal.Group, model.ErrInvalid)
		}
	}
	for name, ap := range authzPolicies {
		if !groupOK(ap.Source) {
			return fmt.Errorf("controller: apply: allow %q references undeclared group %q: %w", name, ap.Source.Group, model.ErrInvalid)
		}
		if ap.Port != "" {
			if _, ok := services[ap.Service].Port(ap.Port); !ok {
				return fmt.Errorf("controller: apply: allow %q references unknown port %q of service %q: %w", name, ap.Port, ap.Service, model.ErrInvalid)
			}
		}
	}
	return nil
}

func marshalDesiredObjects(
	tenant string,
	groups map[string]model.PrincipalGroup,
	trustBundles map[string]model.TrustBundle,
	services map[string]model.Service,
	bindPolicies map[string]model.BindPolicy,
	authzPolicies map[string]model.AuthorizationPolicy,
	trafficPolicies map[string]model.TrafficPolicy,
) (map[store.ObjectKey][]byte, error) {
	out := make(map[store.ObjectKey][]byte, len(groups)+len(trustBundles)+len(services)+len(bindPolicies)+len(authzPolicies)+len(trafficPolicies))
	for name, g := range groups {
		data, err := json.Marshal(storedSpec[model.PrincipalGroup]{Spec: g})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.PrincipalGroupKind, Name: name}] = data
	}
	for name, tb := range trustBundles {
		data, err := json.Marshal(storedSpec[model.TrustBundle]{Spec: tb})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.TrustBundleKind, Name: name}] = data
	}
	for name, svc := range services {
		data, err := json.Marshal(storedSpec[model.Service]{Spec: svc})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.ServiceKind, Name: name}] = data
	}
	for name, bp := range bindPolicies {
		data, err := json.Marshal(storedSpec[model.BindPolicy]{Spec: bp})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.BindPolicyKind, Name: name}] = data
	}
	for name, ap := range authzPolicies {
		data, err := json.Marshal(storedSpec[model.AuthorizationPolicy]{Spec: ap})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.AuthorizationPolicyKind, Name: name}] = data
	}
	for name, tp := range trafficPolicies {
		data, err := json.Marshal(storedSpec[model.TrafficPolicy]{Spec: tp})
		if err != nil {
			return nil, err
		}
		out[store.ObjectKey{Tenant: tenant, Kind: model.TrafficPolicyKind, Name: name}] = data
	}
	return out, nil
}

func (c *Controller) applyAtomic(ctx context.Context, viewer store.Viewer, tenant string, desired map[store.ObjectKey][]byte) error {
	ranges := compiler.Ranges(tenant)
	managedKinds := []string{
		model.PrincipalGroupKind,
		model.TrustBundleKind,
		model.ServiceKind,
		model.BindPolicyKind,
		model.AuthorizationPolicyKind,
		model.TrafficPolicyKind,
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
				var rec endpoint.Record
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

		err = c.commitChanges(ctx, changes)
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
