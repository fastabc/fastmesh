package controller

import (
	"context"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// ExplainRequest asks the control plane why a source workload can or cannot
// reach a target service/port (and optional HTTP/gRPC method+path).
type ExplainRequest struct {
	Tenant      string
	Source      spiffeid.ID
	Service     string
	Port        string
	Method      string
	Path        string
	GRPCService string
	GRPCMethod  string
}

// AccessExplanation reports a structured control-plane diagnosis without
// leaking mesh topology to untrusted data-plane clients.
type AccessExplanation struct {
	Allowed          bool
	Audited          bool
	DeniedByPolicy   bool
	Reason           string
	ServiceExists    bool
	PortExists       bool
	HasAccessRule    bool
	L7Matched        bool
	BindOwners       []spiffeid.ID
	HealthyEndpoints int
	TotalEndpoints   int
}

// ExplainAccess inspects a single atomic revision of the tenant's topology,
// policies, and active endpoints to report whether req is authorized and
// routable, or the first missing prerequisite.
func (c *Controller) ExplainAccess(ctx context.Context, req ExplainRequest) (AccessExplanation, error) {
	tenant := req.Tenant
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	if !model.ExactName(tenant) || !model.ExactName(req.Service) || req.Source.IsZero() {
		return AccessExplanation{}, model.ErrInvalid
	}
	viewer, ok := c.storeViewer()
	if !ok {
		return AccessExplanation{}, store.ErrViewUnsupported
	}
	view, err := viewer.View(ctx, compiler.Ranges(tenant))
	if err != nil {
		return AccessExplanation{}, err
	}
	cat, err := compiler.Decode(view, tenant)
	if err != nil {
		return AccessExplanation{}, err
	}
	res := cat.Explain(compiler.ExplainQuery{
		Tenant:      tenant,
		Source:      req.Source,
		Service:     req.Service,
		Port:        req.Port,
		Method:      req.Method,
		Path:        req.Path,
		GRPCService: req.GRPCService,
		GRPCMethod:  req.GRPCMethod,
		Now:         time.Now().UTC(),
	})
	return AccessExplanation{
		Allowed:          res.Allowed,
		Audited:          res.Audited,
		DeniedByPolicy:   res.DeniedByPolicy,
		Reason:           res.Reason,
		ServiceExists:    res.ServiceExists,
		PortExists:       res.PortExists,
		HasAccessRule:    res.HasAccessRule,
		L7Matched:        res.L7Matched,
		BindOwners:       res.BindOwners,
		HealthyEndpoints: res.HealthyEndpoints,
		TotalEndpoints:   res.TotalEndpoints,
	}, nil
}

func (c *Controller) storeViewer() (store.Viewer, bool) {
	if c.viewer != nil {
		return c.viewer, true
	}
	if c.cfg.Objects != nil {
		if v, ok := c.cfg.Objects.(store.Viewer); ok {
			return v, true
		}
	}
	v, ok := c.objects.(store.Viewer)
	return v, ok
}
