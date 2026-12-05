package controller

import (
	"context"
	"errors"
	"maps"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/discovery"
	"github.com/fastabc/fastmesh/internal/controller/plancache"
	"github.com/fastabc/fastmesh/internal/plansign"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (c *Controller) authorize(ctx context.Context, id, tenant string) (discovery.Session, error) {
	if err := c.requireLeader(); err != nil {
		return discovery.Session{}, err
	}
	return c.authorizeSession(ctx, id, tenant, false)
}

func (c *Controller) authorizeDiscovery(ctx context.Context, id, tenant string) (discovery.Session, error) {
	return c.authorizeSession(ctx, id, tenant, !c.Active())
}

func (c *Controller) authorizeSession(ctx context.Context, id, tenant string, readOnly bool) (discovery.Session, error) {
	if c.cfg.discovery.Authorize != nil {
		return c.cfg.discovery.Authorize(ctx, id, tenant)
	}
	var n model.Node
	var err error
	if readOnly {
		n, err = c.sessionauth.AuthorizeReadSession(ctx, id, tenant)
	} else {
		n, err = c.sessionauth.AuthorizeSession(ctx, id, tenant)
	}
	if err != nil {
		return discovery.Session{}, err
	}
	observed := n.Status
	capabilities := observed.ReportedCapabilities
	cell := n.ManagedLabels[c.enrollmentCellLabel()]
	var labels map[string]string
	if len(observed.ReportedLabels) > 0 || len(n.ManagedLabels) > 0 {
		labels = make(map[string]string, len(observed.ReportedLabels)+len(n.ManagedLabels))
		maps.Copy(labels, observed.ReportedLabels)
		// Authoritative control-plane ManagedLabels take precedence over self-reported labels.
		maps.Copy(labels, n.ManagedLabels)
	}
	return discovery.Session{
		Identity: model.NodeIdentity{Tenant: n.Tenant, NodeID: n.ID, WorkloadID: n.WorkloadID},
		Cell:     cell,
		Labels:   labels,
		Node:     &discoveryv1.Node{Id: n.ID, WorkloadId: n.WorkloadID.String(), Capabilities: capabilities, Intent: n.Intent, Generation: n.Generation, ObservedIntent: observed.ObservedIntent, ObservedGeneration: observed.ObservedGeneration},
	}, nil
}

func (c *Controller) build(ctx context.Context, r discovery.BuildRequest) (discovery.Artifact, error) {
	if r.TypeURL == model.QuotaTypeURL {
		inputRev, rev, resource, signFn, err := c.quotas.BuildSnapshot(ctx, r.Session.Identity.Tenant, c.cfg.Identity)
		if err != nil {
			return discovery.Artifact{}, err
		}
		return discovery.Artifact{
			InputRevision: inputRev,
			Revision:      rev,
			Resources:     []*discoveryv1.Resource{resource},
			Sign:          signFn,
		}, nil
	}
	if ns, ok := model.ParseHostConfigTypeURL(r.TypeURL); ok {
		inputRev, rev, resource, signFn, err := c.hostconfigs.Build(ctx, r.Session.Identity, r.Session.Cell, r.Session.Labels, ns, c.cfg.Identity)
		if errors.Is(err, model.ErrHostConfigTooLarge) {
			return discovery.Artifact{}, status.Error(codes.ResourceExhausted, err.Error())
		}
		if err != nil {
			return discovery.Artifact{}, err
		}
		return discovery.Artifact{
			InputRevision: inputRev,
			Revision:      rev,
			Resources:     []*discoveryv1.Resource{resource},
			Sign:          signFn,
		}, nil
	}
	if r.TypeURL != model.PlanTypeURL {
		if c.cfg.discovery.Builder == nil {
			return discovery.Artifact{}, status.Errorf(codes.Unimplemented, "unsupported discovery type %q", r.TypeURL)
		}
		return c.cfg.discovery.Builder.Build(ctx, r)
	}
	captured, err := c.index.TenantView(ctx, r.Session.Identity.Tenant)
	if err != nil {
		return discovery.Artifact{}, err
	}
	var recorder func(time.Duration, error)
	if c.compileObserver != nil {
		recorder = c.compileObserver.RecordPlanCompile
	}
	now := time.Now().Truncate(time.Second)
	crossExports, exportEpoch := c.index.CrossTenantExportsFor(r.Session.Identity.Tenant)
	resource, p, sigCache, err := c.plans.ResourceWithOptions(ctx, captured, r.Session.Identity, r.TypeURL, now, c.cfg.PlanValidity, plancache.ResourceOptions{
		Cell:         r.Session.Cell,
		CrossExports: crossExports,
		ExportEpoch:  exportEpoch,
	}, recorder)
	if errors.Is(err, plancache.ErrCapacity) || errors.Is(err, model.ErrPlanTooLarge) {
		return discovery.Artifact{}, status.Error(codes.ResourceExhausted, err.Error())
	}
	if err != nil {
		return discovery.Artifact{}, err
	}
	return discovery.Artifact{InputRevision: p.InputRevision, Revision: p.TopologyHash, Resources: []*discoveryv1.Resource{resource}, Sign: func(ctx context.Context) (*discoveryv1.SnapshotSignature, error) {
		if sigCache != nil {
			if cached := sigCache.Load(); cached != nil {
				return cached, nil
			}
		}
		payload, err := plansign.PlanBodySigningPayload(r.TypeURL, resource.Resource.Value)
		if err != nil {
			return nil, err
		}
		started := time.Now()
		sig, err := plansign.SignPayload(ctx, c.cfg.Identity, payload, nil)
		if c.signatureObserver != nil {
			c.signatureObserver.RecordPlanSignature(time.Since(started), err)
		}
		if err != nil {
			return nil, err
		}
		protoSig := &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}
		if sigCache != nil {
			sigCache.Store(protoSig)
		}
		return protoSig, nil
	}}, nil
}

func (c *Controller) watch(ctx context.Context, session discovery.Session, typeURL string) (<-chan struct{}, error) {
	if typeURL == model.QuotaTypeURL {
		return c.quotas.Subscribe(ctx, session.Identity.Tenant)
	}
	if ns, ok := model.ParseHostConfigTypeURL(typeURL); ok {
		return c.hostconfigs.Subscribe(ctx, session.Identity.Tenant, ns)
	}
	if typeURL != model.PlanTypeURL {
		if c.cfg.discovery.Watch == nil {
			return nil, status.Errorf(codes.Unimplemented, "unsupported discovery type %q", typeURL)
		}
		return c.cfg.discovery.Watch(ctx, session, typeURL)
	}
	return c.index.Subscribe(ctx, session.Identity.Tenant)
}
