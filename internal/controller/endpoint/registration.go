package endpoint

import (
	"context"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/model"
)

type Registration struct {
	Service, Port, InstanceID string
	Generation                uint64
	Address                   netip.AddrPort
	RelayAddrs                []string
	RelaySlot                 string
	Ready                     bool
	Serving, Terminating      bool
	Cell                      string
	Labels                    map[string]string
}

func (m *Manager) Register(ctx context.Context, session model.NodeIdentity, req Registration) (model.Endpoint, error) {
	req.Serving = req.Serving || req.Ready
	req.Ready = req.Serving && !req.Terminating
	if !model.ExactName(req.InstanceID) || req.Generation == 0 {
		return model.Endpoint{}, model.ErrInvalid
	}
	hasDirect := req.Address.IsValid()
	if hasDirect {
		if req.Address.Addr().IsUnspecified() || req.Address.Addr().IsMulticast() || req.Address.Port() == 0 {
			return model.Endpoint{}, model.ErrInvalid
		}
	}
	hasRelay := len(req.RelayAddrs) > 0 || req.RelaySlot != ""
	if hasRelay {
		if len(req.RelayAddrs) == 0 || !model.ValidRelaySlot(req.RelaySlot) {
			return model.Endpoint{}, model.ErrInvalid
		}
		for _, addr := range req.RelayAddrs {
			if strings.TrimSpace(addr) == "" {
				return model.Endpoint{}, model.ErrInvalid
			}
		}
	}
	if !hasDirect && !hasRelay {
		return model.Endpoint{}, model.ErrInvalid
	}
	for k, v := range req.Labels {
		if k == "" || strings.ContainsAny(k, " \t\r\n") || strings.ContainsAny(v, "\t\r\n") {
			return model.Endpoint{}, model.ErrInvalid
		}
	}
	labels := maps.Clone(req.Labels)
	relayAddrs := slices.Clone(req.RelayAddrs)
	return m.updateEndpoint(ctx, session, req.Service, req.InstanceID, func(record *Record, service model.Service, now time.Time) error {
		if _, ok := service.Port(req.Port); !ok {
			return model.ErrInvalid
		}
		old := record.Endpoint
		if req.Generation < old.Generation {
			return ErrGeneration
		}
		if req.Generation == old.Generation {
			if !record.RemovedAt.IsZero() || !now.Before(old.LeaseExpiresAt) || old.Address != req.Address || !slices.Equal(old.RelayAddrs, relayAddrs) || old.RelaySlot != req.RelaySlot || old.Port != req.Port || old.Ready != req.Ready || (old.Serving || old.Ready) != req.Serving || old.Terminating != req.Terminating || old.Cell != req.Cell || !maps.Equal(old.Labels, labels) {
				return ErrGeneration
			}
			return nil
		}
		*record = Record{NodeID: session.NodeID, Endpoint: model.Endpoint{
			Tenant:         session.Tenant,
			Service:        req.Service,
			Port:           req.Port,
			InstanceID:     req.InstanceID,
			Owner:          session.WorkloadID,
			Address:        req.Address,
			RelayAddrs:     slices.Clone(relayAddrs),
			RelaySlot:      req.RelaySlot,
			Ready:          req.Ready,
			Serving:        req.Serving,
			Terminating:    req.Terminating,
			Generation:     req.Generation,
			LeaseExpiresAt: now.Add(m.ttl()),
			Cell:           req.Cell,
			Labels:         maps.Clone(labels),
		}}
		return nil
	})
}

func (m *Manager) Renew(ctx context.Context, session model.NodeIdentity, service, instance string, generation uint64) (model.Endpoint, error) {
	return m.updateEndpoint(ctx, session, service, instance, func(record *Record, spec model.Service, now time.Time) error {
		if !record.RemovedAt.IsZero() || record.Endpoint.Generation != generation || !now.Before(record.Endpoint.LeaseExpiresAt) {
			return ErrGeneration
		}
		if _, exists := spec.Port(record.Endpoint.Port); !exists {
			return model.ErrInvalid
		}
		record.Endpoint.LeaseExpiresAt = now.Add(m.ttl())
		return nil
	})
}

func (m *Manager) Deregister(ctx context.Context, session model.NodeIdentity, service, instance string, generation uint64) error {
	_, err := m.updateEndpoint(ctx, session, service, instance, func(record *Record, _ model.Service, now time.Time) error {
		if !record.RemovedAt.IsZero() || record.Endpoint.Generation != generation || generation == 0 {
			return ErrGeneration
		}
		*record = m.tombstone(record.NodeID, record.Endpoint, now)
		return nil
	})
	return err
}

func (m *Manager) SetServing(ctx context.Context, session model.NodeIdentity, service, instance string, generation uint64, serving bool) (model.Endpoint, error) {
	return m.updateEndpoint(ctx, session, service, instance, func(r *Record, _ model.Service, now time.Time) error {
		if !r.RemovedAt.IsZero() || r.Endpoint.Generation != generation || !now.Before(r.Endpoint.LeaseExpiresAt) || r.Endpoint.Terminating {
			return ErrGeneration
		}
		r.Endpoint.Serving, r.Endpoint.Ready = serving, serving
		return nil
	})
}
