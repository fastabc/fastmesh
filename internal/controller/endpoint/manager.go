package endpoint

import (
	"context"
	"encoding/json"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
)

type codedError struct {
	msg  string
	code codes.Code
}

func (e codedError) Error() string        { return e.msg }
func (e codedError) GRPCCode() codes.Code { return e.code }

var (
	ErrDenied     error = codedError{msg: "endpoint: bind denied", code: codes.PermissionDenied}
	ErrGeneration error = codedError{msg: "endpoint: stale instance generation", code: codes.FailedPrecondition}
)

// Manager writes must use the controller's fenced ObjectStore.
// Each instance has its own CAS boundary, independent of Service status.
type Manager struct {
	Objects     store.ObjectStore
	TTL         time.Duration
	RPCDeadline time.Duration
	Now         func() time.Time
	// CanBind checks bind authorization against the controller's materialized
	// TenantView BindOwners index. If nil, Manager fails closed.
	CanBind func(context.Context, string, string, spiffeid.ID) (bool, error)
	// ServiceSpec resolves a service from the controller's materialized index.
	// Store reads remain the authority for creation races.
	ServiceSpec func(ctx context.Context, tenant, name string) (model.Service, bool, error)
}

func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now().UTC()
	}
	return time.Now().UTC()
}

func (m *Manager) ttl() time.Duration {
	if m.TTL > 0 {
		return m.TTL
	}
	return 30 * time.Second
}

func (m *Manager) rpcDeadline() time.Duration {
	if m.RPCDeadline > 0 {
		return m.RPCDeadline
	}
	return 5 * time.Second
}

func (m *Manager) resolveService(ctx context.Context, tenant, name string) (model.Service, error) {
	if m.ServiceSpec != nil {
		spec, ok, err := m.ServiceSpec(ctx, tenant, name)
		if err != nil {
			return model.Service{}, err
		}
		if !ok {
			return model.Service{}, store.ErrNotFound
		}
		return spec, nil
	}
	_, spec, err := m.service(ctx, tenant, name)
	return spec, err
}

func (m *Manager) service(ctx context.Context, tenant, name string) (store.Object, model.Service, error) {
	obj, err := m.Objects.GetObject(ctx, store.ObjectKey{Tenant: tenant, Kind: model.ServiceKind, Name: name})
	var record struct {
		Spec model.Service `json:"spec"`
	}
	if err != nil {
		return obj, record.Spec, err
	}
	if err = json.Unmarshal(obj.Data, &record); err != nil {
		return obj, record.Spec, err
	}
	if record.Spec.Validate() != nil || record.Spec.Tenant != tenant || record.Spec.Name != name {
		return obj, record.Spec, model.ErrInvalid
	}
	return obj, record.Spec, nil
}

func (m *Manager) allowed(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
	if m.CanBind == nil {
		return false, nil
	}
	return m.CanBind(ctx, tenant, service, workload)
}

func (m *Manager) tombstone(nodeID string, e model.Endpoint, now time.Time) Record {
	return Record{NodeID: nodeID, Endpoint: e, RemovedAt: now, RetainUntil: now.Add(2*m.ttl() + m.rpcDeadline())}
}
