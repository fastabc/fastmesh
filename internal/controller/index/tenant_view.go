package index

import (
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/internal/storeutil"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type sharedState struct {
	once    sync.Once
	decoded compiler.State
	err     error
}

// TenantView is an immutable per-tenant snapshot of the control-plane index.
// Revision tracks the store revision watermark (including lease-only renewals),
// while TopologyEpoch advances only when services, bind policies, authorization
// policies, principal groups, or endpoint membership/serving state change.
type TenantView struct {
	Revision      int64
	TopologyEpoch uint64
	Tenant        string
	// objects holds the topology snapshot as of the start of TopologyEpoch.
	// Pure lease renewals do not rewrite endpoint objects here; use
	// EndpointDeadline for current lease expirations and never use View() for CAS.
	objects      map[store.ObjectKey]store.Object
	bindPolicies map[store.ObjectKey]model.BindPolicy
	groups       map[string]model.PrincipalGroup
	bindOwners   *BindOwners
	deadlines    deadlineShards
	state        *sharedState
}

// BindOwners returns the immutable binding ownership index for this revision.
func (s *TenantView) BindOwners() *BindOwners {
	if s == nil {
		return nil
	}
	return s.bindOwners
}

// CanBind uses the immutable BindOwners index built at publication,
// independently of lease revisions. Renewal never decodes services or endpoints.
func (s *TenantView) CanBind(service string, workload spiffeid.ID) bool {
	if s == nil {
		return false
	}
	return s.bindOwners.CanBind(service, workload)
}

// ServiceSpec returns the materialized service specification at this view's
// TopologyEpoch without issuing a quorum store read.
func (s *TenantView) ServiceSpec(service string) (model.Service, bool) {
	if s == nil {
		return model.Service{}, false
	}
	obj, ok := s.objects[store.ObjectKey{Tenant: s.Tenant, Kind: model.ServiceKind, Name: service}]
	if !ok {
		return model.Service{}, false
	}
	var record struct {
		Spec model.Service `json:"spec"`
	}
	if err := json.Unmarshal(obj.Data, &record); err != nil {
		return model.Service{}, false
	}
	if record.Spec.Validate() != nil || record.Spec.Tenant != s.Tenant || record.Spec.Name != service {
		return model.Service{}, false
	}
	return record.Spec, true
}

// EndpointDeadline returns the active endpoint lease expiration recorded at
// this view's Revision, if any.
func (s *TenantView) EndpointDeadline(service string, key store.ObjectKey) (time.Time, bool) {
	if s == nil {
		return time.Time{}, false
	}
	return s.deadlines.get(service, key)
}

// DecodedState decodes the tenant state once per TopologyEpoch and shares the
// decoded structure across lease-only renewals.
func (s *TenantView) DecodedState() (compiler.State, error) {
	if s.state == nil {
		s.state = &sharedState{}
	}
	s.state.once.Do(func() {
		decoded, err := compiler.Decode(s.View(), s.Tenant)
		if err == nil && len(s.deadlines) > 0 {
			for name, svc := range decoded.Services {
				for idx, e := range svc.Endpoints {
					key := storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID)
					if d, ok := s.deadlines.get(e.Service, key); ok {
						svc.Endpoints[idx].LeaseExpiresAt = d
					}
				}
				decoded.Services[name] = svc
			}
		}
		s.state.decoded, s.state.err = decoded, err
	})
	return s.state.decoded, s.state.err
}

// View returns a copy of the topology snapshot at the start of TopologyEpoch.
// It is intended for state decoding only, never for store CAS.
func (s *TenantView) View() store.View {
	v := store.View{Revision: s.Revision, Objects: map[store.Range][]store.Object{}}
	for _, r := range compiler.Ranges(s.Tenant) {
		v.Objects[r] = []store.Object{}
	}
	for _, obj := range s.objects {
		r := store.Range{Tenant: s.Tenant, Kind: obj.Key.Kind}
		if _, ok := v.Objects[r]; ok {
			v.Objects[r] = append(v.Objects[r], storeutil.CloneObject(obj))
		}
	}
	for r := range v.Objects {
		sort.Slice(v.Objects[r], func(i, j int) bool { return v.Objects[r][i].Key.Name < v.Objects[r][j].Key.Name })
	}
	return v
}

func (s *TenantView) loadGroups() {
	s.groups = map[string]model.PrincipalGroup{}
	for _, obj := range s.objects {
		if obj.Key.Kind == model.PrincipalGroupKind {
			if g, err := compiler.DecodePrincipalGroup(obj); err == nil {
				s.groups[g.Name] = g
			}
		}
	}
}
