package endpoint_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/file"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func put(t *testing.T, s store.ObjectStore, key store.ObjectKey, value any) store.Object {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	obj, err := s.PutObject(ctx, store.Object{Key: key, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

func seed(t *testing.T, s store.ObjectStore) (model.NodeIdentity, endpoint.Registration) {
	t.Helper()

	session := model.NodeIdentity{Tenant: "acme", NodeID: "node-payments", WorkloadID: spiffeid.RequireFromString("spiffe://test/payments")}
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}, map[string]any{"spec": model.Service{Tenant: "acme", Name: "payments", Ports: []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}}}})
	put(t, s, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}, map[string]any{"spec": model.BindPolicy{Tenant: "acme", Service: "payments", Principal: model.Principal{ID: session.WorkloadID}}})
	return session, endpoint.Registration{Service: "payments", Port: "api", InstanceID: "instance-1", Generation: 1, Address: netip.MustParseAddrPort("127.0.0.1:10001"), Ready: true}
}

// expireEndpoints drives the coherent-view test scenario through ExpireObject.
func expireEndpoints(m *endpoint.Manager, ctx context.Context, tenant string) error {
	viewer, ok := m.Objects.(store.Viewer)
	if !ok {
		return store.ErrViewUnsupported
	}
	r := store.Range{Tenant: tenant, Kind: model.EndpointKind}
	view, err := viewer.View(ctx, []store.Range{r})
	if err != nil {
		return err
	}
	for _, obj := range view.Objects[r] {
		if _, err := endpoint.Decode(obj); err != nil {
			continue
		}
		if err := m.ExpireObject(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

func decodeTenantState(viewer store.Viewer, ctx context.Context, tenant string) (compiler.State, error) {
	v, err := viewer.View(ctx, compiler.Ranges(tenant))
	if err != nil {
		return compiler.State{}, err
	}
	return compiler.Decode(v, tenant)
}

func testCanBindFromViewer(v store.Viewer) func(context.Context, string, string, spiffeid.ID) (bool, error) {
	return func(ctx context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		c, err := decodeTenantState(v, ctx, tenant)
		if err != nil {
			return false, err
		}
		return c.CanBind(tenant, service, workload), nil
	}
}

var ctx = context.Background()

func TestEndpointAuthorityGenerationAndRevocation(t *testing.T) {
	s := memory.New()
	session, req := seed(t, s)
	now := time.Now().UTC()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s), TTL: time.Minute, Now: func() time.Time { return now }}
	imposter := session
	imposter.WorkloadID = spiffeid.RequireFromString("spiffe://test/imposter")
	if _, err := m.Register(ctx, imposter, req); !errors.Is(err, endpoint.ErrDenied) {
		t.Fatalf("imposter: %v", err)
	}
	e, err := m.Register(ctx, session, req)
	if err != nil {
		t.Fatal(err)
	}
	if e.Owner != session.WorkloadID || e.Tenant != session.Tenant || e.Generation != 1 {
		t.Fatalf("wrong binding: %+v", e)
	}
	before, _ := s.GetObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"})
	now = now.Add(10 * time.Second)
	renewed, err := m.Renew(ctx, session, req.Service, req.InstanceID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !renewed.LeaseExpiresAt.After(e.LeaseExpiresAt) {
		t.Fatal("lease not renewed")
	}
	after, _ := s.GetObject(ctx, before.Key)
	if compiler.TopologyChanged(before, after) {
		t.Fatal("renewal rebuilt topology")
	}
	req.Generation = 2
	req.Address = netip.MustParseAddrPort("127.0.0.1:10002")
	if _, err = m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	if err = m.Deregister(ctx, session, req.Service, req.InstanceID, 1); !errors.Is(err, endpoint.ErrGeneration) {
		t.Fatalf("late deregister: %v", err)
	}
	if _, err = m.Renew(ctx, session, req.Service, req.InstanceID, 1); !errors.Is(err, endpoint.ErrGeneration) {
		t.Fatalf("late renewal: %v", err)
	}
	if err = m.Deregister(ctx, session, req.Service, req.InstanceID, 2); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Register(ctx, session, req); !errors.Is(err, endpoint.ErrGeneration) {
		t.Fatalf("late register resurrected endpoint: %v", err)
	}
	req.Generation = 3
	if _, err = m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	if err = s.DeleteObject(ctx, store.ObjectKey{Tenant: "acme", Kind: model.BindPolicyKind, Name: "payments"}); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Renew(ctx, session, req.Service, req.InstanceID, 3); !errors.Is(err, endpoint.ErrDenied) {
		t.Fatalf("revoked bind renewed: %v", err)
	}
	if err = expireEndpoints(&m, ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	c, err := decodeTenantState(s, ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Services["payments"].Endpoints) != 0 {
		t.Fatal("revoked endpoint remains")
	}
	if err = s.DeleteObject(ctx, before.Key); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Register(ctx, session, req); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deleted service registered: %v", err)
	}
}

func TestConcurrentEndpointUpdatesPreserveBothInstancesAndSpec(t *testing.T) {
	s := memory.New()
	session, req := seed(t, s)
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s)}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := range 4 {
		wg.Go(func() {
			r := req
			r.InstanceID = fmt.Sprintf("instance-%d", i)
			_, err := m.Register(ctx, session, r)
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	c, err := decodeTenantState(s, ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	record := c.Services["payments"]
	if len(record.Endpoints) != 4 || record.Spec.Ports[0].Number != 8080 {
		t.Fatalf("lost write: %+v", record)
	}
}

func TestExpirySurvivesRestartAndLeaderHandoff(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.json")
	s, err := file.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	session, req := seed(t, s)
	now := time.Now().UTC()
	a, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: "endpoints", Holder: "a", TTL: time.Minute, Now: now})
	if err != nil || !ok {
		t.Fatalf("lease: %v", err)
	}
	m := endpoint.Manager{Objects: store.Fenced(s, s, "endpoints", "a", a.Token), CanBind: testCanBindFromViewer(s), TTL: time.Second, Now: func() time.Time { return now }}
	if _, err = m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	if err = s.ReleaseLease(ctx, store.LeaseRequest{Name: "endpoints", Holder: "a", Token: a.Token, Now: now}); err != nil {
		t.Fatal(err)
	}
	b, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: "endpoints", Holder: "b", TTL: time.Minute, Now: now})
	if err != nil || !ok {
		t.Fatalf("lease: %v", err)
	}
	now = now.Add(2 * time.Second)
	if err = expireEndpoints(&m, ctx, "acme"); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale leader wrote: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := file.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	newLeader := endpoint.Manager{Objects: store.Fenced(reopened, reopened, "endpoints", "b", b.Token), CanBind: testCanBindFromViewer(reopened), Now: func() time.Time { return now }}
	if err = expireEndpoints(&newLeader, ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	c, err := decodeTenantState(reopened, ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Services["payments"].Endpoints) != 0 {
		t.Fatal("expired endpoint survived handoff")
	}
	if _, err = newLeader.Register(ctx, session, req); !errors.Is(err, endpoint.ErrGeneration) {
		t.Fatalf("expiry lost generation fence: %v", err)
	}
	req.Generation++
	if _, err = newLeader.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
}

func TestViewRequiresLoadedRangesAndExactRules(t *testing.T) {
	if _, err := compiler.Decode(store.View{Objects: map[store.Range][]store.Object{}}, "acme"); err == nil {
		t.Fatal("unloaded endpoint state accepted")
	}
	s := memory.New()
	seed(t, s)
	for _, rule := range []model.AuthorizationPolicy{
		{Tenant: "acme", Service: "*", Source: model.Principal{ID: spiffeid.RequireFromString("spiffe://test/orders")}},
		{Tenant: "acme", Service: "payments", Port: "*", Source: model.Principal{ID: spiffeid.RequireFromString("spiffe://test/orders")}},
		{Tenant: "acme", Service: "payments", Source: model.Principal{ID: spiffeid.RequireFromString("spiffe://test/orders")}, L7: &model.HTTPMatch{Path: "/*"}},
	} {
		if rule.Validate() == nil {
			t.Fatalf("non-exact rule accepted: %+v", rule)
		}
	}
}

func TestStatusCASDoesNotOverwriteConcurrentDesiredEdit(t *testing.T) {
	s := memory.New()
	seed(t, s)
	key := store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"}
	old, _ := s.GetObject(ctx, key)
	var record struct {
		Spec model.Service `json:"spec"`
	}
	if err := json.Unmarshal(old.Data, &record); err != nil {
		t.Fatal(err)
	}
	record.Spec.Ports[0].Number = 9090
	put(t, s, key, record)
	if _, err := s.PutObject(ctx, store.Object{Key: key, ResourceVersion: old.ResourceVersion, Data: old.Data}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale write: %v", err)
	}
	current, _ := s.GetObject(ctx, key)
	if err := json.Unmarshal(current.Data, &record); err != nil {
		t.Fatal(err)
	}
	if record.Spec.Ports[0].Number != 9090 {
		t.Fatal("desired edit lost")
	}
}

type heldEndpointWriter struct {
	store.ObjectStore
	entered, resume chan struct{}
	once            sync.Once
}

func (s *heldEndpointWriter) PutObject(ctx context.Context, obj store.Object) (store.Object, error) {
	if obj.Key.Kind == model.EndpointKind {
		s.once.Do(func() {
			close(s.entered)
			select {
			case <-s.resume:
			case <-ctx.Done():
			}
		})
	}
	if err := ctx.Err(); err != nil {
		return store.Object{}, err
	}
	return s.ObjectStore.PutObject(ctx, obj)
}

func TestInFlightRenewalCannotOverwriteNewGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backing := memory.New()
	session, req := seed(t, backing)
	current := &endpoint.Manager{Objects: backing, CanBind: testCanBindFromViewer(backing)}
	if _, err := current.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	held := &heldEndpointWriter{ObjectStore: backing, entered: make(chan struct{}), resume: make(chan struct{})}
	delayed := &endpoint.Manager{Objects: held, CanBind: testCanBindFromViewer(backing)}
	done := make(chan struct{})
	var renewErr error
	go func() {
		defer close(done)
		_, renewErr = delayed.Renew(ctx, session, req.Service, req.InstanceID, req.Generation)
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-held.entered:
	case <-ctx.Done():
		t.Fatal("renewal did not reach write barrier")
	}
	next := req
	next.Generation++
	if _, err := current.Register(ctx, session, next); err != nil {
		t.Fatal(err)
	}
	key := storekeys.Endpoint(session.Tenant, req.Service, session.WorkloadID, req.InstanceID)
	before, err := backing.GetObject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	close(held.resume)
	select {
	case <-done:
		if !errors.Is(renewErr, endpoint.ErrGeneration) {
			t.Fatalf("delayed renewal did not reject superseded generation: %v", renewErr)
		}
	case <-ctx.Done():
		t.Fatal("delayed renewal did not complete")
	}
	after, err := backing.GetObject(ctx, key)
	if err != nil || before.ResourceVersion != after.ResourceVersion {
		t.Fatalf("delayed renewal overwrote new registration: %v", err)
	}
}

type endpointCountingStore struct {
	*memory.Store
	views         atomic.Int64
	serviceWrites atomic.Int64
	conflicts     atomic.Int64
}

func (s *endpointCountingStore) View(ctx context.Context, ranges []store.Range) (store.View, error) {
	s.views.Add(1)
	return s.Store.View(ctx, ranges)
}
func (s *endpointCountingStore) PutObject(ctx context.Context, obj store.Object) (store.Object, error) {
	if obj.Key.Kind == model.ServiceKind {
		s.serviceWrites.Add(1)
	}
	saved, err := s.Store.PutObject(ctx, obj)
	if errors.Is(err, store.ErrConflict) {
		s.conflicts.Add(1)
	}
	return saved, err
}

func TestThousandInstancesRenewIndependentObjectsAtTTLThird(t *testing.T) {
	backing := memory.New()
	session, req := seed(t, backing)
	s := &endpointCountingStore{Store: backing}
	now := time.Now().UTC()
	ttl := 30 * time.Second
	m := endpoint.Manager{Objects: s, TTL: ttl, Now: func() time.Time { return now }, CanBind: func(_ context.Context, tenant, service string, workload spiffeid.ID) (bool, error) {
		return tenant == session.Tenant && service == req.Service && workload == session.WorkloadID, nil
	}}
	original, err := backing.GetObject(ctx, store.ObjectKey{Tenant: session.Tenant, Kind: model.ServiceKind, Name: req.Service})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		r := req
		r.InstanceID = fmt.Sprintf("instance-%d", i)
		if _, err := m.Register(ctx, session, r); err != nil {
			t.Fatal(err)
		}
	}
	for round := range 3 {
		now = now.Add(ttl / 3)
		var wg sync.WaitGroup
		errs := make(chan error, 1000)
		for i := range 1000 {
			wg.Go(func() {
				e, err := m.Renew(ctx, session, req.Service, fmt.Sprintf("instance-%d", i), req.Generation)
				if err == nil && (e.Generation != req.Generation || !e.LeaseExpiresAt.Equal(now.Add(ttl))) {
					err = fmt.Errorf("round %d changed generation or deadline: %+v", round, e)
				}
				errs <- err
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	service, err := backing.GetObject(ctx, original.Key)
	if err != nil {
		t.Fatal(err)
	}
	if service.ResourceVersion != original.ResourceVersion || s.serviceWrites.Load() != 0 || s.views.Load() != 0 || s.conflicts.Load() != 0 {
		t.Fatalf("shared renewal work: serviceVersion=%d original=%d views=%d serviceWrites=%d conflicts=%d", service.ResourceVersion, original.ResourceVersion, s.views.Load(), s.serviceWrites.Load(), s.conflicts.Load())
	}
	objects, err := backing.ListObjects(ctx, session.Tenant, model.EndpointKind)
	if err != nil || len(objects) != 1000 {
		t.Fatalf("endpoint count=%d error=%v", len(objects), err)
	}
}

func TestEndpointExpiryVersionFenceAndTombstoneRetention(t *testing.T) {
	s := memory.New()
	session, req := seed(t, s)
	now := time.Now().UTC()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s), TTL: 30 * time.Second, Now: func() time.Time { return now }}
	if _, err := m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	key := storekeys.Endpoint(session.Tenant, req.Service, session.WorkloadID, req.InstanceID)
	scheduled, err := s.GetObject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(10 * time.Second)
	if _, err := m.Renew(ctx, session, req.Service, req.InstanceID, req.Generation); err != nil {
		t.Fatal(err)
	}
	now = now.Add(21 * time.Second)
	if err := m.ExpireObject(ctx, scheduled); err != nil {
		t.Fatal(err)
	}
	current, _ := s.GetObject(ctx, key)
	active, err := endpoint.Decode(current)
	if err != nil || !active.RemovedAt.IsZero() {
		t.Fatalf("old expiry invalidated renewal: %+v %v", active, err)
	}
	now = now.Add(10 * time.Second)
	if err := m.ExpireObject(ctx, current); err != nil {
		t.Fatal(err)
	}
	tombstone, _ := s.GetObject(ctx, key)
	record, err := endpoint.Decode(tombstone)
	if err != nil || record.RemovedAt.IsZero() || record.RetainUntil.Sub(record.RemovedAt) < 2*m.TTL+m.RPCDeadline {
		t.Fatalf("retention=%+v error=%v", record, err)
	}
	if _, err := m.Register(ctx, session, req); !errors.Is(err, endpoint.ErrGeneration) {
		t.Fatalf("late generation resurrected: %v", err)
	}
	now = record.RetainUntil.Add(-time.Nanosecond)
	if err := m.ExpireObject(ctx, tombstone); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetObject(ctx, key); err != nil {
		t.Fatal("tombstone removed too early")
	}
	now = record.RetainUntil
	if err := m.ExpireObject(ctx, tombstone); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetObject(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("tombstone not collected: %v", err)
	}
}

func TestEndpointTopologyIgnoresLeaseAndTombstoneOnlyUpdates(t *testing.T) {
	s := memory.New()
	session, req := seed(t, s)
	now := time.Now().UTC()
	m := endpoint.Manager{Objects: s, CanBind: testCanBindFromViewer(s), Now: func() time.Time { return now }}
	if _, err := m.Register(ctx, session, req); err != nil {
		t.Fatal(err)
	}
	key := storekeys.Endpoint(session.Tenant, req.Service, session.WorkloadID, req.InstanceID)
	before, _ := s.GetObject(ctx, key)
	now = now.Add(time.Second)
	if _, err := m.Renew(ctx, session, req.Service, req.InstanceID, req.Generation); err != nil {
		t.Fatal(err)
	}
	after, _ := s.GetObject(ctx, key)
	if compiler.TopologyChanged(before, after) {
		t.Fatal("lease-only update rebuilt topology")
	}
	if err := m.Deregister(ctx, session, req.Service, req.InstanceID, req.Generation); err != nil {
		t.Fatal(err)
	}
	removed, _ := s.GetObject(ctx, key)
	if !compiler.TopologyChanged(after, removed) {
		t.Fatal("removal was not a topology change")
	}
	record, err := endpoint.Decode(removed)
	if err != nil {
		t.Fatal(err)
	}
	record.Endpoint.Generation++
	record.RetainUntil = record.RetainUntil.Add(time.Minute)
	removed.Data, _ = json.Marshal(record)
	updated, err := s.PutObject(ctx, removed)
	if err != nil {
		t.Fatal(err)
	}
	if compiler.TopologyChanged(removed, updated) {
		t.Fatal("inactive fence rebuilt topology")
	}
}

func TestExpireObjectPreservesTombstoneNodeID(t *testing.T) {
	t.Parallel()

	s := memory.New()
	session, req := seed(t, s)
	now := time.Now().UTC()
	m := endpoint.Manager{
		Objects: s,
		CanBind: testCanBindFromViewer(s),
		TTL:     time.Second,
		Now:     func() time.Time { return now },
	}
	if _, err := m.Register(context.Background(), session, req); err != nil {
		t.Fatal(err)
	}
	key := storekeys.Endpoint(session.Tenant, req.Service, session.WorkloadID, req.InstanceID)
	obj, err := s.GetObject(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}

	now = now.Add(2 * time.Second)
	if err := m.ExpireObject(context.Background(), obj); err != nil {
		t.Fatalf("ExpireObject: %v", err)
	}
	after, err := s.GetObject(context.Background(), key)
	if err != nil {
		t.Fatalf("GetObject after expiry: %v", err)
	}
	var record endpoint.Record
	if err := json.Unmarshal(after.Data, &record); err != nil {
		t.Fatal(err)
	}
	if record.RemovedAt.IsZero() {
		t.Fatal("expected tombstone RemovedAt to be set")
	}
	if record.NodeID != session.NodeID {
		t.Fatalf("tombstone NodeID=%q, want %q", record.NodeID, session.NodeID)
	}
}

type getCountingStore struct {
	*memory.Store
	gets atomic.Int64
}

func (s *getCountingStore) GetObject(ctx context.Context, key store.ObjectKey) (store.Object, error) {
	s.gets.Add(1)
	return s.Store.GetObject(ctx, key)
}

func TestRenewEndpointUsesIndexServiceSpecAndSingleGet(t *testing.T) {
	ctx := context.Background()
	backing := &getCountingStore{Store: memory.New()}
	svc := model.Service{
		Tenant: "acme",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}},
	}
	raw, _ := json.Marshal(struct {
		Spec model.Service `json:"spec"`
	}{Spec: svc})
	if _, err := backing.PutObject(ctx, store.Object{
		Key:  store.ObjectKey{Tenant: "acme", Kind: model.ServiceKind, Name: "payments"},
		Data: raw,
	}); err != nil {
		t.Fatal(err)
	}

	m := &endpoint.Manager{
		Objects: backing,
		CanBind: func(context.Context, string, string, spiffeid.ID) (bool, error) { return true, nil },
		ServiceSpec: func(_ context.Context, tenant, name string) (model.Service, bool, error) {
			if tenant == "acme" && name == "payments" {
				return svc, true, nil
			}
			return model.Service{}, false, nil
		},
	}
	session := model.NodeIdentity{
		Tenant:     "acme",
		NodeID:     "n1",
		WorkloadID: spiffeid.RequireFromString("spiffe://test/payments"),
	}
	if _, err := m.Register(ctx, session, endpoint.Registration{
		Service: "payments", Port: "api", InstanceID: "inst-1", Generation: 1,
		Address: netip.MustParseAddrPort("127.0.0.1:8080"), Ready: true,
	}); err != nil {
		t.Fatal(err)
	}

	backing.gets.Store(0)
	if _, err := m.Renew(ctx, session, "payments", "inst-1", 1); err != nil {
		t.Fatal(err)
	}
	if got := backing.gets.Load(); got != 1 {
		t.Fatalf("Renew GetObject count = %d, want 1", got)
	}
	// Verify SetServing also uses 1 GetObject.
	backing.gets.Store(0)
	if _, err := m.SetServing(ctx, session, "payments", "inst-1", 1, false); err != nil {
		t.Fatal(err)
	}
	if got := backing.gets.Load(); got != 1 {
		t.Fatalf("SetServing GetObject count = %d, want 1", got)
	}
}
