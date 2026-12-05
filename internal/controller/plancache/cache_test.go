package plancache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/controller/index"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type cacheFixture struct {
	t       testing.TB
	objects *memory.Store
	index   *index.Index
	now     time.Time
	owner   spiffeid.ID
}

func newCacheFixture(t testing.TB, tenants, services int) (*cacheFixture, []*index.TenantView) {
	t.Helper()
	f := &cacheFixture{t: t, objects: memory.New(), now: time.Now().UTC(), owner: spiffeid.RequireFromString("spiffe://test/owner")}
	for n := range tenants {

		tenant := fmt.Sprintf("tenant-%d", n)
		for i := range services {
			name := fmt.Sprintf("service-%d", i)
			f.put(tenant, model.ServiceKind, name, map[string]any{"spec": model.Service{Tenant: tenant, Name: name, Ports: []model.ServicePort{{Name: "api", Protocol: "tcp"}}}})
			f.put(tenant, model.BindPolicyKind, name, map[string]any{"spec": model.BindPolicy{Tenant: tenant, Service: name, Principal: model.Principal{ID: f.owner}}})
			f.put(tenant, model.AuthorizationPolicyKind, name, map[string]any{"spec": model.AuthorizationPolicy{Tenant: tenant, Service: name, Source: model.Principal{ID: f.owner}}})
			e := f.endpoint(tenant, name)
			f.put(tenant, model.EndpointKind, storekeys.Endpoint(tenant, name, f.owner, "one").Name, endpoint.Record{Endpoint: e})
		}
	}
	f.index = index.New(f.objects, f.objects)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.index.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	snapshots := make([]*index.TenantView, tenants)
	for n := range snapshots {
		snapshots[n] = f.capture(fmt.Sprintf("tenant-%d", n), 0)
	}
	return f, snapshots
}

func (f *cacheFixture) endpoint(tenant, service string) model.Endpoint {
	return model.Endpoint{Tenant: tenant, Service: service, Port: "api", InstanceID: "one", Owner: f.owner,
		Address: netip.MustParseAddrPort("127.0.0.1:8443"), Generation: 1, Ready: true, Serving: true, LeaseExpiresAt: f.now.Add(time.Hour)}
}
func (f *cacheFixture) put(tenant, kind, name string, value any) int64 {
	f.t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		f.t.Fatal(err)
	}
	saved, err := f.objects.PutObject(context.Background(), store.Object{Key: store.ObjectKey{Tenant: tenant, Kind: kind, Name: name}, Data: raw})
	if err != nil {
		f.t.Fatal(err)
	}
	return saved.ResourceVersion
}
func (f *cacheFixture) capture(tenant string, revision int64) *index.TenantView {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		s, err := f.index.TenantView(ctx, tenant)
		if err != nil {
			f.t.Fatal(err)
		}
		if s.Revision >= revision {
			return s
		}
		select {
		case <-ctx.Done():
			f.t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func TestHeartbeatReusesTopologyAndRenewalNeverInventsLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := memory.New()
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	now := time.Now().UTC()
	e := model.Endpoint{Tenant: "default", Service: "api", Port: "tcp", InstanceID: "one", Owner: owner, Address: netip.MustParseAddrPort("127.0.0.1:80"), Generation: 1, Ready: true, Serving: true, LeaseExpiresAt: now.Add(time.Minute)}
	put := func(kind, name string, data any) store.Object {
		t.Helper()
		raw, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		obj, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: "default", Kind: kind, Name: name}, Data: raw})
		if err != nil {
			t.Fatal(err)
		}
		return obj
	}
	put(model.ServiceKind, "api", map[string]any{"spec": model.Service{Tenant: "default", Name: "api", Ports: []model.ServicePort{{Name: "tcp", Number: 80, Protocol: "tcp"}}}})
	put(model.BindPolicyKind, "bind", map[string]any{"spec": model.BindPolicy{Tenant: "default", Service: "api", Principal: model.Principal{ID: owner}}})
	put(model.AuthorizationPolicyKind, "access", map[string]any{"spec": model.AuthorizationPolicy{Tenant: "default", Service: "api", Source: model.Principal{ID: owner}}})
	epObj := put(model.EndpointKind, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID).Name, endpoint.Record{Endpoint: e})
	idx := index.New(s, s)
	done := make(chan error, 1)
	go func() { done <- idx.Run(ctx) }()
	defer func() { cancel(); <-done }()
	snap, err := idx.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	var cache Cache
	compiles := 0
	record := func(time.Duration, error) { compiles++ }
	recipient := model.NodeIdentity{Tenant: "default", NodeID: "node", WorkloadID: owner}
	initial, plan, err := cache.Resource(context.Background(), snap, recipient, model.PlanTypeURL, now, time.Minute, record)
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Header   planwire.Header
		Topology json.RawMessage
	}
	if err := json.Unmarshal(initial.Resource.Value, &body); err != nil {
		t.Fatal(err)
	}
	for n := range 10 {
		resource, p, err := cache.Resource(context.Background(), snap, recipient, model.PlanTypeURL, now.Add(time.Duration(n+1)*time.Second), time.Minute, record)
		if err != nil {
			t.Fatal(err)
		}
		var renewed struct {
			Header   planwire.Header
			Topology json.RawMessage
		}
		if err := json.Unmarshal(resource.Resource.Value, &renewed); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(body.Topology, renewed.Topology) || !renewed.Header.NotAfter.After(body.Header.NotAfter) || p.TopologyHash != plan.TopologyHash || !p.Outbound[0].Endpoints[0].LeaseExpiresAt.Equal(e.LeaseExpiresAt) {
			t.Fatal("heartbeat changed topology or extended unrenewed lease")
		}
	}
	if compiles != 1 {
		t.Fatalf("heartbeat compiled %d times", compiles)
	}
	// Actual lease renewal has a new revision and must refresh signed endpoint
	// deadlines, even though its authorization/topology hash is unchanged.
	e.LeaseExpiresAt = e.LeaseExpiresAt.Add(time.Minute)
	epObj.Data, _ = json.Marshal(endpoint.Record{Endpoint: e})
	saved, err := s.PutObject(ctx, epObj)
	if err != nil {
		t.Fatal(err)
	}
	for {
		snap, err = idx.TenantView(ctx, "default")
		if err != nil {
			t.Fatal(err)
		}
		if snap.Revision >= saved.ResourceVersion {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	_, updated, err := cache.Resource(context.Background(), snap, recipient, model.PlanTypeURL, now, time.Minute, record)
	if err != nil {
		t.Fatal(err)
	}
	if compiles != 1 || updated.TopologyHash != plan.TopologyHash || !updated.Outbound[0].Endpoints[0].LeaseExpiresAt.Equal(e.LeaseExpiresAt) || !plan.Outbound[0].Endpoints[0].LeaseExpiresAt.Equal(e.LeaseExpiresAt.Add(-time.Minute)) {
		t.Fatalf("renewal stale, recompiled (%d) or cached plan mutated", compiles)
	}
}

func TestFailedCompileCanRetryFromObserver(t *testing.T) {
	f, snapshots := newCacheFixture(t, 1, 1)
	s := snapshots[0]
	recipient := model.NodeIdentity{Tenant: s.Tenant, NodeID: "node", WorkloadID: f.owner}
	var cache Cache
	done := make(chan error, 1)
	go func() {
		_, _, err := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, 0, func(_ time.Duration, compileErr error) {
			if !errors.Is(compileErr, model.ErrInvalid) {
				done <- fmt.Errorf("expected failed compile, got %v", compileErr)
				return
			}
			_, _, retryErr := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, nil)
			done <- retryErr
		})
		if !errors.Is(err, model.ErrInvalid) {
			done <- fmt.Errorf("outer compile returned %v", err)
		}
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("failed compile retained a slot or cached its error")
	}
}

func TestConcurrentColdRecipientsShareEachProjection(t *testing.T) {
	f, snapshots := newCacheFixture(t, 2, 100)
	var cache Cache
	var compiles atomic.Int32
	start := make(chan struct{})
	errs := make(chan error, 16)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			<-start
			s := snapshots[i%2]
			typeURL := model.PlanTypeURL
			_, p, err := cache.Resource(context.Background(), s, model.NodeIdentity{Tenant: s.Tenant, NodeID: fmt.Sprintf("node-%d", i%4), WorkloadID: f.owner}, typeURL, f.now, time.Minute, func(time.Duration, error) { compiles.Add(1) })
			if err == nil && (!p.Valid() || len(p.Outbound) != 100) {
				err = model.ErrInvalid
			}
			errs <- err
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if compiles.Load() != 4 {
		t.Fatalf("four recipient keys compiled %d times", compiles.Load())
	}
}

func TestCompileObserverCanReenterSameCacheEntry(t *testing.T) {
	f, snapshots := newCacheFixture(t, 1, 1)
	s := snapshots[0]
	recipient := model.NodeIdentity{Tenant: s.Tenant, NodeID: "node", WorkloadID: f.owner}
	var cache Cache
	done := make(chan error, 1)
	go func() {
		_, _, err := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, func(time.Duration, error) {
			_, _, nestedErr := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, nil)
			done <- nestedErr
		})
		if err != nil {
			done <- err
		}
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("compile observer cannot reenter published cache entry")
	}
}

func TestConcurrentRecipientCompilesOnceAndObserverDoesNotBlockPeers(t *testing.T) {
	f, snapshots := newCacheFixture(t, 2, 100)
	s := snapshots[0]
	recipient := model.NodeIdentity{Tenant: s.Tenant, NodeID: "node", WorkloadID: f.owner}
	var cache Cache
	var compiles atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, _, err := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, func(time.Duration, error) {
			compiles.Add(1)
			close(started)
			<-release
		})
		first <- err
	}()
	defer func() { close(release); <-first }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("compile did not reach observer")
	}
	var wg sync.WaitGroup
	errs := make(chan error, 9)
	for range 8 {
		wg.Go(func() {
			_, p, err := cache.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, func(time.Duration, error) { compiles.Add(1) })
			if err == nil && (!p.Valid() || len(p.Outbound) != 100) {
				err = model.ErrInvalid
			}
			errs <- err
		})
	}
	wg.Go(func() {
		_, _, err := cache.Resource(context.Background(), snapshots[1], model.NodeIdentity{Tenant: snapshots[1].Tenant, NodeID: "other", WorkloadID: f.owner}, model.PlanTypeURL, f.now, time.Minute, nil)
		errs <- err
	})
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("observer blocked another request")
	}
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if compiles.Load() != 1 {
		t.Fatalf("same recipient compiled %d times", compiles.Load())
	}
}

func TestStaleIndexViewCannotDisplaceNewerCacheEntry(t *testing.T) {
	f, snapshots := newCacheFixture(t, 1, 1)
	old := snapshots[0]
	recipient := model.NodeIdentity{Tenant: old.Tenant, NodeID: "node", WorkloadID: f.owner}
	var cache Cache
	compiles := 0
	record := func(time.Duration, error) { compiles++ }
	e := f.endpoint(old.Tenant, "service-0")
	e.LeaseExpiresAt = e.LeaseExpiresAt.Add(time.Minute)
	revision := f.put(e.Tenant, model.EndpointKind, storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID).Name, endpoint.Record{Endpoint: e})
	current := f.capture(e.Tenant, revision)
	for _, revoke := range []bool{false, true} {
		if revoke {
			if err := f.objects.DeleteObject(context.Background(), store.ObjectKey{Tenant: e.Tenant, Kind: model.BindPolicyKind, Name: e.Service}); err != nil {
				t.Fatal(err)
			}
			current = f.capture(e.Tenant, revision+1)
		}
		if _, _, err := cache.Resource(context.Background(), current, recipient, model.PlanTypeURL, f.now, time.Minute, record); err != nil {
			t.Fatal(err)
		}
		if _, p, err := cache.Resource(context.Background(), old, recipient, model.PlanTypeURL, f.now, time.Minute, record); err != nil || p.InputRevision != old.Revision || !p.Outbound[0].Endpoints[0].LeaseExpiresAt.Equal(e.LeaseExpiresAt.Add(-time.Minute)) {
			t.Fatalf("old captured view was rewritten: %+v %v", p, err)
		}
		before := compiles
		_, p, err := cache.Resource(context.Background(), current, recipient, model.PlanTypeURL, f.now, time.Minute, record)
		if err != nil || compiles != before || p.InputRevision != current.Revision {
			t.Fatalf("old request displaced current cache: compiles %d -> %d, error %v", before, compiles, err)
		}
		if revoke {
			if len(p.Outbound[0].Owners) != 0 || len(p.Outbound[0].Endpoints) != 0 {
				t.Fatal("old request reintroduced revoked authorization")
			}
		} else if !p.Outbound[0].Endpoints[0].LeaseExpiresAt.Equal(e.LeaseExpiresAt) {
			t.Fatal("renewed signed lease was lost")
		}
	}
}

func waitCache(t *testing.T, c *Cache, check func(Stats) bool) {
	t.Helper()
	until := time.Now().Add(3 * time.Second)
	for time.Now().Before(until) {
		if check(c.Stats()) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("cache did not settle: %+v", c.Stats())
}

func TestCacheCanceledWaiterDoesNotCancelOtherWaiters(t *testing.T) {
	f, snapshots := newCacheFixture(t, 1, 1)
	s := snapshots[0]
	c := &Cache{Parallelism: 1}
	recipient := model.NodeIdentity{Tenant: s.Tenant, NodeID: "warm", WorkloadID: f.owner}
	if _, _, err := c.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, nil); err != nil {
		t.Fatal(err)
	}
	c.slots <- struct{}{} // Hold compilation concurrency slot, not the cache mutex.
	recipient.NodeID = "shared"
	firstCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first, second := make(chan error, 1), make(chan error, 1)
	var observed atomic.Int64
	go func() {
		_, _, err := c.Resource(firstCtx, s, recipient, model.PlanTypeURL, f.now, time.Minute, func(time.Duration, error) { observed.Add(1) })
		first <- err
	}()
	waitCache(t, c, func(s Stats) bool { return s.Pending == 1 })
	go func() {
		_, _, err := c.Resource(context.Background(), s, recipient, model.PlanTypeURL, f.now, time.Minute, nil)
		second <- err
	}()
	waitCache(t, c, func(Stats) bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.entries[cacheKey{tenant: s.Tenant, effectiveEpoch: s.EffectiveEpochFor(recipient.WorkloadID), recipient: recipient}].waiters == 2
	})
	cancel()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled caller blocked")
	}
	<-c.slots
	select {
	case err := <-second:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("remaining caller blocked")
	}
	waitCache(t, c, func(s Stats) bool { return s.Pending == 0 && observed.Load() == 1 })
}

func TestCacheCapacityCancellationAndChurn(t *testing.T) {
	f, snapshots := newCacheFixture(t, 6, 1)
	c := &Cache{MaxEntries: 3, MaxPending: 1, Parallelism: 1}
	call := func(ctx context.Context, tenant int, id string) error {
		s := snapshots[tenant]
		_, _, err := c.Resource(ctx, s, model.NodeIdentity{Tenant: s.Tenant, NodeID: id, WorkloadID: f.owner}, model.PlanTypeURL, f.now, time.Minute, nil)
		return err
	}
	if err := call(context.Background(), 0, "warm"); err != nil {
		t.Fatal(err)
	}
	c.slots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- call(ctx, 0, "queued") }()
	waitCache(t, c, func(s Stats) bool { return s.Pending == 1 })
	if err := call(context.Background(), 1, "rejected"); !errors.Is(err, ErrCapacity) {
		t.Fatalf("capacity: %v", err)
	}
	if c.Stats().Rejected != 1 {
		t.Fatal("capacity rejection not observable")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	waitCache(t, c, func(s Stats) bool { return s.Pending == 0 })
	<-c.slots
	for i := range 30 {
		if err := call(context.Background(), i%6, fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
		if s := c.Stats(); s.Entries > 3 || s.Pending != 0 || s.Running != 0 {
			t.Fatalf("budget: %+v", s)
		}
	}
	if c.Stats().Evictions < 27 {
		t.Fatalf("no reclamation: %+v", c.Stats())
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	before := c.Stats()
	if err := call(canceled, 0, "unused"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if c.Stats() != before {
		t.Fatal("canceled call changed cache")
	}
}

func TestCacheTopologyByteBudget(t *testing.T) {
	f, snapshots := newCacheFixture(t, 3, 10)
	call := func(c *Cache, tenant int, id string) {
		t.Helper()
		s := snapshots[tenant]
		if _, _, err := c.Resource(context.Background(), s, model.NodeIdentity{Tenant: s.Tenant, NodeID: id, WorkloadID: f.owner}, model.PlanTypeURL, f.now, time.Minute, nil); err != nil {
			t.Fatal(err)
		}
	}
	probe := &Cache{}
	call(probe, 0, "probe")
	budget := probe.Stats().TopologyBytes
	if budget == 0 {
		t.Fatal("missing serialized topology accounting")
	}
	c := &Cache{MaxEntries: 100, MaxTopologyBytes: budget}
	for i := range 12 {
		call(c, i%3, fmt.Sprint(i))
		if s := c.Stats(); s.TopologyBytes > budget || s.Entries > 1 {
			t.Fatalf("byte budget exceeded: %+v", s)
		}
	}
	if c.Stats().Evictions == 0 {
		t.Fatal("byte limit did not evict")
	}
	// A valid response larger than retention capacity still serves its caller.
	tiny := &Cache{MaxTopologyBytes: 1}
	call(tiny, 0, "uncached")
	if s := tiny.Stats(); s.TopologyBytes != 0 || s.Entries != 0 || s.Pending != 0 {
		t.Fatalf("oversized entry retained: %+v", s)
	}
}

func TestPlanBodyBudget(t *testing.T) {
	for _, count := range []int{1000, 10000} {
		f, snaps := newCacheFixture(t, 1, count)
		var c Cache
		resource, _, err := c.Resource(context.Background(), snaps[0], model.NodeIdentity{Tenant: snaps[0].Tenant, NodeID: "node", WorkloadID: f.owner}, model.PlanTypeURL, f.now, time.Minute, nil)
		if count == 1000 {
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%d services: %d body bytes", count, len(resource.Resource.Value))
		} else {
			if !errors.Is(err, model.ErrPlanTooLarge) {
				t.Fatalf("large directory: %v", err)
			}
			if c.Stats().Entries != 0 {
				t.Fatal("retained oversized plan")
			}
		}
	}
}

func TestDepGraphSingleServiceChangeSkipsUnaffectedWorkloads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := memory.New()
	now := time.Now().UTC()
	wA := spiffeid.RequireFromString("spiffe://test/workload-a")
	wB := spiffeid.RequireFromString("spiffe://test/workload-b")
	put := func(kind, name string, data any) int64 {
		t.Helper()
		raw, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		obj, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: "default", Kind: kind, Name: name}, Data: raw})
		if err != nil {
			t.Fatal(err)
		}
		return obj.ResourceVersion
	}
	for _, pair := range []struct {
		svc string
		id  spiffeid.ID
	}{
		{"svc-a", wA},
		{"svc-b", wB},
	} {
		put(model.ServiceKind, pair.svc, map[string]any{"spec": model.Service{Tenant: "default", Name: pair.svc, Ports: []model.ServicePort{{Name: "tcp", Protocol: "tcp"}}}})
		put(model.BindPolicyKind, pair.svc, map[string]any{"spec": model.BindPolicy{Tenant: "default", Service: pair.svc, Principal: model.Principal{ID: pair.id}}})
		put(model.AuthorizationPolicyKind, pair.svc, map[string]any{"spec": model.AuthorizationPolicy{Tenant: "default", Service: pair.svc, Source: model.Principal{ID: pair.id}}})
		ep := model.Endpoint{Tenant: "default", Service: pair.svc, Port: "tcp", InstanceID: "one", Owner: pair.id, Address: netip.MustParseAddrPort("127.0.0.1:8080"), Generation: 1, Ready: true, Serving: true, LeaseExpiresAt: now.Add(time.Hour)}
		put(model.EndpointKind, storekeys.Endpoint("default", pair.svc, pair.id, "one").Name, endpoint.Record{Endpoint: ep})
	}
	idx := index.New(s, s)
	done := make(chan error, 1)
	go func() { done <- idx.Run(ctx) }()
	defer func() { cancel(); <-done }()

	view1, err := idx.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	var cache Cache
	compiles := 0
	record := func(time.Duration, error) { compiles++ }
	recA := model.NodeIdentity{Tenant: "default", NodeID: "node-a", WorkloadID: wA}
	recB := model.NodeIdentity{Tenant: "default", NodeID: "node-b", WorkloadID: wB}
	if _, _, err := cache.Resource(ctx, view1, recA, model.PlanTypeURL, now, time.Minute, record); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cache.Resource(ctx, view1, recB, model.PlanTypeURL, now, time.Minute, record); err != nil {
		t.Fatal(err)
	}
	if compiles != 2 {
		t.Fatalf("initial compiles = %d, want 2", compiles)
	}

	// Mutate svc-a only (new endpoint address).
	epA2 := model.Endpoint{Tenant: "default", Service: "svc-a", Port: "tcp", InstanceID: "one", Owner: wA, Address: netip.MustParseAddrPort("127.0.0.1:9090"), Generation: 2, Ready: true, Serving: true, LeaseExpiresAt: now.Add(time.Hour)}
	rev := put(model.EndpointKind, storekeys.Endpoint("default", "svc-a", wA, "one").Name, endpoint.Record{Endpoint: epA2})
	var view2 *index.TenantView
	for {
		view2, err = idx.TenantView(ctx, "default")
		if err != nil {
			t.Fatal(err)
		}
		if view2.Revision >= rev {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// recB (depends only on svc-b) must hit cache with ZERO recompiles.
	if _, _, err := cache.Resource(ctx, view2, recB, model.PlanTypeURL, now, time.Minute, record); err != nil {
		t.Fatal(err)
	}
	if compiles != 2 {
		t.Fatalf("unaffected workload B recompiled: compiles=%d, want 2", compiles)
	}
	// recA (depends on svc-a) must recompile once.
	if _, pA, err := cache.Resource(ctx, view2, recA, model.PlanTypeURL, now, time.Minute, record); err != nil {
		t.Fatal(err)
	} else if pA.Outbound[0].Endpoints[0].Address.Port() != 9090 {
		t.Fatalf("affected workload A did not pick up updated endpoint: %+v", pA.Outbound[0].Endpoints)
	}
	if compiles != 3 {
		t.Fatalf("affected workload A compiles=%d, want 3", compiles)
	}
}
