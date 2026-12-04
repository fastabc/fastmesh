package index

import (
	"context"
	"encoding/json"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func object(t *testing.T, kind, name string, spec any) store.Object {
	t.Helper()
	data, err := json.Marshal(map[string]any{"spec": spec})
	if err != nil {
		t.Fatal(err)
	}
	return store.Object{Key: store.ObjectKey{Tenant: "default", Kind: kind, Name: name}, Data: data}
}
func TestCompleteRevisionPublishesAtomicStateAndKeepsPreviousView(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backing := memory.New()
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	caller := spiffeid.RequireFromString("spiffe://test/caller")
	service := object(t, model.ServiceKind, "api", model.Service{Tenant: "default", Name: "api", Ports: []model.ServicePort{{Name: "tcp", Number: 80, Protocol: "tcp"}}})
	grant := object(t, model.BindPolicyKind, "bind", model.BindPolicy{Tenant: "default", Service: "api", Principal: model.Principal{ID: owner}})
	access := object(t, model.AuthorizationPolicyKind, "access", model.AuthorizationPolicy{Tenant: "default", Service: "api", Source: model.Principal{ID: caller}})
	for _, obj := range []store.Object{service, grant, access} {
		if _, err := backing.PutObject(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	v, err := backing.View(ctx, compiler.Ranges(""))
	if err != nil {
		t.Fatal(err)
	}
	i := New(backing, backing)
	i.reset(v)
	old, err := i.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	events, err := i.Subscribe(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	// One transaction removes the old owner and adds a replacement bind policy. Readers
	// must see the whole revision, never an intermediate union of authorities.
	replacement := object(t, model.BindPolicyKind, "new", model.BindPolicy{Tenant: "default", Service: "api", Principal: model.Principal{ID: caller}})
	e := model.Endpoint{Tenant: "default", Service: "api", Port: "tcp", InstanceID: "new", Owner: owner, Address: netip.MustParseAddrPort("127.0.0.1:80"), Generation: 1, Ready: true, Serving: true, LeaseExpiresAt: time.Now().Add(time.Minute)}
	data, err := json.Marshal(endpoint.Record{Endpoint: e})
	if err != nil {
		t.Fatal(err)
	}
	epObj := store.Object{Key: storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID), Data: data}
	i.apply(store.RevisionBatch{Revision: v.Revision + 1, Events: []store.Event{{Type: store.EventDelete, Object: grant}, {Type: store.EventPut, Object: replacement}, {Type: store.EventPut, Object: epObj}}})
	select {
	case <-events:
	default:
		t.Fatal("no revision notification")
	}
	next, err := i.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	nextCat, err := next.DecodedState()
	if err != nil {
		t.Fatal(err)
	}
	oldCat, err := old.DecodedState()
	if err != nil {
		t.Fatal(err)
	}
	if next.Revision != v.Revision+1 || nextCat.CanBind("default", "api", owner) || !nextCat.CanBind("default", "api", caller) || !oldCat.CanBind("default", "api", owner) {
		t.Fatal("partial transaction or mutated previous snapshot")
	}
	if next.CanBind("api", owner) || !next.CanBind("api", caller) || !old.CanBind("api", owner) {
		t.Fatal("bind ownership index mixed bind policy revisions")
	}
	p, err := compiler.Compile(nextCat, next.Revision, model.NodeIdentity{Tenant: "default", NodeID: "node", WorkloadID: caller}, time.Now(), time.Minute)
	if err != nil || len(p.Outbound) != 1 || len(p.Outbound[0].Endpoints) != 0 || len(p.Outbound[0].Owners) != 1 || p.Outbound[0].Owners[0] != caller {
		t.Fatalf("new endpoint combined with revoked grant: %+v %v", p, err)
	}
	// Replayed events covered by the initial View cannot overwrite newer state.
	i.apply(store.RevisionBatch{Revision: v.Revision, Events: []store.Event{{Type: store.EventPut, Object: grant}}})
	same, _ := i.TenantView(ctx, "default")
	if same != next {
		t.Fatal("replayed revision replaced tenant view")
	}
	view := next.View()
	for r, objects := range view.Objects {
		if len(objects) > 0 && len(objects[0].Data) > 0 {
			objects[0].Data[0] = '!'
			view.Objects[r] = objects
		}
	}
	cat, err := compiler.Decode(next.View(), "default")
	if err != nil || len(cat.Services) != 1 {
		t.Fatalf("view alias mutated index: %v", err)
	}
}

type restartingStore struct {
	*memory.Store
	starts  atomic.Int32
	streams chan chan store.RevisionBatch
	rebuild chan struct{}
}

func (s *restartingStore) View(ctx context.Context, ranges []store.Range) (store.View, error) {
	if s.starts.Load() > 1 {
		select {
		case <-s.rebuild:
		case <-ctx.Done():
			return store.View{}, ctx.Err()
		}
	}
	return s.Store.View(ctx, ranges)
}

func (s *restartingStore) WatchRevisions(context.Context, string, ...string) (<-chan store.RevisionBatch, error) {
	s.starts.Add(1)
	ch := make(chan store.RevisionBatch, 1)
	s.streams <- ch
	return ch, nil
}
func TestWatchLossRebuildsFromCoherentView(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s := &restartingStore{Store: memory.New(), streams: make(chan chan store.RevisionBatch, 4), rebuild: make(chan struct{})}
	i := New(s, s)
	done := make(chan error, 1)
	go func() { done <- i.Run(ctx) }()
	defer func() { cancel(); <-done }()
	first := <-s.streams
	initial, err := i.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	obj := object(t, model.ServiceKind, "api", model.Service{Tenant: "default", Name: "api", Ports: []model.ServicePort{{Name: "tcp", Number: 80, Protocol: "tcp"}}})
	saved, err := s.PutObject(ctx, obj)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate overflow: the write is committed but its batch was lost.
	close(first)
	select {
	case <-s.streams:
	case <-ctx.Done():
		t.Fatal("watch not re-established")
	}
	staleCtx, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	if _, err := i.TenantView(staleCtx, "default"); err == nil {
		t.Fatal("lost watch continued serving stale snapshots before rebuild")
	}
	stop()
	close(s.rebuild)
	for {
		snap, err := i.TenantView(ctx, "default")
		if err != nil {
			t.Fatal(err)
		}
		if snap.Revision >= saved.ResourceVersion {
			cat, err := snap.DecodedState()
			if err != nil || len(cat.Services) != 1 {
				t.Fatal("rebuild lost committed object")
			}
			break
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal("index did not catch up")
		}
	}
	if s.starts.Load() != 2 || initial.Revision >= saved.ResourceVersion {
		t.Fatal("invalid watch recovery")
	}
}

func TestGroupMembershipChangesInvalidateBindIndexWithoutMutatingPreviousView(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	group := object(t, model.PrincipalGroupKind, "owners", model.PrincipalGroup{Tenant: "default", Name: "owners", Members: []spiffeid.ID{owner}})
	grant := object(t, model.BindPolicyKind, "bind", model.BindPolicy{Tenant: "default", Service: "api", Principal: model.Principal{Group: "owners"}})
	for _, o := range []store.Object{group, grant} {
		if _, err := s.PutObject(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	v, err := s.View(ctx, compiler.Ranges(""))
	if err != nil {
		t.Fatal(err)
	}
	i := New(s, s)
	i.reset(v)
	old, err := i.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	if !old.CanBind("api", owner) {
		t.Fatal("group member cannot bind")
	}
	group = object(t, model.PrincipalGroupKind, "owners", model.PrincipalGroup{Tenant: "default", Name: "owners"})
	i.apply(store.RevisionBatch{Revision: v.Revision + 1, Events: []store.Event{{Object: group}}})
	next, err := i.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	if next.CanBind("api", owner) {
		t.Fatal("removed member can still bind")
	}
	if !old.CanBind("api", owner) {
		t.Fatal("old immutable snapshot was mutated")
	}
}

func TestNodeNotifications(t *testing.T) {
	for _, mode := range []string{"contact", "intent", "delete", "malformed", "default", "move"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n := model.Node{ID: "n", Tenant: "acme", Intent: "active", Ephemeral: true}
			if mode == "default" {
				n.Tenant = ""
			}
			data, err := json.Marshal(n)
			if err != nil {
				t.Fatal(err)
			}
			old := store.Object{Key: storekeys.Node("n"), Data: data}
			i := New(nil, nil)
			i.reset(store.View{Revision: 1, Objects: map[store.Range][]store.Object{{Kind: model.NodeKind}: {old}}})
			channels := map[string]<-chan struct{}{}
			for _, tenant := range []string{"acme", "other", "default"} {
				channels[tenant], err = i.Subscribe(ctx, tenant)
				if err != nil {
					t.Fatal(err)
				}
			}
			n.Status.LastContact, n.Status.ObservedAt = time.Now(), time.Now()
			if mode != "contact" {
				n.Intent = "disabled"
			}
			if mode == "move" {
				n.Tenant = "other"
			}
			data, err = json.Marshal(n)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "malformed" {
				data = []byte("{invalid")
			}
			e := store.Event{Type: store.EventPut, Object: store.Object{Key: old.Key, Data: data}}
			if mode == "delete" {
				e.Type, e.Object.Data = store.EventDelete, nil
			}
			i.apply(store.RevisionBatch{Revision: 2, Events: []store.Event{e}})
			for tenant, ch := range channels {
				want := mode == "malformed" || ((mode == "intent" || mode == "delete") && tenant == "acme") || (mode == "default" && tenant == "default") || (mode == "move" && (tenant == "acme" || tenant == "other"))
				got := false
				select {
				case <-ch:
					got = true
				default:
				}
				if got != want {
					t.Errorf("%s notified=%v want=%v", tenant, got, want)
				}
			}
		})
	}
}

func TestIndexApplyAllPutThenDeleteAndDeleteThenPutDeadlines(t *testing.T) {
	ctx := context.Background()
	owner := spiffeid.RequireFromString("spiffe://test/owner")
	svc := object(t, model.ServiceKind, "api", model.Service{
		Tenant: "default", Name: "api",
		Ports: []model.ServicePort{{Name: "tcp", Number: 80, Protocol: "tcp"}},
	})
	makeEndpointObj := func(instance string, expiresAt, removedAt time.Time) store.Object {
		e := model.Endpoint{
			Tenant: "default", Service: "api", Port: "tcp", InstanceID: instance,
			Owner: owner, Address: netip.MustParseAddrPort("127.0.0.1:80"),
			Generation: 1, Ready: removedAt.IsZero(), Serving: removedAt.IsZero(),
			LeaseExpiresAt: expiresAt,
		}
		data, err := json.Marshal(endpoint.Record{Endpoint: e, RemovedAt: removedAt})
		if err != nil {
			t.Fatal(err)
		}
		return store.Object{Key: storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID), Data: data}
	}

	t1 := time.Now().UTC().Add(time.Minute).Truncate(time.Second)
	t2 := t1.Add(time.Minute)

	epPutDel := makeEndpointObj("put-then-del", t1, time.Time{})
	epPutTomb := makeEndpointObj("put-then-tomb", t1, time.Time{})
	epPutTombDead := makeEndpointObj("put-then-tomb", t1, time.Now().UTC())
	epDelPutOld := makeEndpointObj("del-then-put", t1, time.Time{})
	epDelPutNew := makeEndpointObj("del-then-put", t2, time.Time{})

	i := New(nil, nil)
	i.reset(store.View{
		Revision: 1,
		Objects: map[store.Range][]store.Object{
			{Tenant: "default", Kind: model.ServiceKind}:  {svc},
			{Tenant: "default", Kind: model.EndpointKind}: {epDelPutOld},
		},
	})

	i.applyAll([]store.RevisionBatch{
		{
			Revision: 2,
			Events: []store.Event{
				{Type: store.EventPut, Object: epPutDel},
				{Type: store.EventPut, Object: epPutTomb},
				{Type: store.EventDelete, Object: epDelPutOld},
			},
		},
		{
			Revision: 3,
			Events: []store.Event{
				{Type: store.EventDelete, Object: epPutDel},
				{Type: store.EventPut, Object: epPutTombDead},
				{Type: store.EventPut, Object: epDelPutNew},
			},
		},
	})

	view, err := i.TenantView(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := view.EndpointDeadline("api", epPutDel.Key); ok {
		t.Fatal("put-then-delete endpoint leaked deadline into deadlineShards")
	}
	if _, ok := view.EndpointDeadline("api", epPutTomb.Key); ok {
		t.Fatal("put-then-tombstone endpoint leaked deadline into deadlineShards")
	}
	got, ok := view.EndpointDeadline("api", epDelPutNew.Key)
	if !ok || !got.Equal(t2) {
		t.Fatalf("delete-then-put deadline = (%v, %v), want (%v, true)", got, ok, t2)
	}
}
