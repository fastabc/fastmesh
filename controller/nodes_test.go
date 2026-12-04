package controller

import (
	"context"
	"encoding/json"
	"errors"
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

type fencedDeleteCounterStore struct {
	*memory.Store
	deleteCalls atomic.Int32
	getCalls    atomic.Int32
}

func (s *fencedDeleteCounterStore) DeleteObjectIfVersion(ctx context.Context, key store.ObjectKey, version int64) error {
	if key.Kind == model.EndpointKind {
		s.deleteCalls.Add(1)
		return &store.NotLeaderError{Hint: "other-leader"}
	}
	return s.Store.DeleteObjectIfVersion(ctx, key, version)
}

func (s *fencedDeleteCounterStore) GetObject(ctx context.Context, key store.ObjectKey) (store.Object, error) {
	if key.Kind == model.EndpointKind {
		s.getCalls.Add(1)
	}
	return s.Store.GetObject(ctx, key)
}

func TestRevokeNodeFastFailsWhenFencedOnEndpointDelete(t *testing.T) {
	ctx := context.Background()
	backing := memory.New()
	wrapped := &fencedDeleteCounterStore{Store: backing}
	c := &Controller{objects: wrapped}

	owner := spiffeid.RequireFromString("spiffe://test/payments")
	nodeRec := model.Node{
		ID:         "node-1",
		Tenant:     "acme",
		WorkloadID: owner,
		Intent:     model.IntentActive,
	}
	rawNode, err := json.Marshal(nodeRec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backing.PutObject(ctx, store.Object{Key: storekeys.Node(nodeRec.ID), Data: rawNode}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutService(ctx, model.Service{
		Tenant: "acme",
		Name:   "payments",
		Ports:  []model.ServicePort{{Name: "api", Number: 8080, Protocol: "tcp"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.PutBindPolicy(ctx, model.BindPolicy{
		Tenant:    "acme",
		Name:      "payments",
		Service:   "payments",
		Principal: model.Principal{ID: owner},
	}); err != nil {
		t.Fatal(err)
	}
	m := endpoint.Manager{Objects: backing, CanBind: testCanBindFromViewer(backing)}
	session := model.NodeIdentity{Tenant: "acme", NodeID: nodeRec.ID, WorkloadID: owner}
	if _, err := m.Register(ctx, session, endpoint.Registration{
		Service:    "payments",
		Port:       "api",
		InstanceID: "inst-1",
		Generation: 1,
		Address:    netip.MustParseAddrPort("127.0.0.1:8080"),
		Ready:      true,
	}); err != nil {
		t.Fatal(err)
	}

	err = c.RevokeNode(ctx, nodeRec.ID)
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("RevokeNode err = %v, want store.ErrConflict", err)
	}
	leader, fenced := store.LeaderHint(err)
	if !fenced || leader != "other-leader" {
		t.Fatalf("LeaderHint = (%q, %v), want (other-leader, true)", leader, fenced)
	}
	if got := wrapped.deleteCalls.Load(); got != 1 {
		t.Fatalf("DeleteObjectIfVersion calls = %d, want 1 (fast fail without retries)", got)
	}
	if got := wrapped.getCalls.Load(); got != 0 {
		t.Fatalf("GetObject calls after fenced delete = %d, want 0", got)
	}
}

func TestEphemeralGCAndNodeEndpointOwnership(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	c, err := New(Config{ID: "gc", Objects: s, Leases: s, DevInsecure: true, EphemeralTTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}
	owner := spiffeid.RequireFromString("spiffe://test/shared")
	put := func(key store.ObjectKey, v any) {
		t.Helper()
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.PutObject(ctx, store.Object{Key: key, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []model.Node{
		{ID: "old", Tenant: "default", Ephemeral: true, Status: model.NodeStatus{LastContact: time.Now().Add(-2 * time.Second)}},
		{ID: "live", Tenant: "default", Ephemeral: true, Status: model.NodeStatus{LastContact: time.Now()}},
		{ID: "durable", Tenant: "default", Status: model.NodeStatus{LastContact: time.Now().Add(-2 * time.Second)}},
	} {
		put(storekeys.Node(n.ID), n)
		put(storekeys.Endpoint(n.Tenant, "api", owner, n.ID), compiler.EndpointRecord{NodeID: n.ID, Endpoint: model.Endpoint{Owner: owner, InstanceID: n.ID}})
	}
	objects, err := s.ListObjects(ctx, model.SystemTenant, model.NodeKind)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range objects {
		if err := c.expireNode(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.GetObject(ctx, storekeys.Node("old")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired node=%v", err)
	}
	if _, err := s.GetObject(ctx, storekeys.Endpoint("default", "api", owner, "old")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired endpoint=%v", err)
	}
	if err := c.RevokeNode(ctx, "live"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetObject(ctx, storekeys.Endpoint("default", "api", owner, "live")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("revoked endpoint=%v", err)
	}
	if _, err := s.GetObject(ctx, storekeys.Endpoint("default", "api", owner, "durable")); err != nil {
		t.Fatalf("removed other node of same workload: %v", err)
	}
	if _, err := s.GetObject(ctx, storekeys.Node("durable")); err != nil {
		t.Fatalf("removed durable node: %v", err)
	}
}

func TestFollowerReadSessionDoesNotWriteAndLeaderContactSupersedesExpiry(t *testing.T) {
	ctx := context.Background()
	s := memory.New()
	cfg := Config{ID: "leader", Objects: s, Leases: s, DevInsecure: true, EphemeralTTL: time.Second}
	leader, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.ID = "follower"
	follower, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n := model.Node{ID: "ephemeral", Tenant: "default", Intent: "active", Ephemeral: true, Status: model.NodeStatus{LastContact: time.Now().Add(-2 * time.Second)}}
	data, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	old, err := s.PutObject(ctx, store.Object{Key: storekeys.Node(n.ID), Data: data})
	if err != nil {
		t.Fatal(err)
	}
	// Follower read-only session must never perform unfenced writes.
	if _, err := follower.sessionauth.AuthorizeReadSession(ctx, n.ID, n.Tenant); err != nil {
		t.Fatal(err)
	}
	afterFollower, err := s.GetObject(ctx, old.Key)
	if err != nil {
		t.Fatal(err)
	}
	if afterFollower.ResourceVersion != old.ResourceVersion {
		t.Fatalf("follower read session mutated store: version %d -> %d", old.ResourceVersion, afterFollower.ResourceVersion)
	}
	// Leader session updates LastContact via fenced store and supersedes stale expiry.
	if _, err := leader.sessionauth.AuthorizeSession(ctx, n.ID, n.Tenant); err != nil {
		t.Fatal(err)
	}
	if err := leader.expireNode(ctx, old); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("old expiry did not lose CAS to leader contact: %v", err)
	}
	current, err := s.GetObject(ctx, old.Key)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(current.Data, &n); err != nil {
		t.Fatal(err)
	}
	if time.Since(n.Status.LastContact) > time.Second || n.Intent != "active" {
		t.Fatal("leader contact did not preserve live enrollment")
	}
}
