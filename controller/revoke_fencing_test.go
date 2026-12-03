package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"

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
		ID:       "node-1",
		Tenant:   "acme",
		Workload: owner,
		Intent:   model.IntentActive,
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
	if err := c.PutBindGrant(ctx, model.BindGrant{
		Tenant:   "acme",
		Name:     "payments",
		Service:  "payments",
		Workload: model.Principal{ID: owner},
	}); err != nil {
		t.Fatal(err)
	}
	m := endpoint.Manager{Objects: backing, CanBind: testCanBindFromViewer(backing)}
	session := model.NodeIdentity{Tenant: "acme", NodeID: nodeRec.ID, Workload: owner}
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
