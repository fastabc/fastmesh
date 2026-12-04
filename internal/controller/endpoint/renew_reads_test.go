package endpoint

import (
	"context"
	"encoding/json"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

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

	m := &Manager{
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
	if _, err := m.Register(ctx, session, Registration{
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
	_ = time.Second
}
