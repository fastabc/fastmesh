package enrollment

import (
	"context"
	"errors"
	"fmt"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
)

func TestMaxUsesConcurrentConsumption(t *testing.T) {
	s := memory.New()
	a, b := New(s), New(s)
	token, err := a.Create(context.Background(), CreateRequest{MaxUses: 3, Ephemeral: true})
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := a
			if i%2 == 1 {
				m = b
			}
			node, err := m.Register(context.Background(), token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", i+1), func(tok Token) (model.Node, error) {
				return model.Node{
					ID:        fmt.Sprintf("node-%d", i),
					Tenant:    tok.Tenant,
					Workload:  spiffeid.RequireFromString("spiffe://test/app"),
					Ephemeral: tok.Ephemeral,
					Intent:    model.IntentActive,
				}, nil
			})
			if err == nil {
				accepted.Add(1)
				if !node.Ephemeral {
					t.Error("lost ephemeral bit")
				}
			} else if !errors.Is(err, ErrExhaustedToken) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 3 {
		t.Fatalf("accepted=%d", accepted.Load())
	}
	build := func(tok Token) (model.Node, error) {
		return model.Node{ID: "node-extra", Tenant: tok.Tenant, Workload: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
	}
	if _, err := a.Register(context.Background(), token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", 100), build); !errors.Is(err, ErrExhaustedToken) {
		t.Fatalf("exhausted token registered: %v", err)
	}
	if err := a.Revoke(context.Background(), token.Token.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Register(context.Background(), token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", 101), build); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("revoked token registered: %v", err)
	}
}
