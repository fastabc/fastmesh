package onboarding

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestSharedTokenConcurrentJoin64(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	backing := memory.New()
	m := New(backing)
	created, err := m.CreateRegistration(ctx, RegistrationTokenRequest{Tenant: "default", MaxUses: 64})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 64
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var reqID [16]byte
			_, _ = rand.Read(reqID[:])
			workload := spiffeid.RequireFromString(fmt.Sprintf("spiffe://test/worker-%02d", idx))
			<-start
			_, err := m.Register(ctx, created.Raw, workload.String(), hex.EncodeToString(reqID[:]), func(tok Token) (model.Node, error) {
				return model.Node{
					ID:         fmt.Sprintf("node-%02d", idx),
					Tenant:     tok.Tenant,
					WorkloadID: workload,
					Intent:     model.IntentActive,
				}, nil
			})
			errs <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent join failed: %v", err)
		}
	}
	tok, err := m.Get(ctx, created.Token.ID)
	if err != nil {
		t.Fatal(err)
	}
	if tok.Uses != workers {
		t.Fatalf("token uses = %d, want %d", tok.Uses, workers)
	}
}
