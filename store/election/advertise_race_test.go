package election_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store/election"
	"github.com/fastabc/fastmesh/store/memory"
)

func TestElectorSetAdvertiseConcurrentWithAcquireAndRenew(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := memory.New()
	e := election.New(st, election.Config{
		LeaseName: "controller",
		Holder:    "c1",
		Advertise: "127.0.0.1:7443",
		TTL:       time.Minute,
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 100 {
			e.SetAdvertise(fmt.Sprintf("127.0.0.1:%d", 8000+i))
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_, _ = e.TryAcquire(ctx)
			_, _ = e.Renew(ctx)
		}
	}()
	wg.Wait()
}
