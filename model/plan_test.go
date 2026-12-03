package model

import (
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestPlanLoadedEmptyAndDeadlineHash(t *testing.T) {
	p := Plan{Tenant: "default", NodeID: "orders", Workload: spiffeid.RequireFromString("spiffe://test/orders"), InputRevision: 1, NotAfter: time.Now().Add(time.Minute)}
	if !p.Valid() {
		t.Fatal("loaded empty plan invalid")
	}
}
