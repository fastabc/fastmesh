package node

import (
	"context"
	"net"
	"testing"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type dummySVIDSource struct{ id spiffeid.ID }

func (d dummySVIDSource) GetSVID(context.Context) (spiffe.SVID, error) {
	return spiffe.SVID{ID: d.id}, nil
}

func TestWithControlOnlySkipsListenAddrValidation(t *testing.T) {
	src := dummySVIDSource{id: spiffeid.RequireFromString("spiffe://example.org/agent/edge-1")}

	// ControlOnly must succeed even with an empty ListenAddress.
	n, err := New(Config{
		Identity:             src,
		ControllerAddrs:      []string{"127.0.0.1:9443"},
		AllowedControllerIDs: []string{"spiffe://example.org/controller/ctrl-1"},
		Tenant:               "default",
		StateDir:             t.TempDir(),
		ListenAddress:        "",
	}, WithControlOnly())
	if err != nil {
		t.Fatalf("New(WithControlOnly) = %v, want nil", err)
	}
	if !n.cfg.ControlOnly {
		t.Fatal("expected ControlOnly=true")
	}
	if err := n.EnableMeshPlan(context.Background()); err == nil {
		t.Fatal("EnableMeshPlan before Start should fail")
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if err := n.EnableMeshPlan(context.Background()); err != net.ErrClosed {
		t.Fatalf("EnableMeshPlan after Close = %v, want net.ErrClosed", err)
	}
}
