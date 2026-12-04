package node

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/internal/node/state"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type tenantRegistrationServer struct {
	registrationv1.UnimplementedRegistrationServiceServer
	tenant   string
	requests chan string
}

func (s *tenantRegistrationServer) RegisterNode(_ context.Context, req *registrationv1.RegisterNodeRequest) (*registrationv1.RegisterNodeResponse, error) {
	s.requests <- req.GetExpectedTenant()
	return &registrationv1.RegisterNodeResponse{
		NodeId:      "node-mismatch",
		TrustDomain: "test",
		Tenant:      s.tenant,
	}, nil
}

func TestRegisterRejectsTenantMismatch(t *testing.T) {
	buf := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	requests := make(chan string, 1)
	registrationv1.RegisterRegistrationServiceServer(gs, &tenantRegistrationServer{tenant: "other-tenant", requests: requests})
	go func() { _ = gs.Serve(buf) }()
	defer gs.Stop()

	cc, err := grpc.NewClient("passthrough:///registration",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return buf.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	st, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	n := &Node{
		cfg: Config{
			Tenant:            "acme",
			RegistrationToken: "fmreg.id.secret",
			ConnectTimeout:    time.Second,
		},
		state: st,
		conns: []*grpc.ClientConn{cc},
	}
	err = n.register(context.Background(), spiffeid.RequireFromString("spiffe://test/orders"), nil)
	if !errors.Is(err, ErrDenied) {
		t.Fatalf("register with mismatched tenant err=%v, want ErrDenied", err)
	}
	if got := <-requests; got != "acme" {
		t.Fatalf("expected tenant = %q, want acme", got)
	}
	if _, err := st.LoadNodeID(); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("mismatched registration persisted node ID: err=%v", err)
	}
}
