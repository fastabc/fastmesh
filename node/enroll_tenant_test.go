package node

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/policy/state"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type tenantBootstrapServer struct {
	registrationv1.UnimplementedRegistrationServiceServer
	tenant string
}

func (s *tenantBootstrapServer) RegisterNode(_ context.Context, _ *registrationv1.RegisterNodeRequest) (*registrationv1.RegisterNodeResponse, error) {
	return &registrationv1.RegisterNodeResponse{
		NodeId:      "node-mismatch",
		TrustDomain: "test",
		Tenant:      s.tenant,
	}, nil
}

func TestEnrollRejectsTenantMismatch(t *testing.T) {
	buf := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	registrationv1.RegisterRegistrationServiceServer(gs, &tenantBootstrapServer{tenant: "other-tenant"})
	go func() { _ = gs.Serve(buf) }()
	defer gs.Stop()

	cc, err := grpc.NewClient("passthrough:///bootstrap",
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
	err = n.enroll(context.Background(), spiffeid.RequireFromString("spiffe://test/orders"), nil)
	if !errors.Is(err, ErrDenied) {
		t.Fatalf("enroll with mismatched tenant err=%v, want ErrDenied", err)
	}
	if _, err := st.LoadNodeID(); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("mismatched enrollment persisted node ID: err=%v", err)
	}
}
