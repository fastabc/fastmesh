package discovery

import (
	"context"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"net"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestTransientNACKRecoveredByHeartbeatForcePush(t *testing.T) {
	t.Parallel()

	server := New(Config{
		DefaultTypeURL:    model.PlanTypeURL,
		HeartbeatInterval: 40 * time.Millisecond,
		AckTimeout:        2 * time.Second,
		Authorize: func(_ context.Context, id, _ string) (Session, error) {
			return Session{
				Identity: model.NodeIdentity{
					Tenant:   "default",
					NodeID:   id,
					Workload: spiffeid.RequireFromString("spiffe://test/orders"),
				},
				Node: &discoveryv1.Node{Id: id, Capabilities: []string{model.PlanCapability}},
			}, nil
		},
		Watch: func(context.Context, Session, string) (<-chan struct{}, error) { return nil, nil },
		Builder: BuilderFunc(func(_ context.Context, r BuildRequest) (Artifact, error) {
			p := model.Plan{
				TypeURL:       model.PlanTypeURL,
				Tenant:        "default",
				NodeID:        r.Session.Identity.NodeID,
				Workload:      r.Session.Identity.Workload,
				InputRevision: 1,
				NotAfter:      time.Now().Add(time.Minute),
			}
			p.TopologyHash = catalog.ComputeTopologyHash(p)
			res, err := planwire.PackPlan(p)
			return Artifact{Revision: p.TopologyHash, Resources: []*discoveryv1.Resource{res}}, err
		}),
	})

	gs := grpc.NewServer()
	discoveryv1.RegisterDiscoveryServer(gs, server)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///nack-recovery",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := discoveryv1.NewDiscoveryClient(conn).StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reqNode := &discoveryv1.Node{Id: "orders-1", Capabilities: []string{model.PlanCapability}}
	if err := stream.Send(&discoveryv1.DiscoveryRequest{Node: reqNode, TypeUrl: model.PlanTypeURL}); err != nil {
		t.Fatal(err)
	}

	first, err := stream.Recv()
	if err != nil {
		t.Fatalf("first Recv: %v", err)
	}
	// Simulate a transient local failure via NACK for this version.
	if err := stream.Send(&discoveryv1.DiscoveryRequest{
		Node:          reqNode,
		TypeUrl:       model.PlanTypeURL,
		ResponseNonce: first.GetNonce(),
		ErrorDetail:   &rpcstatus.Status{Code: int32(codes.Internal), Message: "transient disk error"},
	}); err != nil {
		t.Fatalf("send NACK: %v", err)
	}

	// Heartbeat (force=true) must retry the same topology version rather than staying permanently silent.
	second, err := stream.Recv()
	if err != nil {
		t.Fatalf("expected heartbeat retry after transient NACK, got err: %v", err)
	}
	if second.GetVersionInfo() != first.GetVersionInfo() {
		t.Fatalf("retry version=%q, want %q", second.GetVersionInfo(), first.GetVersionInfo())
	}
	if second.GetNonce() == first.GetNonce() {
		t.Fatal("heartbeat retry reused previous nonce")
	}
}
