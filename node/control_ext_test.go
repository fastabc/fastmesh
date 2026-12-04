package node

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type testAppConfigServer interface {
	GetFlag(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error)
	WatchFlags(*wrapperspb.StringValue, grpc.ServerStream) error
}

type appConfigService struct {
	ctrl          *controller.Controller
	allowedCaller spiffeid.ID
	watchStarted  chan struct{}
}

func (s *appConfigService) GetFlag(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	peerID, err := controller.PeerIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if peerID != s.allowedCaller {
		return nil, status.Errorf(codes.PermissionDenied, "caller %s not allowed", peerID)
	}
	if _, err := s.ctrl.AuthorizeNode(ctx, req.GetValue()); err != nil {
		return nil, err
	}
	return wrapperspb.String("flag=on:" + peerID.String()), nil
}

func (s *appConfigService) WatchFlags(req *wrapperspb.StringValue, stream grpc.ServerStream) error {
	peerID, err := controller.PeerIDFromContext(stream.Context())
	if err != nil {
		return err
	}
	if peerID != s.allowedCaller {
		return status.Error(codes.PermissionDenied, "caller not allowed")
	}
	if _, err := s.ctrl.AuthorizeNode(stream.Context(), req.GetValue()); err != nil {
		return err
	}
	if err := stream.SendMsg(wrapperspb.String("rev-1")); err != nil {
		return err
	}
	if s.watchStarted != nil {
		select {
		case s.watchStarted <- struct{}{}:
		default:
		}
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

var testAppConfigServiceDesc = grpc.ServiceDesc{
	ServiceName: "fastmesh.test.AppConfig",
	HandlerType: (*testAppConfigServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "GetFlag",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(wrapperspb.StringValue)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(testAppConfigServer).GetFlag(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/fastmesh.test.AppConfig/GetFlag"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(testAppConfigServer).GetFlag(ctx, req.(*wrapperspb.StringValue))
				})
			},
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "WatchFlags",
			ServerStreams: true,
			Handler: func(srv any, stream grpc.ServerStream) error {
				in := new(wrapperspb.StringValue)
				if err := stream.RecvMsg(in); err != nil {
					return err
				}
				return srv.(testAppConfigServer).WatchFlags(in, stream)
			},
		},
	},
}

func TestControlExtensionChannelAuthFailoverAndClose(t *testing.T) {
	issue, _ := lifecycleIssuer(t)
	allowedID, deniedID, controllerID := issue("orders", 2), issue("payments", 3), issue("controller", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	backing := memory.New()
	svc := &appConfigService{
		allowedCaller: allowedID.svid.ID,
		watchStarted:  make(chan struct{}, 1),
	}
	c, err := controller.New(
		controller.Config{
			ID:                "ext-ctrl",
			Objects:           backing,
			Leases:            backing,
			Identity:          controllerID,
			TrustDomain:       "test",
			EndpointTTL:       3 * time.Second,
			PlanValidity:      5 * time.Second,
			ReconcileInterval: 10 * time.Millisecond,
		},
		controller.WithDiscovery(controller.DiscoveryConfig{HeartbeatInterval: 50 * time.Millisecond}),
		controller.WithGRPCRegistrars(func(gs *grpc.Server) {
			gs.RegisterService(&testAppConfigServiceDesc, svc)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	svc.ctrl = c

	// Allocate a dead port first to verify controller failover across ControllerAddrs.
	deadLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLis.Addr().String()
	_ = deadLis.Close()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Serve(cctx, lis) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	waitUntil(t, ctx, c.Active)

	startNode := func(id lifecycleIdentity, addrs []string) *Node {
		t.Helper()
		token, err := c.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: "default"})
		if err != nil {
			t.Fatal(err)
		}
		n, err := New(Config{
			Identity:             id,
			ControllerAddrs:      addrs,
			AllowedControllerIDs: []string{controllerID.svid.ID.String()},
			TrustDomain:          "test",
			Tenant:               "default",
			RegistrationToken:    token.Raw,
			StateDir:             t.TempDir(),
			ConnectTimeout:       300 * time.Millisecond,
			DrainTimeout:         time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Calling before Start must fail with net.ErrClosed.
		var pre wrapperspb.StringValue
		if err := n.InvokeControl(ctx, "/fastmesh.test.AppConfig/GetFlag", wrapperspb.String("x"), &pre); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("InvokeControl before Start err=%v, want net.ErrClosed", err)
		}
		if err := n.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}

	// Pass [deadAddr, liveAddr] to test transparent failover on InvokeControl.
	allowedNode := startNode(allowedID, []string{deadAddr, lis.Addr().String()})
	deniedNode := startNode(deniedID, []string{lis.Addr().String()})

	// 1. Authorized node succeeds via InvokeControl.
	var reply wrapperspb.StringValue
	if err := allowedNode.InvokeControl(ctx, "/fastmesh.test.AppConfig/GetFlag", wrapperspb.String(allowedNode.Status().NodeID), &reply); err != nil {
		t.Fatalf("InvokeControl allowed: %v", err)
	}
	want := "flag=on:" + allowedID.svid.ID.String()
	if reply.GetValue() != want {
		t.Fatalf("reply=%q, want %q", reply.GetValue(), want)
	}

	// 2. Unauthorized workload SPIFFE ID gets PermissionDenied.
	var deniedReply wrapperspb.StringValue
	err = deniedNode.ControlConn().Invoke(ctx, "/fastmesh.test.AppConfig/GetFlag", wrapperspb.String(deniedNode.Status().NodeID), &deniedReply)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized Invoke err=%v, want PermissionDenied", err)
	}

	// 3. Managed ControlConn does not expose Close() and supports server streaming.
	if _, ok := allowedNode.ControlConn().(interface{ Close() error }); ok {
		t.Fatal("ControlConn must not expose Close()")
	}
	stream, err := allowedNode.NewControlStream(ctx, &testAppConfigServiceDesc.Streams[0], "/fastmesh.test.AppConfig/WatchFlags")
	if err != nil {
		t.Fatalf("NewControlStream: %v", err)
	}
	if err := stream.SendMsg(wrapperspb.String(allowedNode.Status().NodeID)); err != nil {
		t.Fatalf("stream.SendMsg: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("stream.CloseSend: %v", err)
	}
	var first wrapperspb.StringValue
	if err := stream.RecvMsg(&first); err != nil {
		t.Fatalf("stream.RecvMsg: %v", err)
	}
	if first.GetValue() != "rev-1" {
		t.Fatalf("first stream msg=%q, want rev-1", first.GetValue())
	}

	// 4. Disabling the node causes AuthorizeNode to reject subsequent calls.
	if err := c.DisableNode(ctx, allowedNode.Status().NodeID); err != nil {
		t.Fatalf("DisableNode: %v", err)
	}
	err = allowedNode.InvokeControl(ctx, "/fastmesh.test.AppConfig/GetFlag", wrapperspb.String(allowedNode.Status().NodeID), &reply)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("disabled node InvokeControl err=%v, want PermissionDenied", err)
	}

	// 5. Closing Node cancels in-flight stream and rejects future calls with net.ErrClosed.
	recvErr := make(chan error, 1)
	go func() {
		var next wrapperspb.StringValue
		recvErr <- stream.RecvMsg(&next)
	}()
	if err := allowedNode.Close(); err != nil {
		t.Fatalf("allowedNode.Close: %v", err)
	}
	select {
	case err := <-recvErr:
		if err == nil {
			t.Fatal("expected stream RecvMsg error after Node.Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight control stream did not cancel after Node.Close")
	}
	if err := allowedNode.InvokeControl(ctx, "/fastmesh.test.AppConfig/GetFlag", wrapperspb.String("x"), &reply); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("InvokeControl after Close err=%v, want net.ErrClosed", err)
	}
	if _, err := allowedNode.NewControlStream(ctx, &testAppConfigServiceDesc.Streams[0], "/fastmesh.test.AppConfig/WatchFlags"); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("NewControlStream after Close err=%v, want net.ErrClosed", err)
	}
}
