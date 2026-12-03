package discovery

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	dv "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestPlanCapabilityGateUsesEnrolledNodeAcrossAllEntrances(t *testing.T) {
	for _, typeURL := range []string{model.PlanTypeURL} {
		t.Run(typeURL, func(t *testing.T) { testPlanCapabilityGate(t, typeURL) })
	}
}

func testPlanCapabilityGate(t *testing.T, typeURL string) {
	capability := model.PlanCapability
	var enrolled atomic.Bool
	var builds atomic.Int64
	server := New(Config{
		DefaultTypeURL: "example.v1.AgentRuntimeSnapshot",
		Authorize: func(_ context.Context, id, tenant string) (Session, error) {
			node := &discoveryv1.Node{Id: id}
			if enrolled.Load() {
				node.Capabilities = append(node.Capabilities, capability)
			}
			return Session{Identity: model.NodeIdentity{Tenant: "default", NodeID: id, Workload: spiffeid.RequireFromString("spiffe://test/orders")}, Node: node}, nil
		},
		Watch: func(context.Context, Session, string) (<-chan struct{}, error) { return nil, nil },
		Builder: BuilderFunc(func(_ context.Context, r BuildRequest) (Artifact, error) {
			builds.Add(1)
			p := model.Plan{Tenant: "default", NodeID: r.Session.Identity.NodeID, Workload: r.Session.Identity.Workload, InputRevision: 1, NotAfter: time.Now().Add(time.Minute)}
			p.TopologyHash = catalog.ComputeTopologyHash(p)
			res, err := fixture.PackPlan(p)
			return Artifact{Revision: p.TopologyHash, Resources: []*discoveryv1.Resource{res}}, err
		}),
	})
	gs := grpc.NewServer()
	discoveryv1.RegisterDiscoveryServer(gs, server)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///plans", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := discoveryv1.NewDiscoveryClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	forged := &discoveryv1.Node{Id: "orders", Capabilities: []string{model.PlanCapability}}
	full, err := client.StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = full.Send(&discoveryv1.DiscoveryRequest{Node: forged, TypeUrl: typeURL}); err != nil {
		t.Fatal(err)
	}
	if _, err = full.Recv(); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unenrolled full received plan: %v", err)
	}
	delta, err := client.DeltaAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = delta.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("delta stream = %v, want Unimplemented", err)
	}
	if _, err = client.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{Node: forged, TypeUrl: typeURL}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unenrolled fetch received plan: %v", err)
	}
	if builds.Load() != 0 {
		t.Fatal("built a plan for an ineligible node")
	}
	enrolled.Store(true)
	full, err = client.StreamAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = full.Send(&discoveryv1.DiscoveryRequest{Node: forged, TypeUrl: typeURL}); err != nil {
		t.Fatal(err)
	}
	response, err := full.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if response.TypeUrl != typeURL || len(response.Resources) != 1 {
		t.Fatalf("wrong envelope: %+v", response)
	}
	_, err = planwire.DecodePlan(response.Resources[0])
	if err != nil {
		t.Fatal(err)
	}
	delta, err = client.DeltaAggregatedResources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := delta.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("enrolled delta = %v, want Unimplemented", err)
	}
	if response, err := client.FetchSnapshot(ctx, &discoveryv1.FetchSnapshotRequest{Node: forged, TypeUrl: typeURL}); err != nil || response.TypeUrl != typeURL {
		t.Fatalf("enrolled fetch: %+v %v", response, err)
	}
}

func TestCoalesceBoundsContinuousChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCoalescer(50 * time.Millisecond)
		defer c.stop()
		for range 3 {
			c.schedule()
			for range 4 {
				time.Sleep(10 * time.Millisecond)
				c.schedule()
			}
			select {
			case <-c.ch:
				t.Fatal("early push")
			default:
			}
			time.Sleep(10 * time.Millisecond)
			select {
			case <-c.ch:
				c.fired()
			default:
				t.Fatal("continuous changes postponed window")
			}
		}
	})
}

type coalesceStream struct {
	grpc.ServerStream
	ctx       context.Context
	requests  chan *dv.DiscoveryRequest
	responses chan *dv.DiscoveryResponse
}

func (s *coalesceStream) Context() context.Context { return s.ctx }
func (s *coalesceStream) Recv() (*dv.DiscoveryRequest, error) {
	select {
	case req := <-s.requests:
		return req, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}
func (s *coalesceStream) Send(resp *dv.DiscoveryResponse) error {
	select {
	case s.responses <- resp:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestContinuousChangesReachStreamsAndPreservePendingAck(t *testing.T) {
	for _, nack := range []bool{false, true} {
		t.Run(fmt.Sprintf("full/nack=%v", nack), func(t *testing.T) {
			checkCoalesceStream(t, &dv.DiscoveryRequest{Node: &dv.Node{Id: "n"}}, func(r *dv.DiscoveryResponse) *dv.DiscoveryRequest {
				ack := &dv.DiscoveryRequest{ResponseNonce: r.Nonce, VersionInfo: r.VersionInfo}
				if nack {
					ack.ErrorDetail = &rpcstatus.Status{Message: "rejected"}
				}
				return ack
			})
		})
	}
}

func checkCoalesceStream(t *testing.T, first *dv.DiscoveryRequest, ack func(*dv.DiscoveryResponse) *dv.DiscoveryRequest) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := &coalesceStream{ctx: ctx, requests: make(chan *dv.DiscoveryRequest, 2), responses: make(chan *dv.DiscoveryResponse, 8)}
		changes := make(chan struct{}, 1)
		var revision atomic.Int64
		s := New(Config{HeartbeatInterval: time.Hour, CoalesceWindow: 50 * time.Millisecond,
			Authorize: func(context.Context, string, string) (Session, error) {
				return Session{Identity: model.NodeIdentity{Tenant: "default", NodeID: "n"}, Node: &dv.Node{Id: "n"}}, nil
			},
			Watch: func(context.Context, Session, string) (<-chan struct{}, error) { return changes, nil },
			Builder: BuilderFunc(func(context.Context, BuildRequest) (Artifact, error) {
				return Artifact{Revision: fmt.Sprint(revision.Load())}, nil
			}),
		})
		stream.requests <- first
		done := make(chan error, 1)
		go func() { done <- s.runFullSession(stream) }()
		initial := <-stream.responses
		stream.requests <- ack(initial)
		go func() {
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					revision.Add(1)
					select {
					case changes <- struct{}{}:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
		time.Sleep(70 * time.Millisecond)
		synctest.Wait()
		var next *dv.DiscoveryResponse
		select {
		case next = <-stream.responses:
		default:
			t.Fatal("continuous churn postponed first window")
		}
		// Multiple subsequent windows become dirty while this response is pending.
		time.Sleep(120 * time.Millisecond)
		synctest.Wait()
		select {
		case <-stream.responses:
			t.Fatal("sent past pending ACK")
		default:
		}
		stream.requests <- ack(next)
		synctest.Wait()
		select {
		case <-stream.responses:
		default:
			t.Fatal("dirty revision not sent after ACK/NACK")
		}
		cancel()
		<-done
	})
}

func TestStreamsSkipUnchangedRevisionAndRenewOnHeartbeat(t *testing.T) {
	for _, heartbeat := range []bool{false, true} {
		t.Run(map[bool]string{false: "full/changes", true: "full/heartbeat"}[heartbeat], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			changes := make(chan struct{}, 1)
			built := make(chan struct{}, 16)
			responses := make(chan string, 16)
			var signatures atomic.Int32
			var revision atomic.Value
			revision.Store("r1")
			interval := time.Hour
			if heartbeat {
				interval = 20 * time.Millisecond
			}
			s := New(Config{HeartbeatInterval: interval, CoalesceWindow: time.Millisecond,
				Authorize: func(_ context.Context, id, _ string) (Session, error) {
					return Session{Identity: model.NodeIdentity{Tenant: "default", NodeID: id}, Node: &discoveryv1.Node{Id: id}}, nil
				},
				Watch: func(context.Context, Session, string) (<-chan struct{}, error) { return changes, nil },
				Builder: BuilderFunc(func(context.Context, BuildRequest) (Artifact, error) {
					built <- struct{}{}
					return Artifact{Revision: revision.Load().(string), Sign: func(context.Context) (*discoveryv1.SnapshotSignature, error) { signatures.Add(1); return nil, nil }}, nil
				}),
			})
			gs := grpc.NewServer()
			discoveryv1.RegisterDiscoveryServer(gs, s)
			lis := bufconn.Listen(1 << 16)
			go func() { _ = gs.Serve(lis) }()
			defer gs.Stop()
			conn, err := grpc.NewClient("passthrough:///revision", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			client := discoveryv1.NewDiscoveryClient(conn)
			stream, err := client.StreamAggregatedResources(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.Send(&discoveryv1.DiscoveryRequest{Node: &discoveryv1.Node{Id: "n"}}); err != nil {
				t.Fatal(err)
			}
			go func() {
				for {
					r, err := stream.Recv()
					if err != nil {
						return
					}
					if stream.Send(&discoveryv1.DiscoveryRequest{ResponseNonce: r.Nonce, VersionInfo: r.VersionInfo}) != nil {
						return
					}
					responses <- r.VersionInfo
				}
			}()
			receive := func(want string) {
				t.Helper()
				select {
				case got := <-responses:
					if got != want {
						t.Fatalf("revision=%s want=%s", got, want)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			receive("r1")
			<-built
			if heartbeat {
				receive("r1")
				receive("r1")
				return
			}
			for range 3 {
				changes <- struct{}{}
				select {
				case <-built:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				select {
				case got := <-responses:
					t.Fatalf("unchanged revision pushed again: %s", got)
				case <-time.After(25 * time.Millisecond):
				}
			}
			if got := signatures.Load(); got != 1 {
				t.Fatalf("unchanged notifications signed %d times", got)
			}
			revision.Store("r2")
			changes <- struct{}{}
			receive("r2")
			if got := signatures.Load(); got != 2 {
				t.Fatalf("changed revision signatures=%d", got)
			}
		})
	}
}

func TestHeartbeatSkipsNackedVersion(t *testing.T) {
	t.Parallel()

	var authCalls atomic.Int32
	var revoked atomic.Bool
	server := New(Config{
		DefaultTypeURL:    model.PlanTypeURL,
		HeartbeatInterval: 30 * time.Millisecond,
		AckTimeout:        2 * time.Second,
		Authorize: func(_ context.Context, id, _ string) (Session, error) {
			authCalls.Add(1)
			if revoked.Load() {
				return Session{}, status.Error(codes.PermissionDenied, "node revoked")
			}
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
				Tenant:        "default",
				NodeID:        r.Session.Identity.NodeID,
				Workload:      r.Session.Identity.Workload,
				InputRevision: 1,
				NotAfter:      time.Now().Add(time.Minute),
			}
			p.TopologyHash = catalog.ComputeTopologyHash(p)
			res, err := fixture.PackPlan(p)
			return Artifact{Revision: p.TopologyHash, Resources: []*discoveryv1.Resource{res}}, err
		}),
	})

	gs := grpc.NewServer()
	discoveryv1.RegisterDiscoveryServer(gs, server)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///nack-skip",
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
	if err := stream.Send(&discoveryv1.DiscoveryRequest{
		Node:          reqNode,
		TypeUrl:       model.PlanTypeURL,
		ResponseNonce: first.GetNonce(),
		ErrorDetail:   &rpcstatus.Status{Code: int32(codes.InvalidArgument), Message: "rejected"},
	}); err != nil {
		t.Fatalf("send NACK: %v", err)
	}

	recvCh := make(chan struct {
		resp *discoveryv1.DiscoveryResponse
		err  error
	}, 1)
	go func() {
		r, err := stream.Recv()
		recvCh <- struct {
			resp *discoveryv1.DiscoveryResponse
			err  error
		}{r, err}
	}()

	baselineAuth := authCalls.Load()
	deadline := time.Now().Add(time.Second)
	for authCalls.Load() < baselineAuth+3 {
		select {
		case got := <-recvCh:
			t.Fatalf("heartbeat unexpectedly resent NACKed version (resp=%v err=%v)", got.resp, got.err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected >= 3 heartbeat reauthorizations, got %d", authCalls.Load()-baselineAuth)
		}
	}

	revoked.Store(true)
	select {
	case got := <-recvCh:
		if status.Code(got.err) != codes.PermissionDenied {
			t.Fatalf("revoked stream err=%v, want PermissionDenied", got.err)
		}
	case <-ctx.Done():
		t.Fatal("revoked stream was not terminated by heartbeat reauthorization")
	}
}

func TestHeartbeatDuringPendingAckRefreshesAfterAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := &coalesceStream{
			ctx:       ctx,
			requests:  make(chan *dv.DiscoveryRequest, 4),
			responses: make(chan *dv.DiscoveryResponse, 4),
		}
		s := New(Config{
			HeartbeatInterval: 40 * time.Millisecond,
			AckTimeout:        time.Second,
			Authorize: func(context.Context, string, string) (Session, error) {
				return Session{Identity: model.NodeIdentity{Tenant: "default", NodeID: "n"}, Node: &dv.Node{Id: "n"}}, nil
			},
			Watch: func(context.Context, Session, string) (<-chan struct{}, error) { return nil, nil },
			Builder: BuilderFunc(func(context.Context, BuildRequest) (Artifact, error) {
				return Artifact{Revision: "v1"}, nil
			}),
		})
		stream.requests <- &dv.DiscoveryRequest{Node: &dv.Node{Id: "n"}}
		done := make(chan error, 1)
		go func() { done <- s.runFullSession(stream) }()

		first := <-stream.responses
		// Let one heartbeat tick while the first push is still unacknowledged.
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		select {
		case unexpected := <-stream.responses:
			t.Fatalf("pushed while ACK pending: %+v", unexpected)
		default:
		}

		// ACK the first push; the pending heartbeat must immediately trigger a forced refresh.
		stream.requests <- &dv.DiscoveryRequest{ResponseNonce: first.Nonce, VersionInfo: first.VersionInfo}
		synctest.Wait()
		select {
		case refreshed := <-stream.responses:
			if refreshed.VersionInfo != "v1" || refreshed.Nonce == first.Nonce {
				t.Fatalf("unexpected refreshed response: %+v", refreshed)
			}
		default:
			t.Fatal("heartbeat during pending ACK did not force refresh after ACK")
		}
		cancel()
		<-done
	})
}
