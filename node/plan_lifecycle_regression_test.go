package node

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/fastabc/fastmesh/internal/controller/catalog"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"net"
	"net/http"
	"net/netip"
	"testing"
	"time"

	catalogv1 "github.com/fastabc/fastmesh/api/catalog/v1"
	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/control"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestHAFailoverOnPrimaryDeadlineExceeded(t *testing.T) {
	t.Parallel()

	n := &Node{cfg: Config{ConnectTimeout: time.Second}}
	primary := &fakeCatalogServer{failure: codes.DeadlineExceeded, done: make(chan struct{})}
	standby := &fakeCatalogServer{done: make(chan struct{})}
	for _, server := range []*fakeCatalogServer{primary, standby} {
		lis := bufconn.Listen(1 << 20)
		gs := grpc.NewServer()
		catalogv1.RegisterCatalogServer(gs, server)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		conn, err := grpc.NewClient("passthrough:///ha-failover",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		n.conns = append(n.conns, conn)
	}

	lease, err := n.lease(context.Background(), func(ctx context.Context, client catalogv1.CatalogClient) (*catalogv1.EndpointLease, error) {
		return client.RenewEndpoint(ctx, &catalogv1.EndpointRequest{Generation: 7})
	})
	if err != nil {
		t.Fatalf("expected failover to standby on primary DeadlineExceeded, got err: %v", err)
	}
	if lease == nil {
		t.Fatal("expected non-nil lease from standby controller")
	}
	standby.mu.Lock()
	defer standby.mu.Unlock()
	if len(standby.generations) != 1 || standby.generations[0] != 7 {
		t.Fatalf("standby generations = %v, want [7]", standby.generations)
	}
}

func TestHTTPAutoAdaptsToDelayedGRPCPlanAndRejectsTCP(t *testing.T) {
	t.Parallel()

	clientIdentity, serverIdentity, _ := lifecycleIdentities(t)
	clientID := spiffeid.RequireFromString(clientIdentity.svid.ID.String())
	serverID := spiffeid.RequireFromString(serverIdentity.svid.ID.String())
	rt := dataplane.New(clientIdentity, time.Second)
	n := &Node{runtime: rt, cfg: Config{ConnectTimeout: time.Second}}

	grpcRef := ServiceRef{Service: "rpc", Port: "h2"}
	tcpRef := ServiceRef{Service: "raw", Port: "tcp"}

	// Construct HTTPAuto clients during cold start before any plan is loaded.
	grpcClient := n.HTTPClient(grpcRef)
	tcpClient := n.HTTPClient(tcpRef)

	if _, err := grpcClient.Get("http://rpc.mesh/ping"); !errors.Is(err, ErrPlanUnavailable) {
		t.Fatalf("cold start before plan err = %v, want ErrPlanUnavailable", err)
	}

	// Start a real mTLS + h2c server.
	h2cProto := new(http.Protocols)
	h2cProto.SetUnencryptedHTTP2(true)
	protoCh := make(chan int, 1)
	srvRT := dataplane.New(serverIdentity, time.Second)
	srv := &http.Server{
		Protocols: h2cProto,
		Handler: srvRT.HTTPHandler(grpcRef, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case protoCh <- r.ProtoMajor:
			default:
			}
			w.WriteHeader(http.StatusOK)
		})),
		ConnContext: dataplane.PeerContext,
	}
	clientPlan, srvPlan := runtimePlans(clientID, serverID)
	srvPlan.Inbound = []model.InboundService{{
		Service: "rpc",
		Port:    model.ServicePort{Name: "h2", Number: 8443, Protocol: model.ProtocolGRPC},
		Allow:   []model.InboundAllow{{Source: clientID}},
	}}
	installPlan(t, srvRT, srvPlan)
	lis, err := srvRT.Listen(context.Background(), grpcRef, "127.0.0.1:0", true)
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Close()

	addrPort := netip.MustParseAddrPort(lis.Addr().String())
	now := time.Now().UTC()
	clientPlan.Outbound = []model.OutboundService{
		{
			Service: "rpc",
			Port:    model.ServicePort{Name: "h2", Number: addrPort.Port(), Protocol: model.ProtocolGRPC},
			Endpoints: []model.Endpoint{{
				Tenant:         "default",
				Service:        "rpc",
				Port:           "h2",
				InstanceID:     "i1",
				Owner:          serverID,
				Address:        addrPort,
				Ready:          true,
				Serving:        true,
				Generation:     1,
				LeaseExpiresAt: now.Add(time.Minute),
			}},
		},
		{
			Service: "raw",
			Port:    model.ServicePort{Name: "tcp", Number: 9000, Protocol: model.ProtocolTCP},
			Endpoints: []model.Endpoint{{
				Tenant:         "default",
				Service:        "raw",
				Port:           "tcp",
				InstanceID:     "i2",
				Owner:          serverID,
				Address:        addrPort,
				Ready:          true,
				Serving:        true,
				Generation:     1,
				LeaseExpiresAt: now.Add(time.Minute),
			}},
		},
	}
	installPlan(t, rt, clientPlan)

	// Pre-created HTTPAuto client must now dynamically select h2c (HTTP/2).
	resp, err := grpcClient.Get("http://rpc.mesh/ping")
	if err != nil {
		t.Fatalf("HTTPAuto delayed grpc request failed: %v", err)
	}
	resp.Body.Close()
	if got := <-protoCh; got != 2 {
		t.Fatalf("server observed HTTP/%d, want HTTP/2 (h2c)", got)
	}

	// HTTPAuto must reject raw TCP ports with ErrProtocolMismatch.
	if _, err := tcpClient.Get("http://raw.mesh/ping"); !errors.Is(err, ErrProtocolMismatch) {
		t.Fatalf("HTTPAuto on tcp port err = %v, want ErrProtocolMismatch", err)
	}
}

func TestPlanApplierUpdatesSnapshotRevisionAcrossPlans(t *testing.T) {
	t.Parallel()

	controllerID, identity, roots := lifecycleIdentities(t)
	workload := spiffeid.RequireFromString(identity.svid.ID.String())
	_, p1 := runtimePlans(spiffeid.RequireFromString(controllerID.svid.ID.String()), workload)
	p1.TopologyHash = catalog.ComputeTopologyHash(p1)

	p2 := p1
	p2.InputRevision = p1.InputRevision + 1
	p2.Inbound = append([]model.InboundService(nil), p1.Inbound...)
	extra := p1.Inbound[0]
	extra.Service = "billing"
	p2.Inbound = append(p2.Inbound, extra)
	p2.TopologyHash = catalog.ComputeTopologyHash(p2)
	if p1.TopologyHash == p2.TopologyHash {
		t.Fatal("expected distinct plan hashes")
	}

	signResponse := func(p model.Plan) *discoveryv1.DiscoveryResponse {
		body, err := json.Marshal(planwire.FromPlan(p))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := verify.PlanBodySigningPayload(model.PlanTypeURL, body)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := snapshot.SignPayload(context.Background(), controllerID, payload, nil)
		if err != nil {
			t.Fatal(err)
		}
		return &discoveryv1.DiscoveryResponse{
			TypeUrl:     model.PlanTypeURL,
			VersionInfo: p.TopologyHash,
			Resources: []*discoveryv1.Resource{{
				Name:     p.NodeID,
				Version:  p.TopologyHash,
				Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body},
			}},
			SnapshotSignature: &discoveryv1.SnapshotSignature{
				Algorithm: sig.Algorithm,
				KeyId:     sig.KeyID,
				Value:     sig.Value,
				CertChain: sig.CertChain,
			},
		}
	}

	st := fixture.OpenState(t, t.TempDir())
	rt := dataplane.New(identity, time.Second)
	pipeline := apply.NewPipeline(apply.NewHolder(), st)
	pipeline.AddCommitHook(rt)
	applier, err := control.NewPlanApplier(control.PlanApplierConfig{
		Recipient: model.NodeIdentity{Tenant: p1.Tenant, NodeID: p1.NodeID, Workload: p1.Workload},
		Pipeline:  pipeline,
		HighWater: st.InputRevision,
		Verifier: func(context.Context) (verify.PayloadVerifier, error) {
			return verify.PayloadVerifier{
				Roots:                roots,
				TrustDomain:          spiffeid.RequireTrustDomainFromString("test"),
				AllowedControllerIDs: []string{controllerID.svid.ID.String()},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := applier.AcceptFull(context.Background(), signResponse(p1)); err != nil {
		t.Fatalf("apply p1: %v", err)
	}
	if got := pipeline.Snapshot().Revision; got != snapshot.Revision(p1.TopologyHash) {
		t.Fatalf("after p1 Revision=%q, want %q", got, p1.TopologyHash)
	}
	if err := applier.AcceptFull(context.Background(), signResponse(p2)); err != nil {
		t.Fatalf("apply p2: %v", err)
	}
	if got := pipeline.Snapshot().Revision; got != snapshot.Revision(p2.TopologyHash) {
		t.Fatalf("after p2 Revision=%q, want %q", got, p2.TopologyHash)
	}
}
