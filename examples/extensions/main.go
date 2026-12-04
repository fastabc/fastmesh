// extensions demonstrates Phase 1–3 opt-in FastMesh capabilities in one
// self-contained process:
//   - Phase 1: MeshHTTPClient (*.mesh hostname routing)
//   - Phase 2: Endpoints / WatchService / DialInstance, CallerFromContext,
//              HeaderRoutes (lane routing), and node-local RateLimit
//   - Phase 3: Control-plane App Extension Channel (WithGRPCRegistrars +
//              PeerIDFromContext + AuthorizeNode <-> InvokeControl / ControlConn)
//              and Pluggable Underlay Transport (WithTransport)
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const trustDomain = "example.test"

// countingTransport wraps standard-library TCP while counting underlay calls.
// FastMesh still enforces SPIFFE mTLS, owner verification, and circuit breaking
// on top of every connection returned by Transport.
type countingTransport struct {
	listens atomic.Int32
	dials   atomic.Int32
}

func (t *countingTransport) Listen(ctx context.Context, network, addr string) (net.Listener, error) {
	t.listens.Add(1)
	return (&net.ListenConfig{}).Listen(ctx, network, addr)
}

func (t *countingTransport) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	t.dials.Add(1)
	return (&net.Dialer{}).DialContext(ctx, network, addr)
}

// Custom host control-plane gRPC service registered via controller.WithGRPCRegistrars.
type featureFlagServer interface {
	GetFlag(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error)
}

type featureFlagService struct {
	ctrl *controller.Controller
}

func (s *featureFlagService) GetFlag(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	peerID, err := controller.PeerIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := s.ctrl.AuthorizeNode(ctx, req.GetValue()); err != nil {
		return nil, err
	}
	return wrapperspb.String("canary_enabled=true caller=" + peerID.String()), nil
}

var featureFlagDesc = grpc.ServiceDesc{
	ServiceName: "example.FeatureFlags",
	HandlerType: (*featureFlagServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "GetFlag",
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(wrapperspb.StringValue)
			if err := dec(in); err != nil {
				return nil, err
			}
			if interceptor == nil {
				return srv.(featureFlagServer).GetFlag(ctx, in)
			}
			info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/example.FeatureFlags/GetFlag"}
			return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
				return srv.(featureFlagServer).GetFlag(ctx, req.(*wrapperspb.StringValue))
			})
		},
	}},
}

type staticSource struct{ svid spiffe.SVID }

func (s staticSource) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	workDir, err := os.MkdirTemp("", "fastmesh-extensions-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(workDir)

	issuer, err := newIssuer()
	if err != nil {
		return err
	}
	ctrlID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/controller")
	stableID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/workload/checkout-stable")
	canaryID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/workload/checkout-canary")
	gatewayID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/workload/gateway")

	ctrlSrc, err := issueIdentity(ctx, issuer, ctrlID)
	if err != nil {
		return err
	}
	stableSrc, err := issueIdentity(ctx, issuer, stableID)
	if err != nil {
		return err
	}
	canarySrc, err := issueIdentity(ctx, issuer, canaryID)
	if err != nil {
		return err
	}
	gatewaySrc, err := issueIdentity(ctx, issuer, gatewayID)
	if err != nil {
		return err
	}

	// 1. Start Controller with a custom host gRPC service via WithGRPCRegistrars.
	backing := memory.New()
	flagSvc := &featureFlagService{}
	ctrl, err := controller.New(controller.Config{
		ID:                "extensions-controller",
		Objects:           backing,
		Leases:            backing,
		Identity:          ctrlSrc,
		TrustDomain:       trustDomain,
		EndpointTTL:       5 * time.Second,
		PlanValidity:      30 * time.Second,
		ReconcileInterval: 50 * time.Millisecond,
	}, controller.WithGRPCRegistrars(func(gs *grpc.Server) {
		gs.RegisterService(&featureFlagDesc, flagSvc)
	}))
	if err != nil {
		return err
	}
	flagSvc.ctrl = ctrl

	ctrlLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	serveCtx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrl.Serve(serveCtx, ctrlLis) }()
	defer func() { stopCtrl(); <-ctrlDone }()
	for !ctrl.Active() {
		select {
		case err := <-ctrlDone:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}

	// 2. Apply topology with HeaderRoutes (X-Lane: canary -> canaryID) and RateLimit.
	if err := ctrl.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:       "checkout",
			RequiresL7: true,
			Ports:      []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
			Providers:  []string{stableID.String(), canaryID.String()},
			Allow: []controller.AllowRule{{
				Name:   "gateway-checkout",
				From:   gatewayID.String(),
				Port:   "http",
				Method: http.MethodGet,
				Path:   "/checkout",
			}},
			Traffic: &model.TrafficConfig{
				HeaderRoutes: []model.HeaderRoute{{
					Header: "X-Lane",
					Exact:  "canary",
					Owner:  canaryID,
				}},
				RateLimit: &model.RateLimitPolicy{
					RequestsPerSecond: 100,
					Burst:             10,
				},
			},
		}},
	}); err != nil {
		return err
	}

	// 3. Open Nodes with a pluggable underlay Transport (WithTransport).
	underlay := &countingTransport{}
	openNode := func(name string, src spiffe.Source) (*node.Node, error) {
		tok, err := ctrl.CreateRegistrationToken(ctx, controller.RegistrationTokenRequest{Tenant: model.DefaultTenant})
		if err != nil {
			return nil, err
		}
		return node.Open(ctx, src,
			node.WithController(ctrlLis.Addr().String(), ctrlID.String()),
			node.WithTrustDomain(trustDomain),
			node.WithRegistrationToken(tok.Raw),
			node.WithStateDir(filepath.Join(workDir, name)),
			node.WithTimeouts(2*time.Second, 2*time.Second, time.Second),
			node.WithTransport(underlay),
		)
	}

	stableNode, err := openNode("stable", stableSrc)
	if err != nil {
		return err
	}
	defer stableNode.Close()

	canaryNode, err := openNode("canary", canarySrc)
	if err != nil {
		return err
	}
	defer canaryNode.Close()

	gatewayNode, err := openNode("gateway", gatewaySrc)
	if err != nil {
		return err
	}
	defer gatewayNode.Close()

	// 4. Call the host's custom control-plane gRPC service via Node.InvokeControl.
	var flagResp wrapperspb.StringValue
	if err := gatewayNode.InvokeControl(ctx, "/example.FeatureFlags/GetFlag",
		wrapperspb.String(gatewayNode.Status().NodeID), &flagResp); err != nil {
		return fmt.Errorf("InvokeControl: %w", err)
	}
	fmt.Printf("control-extension: %s\n", flagResp.GetValue())

	// 5. Serve checkout on both stable and canary providers, reading CallerFromContext.
	ref := node.ServiceRef{Service: "checkout", Port: "http"}
	serveLane := func(n *node.Node, lane string) (*node.Listener, error) {
		return n.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			caller, ok := node.CallerFromContext(r.Context())
			if !ok {
				http.Error(w, "missing caller", http.StatusInternalServerError)
				return
			}
			_, _ = fmt.Fprintf(w, "lane=%s caller=%s", lane, caller.WorkloadID.Path())
		}))
	}
	stableLis, err := serveLane(stableNode, "stable")
	if err != nil {
		return err
	}
	defer stableLis.Close()
	canaryLis, err := serveLane(canaryNode, "canary")
	if err != nil {
		return err
	}
	defer canaryLis.Close()

	// 6. Watch local endpoint discovery until both instances appear.
	watchCtx, cancelWatch := context.WithTimeout(ctx, 5*time.Second)
	defer cancelWatch()
	var eps []node.ServiceEndpoint
	for snap := range gatewayNode.WatchService(watchCtx, ref) {
		if len(snap) == 2 {
			eps = snap
			cancelWatch()
			break
		}
	}
	if len(eps) != 2 {
		return fmt.Errorf("expected 2 endpoints from WatchService, got %d", len(eps))
	}
	fmt.Printf("watch-service: discovered=%d\n", len(eps))

	// 7. Route via MeshHTTPClient (*.mesh) with X-Lane: canary header routing.
	meshClient := gatewayNode.MeshHTTPClient(node.WithHTTPVersion(node.HTTP1))
	defer meshClient.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://checkout.mesh/checkout", nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Lane", "canary")
	resp, err := meshClient.Do(req)
	if err != nil {
		return err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return err
	}
	fmt.Printf("header-route: status=%d %s\n", resp.StatusCode, string(body))

	// 8. Dial a specific instance directly via DialInstance (for stateful / consistent-hash routing).
	directConn, err := gatewayNode.DialInstance(ctx, ref, eps[0].InstanceID)
	if err != nil {
		return fmt.Errorf("DialInstance: %w", err)
	}
	peerID, _ := node.PeerID(directConn)
	_ = directConn.Close()
	fmt.Printf("dial-instance: instance=%s peer=%s\n", eps[0].InstanceID, peerID.Path())

	// Confirm custom underlay Transport was invoked for all data-plane traffic.
	if underlay.listens.Load() < 2 || underlay.dials.Load() < 2 {
		return fmt.Errorf("unexpected underlay counts: listens=%d dials=%d", underlay.listens.Load(), underlay.dials.Load())
	}
	fmt.Printf("underlay-transport: listens=%d dials=%d\n", underlay.listens.Load(), underlay.dials.Load())

	// Confirm unauthorized method on the extension channel returns Unimplemented cleanly.
	err = gatewayNode.ControlConn().Invoke(ctx, "/example.FeatureFlags/Unknown", wrapperspb.String("x"), &flagResp)
	if status.Code(err) != codes.Unimplemented && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("unexpected error for unknown extension RPC: %v", err)
	}
	return nil
}

func newIssuer() (spiffe.X509Issuer, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return spiffe.X509Issuer{}, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		return spiffe.X509Issuer{}, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return spiffe.X509Issuer{}, err
	}
	return spiffe.X509Issuer{Chain: []*x509.Certificate{cert}, Key: key, TTL: time.Hour}, nil
}

func issueIdentity(ctx context.Context, issuer spiffe.X509Issuer, id spiffeid.ID) (spiffe.Source, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	chain, err := issuer.IssueSVID(ctx, id, pub)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return nil, err
	}
	return staticSource{svid: spiffe.SVID{
		ID:        id,
		NotBefore: leaf.NotBefore,
		NotAfter:  leaf.NotAfter,
		CertChain: chain,
		Bundle:    [][]byte{issuer.Chain[0].Raw},
		Key:       key,
	}}, nil
}
