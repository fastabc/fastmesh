package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	endpointv1 "github.com/fastabc/fastmesh/api/endpoint/v1"
	registrationv1 "github.com/fastabc/fastmesh/api/registration/v1"
	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/internal/protocol/planwire"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node/control"
	"github.com/fastabc/fastmesh/policy/apply"
	"github.com/fastabc/fastmesh/policy/snapshot"
	"github.com/fastabc/fastmesh/policy/verify"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/fastabc/fastmesh/test/fixture"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestPlanApplierPersistsWatermarkAndRejectsInvalidEnvelopes(t *testing.T) {
	for _, typeURL := range []string{model.PlanTypeURL} {
		t.Run(typeURL, func(t *testing.T) { testPlanApplierPersistsWatermark(t, typeURL) })
	}
}

func testPlanApplierPersistsWatermark(t *testing.T, typeURL string) {
	ctx := context.Background()
	controllerID, workloadID, roots := lifecycleIdentities(t)
	recipient := model.NodeIdentity{Tenant: "default", NodeID: "node-payments", WorkloadID: spiffeid.RequireFromString(workloadID.svid.ID.String())}
	st := fixture.OpenState(t, t.TempDir())
	verifier := func(context.Context) (verify.PayloadVerifier, error) {
		return verify.PayloadVerifier{Roots: roots, TrustDomain: spiffeid.RequireTrustDomainFromString("test"), AllowedControllerIDs: []string{controllerID.svid.ID.String()}}, nil
	}
	restoreVerify := func(ctx context.Context, env *snapshot.SignedEnvelope) (*model.Plan, time.Time, error) {
		v, err := verifier(ctx)
		if err != nil {
			return nil, time.Time{}, err
		}
		restoreNotAfter, err := verify.StoredPlanBody(ctx, env.TypeURL, env.Body, env.Signature, v)
		if err != nil {
			return nil, time.Time{}, err
		}
		decoded, err := planwire.DecodePlanBody(env.Body)
		if err != nil {
			return nil, time.Time{}, err
		}
		return &decoded, restoreNotAfter, nil
	}
	pipeline := apply.NewPipeline(st, restoreVerify, nil)
	newApplier := func(pipeline *apply.Pipeline) *control.PlanApplier {
		t.Helper()
		a, err := control.NewPlanApplier(control.PlanApplierConfig{Recipient: recipient, Pipeline: pipeline, Verifier: verifier, HighWater: st.InputRevision})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := newApplier(pipeline)
	if a.CurrentTopologyHash() != "" {
		t.Fatal("unloaded plan reported topology hash")
	}
	p := model.Plan{Tenant: recipient.Tenant, NodeID: recipient.NodeID, WorkloadID: recipient.WorkloadID, InputRevision: 100, NotAfter: time.Now().Add(time.Minute)}
	response := func(p model.Plan) *discoveryv1.DiscoveryResponse {
		t.Helper()
		p.TopologyHash = compiler.ComputeTopologyHash(p)
		resource, err := fixture.PackPlan(p)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := verify.PlanBodySigningPayload(typeURL, resource.Resource.Value)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := snapshot.SignPayload(ctx, controllerID, payload, nil)
		if err != nil {
			t.Fatal(err)
		}
		return &discoveryv1.DiscoveryResponse{TypeUrl: typeURL, VersionInfo: p.TopologyHash, Resources: []*discoveryv1.Resource{resource}, SnapshotSignature: &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}}
	}
	first := response(p)
	if err := a.AcceptFull(ctx, first); err != nil {
		t.Fatal(err)
	}
	if a.CurrentTopologyHash() != compiler.ComputeTopologyHash(p) {
		t.Fatal("loaded-empty plan lost")
	}
	if got, err := st.InputRevision(); err != nil || got != 100 {
		t.Fatalf("watermark=%d err=%v", got, err)
	}
	before := pipeline.Current()
	if err := a.AcceptFull(ctx, first); err != nil {
		t.Fatal(err)
	}
	if pipeline.Current() != before {
		t.Fatal("replay reapplied or extended deadline")
	}
	for name, mutate := range map[string]func(*model.Plan){
		"old revision":   func(p *model.Plan) { p.InputRevision = 99 },
		"wrong workload": func(p *model.Plan) { p.WorkloadID = spiffeid.RequireFromString("spiffe://test/other") },
		"wrong node":     func(p *model.Plan) { p.NodeID = "other" },
		"wrong tenant":   func(p *model.Plan) { p.Tenant = "other" },
		"expired":        func(p *model.Plan) { p.NotAfter = time.Now().Add(-time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := p
			mutate(&bad)
			if err := a.AcceptFull(ctx, response(bad)); err == nil {
				t.Fatal("invalid plan accepted")
			}
			if pipeline.Current() != before {
				t.Fatal("invalid plan reached pipeline")
			}
		})
	}
	if err := a.AcceptFull(ctx, &discoveryv1.DiscoveryResponse{TypeUrl: typeURL, VersionInfo: first.VersionInfo}); err == nil {
		t.Fatal("empty heartbeat accepted")
	}
	bad := response(p)
	bad.TypeUrl = "example.snapshot.v1"
	if err := a.AcceptFull(ctx, bad); err == nil {
		t.Fatal("wrong type accepted")
	}
	bad = response(p)
	bad.SnapshotSignature.Value[0] ^= 1
	if err := a.AcceptFull(ctx, bad); err == nil {
		t.Fatal("forged signature accepted")
	}
	p.InputRevision++
	p.NotAfter = p.NotAfter.Add(time.Minute)
	renewal := response(p)
	if err := a.AcceptFull(ctx, renewal); err != nil {
		t.Fatal(err)
	}
	if !pipeline.Current().Plan.NotAfter.Equal(p.NotAfter) {
		t.Fatal("signed renewal lost")
	}
	restarted := apply.NewPipeline(st, restoreVerify, nil)
	if _, err := restarted.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	a = newApplier(restarted)
	if err := a.AcceptFull(ctx, first); err == nil {
		t.Fatal("restart forgot durable watermark")
	}
	if a.CurrentTopologyHash() == "" || restarted.Current().InputRevision != 101 {
		t.Fatal("restart lost plan")
	}
	if !restarted.Current().Plan.NotAfter.Equal(p.NotAfter) {
		t.Fatal("restart changed signed expiry")
	}
}

func historicalIdentities(t *testing.T) (lifecycleIdentity, lifecycleIdentity, lifecycleIdentity) {
	t.Helper()
	now := time.Now()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	issue := func(path string, serial int64, expiry time.Time) lifecycleIdentity {
		t.Helper()
		pub, leafKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse("spiffe://test/" + path)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: expiry, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, URIs: []*url.URL{uri}}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err = x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		id, err := spiffeid.FromString(uri.String())
		if err != nil {
			t.Fatal(err)
		}
		return lifecycleIdentity{spiffe.SVID{ID: id, CertChain: [][]byte{der}, Bundle: [][]byte{ca.Raw}, Key: leafKey, NotAfter: leaf.NotAfter}}
	}
	return issue("controller", 2, now.Add(-time.Minute)), issue("controller", 3, ca.NotAfter), issue("orders", 4, ca.NotAfter)
}

func historicalRecord(t *testing.T, expired lifecycleIdentity, nodeID string, workload lifecycleIdentity) (*snapshot.SignedEnvelope, model.Plan, *discoveryv1.DiscoveryResponse) {
	t.Helper()
	_, p := runtimePlans(controllerIDToID(workload), controllerIDToID(workload))
	p.NodeID, p.TopologyHash = nodeID, "historical-topology"
	p.NotAfter = time.Now().Add(time.Hour) // Even a future signed expiry cannot revive the expired signer.
	body, err := json.Marshal(planwire.FromPlan(p))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := verify.PlanBodySigningPayload(model.PlanTypeURL, body)
	if err != nil {
		t.Fatal(err)
	}
	sig := snapshot.Signature{Algorithm: "spiffe-x509-ed25519", KeyID: expired.svid.ID.String(), CertChain: expired.svid.CertChain, Value: ed25519.Sign(expired.svid.Key.(ed25519.PrivateKey), payload)}
	envelope := &snapshot.SignedEnvelope{Version: snapshot.EnvelopeVersion, TypeURL: model.PlanTypeURL, TopologyHash: p.TopologyHash, Body: body, Signature: sig}
	response := &discoveryv1.DiscoveryResponse{TypeUrl: model.PlanTypeURL, VersionInfo: p.TopologyHash, Resources: []*discoveryv1.Resource{{Name: nodeID, Version: p.TopologyHash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body}}}, SnapshotSignature: &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}}
	return envelope, p, response
}

func TestHistoricalSignerRecoveryRemainsExpiredAndAcceptsFreshADS(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%v", committed), func(t *testing.T) {
			expired, current, workload := historicalIdentities(t)
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			backing := memory.New()
			c, err := controller.New(controller.Config{ID: "historical", Objects: backing, Leases: backing, Identity: current, TrustDomain: "test", PlanValidity: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			cctx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- c.Serve(cctx, lis) }()
			t.Cleanup(func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			})
			for !c.Active() {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			token, err := c.CreateRegistrationToken(ctx, enrollment.CreateRequest{Tenant: "default"})
			if err != nil {
				t.Fatal(err)
			}
			cfg := Config{Identity: workload, ControllerAddrs: []string{lis.Addr().String()}, AllowedControllerIDs: []string{current.svid.ID.String()}, TrustDomain: "test", Tenant: "default", StateDir: t.TempDir(), ConnectTimeout: time.Second}
			n, err := newPlanTestNode(t, cfg)
			if err != nil {
				t.Fatal(err)
			}
			st := n.state
			opts, err := n.dialOptions(ctx)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := grpc.NewClient(lis.Addr().String(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			registration, err := registrationv1.NewRegistrationServiceClient(conn).RegisterNode(ctx, &registrationv1.RegisterNodeRequest{RequestId: "0123456789abcdef0123456789abcdef", RegistrationToken: token.Raw, NodeName: workload.svid.ID.String(), Capabilities: []string{model.PlanCapability, model.PlanCapability}})
			_ = conn.Close()
			if err != nil {
				t.Fatal(err)
			}
			if err := st.SaveNodeID(registration.NodeId); err != nil {
				t.Fatal(err)
			}
			envelope, origPlan, response := historicalRecord(t, expired, registration.NodeId, workload)
			n.runtime.SetRecipient(model.NodeIdentity{Tenant: cfg.Tenant, NodeID: registration.NodeId, WorkloadID: controllerIDToID(workload)})
			// The network receiver still rejects an expired signing credential.
			a, err := control.NewPlanApplier(control.PlanApplierConfig{Recipient: model.NodeIdentity{Tenant: cfg.Tenant, NodeID: registration.NodeId, WorkloadID: controllerIDToID(workload)}, Pipeline: n.pipeline, HighWater: st.InputRevision, Verifier: func(ctx context.Context) (verify.PayloadVerifier, error) { return n.verifier(ctx) }})
			if err != nil {
				t.Fatal(err)
			}
			if err := a.AcceptFull(ctx, response); !errors.Is(err, verify.ErrVerificationFailed) {
				t.Fatalf("network accepted historical signer: %v", err)
			}
			if committed {
				if err := st.SaveApplyPending(envelope, origPlan.InputRevision); err != nil {
					t.Fatal(err)
				}
				if err := st.CommitApply(); err != nil {
					t.Fatal(err)
				}
			} else {
				saveLastGood(t, st, envelope, origPlan.InputRevision)
			}
			if _, err := n.pipeline.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			p := n.runtime.CurrentPlan()
			if dataplane.Fresh(p) || !p.NotAfter.Equal(expired.svid.NotAfter) {
				t.Fatalf("historical signer revived: %v", p.NotAfter)
			}
			cur := n.pipeline.Current()
			if !cur.Plan.NotAfter.Equal(origPlan.NotAfter) || !bytes.Equal(cur.Envelope.Body, envelope.Body) || !cur.RestoreNotAfter.Equal(expired.svid.NotAfter) {
				t.Fatal("recovery rewrote signed input or dropped historical deadline")
			}
			if _, err := n.runtime.Listen(ctx, ServiceRef{Service: "payments", Port: "api"}, "127.0.0.1:0", false); !errors.Is(err, ErrDenied) {
				t.Fatalf("historical recovery admitted listener: %v", err)
			}
			if _, err := n.runtime.Dial(ctx, ServiceRef{Service: "payments", Port: "api"}); !errors.Is(err, ErrDenied) {
				t.Fatalf("historical recovery admitted connection: %v", err)
			}
			if _, err := n.dialPlan(ctx, ServiceRef{Service: "payments", Port: "api"}, n.runtime.CurrentPlan()); !errors.Is(err, ErrDenied) {
				t.Fatalf("captured historical execution plan admitted connection: %v", err)
			}
			if err := n.state.Close(); err != nil {
				t.Fatal(err)
			}
			if err := n.Start(ctx); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = n.Close() })
			if !dataplane.Fresh(n.runtime.CurrentPlan()) || n.runtime.CurrentPlan().TopologyHash == origPlan.TopologyHash || n.nodeID != registration.NodeId {
				t.Fatal("fresh ADS failed to replace historical recovery")
			}
			// Start owns a newly opened state/pipeline; inspect that pipeline.
			a, err = control.NewPlanApplier(control.PlanApplierConfig{Recipient: n.runtime.Recipient(), Pipeline: n.pipeline, HighWater: n.state.InputRevision, Verifier: n.verifier})
			if err != nil || a.CurrentTopologyHash() == "" || !dataplane.Fresh(n.runtime.CurrentPlan()) {
				t.Fatalf("fresh ADS did not report a usable loaded plan: %v", err)
			}
		})
	}
}

func TestHAFailoverOnPrimaryDeadlineExceeded(t *testing.T) {
	t.Parallel()

	n := &Node{cfg: Config{ConnectTimeout: time.Second}}
	primary := &fakeCatalogServer{failure: codes.DeadlineExceeded, done: make(chan struct{})}
	standby := &fakeCatalogServer{done: make(chan struct{})}
	for _, server := range []*fakeCatalogServer{primary, standby} {
		lis := bufconn.Listen(1 << 20)
		gs := grpc.NewServer()
		endpointv1.RegisterEndpointRegistryServer(gs, server)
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

	lease, err := n.lease(context.Background(), func(ctx context.Context, client endpointv1.EndpointRegistryClient) (*endpointv1.EndpointLease, error) {
		return client.RenewEndpoint(ctx, &endpointv1.EndpointRequest{Generation: 7})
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
	rt := dataplane.New(testX509Source(clientIdentity), time.Second)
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
	srvRT := dataplane.New(testX509Source(serverIdentity), time.Second)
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

func TestPlanApplierUpdatesRevisionAcrossPlans(t *testing.T) {
	t.Parallel()

	controllerID, identity, roots := lifecycleIdentities(t)
	workload := spiffeid.RequireFromString(identity.svid.ID.String())
	_, p1 := runtimePlans(spiffeid.RequireFromString(controllerID.svid.ID.String()), workload)
	p1.TopologyHash = compiler.ComputeTopologyHash(p1)

	p2 := p1
	p2.InputRevision = p1.InputRevision + 1
	p2.Inbound = append([]model.InboundService(nil), p1.Inbound...)
	extra := p1.Inbound[0]
	extra.Service = "billing"
	p2.Inbound = append(p2.Inbound, extra)
	p2.TopologyHash = compiler.ComputeTopologyHash(p2)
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
	rt := dataplane.New(testX509Source(identity), time.Second)
	pipeline := apply.NewPipeline(st, nil, rt.Publish)
	applier, err := control.NewPlanApplier(control.PlanApplierConfig{
		Recipient: model.NodeIdentity{Tenant: p1.Tenant, NodeID: p1.NodeID, WorkloadID: p1.WorkloadID},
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
	if got := pipeline.Current().TopologyHash; got != p1.TopologyHash {
		t.Fatalf("after p1 TopologyHash=%q, want %q", got, p1.TopologyHash)
	}
	if err := applier.AcceptFull(context.Background(), signResponse(p2)); err != nil {
		t.Fatalf("apply p2: %v", err)
	}
	if got := pipeline.Current().TopologyHash; got != p2.TopologyHash {
		t.Fatalf("after p2 TopologyHash=%q, want %q", got, p2.TopologyHash)
	}
}

func TestVerifyStoredPlanRejectsTamperedEnvelopeBody(t *testing.T) {
	_, signer, identity := historicalIdentities(t)
	envelope, origPlan, _ := historicalRecord(t, signer, "orders", identity)
	n, err := newPlanTestNode(t, Config{Identity: identity, ControllerAddrs: []string{"unused"}, AllowedControllerIDs: []string{signer.svid.ID.String()}, Tenant: origPlan.Tenant, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(origPlan.NodeID); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p, restoreNotAfter, err := n.verifyStoredPlan(ctx, envelope)
	if err != nil {
		t.Fatal(err)
	}
	if p.TopologyHash != "historical-topology" || !restoreNotAfter.IsZero() {
		t.Fatalf("unexpected decoded plan: hash=%q restoreNotAfter=%v", p.TopologyHash, restoreNotAfter)
	}
	envelope.Body[0] ^= 1
	if _, _, err := n.verifyStoredPlan(ctx, envelope); !errors.Is(err, verify.ErrVerificationFailed) {
		t.Fatalf("tampered body bypassed raw signature verification: %v", err)
	}
}

func TestLivePlanApplierSkipsDuplicateVerifyWhileColdRestoreVerifies(t *testing.T) {
	_, signer, identity := historicalIdentities(t)
	_, origPlan, response := historicalRecord(t, signer, "node-live", identity)
	dir := t.TempDir()
	n, err := newPlanTestNode(t, Config{
		Identity:             identity,
		ControllerAddrs:      []string{"unused"},
		AllowedControllerIDs: []string{signer.svid.ID.String()},
		Tenant:               origPlan.Tenant,
		StateDir:             dir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(origPlan.NodeID); err != nil {
		t.Fatal(err)
	}
	recipient := model.NodeIdentity{Tenant: origPlan.Tenant, NodeID: origPlan.NodeID, WorkloadID: identity.svid.ID}
	n.runtime.SetRecipient(recipient)

	var storedVerifyCalls atomic.Int32
	verifyWrap := func(ctx context.Context, env *snapshot.SignedEnvelope) (*model.Plan, time.Time, error) {
		storedVerifyCalls.Add(1)
		return n.verifyStoredPlan(ctx, env)
	}
	n.pipeline = apply.NewPipeline(n.state, verifyWrap, n.runtime.Publish)

	applier, err := control.NewPlanApplier(control.PlanApplierConfig{
		Recipient: recipient,
		Pipeline:  n.pipeline,
		HighWater: n.state.InputRevision,
		Verifier:  n.verifier,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := applier.AcceptFull(context.Background(), response); err != nil {
		t.Fatalf("live Full apply: %v", err)
	}
	if got := storedVerifyCalls.Load(); got != 0 {
		t.Fatalf("live verified apply triggered verifyStoredPlan %d times, want 0", got)
	}

	// Simulate cold disk recovery with a fresh pipeline on the same state directory.
	restored := apply.NewPipeline(n.state, verifyWrap, n.runtime.Publish)
	if _, err := restored.Restore(context.Background()); err != nil {
		t.Fatalf("cold Restore: %v", err)
	}
	if got := storedVerifyCalls.Load(); got != 1 {
		t.Fatalf("cold disk Restore triggered verifyStoredPlan %d times, want 1", got)
	}
}

func TestSignedUnknownEntriesFailClosedAfterVerification(t *testing.T) {
	controllerID, identity, roots := lifecycleIdentities(t)
	workload := spiffeid.RequireFromString(identity.svid.ID.String())
	_, p := runtimePlans(spiffeid.RequireFromString(controllerID.svid.ID.String()), workload)
	good := p.Inbound[0]
	unknown := good
	unknown.Service = "future"
	unknown.Port.Protocol = "future-protocol"
	malformed := good
	malformed.Service = "invalid"
	malformed.Allow = []model.InboundAllow{{Source: controllerIDToID(controllerID), L7: &model.HTTPMatch{Path: "no-leading-slash"}}}
	p.Inbound = append(p.Inbound, unknown, malformed)
	p.Outbound = []model.OutboundService{{Service: "future", Port: unknown.Port}}
	p.TopologyHash = compiler.ComputeTopologyHash(p)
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
	response := &discoveryv1.DiscoveryResponse{TypeUrl: model.PlanTypeURL, VersionInfo: p.TopologyHash, Resources: []*discoveryv1.Resource{{Name: p.NodeID, Version: p.TopologyHash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: body}}}, SnapshotSignature: &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}}
	st := fixture.OpenState(t, t.TempDir())
	runtime := dataplane.New(testX509Source(identity), time.Second)
	verifier := func(context.Context) (verify.PayloadVerifier, error) {
		return verify.PayloadVerifier{Roots: roots, TrustDomain: spiffeid.RequireTrustDomainFromString("test"), AllowedControllerIDs: []string{controllerID.svid.ID.String()}}, nil
	}
	restoreVerify := func(ctx context.Context, env *snapshot.SignedEnvelope) (*model.Plan, time.Time, error) {
		v, err := verifier(ctx)
		if err != nil {
			return nil, time.Time{}, err
		}
		restoreNotAfter, err := verify.StoredPlanBody(ctx, env.TypeURL, env.Body, env.Signature, v)
		if err != nil {
			return nil, time.Time{}, err
		}
		decoded, err := planwire.DecodePlanBody(env.Body)
		if err != nil {
			return nil, time.Time{}, err
		}
		return &decoded, restoreNotAfter, nil
	}
	pipeline := apply.NewPipeline(st, restoreVerify, runtime.Publish)
	config := control.PlanApplierConfig{Recipient: model.NodeIdentity{Tenant: p.Tenant, NodeID: p.NodeID, WorkloadID: p.WorkloadID}, Pipeline: pipeline, HighWater: st.InputRevision, Verifier: verifier}
	applier, err := control.NewPlanApplier(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := applier.AcceptFull(context.Background(), response); err != nil {
		t.Fatal(err)
	}
	if applier.CurrentTopologyHash() == "" {
		t.Fatal("accepted plan not loaded")
	}
	serving := runtime.CurrentPlan()
	if len(serving.Inbound) != 2 || serving.Inbound[0].Service != "payments" || len(serving.Inbound[1].Allow) != 0 || len(serving.Outbound) != 0 {
		t.Fatalf("unsafe serving plan: %+v", serving)
	}
	if !dataplane.AllowedInbound(serving, ServiceRef{Service: "payments", Port: "api"}, controllerIDToID(controllerID), false, nil) {
		t.Fatal("valid sibling denied")
	}
	if len(pipeline.Current().Plan.Inbound) != 2 || pipeline.Current().TopologyHash != p.TopologyHash || string(pipeline.Current().Envelope.Body) != string(body) {
		t.Fatal("signed journal envelope was altered or unknown protocol was not filtered")
	}
	restoredRuntime := dataplane.New(testX509Source(identity), time.Second)
	restored := apply.NewPipeline(st, restoreVerify, restoredRuntime.Publish)
	if _, err := restored.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(restoredRuntime.CurrentPlan().Inbound) != 2 || len(restoredRuntime.CurrentPlan().Inbound[1].Allow) != 0 {
		t.Fatal("restart restored unsafe entries")
	}
	response.SnapshotSignature.Value[0] ^= 1
	before := pipeline.Current()
	if err := applier.AcceptFull(context.Background(), response); err == nil {
		t.Fatal("forged signature accepted")
	}
	if pipeline.Current() != before {
		t.Fatal("forged plan changed journal")
	}
}

func controllerIDToID(identity lifecycleIdentity) spiffeid.ID {
	return spiffeid.RequireFromString(identity.svid.ID.String())
}

func TestWirePlanRawAuthenticationEvolutionAndRecovery(t *testing.T) {
	ctx := context.Background()
	controllerID, identity, roots := lifecycleIdentities(t)
	workload := controllerIDToID(identity)
	_, p := runtimePlans(controllerIDToID(controllerID), workload)
	p.TopologyHash = "opaque-controller-topology"
	good := p.Inbound[0]
	unknown := good
	unknown.Service, unknown.Port.Protocol = "future", "future-protocol"
	p.Inbound = append(p.Inbound, unknown)
	p.Outbound = []model.OutboundService{{Service: "future", Port: unknown.Port}}
	encoded, err := json.Marshal(planwire.FromPlan(p))
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(encoded, &body); err != nil {
		t.Fatal(err)
	}
	body["future_field"] = map[string]any{"value": 17}
	body["header"].(map[string]any)["future_header"] = true
	topology := body["topology"].(map[string]any)
	topology["future_field"] = 23
	entries := topology["inbound"].([]any)
	// A malformed sibling and an unknown L7 execution requirement fail closed.
	entries = append(entries, map[string]any{"service": "malformed", "port": map[string]any{"name": "api", "number": 443, "protocol": "http"}, "allow": []any{map[string]any{"source": 17}}})
	entries = append(entries, map[string]any{"service": "future-l7", "port": map[string]any{"name": "api", "number": 443, "protocol": "http"}, "allow": []any{map[string]any{"source": controllerID.svid.ID.String(), "l7": map[string]any{"future_condition": "required"}}}})
	entries = append(entries, map[string]any{"service": "future-allow", "port": map[string]any{"name": "api", "number": 443, "protocol": "tcp"}, "allow": []any{map[string]any{"source": controllerID.svid.ID.String(), "future_condition": "required"}}})
	topology["inbound"] = entries
	topology["outbound"] = append(topology["outbound"].([]any),
		map[string]any{"service": "future-owner", "port": map[string]any{"name": "api", "number": 443, "protocol": "tcp"}, "owners": []string{controllerID.svid.ID.String()}, "endpoints": []any{}, "future_metadata": "extra"},
		map[string]any{"service": "bad-owner", "port": map[string]any{"name": "api", "number": 443, "protocol": "tcp"}, "owners": []any{17}},
		map[string]any{"service": "bad-requirement", "port": map[string]any{"name": "api", "number": 443, "protocol": "tcp"}, "requires_l7": "unknown"})
	raw, err := json.MarshalIndent(body, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	response := func(raw []byte) *discoveryv1.DiscoveryResponse {
		t.Helper()
		payload, err := verify.PlanBodySigningPayload(model.PlanTypeURL, raw)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := snapshot.SignPayload(ctx, controllerID, payload, nil)
		if err != nil {
			t.Fatal(err)
		}
		return &discoveryv1.DiscoveryResponse{TypeUrl: model.PlanTypeURL, VersionInfo: p.TopologyHash, Resources: []*discoveryv1.Resource{{Name: p.NodeID, Version: p.TopologyHash, Resource: &anypb.Any{TypeUrl: model.PlanTypeURL, Value: raw}}}, SnapshotSignature: &discoveryv1.SnapshotSignature{Algorithm: sig.Algorithm, KeyId: sig.KeyID, Value: sig.Value, CertChain: sig.CertChain}}
	}
	cfg := Config{Identity: identity, Tenant: p.Tenant, ControllerAddrs: []string{"unused"}, AllowedControllerIDs: []string{controllerID.svid.ID.String()}, StateDir: t.TempDir()}
	n, err := newPlanTestNode(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.state.SaveNodeID(p.NodeID); err != nil {
		t.Fatal(err)
	}
	a, err := control.NewPlanApplier(control.PlanApplierConfig{Recipient: model.NodeIdentity{Tenant: p.Tenant, NodeID: p.NodeID, WorkloadID: workload}, Pipeline: n.pipeline, HighWater: n.state.InputRevision, Verifier: func(context.Context) (verify.PayloadVerifier, error) {
		return verify.PayloadVerifier{Roots: roots, TrustDomain: spiffeid.RequireTrustDomainFromString("test"), AllowedControllerIDs: cfg.AllowedControllerIDs}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	r := response(raw)
	if err := a.AcceptFull(ctx, r); err != nil {
		t.Fatal(err)
	}
	serving := n.runtime.CurrentPlan()
	if serving.TopologyHash != p.TopologyHash || len(serving.Outbound) != 1 || serving.Outbound[0].Service != "future-owner" || len(serving.Outbound[0].Owners) != 1 || serving.Outbound[0].Owners[0] != controllerIDToID(controllerID) || !dataplane.AllowedInbound(serving, ServiceRef{Service: good.Service, Port: good.Port.Name}, controllerIDToID(controllerID), false, nil) {
		t.Fatalf("valid sibling/opaque hash lost: %+v", serving)
	}
	if dataplane.AllowedInbound(serving, ServiceRef{Service: "future-l7", Port: "api"}, controllerIDToID(controllerID), true, nil) {
		t.Fatal("unknown execution requirement authorized")
	}
	if dataplane.AllowedInbound(serving, ServiceRef{Service: "future", Port: good.Port.Name}, controllerIDToID(controllerID), false, nil) {
		t.Fatal("unknown protocol authorized")
	}
	if dataplane.AllowedInbound(serving, ServiceRef{Service: "future-allow", Port: "api"}, controllerIDToID(controllerID), false, nil) {
		t.Fatal("unknown allow attribute authorized")
	}
	stored := n.pipeline.Current()
	if !bytes.Equal(stored.Envelope.Body, raw) {
		t.Fatal("original unknown fields/whitespace not journaled")
	}
	r.SnapshotSignature.Value[0] ^= 1
	r.SnapshotSignature.CertChain[0][0] ^= 1
	if bytes.Equal(stored.Envelope.Signature.Value, r.SnapshotSignature.Value) || bytes.Equal(stored.Envelope.Signature.CertChain[0], r.SnapshotSignature.CertChain[0]) {
		t.Fatal("response mutation changed authenticated journal-holder signature")
	}
	r.Resources[0].Resource.Value[0] ^= 1
	if bytes.Equal(stored.Envelope.Body, r.Resources[0].Resource.Value) {
		t.Fatal("response mutation changed authenticated journal-holder body")
	}
	lastGood, err := n.state.LoadLastGood()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(lastGood.Body, stored.Envelope.Body) || !bytes.Equal(lastGood.Signature.Value, stored.Envelope.Signature.Value) || !bytes.Equal(lastGood.Signature.CertChain[0], stored.Envelope.Signature.CertChain[0]) {
		t.Fatal("response mutation changed persisted authenticated input")
	}
	r.Resources[0].Resource.Value[0] ^= 1
	bad := response([]byte("{"))
	bad.SnapshotSignature.Value[0] ^= 1
	if err := a.AcceptFull(ctx, bad); !errors.Is(err, verify.ErrVerificationFailed) {
		t.Fatalf("untrusted malformed JSON parsed before verification: %v", err)
	}
	if n.pipeline.Current() != stored {
		t.Fatal("untrusted input changed live state")
	}
	header := body["header"].(map[string]any)
	header["tenant"] = "invalid tenant"
	invalidHeader, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.AcceptFull(ctx, response(invalidHeader)); err == nil {
		t.Fatal("authenticated invalid header accepted")
	}
	if n.pipeline.Current() != stored {
		t.Fatal("invalid authenticated header changed live state")
	}
	ownerT := t
	for _, target := range []string{"last-good", "committed-journal"} {
		t.Run(target, func(t *testing.T) {
			envelope := *stored.Envelope
			envelope.Body = append([]byte(nil), raw...)
			envelope.Body[len(envelope.Body)-1] ^= 1
			if target == "last-good" {
				saveLastGood(t, n.state, &envelope, stored.InputRevision)
			} else {
				if err := n.state.SaveApplyPending(&envelope, stored.InputRevision); err != nil {
					t.Fatal(err)
				}
				if err := n.state.CommitApply(); err != nil {
					t.Fatal(err)
				}
			}
			if err := n.state.Close(); err != nil {
				t.Fatal(err)
			}
			restarted, err := newPlanTestNode(t, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := restarted.pipeline.Restore(ctx); !errors.Is(err, verify.ErrVerificationFailed) {
				t.Fatalf("tampered raw recovered: %v", err)
			}
			if restarted.runtime.CurrentPlan() != nil || restarted.pipeline.Current() != nil {
				t.Fatal("failed verification published state")
			}
			if err := restarted.state.Close(); err != nil {
				t.Fatal(err)
			}
			n.state = fixture.OpenState(ownerT, cfg.StateDir)
		})
	}
}
