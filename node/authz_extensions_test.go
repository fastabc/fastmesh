package node

import (
	"errors"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type recordingAuditObserver struct {
	mu      sync.Mutex
	records []struct {
		dir     Direction
		svc     ServiceRef
		peer    spiffeid.ID
		allowed bool
		detail  string
	}
}

func (o *recordingAuditObserver) PlanApplied(int64, time.Time, bool)              {}
func (o *recordingAuditObserver) ConnDenied(Direction, ServiceRef, spiffeid.ID, string) {}
func (o *recordingAuditObserver) ConnRevoked(Direction, ServiceRef, spiffeid.ID)  {}
func (o *recordingAuditObserver) DialFailed(ServiceRef, netip.AddrPort, error)    {}
func (o *recordingAuditObserver) ControlContact(string, error)                    {}
func (o *recordingAuditObserver) PolicyAudited(dir Direction, svc ServiceRef, peer spiffeid.ID, allowed bool, detail string) {
	o.mu.Lock()
	o.records = append(o.records, struct {
		dir     Direction
		svc     ServiceRef
		peer    spiffeid.ID
		allowed bool
		detail  string
	}{dir: dir, svc: svc, peer: peer, allowed: allowed, detail: detail})
	o.mu.Unlock()
}

func TestE2EGRPCMatchPortRequiresL7ActionsAndExplain(t *testing.T) {
	client, server, c, ctx := startNodePair(t, false)
	auditObs := &recordingAuditObserver{}
	server.runtime.SetObserver(auditObs)

	callerID := spiffeid.RequireFromString("spiffe://test/orders")
	serverID := spiffeid.RequireFromString("spiffe://test/payments")
	rawRef := ServiceRef{Service: "payments", Port: "raw"}
	rpcRef := ServiceRef{Service: "payments", Port: "rpc"}

	err := c.Apply(ctx, controller.MeshSpec{
		Tenant: "default",
		Services: []controller.ServiceSpec{
			{
				Name: "payments",
				Ports: []model.ServicePort{
					{Name: "raw", Protocol: model.ProtocolTCP},
					{Name: "rpc", Protocol: model.ProtocolGRPC, RequiresL7: true},
				},
				Providers: []string{serverID.String()},
				Allow: []controller.AllowRule{
					{Name: "raw-allow", From: callerID.String(), Port: "raw"},
					{Name: "rpc-allow-svc", From: callerID.String(), Port: "rpc", Action: model.ActionAllow, GRPCService: "grpc.health.v1.Health"},
					{Name: "rpc-deny-watch", From: callerID.String(), Port: "rpc", Action: model.ActionDeny, GRPCService: "grpc.health.v1.Health", GRPCMethod: "Watch"},
					{Name: "rpc-audit-check", From: callerID.String(), Port: "rpc", Action: model.ActionAudit, GRPCService: "grpc.health.v1.Health", GRPCMethods: []string{"Check", "Watch"}},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}

	waitUntil(t, ctx, func() bool {
		return dataplane.Inbound(server.runtime.CurrentPlan(), rpcRef) != nil &&
			dataplane.Inbound(server.runtime.CurrentPlan(), rawRef) != nil
	})

	// Port-level RequiresL7: raw TCP port succeeds on Listen(), rpc port rejects raw Listen().
	rawLis, err := server.Listen(ctx, rawRef)
	if err != nil {
		t.Fatalf("Listen on raw TCP port failed: %v", err)
	}
	defer rawLis.Close()

	if badLis, err := server.Listen(ctx, rpcRef); !errors.Is(err, ErrDenied) {
		if badLis != nil {
			_ = badLis.Close()
		}
		t.Fatalf("Listen on RequiresL7 gRPC port = %v, want ErrDenied", err)
	}

	gs, rpcLis, err := server.NewGRPCServer(ctx, rpcRef)
	if err != nil {
		t.Fatalf("NewGRPCServer failed: %v", err)
	}
	defer rpcLis.Close()
	healthpb.RegisterHealthServer(gs, health.NewServer())
	go func() { _ = gs.Serve(rpcLis) }()
	defer gs.Stop()

	waitUntil(t, ctx, func() bool { return client.Status().Dialable[rpcRef] == 1 })

	conn, err := grpc.NewClient("passthrough:///payments", client.GRPCDialOptions(rpcRef)...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	hc := healthpb.NewHealthClient(conn)

	// Check is allowed and audited.
	if _, err := hc.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	// Watch is explicitly denied by GRPCMatch DENY and also audited.
	watch, err := hc.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Recv(); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Watch should be PermissionDenied, got %v", err)
	}

	auditObs.mu.Lock()
	if len(auditObs.records) < 2 {
		t.Fatalf("expected at least 2 audit callbacks (Check allowed + Watch denied), got %+v", auditObs.records)
	}
	gotCheckAllowed := false
	gotWatchDenied := false
	for _, rec := range auditObs.records {
		if rec.detail == healthpb.Health_Check_FullMethodName && rec.allowed {
			gotCheckAllowed = true
		}
		if rec.detail == healthpb.Health_Watch_FullMethodName && !rec.allowed {
			gotWatchDenied = true
		}
	}
	auditObs.mu.Unlock()
	if !gotCheckAllowed || !gotWatchDenied {
		t.Fatalf("missing expected audit records: checkAllowed=%v watchDenied=%v", gotCheckAllowed, gotWatchDenied)
	}

	// Controller.ExplainAccess verifies GRPCService/GRPCMethod, Audited, and DeniedByPolicy.
	expAllow, err := c.ExplainAccess(ctx, controller.ExplainRequest{
		Tenant:      "default",
		Source:      callerID,
		Service:     "payments",
		Port:        "rpc",
		GRPCService: "grpc.health.v1.Health",
		GRPCMethod:  "Check",
	})
	if err != nil || !expAllow.Allowed || !expAllow.Audited || expAllow.DeniedByPolicy || expAllow.Reason != "allowed" {
		t.Fatalf("ExplainAccess(Check) = %+v, err=%v", expAllow, err)
	}
	expDeny, err := c.ExplainAccess(ctx, controller.ExplainRequest{
		Tenant:      "default",
		Source:      callerID,
		Service:     "payments",
		Port:        "rpc",
		GRPCService: "grpc.health.v1.Health",
		GRPCMethod:  "Watch",
	})
	if err != nil || expDeny.Allowed || !expDeny.Audited || !expDeny.DeniedByPolicy || expDeny.Reason != "denied_by_policy" {
		t.Fatalf("ExplainAccess(Watch) = %+v, err=%v", expDeny, err)
	}
}
