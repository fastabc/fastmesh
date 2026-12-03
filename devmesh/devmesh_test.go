package devmesh

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestDevMeshEndToEndHTTPAndGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cluster := NewCluster(t)
	if err := cluster.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{
			{
				Name:       "payments",
				RequiresL7: true,
				Ports: []model.ServicePort{
					{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP},
					{Name: "grpc", Number: 9090, Protocol: model.ProtocolGRPC},
				},
				Providers: []string{cluster.WorkloadID("payments").String()},
				Allow: []controller.AllowRule{
					{
						Name:       "orders-http",
						From:       cluster.WorkloadID("orders").String(),
						Port:       "http",
						Method:     "GET",
						PathPrefix: "/pay",
					},
					{
						Name:   "orders-grpc-check",
						From:   cluster.WorkloadID("orders").String(),
						Port:   "grpc",
						Method: "POST",
						Path:   healthpb.Health_Check_FullMethodName,
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	paymentsNode, err := cluster.OpenNode(ctx, "payments")
	if err != nil {
		t.Fatalf("OpenNode(payments): %v", err)
	}
	ordersNode, err := cluster.OpenNode(ctx, "orders")
	if err != nil {
		t.Fatalf("OpenNode(orders): %v", err)
	}

	httpRef := node.ServiceRef{Service: "payments", Port: "http"}
	httpLis, err := paymentsNode.ServeHTTP(ctx, httpRef, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "paid")
	}))
	if err != nil {
		t.Fatalf("ServeHTTP: %v", err)
	}
	defer httpLis.Close()

	grpcRef := node.ServiceRef{Service: "payments", Port: "grpc"}
	grpcSrv, grpcLis, err := paymentsNode.ServeGRPC(ctx, grpcRef, func(s *grpc.Server) {
		healthpb.RegisterHealthServer(s, health.NewServer())
	})
	if err != nil {
		t.Fatalf("ServeGRPC: %v", err)
	}
	defer grpcLis.Close()
	defer grpcSrv.Stop()

	if err := ordersNode.WaitService(ctx, httpRef); err != nil {
		t.Fatalf("WaitService(http): %v", err)
	}
	if err := ordersNode.WaitService(ctx, grpcRef); err != nil {
		t.Fatalf("WaitService(grpc): %v", err)
	}

	exp, err := cluster.Controller.ExplainAccess(ctx, controller.ExplainRequest{
		Source:  cluster.WorkloadID("orders"),
		Service: "payments",
		Port:    "http",
		Method:  "GET",
		Path:    "/pay/1",
	})
	if err != nil || !exp.Allowed || exp.HealthyEndpoints != 1 {
		t.Fatalf("ExplainAccess = (%+v, %v), want allowed with 1 healthy endpoint", exp, err)
	}

	httpClient := ordersNode.HTTPClient(httpRef, node.WithHTTPVersion(node.HTTP1))
	defer httpClient.CloseIdleConnections()
	resp, err := httpClient.Get("http://payments.mesh/pay/1")
	if err != nil {
		t.Fatalf("HTTP GET /pay/1: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "paid" {
		t.Fatalf("HTTP GET /pay/1 = (%d, %q), want (200, paid)", resp.StatusCode, string(body))
	}
	denied, err := httpClient.Get("http://payments.mesh/other")
	if err != nil {
		t.Fatalf("HTTP GET /other: %v", err)
	}
	denied.Body.Close()
	if denied.StatusCode != http.StatusForbidden {
		t.Fatalf("HTTP GET /other status = %d, want 403", denied.StatusCode)
	}

	conn, err := grpc.NewClient("passthrough:///payments", ordersNode.GRPCDialOptions(grpcRef)...)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	hc := healthpb.NewHealthClient(conn)
	checkResp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || checkResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Health.Check = (%+v, %v), want SERVING", checkResp, err)
	}
	stream, err := hc.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Health.Watch err = %v, want PermissionDenied", err)
	}
}

func TestOpenNodeSupportsCustomTenantAndSlashedWorkloadName(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cluster := NewCluster(t)

	const tenant = "payments-prod"
	if got, want := cluster.WorkloadID("orders/api").String(), "spiffe://devmesh.local/workload/orders/api"; got != want {
		t.Fatalf("WorkloadID = %q, want %q", got, want)
	}

	if err := cluster.Apply(ctx, controller.MeshSpec{
		Tenant: tenant,
		Services: []controller.ServiceSpec{{
			Name:      "payments",
			Ports:     []model.ServicePort{{Name: "http", Number: 8080, Protocol: model.ProtocolHTTP}},
			Providers: []string{cluster.WorkloadID("payments/srv").String()},
			Allow:     []controller.AllowRule{{From: cluster.WorkloadID("orders/api").String()}},
		}},
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	srvNode, err := cluster.OpenNode(ctx, "payments/srv", node.WithTenant(tenant))
	if err != nil {
		t.Fatalf("OpenNode(payments/srv): %v", err)
	}
	cliNode, err := cluster.OpenNode(ctx, "orders/api", node.WithTenant(tenant))
	if err != nil {
		t.Fatalf("OpenNode(orders/api): %v", err)
	}

	ref := node.ServiceRef{Service: "payments", Port: "http"}
	if _, err := srvNode.ServeHTTP(ctx, ref, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok-tenant")
	})); err != nil {
		t.Fatalf("ServeHTTP: %v", err)
	}

	if err := cliNode.WaitService(ctx, ref); err != nil {
		t.Fatalf("WaitService: %v", err)
	}
	httpClient := cliNode.HTTPClient(ref, node.WithHTTPVersion(node.HTTP1))
	defer httpClient.CloseIdleConnections()
	resp, err := httpClient.Get("http://payments.mesh/ping")
	if err != nil {
		t.Fatalf("HTTP GET: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("ReadAll: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "ok-tenant" {
		t.Fatalf("HTTP GET = (%d, %q), want (200, ok-tenant)", resp.StatusCode, string(body))
	}
}
